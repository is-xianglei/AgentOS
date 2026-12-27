"""自建主 Agent 按当前会话取得业务工具，不能把能力写回配置或传给子运行。"""

import asyncio
import json
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, Mock, call
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from agent.service import AgentDefinitionService, AgentRuntimeConfig
from application.actions import _archive, read_editable_source
from application.definition import RuntimeCapabilities
from application.runtime_service import ApplicationRuntimeService
from application.service import ApplicationService
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from core.event_bus import NullStreamBus
from harness.adapters.tools.builtin import application_development
from harness.app.sandbox import SessionSandboxes
from harness.app.sandbox_port import DiskSandbox, SessionSandbox
from harness.app.tool_resolver import ResolvedScope
from harness.bootstrap import builtin_harness
from harness.domain.execution import ExecutionKind, ExecutionTarget
from harness.domain.roles.subagent import AgentType, SubAgentSpec
from harness.domain.sandbox import SandboxUnavailable
from harness.domain.tool import ShellAccess, ToolCaller, ToolContext, ToolOutput, ToolProfile
from hooks import HookRegistry
from ontology.exploration import EXPLORATION_KIND
from ontology.exploration import tools as exploration_tools
from ontology.exploration.schemas import ExplorationState
from ontology.service import OntologyService
from runtime.calls import RunCalls
from runtime.operations import config
from runtime.turn_config import TurnConfiguration, configure_turn
from session.contexts import context_only_tool_names, require_context_kind
from session.models import APPLICATION_DEVELOPMENT_KIND, APPLICATION_RUNTIME_KIND
from session.schemas import ApplicationPageContext
from session.service import ApplicationInputView, SessionService, SessionView
from task.service import TaskService
from team.service import TeamService
from tools import actions
from tools.actions import CallBinding, CallLedger, ToolGateway
from tools.service import ToolCatalogService

_RELEASES = "application_ontology_releases"
_DEVELOPMENT_FILES = {"Read", "Grep", "Glob", "Write", "Edit", "Bash"}
_CONTEXT_READS = (
    (APPLICATION_DEVELOPMENT_KIND, "application_describe_draft"),
    (APPLICATION_DEVELOPMENT_KIND, _RELEASES),
    (APPLICATION_RUNTIME_KIND, "application_runtime_get_page_context"),
    (EXPLORATION_KIND, "get_canvas_elements"),
)
_TEAM_MAIL = {"TeamList", "SendMessage", "ListMessages"}
_TEAM_CREATION = {"TeamCreate", "TeamSpawn"}


class _Turn:
    """保留真实工具装配、能力检查与执行器，仅替换模型、账本及各服务的数据访问。"""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.harness = builtin_harness()
        self.db = AsyncMock(spec=AsyncSession)
        self.turn_id = uuid4()
        self.binding = Mock(spec=CallBinding)
        self.binding.db = self.db
        self.binding.key_of.side_effect = ToolCaller.lead(self.turn_id).key
        self.ledger = AsyncMock(spec=CallLedger)
        self.binding.ledger.return_value = self.ledger
        self.session = SessionView(
            id=uuid4(), title="测试", status="active", user_id=uuid4(), workspace_id=uuid4(),
            agent_id=None, team_definition_id=uuid4(), workflow_id=None, model_name=None,
            model_provider_id=None, thinking_effort="fast", extra=None, system_prompt=None,
        )
        self.agent = AgentRuntimeConfig(
            agent_id=uuid4(), system_prompt="按需协助", model_name=None,
            tool_runtime_names=("TaskList", "Read", "Write", "SkillRun"),
            skill_ids=(uuid4(),), skill_names=("检查",), name="lead", description=None,
        )
        self.active = AsyncMock()
        self.agent_config = AsyncMock(return_value=self.agent)
        self.roster = AsyncMock(return_value=[SimpleNamespace(name="常驻成员", role="审阅")])
        monkeypatch.setattr(actions, "get_hook_registry", HookRegistry)
        monkeypatch.setattr(config, "active_context", self.active)
        monkeypatch.setattr(AgentDefinitionService, "get_runtime_config", self.agent_config)
        catalog = AsyncMock(return_value=())
        monkeypatch.setattr(AgentDefinitionService, "list_delegate_catalog", catalog)
        monkeypatch.setattr(TeamService, "list_roster", self.roster)

    def configure(
        self, kind: str | None, target: ExecutionKind | None = "agent", *, temporary: bool = True,
    ) -> TurnConfiguration:
        target_id = self.agent.agent_id if target == "agent" else uuid4()
        execution = ExecutionTarget(target, target_id) if target else None
        session = self.session.with_execution(execution, temporary=temporary)
        self.active.return_value = None
        if kind is not None:
            self.active.return_value = SimpleNamespace(id=uuid4(), kind=kind, state={})
        work = configure_turn(
            self.db, session, user_id=session.user_id, workspace_id=session.workspace_id,
            models=self.harness.model_resolver(), tools=self.harness.tools, subagents=None,
            binding=self.binding, injected=SimpleNamespace(model="test"),
            resolved=ResolvedScope.platform_only(self.harness.tools),
        )
        return asyncio.run(work)

    def execute(
        self, gateway: ToolGateway, name: str, arguments: dict[str, Any] | None = None,
    ) -> ToolOutput:
        invocation = gateway.run(
            self.session.id, name, arguments or {}, tool_use_id="call-1", turn_id=self.turn_id,
            user_id=self.session.user_id, workspace_id=self.session.workspace_id,
        )
        return asyncio.run(invocation)


@pytest.mark.parametrize(
    "kind", [None, APPLICATION_DEVELOPMENT_KIND, APPLICATION_RUNTIME_KIND, EXPLORATION_KIND],
)
def test_custom_lead_receives_only_current_context_pack(
    monkeypatch: pytest.MonkeyPatch, kind: str | None,
) -> None:
    turn = _Turn(monkeypatch)
    configured = turn.configure(kind)
    turn.agent_config.assert_awaited_once_with(turn.session.workspace_id, turn.agent.agent_id)
    assert configured.profile == "user_agent"
    assert configured.principal_name == f"agent:{turn.agent.agent_id}"
    expected_skills = {"检查"}
    if kind == APPLICATION_DEVELOPMENT_KIND:
        expected_skills.add("application-development")
    elif kind == EXPLORATION_KIND:
        expected_skills.add("ontology-modeling")
    assert configured.allowed_skill_names == expected_skills
    assert configured.gateway.registry.names == configured.tools.names
    expected = {*turn.agent.tool_runtime_names, "read_artifact"}
    if kind is None:
        assert configured.context_prompt is None
        assert configured.tools.names.isdisjoint(context_only_tool_names())
        tasks = AsyncMock(return_value=[])
        monkeypatch.setattr(TaskService, "list_by_session", tasks)
        output = turn.execute(configured.gateway, "TaskList")
        assert output == ToolOutput.ok("(no tasks)")
        tasks.assert_awaited_once_with(turn.session.id)
    else:
        context = require_context_kind(kind)
        assert configured.context_id == turn.active.return_value.id
        assert configured.context_prompt == context.prompt_fragment({})
        expected.difference_update(context.hidden_tools)
        expected.update(context.tool_pack)
    if kind == APPLICATION_DEVELOPMENT_KIND:
        expected.update({_RELEASES, "Skill", "SkillResource"})
        expected.update(_DEVELOPMENT_FILES)
        assert configured.tools.names.isdisjoint({"BashList", "BashOutput", "BashStop", "SkillRun"})
    elif kind == EXPLORATION_KIND:
        expected.update({"Skill", "SkillResource"})
    assert configured.tools.names == expected


@pytest.mark.parametrize(
    ("profile", "caller", "permitted"),
    [
        ("lead", "lead", True),
        ("user_agent", "lead", True),
        ("lead", "subagent", False),
        ("lead", None, False),
        ("teammate", "lead", False),
        ("delegate", "lead", False),
        ("workflow_node", "lead", False),
    ],
)
def test_development_resources_commit_the_lead_intent_before_resolving_the_driver(
    profile: ToolProfile, caller: str | None, permitted: bool,
) -> None:
    db = AsyncMock(spec=AsyncSession)
    timeline = Mock()
    timeline.attach_mock(db.commit, "commit")
    sandboxes = SessionSandboxes(driver=timeline.driver, config=timeline.config, wake=Mock())
    session_id, turn_id = uuid4(), uuid4()
    owner = ToolCaller(turn_id, caller) if caller else None
    binding = RunCalls(
        session_id=session_id, caller=owner, target=None, db=db, bus=NullStreamBus(),
        agent_id=None, policies=builtin_harness().tools, sandboxes=sandboxes, wake=Mock(),
    )
    sandbox = binding.sandbox(
        session_id=session_id, workspace_id=uuid4(), user_id=uuid4(), profile=profile,
        access=ShellAccess.FULL, tmp_root=None, call=binding.key_of("file"),
    )
    assert not timeline.mock_calls
    if not permitted:
        with pytest.raises(AgentException) as denied:
            asyncio.run(sandbox.development_resources())
        assert denied.value.status_code == 403 and not timeline.mock_calls
        return
    resources = asyncio.run(sandbox.development_resources())
    assert resources == (timeline.driver.return_value, timeline.config.return_value)
    assert timeline.mock_calls == [call.commit(), call.driver(), call.config()]

    timeline.reset_mock()
    db.commit.side_effect = AgentException.message("意图提交失败")
    with pytest.raises(AgentException, match="意图提交失败"):
        asyncio.run(sandbox.development_resources())
    assert timeline.mock_calls == [call.commit()]


@pytest.mark.parametrize(
    ("name", "arguments", "operation"),
    [
        ("Read", {"file_path": "src/a.ts"}, "read_file"),
        ("Glob", {"pattern": "src/*.ts"}, "run_short"),
        ("Grep", {"pattern": "active"}, "run_short"),
        ("Edit", {"file_path": "a", "old_string": "old", "new_string": "new"}, "read_file"),
        ("Edit", {"file_path": "a", "old_string": "old", "new_string": "new"}, "write_file"),
        ("Write", {"file_path": "a", "content": "new"}, "write_file"),
        ("Bash", {"command": "pwd"}, "run_command"),
    ],
)
def test_disk_errors_propagate_to_the_workspace_without_changing_chat_receipts(
    name: str, arguments: dict[str, Any], operation: str,
) -> None:
    tool = builtin_harness().tools.get(name)
    ordinary = Mock(spec=SessionSandbox)
    disk = Mock(spec=DiskSandbox)
    for backend in (ordinary, disk):
        backend.read_file.return_value = b"old"
        getattr(backend, operation).side_effect = SandboxUnavailable("沙箱暂不可用")
    context = ToolContext(session_id=uuid4(), sandbox=ordinary, disk=disk)
    with pytest.raises(SandboxUnavailable, match="沙箱暂不可用"):
        asyncio.run(tool.execute(arguments, context))
    assert not ordinary.mock_calls
    getattr(disk, operation).assert_awaited_once()

    chat = ToolContext(session_id=uuid4(), sandbox=ordinary)
    assert asyncio.run(tool.execute(arguments, chat)) == ToolOutput.ok("error: 沙箱暂不可用")
    getattr(ordinary, operation).assert_awaited_once()


@pytest.mark.parametrize(("kind", "tool"), ((None, _RELEASES), *_CONTEXT_READS))
@pytest.mark.parametrize("profile", ["subagent", "workflow_node", "delegate", "teammate"])
def test_child_cannot_inherit_or_directly_execute_business_tools(
    monkeypatch: pytest.MonkeyPatch, kind: str | None, tool: str, profile: ToolProfile,
) -> None:
    turn = _Turn(monkeypatch)
    parent = turn.configure(kind)
    runner = turn.harness.subagent_runner(bus=NullStreamBus(), db=turn.db)
    spec = SubAgentSpec(AgentType.GENERAL_PURPOSE, "协助检查", tool_profile=profile)
    visible = runner._resolve_tools(spec, parent.tools.names, profile)
    assert "TaskList" in visible.names
    forbidden = context_only_tool_names() | {_RELEASES}
    if kind == APPLICATION_DEVELOPMENT_KIND:
        forbidden = forbidden | _DEVELOPMENT_FILES
    assert visible.names.isdisjoint(forbidden)
    # 即使错误地把整个主线工具包交给子运行，网关仍须独立拦截。
    child = ToolGateway.from_registry(
        turn.binding, parent.tools, profile, principal_name="lead",
        policies=parent.policies, strict=False,
    )
    assert child.registry.names.isdisjoint(forbidden)
    output = turn.execute(child, tool)
    turn.ledger.reject.assert_awaited_once_with(tool, {}, output.text)
    turn.ledger.start.assert_not_awaited()


@pytest.mark.parametrize(("kind", "tool"), _CONTEXT_READS)
@pytest.mark.parametrize("caller", ["wrong_root", "child", "missing"])
@pytest.mark.parametrize("target", [None, "agent"])
def test_context_tools_require_the_lead_of_this_turn(
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    tool: str,
    caller: str,
    target: ExecutionKind | None,
) -> None:
    turn = _Turn(monkeypatch)
    configured = turn.configure(kind, target, temporary=False)
    if caller == "wrong_root":
        turn.binding.key_of.side_effect = ToolCaller.lead(uuid4()).key
    elif caller == "child":
        turn.binding.key_of.side_effect = ToolCaller.subagent(turn.turn_id, uuid4()).key
    else:
        turn.binding.key_of.side_effect = None
        turn.binding.key_of.return_value = None
    read = AsyncMock(return_value=None)
    monkeypatch.setattr(AuthorizationService, "require", AsyncMock())
    monkeypatch.setattr(SessionService, "require_write_access", read)
    monkeypatch.setattr(SessionService, "require_turn_context", read)
    monkeypatch.setattr(SessionService, "application_inputs", read)
    monkeypatch.setattr(exploration_tools, "active_context", read)
    output = turn.execute(configured.gateway, tool)
    read.assert_not_awaited()
    assert output.is_error
    assert json.loads(output.text)["error_code"] == "FORBIDDEN"
    turn.ledger.finish.assert_awaited_once_with(turn.ledger.start.return_value, output)


def test_custom_lead_saves_the_authorized_draft_and_advances_its_baseline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    turn = _Turn(monkeypatch)
    configured = turn.configure(APPLICATION_DEVELOPMENT_KIND)
    assert configured.policies.policy_for("application_save_draft").requires_approval
    session = turn.session
    target = SimpleNamespace(
        application_id=uuid4(), application_version_id=uuid4(), edit_sequence=5, protected_files=(),
    )
    context = SimpleNamespace(
        id=configured.context_id, target_id=target.application_version_id,
        target_kind=require_context_kind(APPLICATION_DEVELOPMENT_KIND).target_kind,
        state={"expected_edit_sequence": 5},
    )
    version = SimpleNamespace(id=target.application_version_id, edit_sequence=6, build_id=uuid4())
    authorize = AsyncMock()
    load = AsyncMock(return_value=context)
    update = AsyncMock()
    save = AsyncMock(return_value=version)
    archive = _archive({"package.json": b"{}", "src/legacy.ts": b"old"})
    expected_source = {"package.json": b"{}", "src/main.ts": b"ok"}
    workspace = MagicMock()
    workspace.snapshot = AsyncMock(return_value=_archive(expected_source))
    workspace.saved = AsyncMock()
    open_workspace = MagicMock()
    open_workspace.return_value.__aenter__.return_value = workspace
    monkeypatch.setattr(application_development, "open_workspace", open_workspace)
    load_draft = AsyncMock(return_value=target)
    source = AsyncMock(return_value=archive)
    monkeypatch.setattr(AuthorizationService, "require", authorize)
    monkeypatch.setattr(SessionService, "require_turn_context", load)
    monkeypatch.setattr(SessionService, "update_turn_context_state", update)
    monkeypatch.setattr(ApplicationService, "get_development_context", load_draft)
    monkeypatch.setattr(ApplicationService, "get_development_source", source)
    monkeypatch.setattr(ApplicationService, "save_development_source", save)
    output = turn.execute(configured.gateway, "application_save_draft")
    assert not output.is_error
    data = json.loads(output.text)
    assert data["status"] == "saved" and data["build_id"] == str(version.build_id)
    assert data["changed_paths"] == ["src/main.ts"] and data["deleted_paths"] == ["src/legacy.ts"]
    assert data["expected_edit_sequence"] == 6
    open_workspace.assert_called_once()
    assert open_workspace.call_args.kwargs["write"]
    workspace.snapshot.assert_awaited_once()
    workspace.saved.assert_awaited_once_with(6)
    assert turn.binding.ledger.call_args.args[0].agent_id == turn.agent.agent_id
    authorize.assert_awaited_once_with(
        session.workspace_id, session.user_id, Permission.APPLICATION_WRITE,
    )
    load_draft.assert_awaited_once_with(
        session.workspace_id, session.user_id, None, version.id, lock=False,
    )
    owner = session.id, turn.turn_id, session.user_id, session.workspace_id
    inputs = (*owner, APPLICATION_DEVELOPMENT_KIND)
    load.assert_awaited_once_with(*inputs, lock=False)
    source.assert_awaited_once_with(
        session.workspace_id, session.user_id, target.application_id, version.id, 5,
    )
    save.assert_awaited_once()
    assert save.await_args.args[:5] == (
        session.workspace_id, session.user_id, target.application_id, version.id, 5,
    )
    assert read_editable_source(save.await_args.args[5], ()) == expected_source
    update.assert_awaited_once_with(
        *owner, context.id, APPLICATION_DEVELOPMENT_KIND, {"expected_edit_sequence": 6},
    )


@pytest.mark.parametrize("target", [None, "agent"])
def test_ontology_releases_require_development_only_for_custom_agent(
    monkeypatch: pytest.MonkeyPatch, target: ExecutionKind | None,
) -> None:
    turn = _Turn(monkeypatch)
    session = turn.session
    require_context = AsyncMock()
    require_access = AsyncMock()
    authorize = AsyncMock()
    releases = AsyncMock(return_value={})
    monkeypatch.setattr(SessionService, "require_turn_context", require_context)
    monkeypatch.setattr(SessionService, "require_write_access", require_access)
    monkeypatch.setattr(AuthorizationService, "require", authorize)
    monkeypatch.setattr(OntologyService, "release_details", releases)
    kind = APPLICATION_DEVELOPMENT_KIND if target else None
    configured = turn.configure(kind, target, temporary=False)
    ontology_id = uuid4()
    output = turn.execute(configured.gateway, _RELEASES, {"ontology_id": str(ontology_id)})
    assert not output.is_error and json.loads(output.text) == []
    if target:
        require_context.assert_awaited_once_with(
            session.id, turn.turn_id, session.user_id, session.workspace_id,
            APPLICATION_DEVELOPMENT_KIND, lock=False,
        )
        require_access.assert_not_awaited()
    else:
        require_context.assert_not_awaited()
        require_access.assert_awaited_once_with(session.id, session.user_id, session.workspace_id)
    owner = session.workspace_id, session.user_id
    checks = [call(*owner, Permission.APPLICATION_WRITE), call(*owner, Permission.ONTOLOGY_READ)]
    assert authorize.await_args_list == checks
    releases.assert_awaited_once_with(session.workspace_id, ontology_id=ontology_id)


def test_stale_development_gateway_cannot_read_ontology_releases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    turn = _Turn(monkeypatch)
    configured = turn.configure(APPLICATION_DEVELOPMENT_KIND)
    stale = AgentException.message(
        "开发上下文已暂停", status_code=409, error_code="application_context_stale",
    )
    lookup = AsyncMock()
    monkeypatch.setattr(SessionService, "require_turn_context", AsyncMock(side_effect=stale))
    monkeypatch.setattr(AuthorizationService, "require", AsyncMock())
    monkeypatch.setattr(OntologyService, "list_page", lookup)
    output = turn.execute(configured.gateway, _RELEASES)
    assert output.is_error and json.loads(output.text)["error_code"] == stale.error_code
    lookup.assert_not_awaited()


def test_custom_lead_reads_the_authorized_page_of_this_input(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    turn = _Turn(monkeypatch)
    configured = turn.configure(APPLICATION_RUNTIME_KIND)
    page = ApplicationPageContext(
        application_version_id=uuid4(), build_id=uuid4(), page_instance_id=uuid4(),
        state_version=1, route="/list",
    )
    inputs = AsyncMock(return_value=[ApplicationInputView(uuid4(), "input-1", "查看页面", page)])
    access = SimpleNamespace(
        workspace_id=turn.session.workspace_id, application_id=uuid4(), mode="production",
        application_version_id=page.application_version_id, capabilities=RuntimeCapabilities(),
        ontologies=(), contracts={},
    )
    validate = AsyncMock(return_value=access)
    monkeypatch.setattr(SessionService, "application_inputs", inputs)
    monkeypatch.setattr(ApplicationRuntimeService, "validate_application_context", validate)
    output = turn.execute(configured.gateway, "application_runtime_get_page_context")
    assert not output.is_error
    assert json.loads(output.text)["application_context"] == page.model_dump(mode="json")
    session = turn.session
    inputs.assert_awaited_once_with(session.id, turn.turn_id, session.user_id, session.workspace_id)
    validate.assert_awaited_once_with(
        session.workspace_id, session.user_id, session.id, page, for_write=False,
    )


def test_custom_lead_reads_canvas_after_rechecking_write_access(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    turn = _Turn(monkeypatch)
    configured = turn.configure(EXPLORATION_KIND)
    state = ExplorationState(
        ontology_id=uuid4(), ontology_name="订单", version_id=uuid4(), version_number="1",
    )
    context = SimpleNamespace(
        id=uuid4(), kind=EXPLORATION_KIND, state=state.model_dump(mode="json"),
    )
    kind = SimpleNamespace(can_write=AsyncMock(return_value=True), resolve_target=AsyncMock())
    lookup = AsyncMock(return_value=context.id)
    monkeypatch.setattr(SessionService, "require_turn_context_id", lookup)
    monkeypatch.setattr(exploration_tools, "active_context", AsyncMock(return_value=context))
    monkeypatch.setattr(
        exploration_tools.exploration_service, "require_kind", Mock(return_value=kind),
    )
    output = turn.execute(configured.gateway, "get_canvas_elements")
    assert not output.is_error and "counts" in json.loads(output.text)
    lookup.assert_awaited_once_with(
        turn.session.id, turn.turn_id, turn.session.user_id, turn.session.workspace_id
    )
    scope = turn.db, context, turn.session.user_id, turn.session.workspace_id
    kind.can_write.assert_awaited_once_with(*scope)
    kind.resolve_target.assert_awaited_once_with(*scope)
    lookup.return_value = uuid4()
    stale = turn.execute(configured.gateway, "get_canvas_elements")
    assert stale.is_error and "上下文已失效" in stale.text
    kind.resolve_target.assert_awaited_once()


@pytest.mark.parametrize("profile", ["user_agent", "workflow_node"])
def test_context_tools_cannot_be_bound_in_configuration(profile: ToolProfile) -> None:
    tools = builtin_harness().tools
    for kind in (APPLICATION_DEVELOPMENT_KIND, APPLICATION_RUNTIME_KIND, EXPLORATION_KIND):
        context = require_context_kind(kind)
        policies = tools.with_tools(*context.tools)
        assert not policies.bindable_names(context.tool_pack, profile)
    # 只有进入平台目录的工具才有可供提交的 ID。
    names = tools.names & (context_only_tool_names() | {_RELEASES})
    records = [SimpleNamespace(id=uuid4(), runtime_name=name, is_enabled=True) for name in names]
    service = ToolCatalogService(AsyncMock(spec=AsyncSession))
    service.repo.list_by_ids = AsyncMock(return_value=records)
    with pytest.raises(AgentException) as raised:
        asyncio.run(service.require_bindable_tool_ids([r.id for r in records], profile=profile))
    assert raised.value.status_code == 403
    assert set(raised.value.details["tool_names"]) == names


@pytest.mark.parametrize(
    ("target", "temporary"), [("team", True), ("workflow", True), ("workflow", False)],
)
def test_consultation_cannot_access_resident_team_but_retains_business_tools(
    monkeypatch: pytest.MonkeyPatch, target: ExecutionKind, temporary: bool,
) -> None:
    turn = _Turn(monkeypatch)
    configured = turn.configure(APPLICATION_DEVELOPMENT_KIND, target, temporary=temporary)
    turn.roster.assert_not_awaited()
    assert configured.team_roster is None
    assert configured.tools.names.isdisjoint(_TEAM_MAIL | _TEAM_CREATION)
    assert "application_save_draft" in configured.tools.names
    assert configured.tools.names == configured.gateway.registry.names
    resident = turn.configure(APPLICATION_DEVELOPMENT_KIND, "team", temporary=False)
    turn.roster.assert_awaited_once_with(turn.session.id)
    assert resident.team_roster and "常驻成员" in resident.team_roster
    assert _TEAM_MAIL <= resident.gateway.registry.names
    assert resident.tools.names.isdisjoint(_TEAM_CREATION)


@pytest.mark.parametrize("kind", [APPLICATION_DEVELOPMENT_KIND, APPLICATION_RUNTIME_KIND])
def test_application_turn_excludes_workspace_ontology_list_and_mutations(
    monkeypatch: pytest.MonkeyPatch, kind: str,
) -> None:
    turn = _Turn(monkeypatch)
    writes = {"OntologyRunAction", "OntologySemanticWrite", "OntologySentinel"}
    names = ("OntologyList", "OntologyQuery", *sorted(writes))
    turn.agent_config.return_value = AgentRuntimeConfig(
        agent_id=turn.agent.agent_id, system_prompt="协助处理业务", model_name=None,
        tool_runtime_names=names, skill_ids=(), skill_names=(), name="业务", description=None,
    )
    plain = turn.configure(None)
    assert set(names) <= plain.tools.names
    bound = turn.configure(kind)
    assert bound.tools.names == bound.gateway.registry.names
    assert "OntologyQuery" in bound.tools.names
    assert bound.tools.names.isdisjoint(writes | {"OntologyList"})
    has_runtime_action = "application_runtime_run_action" in bound.tools.names
    assert has_runtime_action == (kind == APPLICATION_RUNTIME_KIND)
    with pytest.raises(AgentException, match="工具不存在"):
        turn.execute(bound.gateway, "OntologyRunAction")
    turn.ledger.reject.assert_awaited_once()
    turn.ledger.start.assert_not_awaited()
