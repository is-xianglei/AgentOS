"""应用规划使用真实主线审核、工具装配和网关，业务数据与外部服务以替身隔离。"""

import asyncio
import json
from dataclasses import replace
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, Mock, call
from uuid import uuid4

import pytest
from jsonschema import Draft202012Validator

from application import workspace
from application.definition import (
    ApplicationDefinition,
    ObjectDefinition,
    OntologyDefinition,
    RuntimeCapabilities,
)
from application.runtime_service import ApplicationRuntimeService, RuntimeAccess
from application.service import ApplicationDevelopmentContext, ApplicationService
from application.workspace_service import WorkspaceService
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from core.event_bus import NullStreamBus
from core.events import ORCHESTRATOR_ACTOR
from harness.adapters.reviewers.policy_reviewer import PolicyReviewer
from harness.adapters.tools.builtin import application_development
from harness.app.sandbox import SessionSandboxes
from harness.domain.execution import ExecutionKind
from harness.domain.messages import ToolCall
from harness.domain.sandbox import (
    CommandState,
    CommandView,
    SandboxError,
    SandboxFileNotFound,
    SandboxUnavailable,
)
from harness.domain.tool import ToolCaller, ToolOutput
from hooks import HookEvent, HookOutcome, HookRegistry
from ontology.exploration import EXPLORATION_KIND
from ontology.service import OntologyService, ReleaseContract, ReleaseRef
from ontology_runtime.service import OntologyRuntimeService
from runtime import lead
from runtime.calls import RunCalls
from runtime.lead import LeadExecution, LeadRun
from runtime.lead_context import lead_role
from runtime.operations.interaction import ApprovedCall, InteractionBatch
from runtime.turn_config import TurnConfiguration
from session.models import (
    APPLICATION_DEVELOPMENT_KIND,
    APPLICATION_RUNTIME_KIND,
    APPLICATION_TARGET_KIND,
)
from session.schemas import ApplicationPageContext
from session.service import ApplicationInputView, SessionContextView, SessionService
from tests.test_execution_context_tools import _Turn
from tools import actions
from tools.service import LedgerEntry, LedgerTicket, ToolService

_RELEASE = "application_ontology_releases"
_DRAFT = "application_describe_draft"
_BUILD = "application_wait_for_build"
_PAGE = "application_runtime_get_page_context"
_QUERY = "application_runtime_read"
_PREVIEW = {_PAGE, _QUERY}
_DEVELOPMENT = _PREVIEW | {_RELEASE, _DRAFT, _BUILD}
_FILE_READS = {"Read", "Glob", "Grep"}
_FILE_WRITES = {"Write", "Edit", "Bash"}
_SAVE = "application_save_draft"
_ACTION = "application_runtime_run_action"
_UI = "application_ui_command"
_WORKSPACE = {"application_catalog", "application_create", "application_develop", _RELEASE}
_DRAFT_TOOLS = _DEVELOPMENT | {_SAVE, _UI}
_RUNTIME_TOOLS = _PREVIEW | {_UI, _ACTION}


def _execution(turn: _Turn, config: TurnConfiguration, permission: str = "allow") -> LeadExecution:
    session = turn.session
    run = LeadRun(session.id, turn.turn_id, session.user_id, session.workspace_id)
    calls = Mock(spec=RunCalls, db=turn.db)
    evaluator = Mock(evaluate=AsyncMock(return_value=permission))
    reviewer = PolicyReviewer.for_main_agent(evaluator, policy_source=turn.harness.tools)
    execution = LeadExecution(
        run=run, bus=NullStreamBus(), configuration=config, calls=calls,
        reviewer=reviewer, memory=Mock(), compaction=Mock(),
    )
    asyncio.run(execution._prepare_tools())
    execution.executor.active_plan = AsyncMock(return_value="")
    return execution


def _invoke(
    execution: LeadExecution, name: str, arguments: dict[str, Any] | None = None,
) -> ToolOutput:
    proposal = ToolCall(uuid4().hex, name, arguments or {})
    done: list[str] = []
    work = execution.executor.execute(ORCHESTRATOR_ACTOR, uuid4(), [proposal], done)
    assert asyncio.run(work) is None
    assert done == [proposal.id]
    actual, text, error = execution.calls.settle.await_args.args
    assert actual.id == proposal.id
    return ToolOutput(text, is_error=error)


def _draft(
    monkeypatch: pytest.MonkeyPatch, execution: LeadExecution, *, current_baseline: bool = False,
) -> ApplicationDevelopmentContext:
    target = ApplicationDevelopmentContext(
        application_id=uuid4(), application_version_id=uuid4(), name="订单", description="订单分析",
        template_version="1.0.0", runtime_sdk_version="1.0.1",
        edit_sequence=7, latest_build_id=uuid4(), ontology_release_ids=(uuid4(),),
        definition=ApplicationDefinition(), protected_files=(),
    )
    sequence = target.edit_sequence if current_baseline else target.edit_sequence - 1
    state = SessionContextView(
        id=execution.configuration.context_id, session_id=execution.run.session_id,
        kind=APPLICATION_DEVELOPMENT_KIND, target_kind=APPLICATION_TARGET_KIND,
        target_id=target.application_version_id, state={"expected_edit_sequence": sequence},
        state_version=1, status="active",
    )
    monkeypatch.setattr(AuthorizationService, "require", AsyncMock())
    monkeypatch.setattr(AuthorizationService, "allowed", AsyncMock(return_value=True))
    release_id, = target.ontology_release_ids
    ref = ReleaseRef(uuid4(), release_id, "3", None, "订单本体")
    details = AsyncMock(return_value={release_id: ref})
    monkeypatch.setattr(OntologyService, "release_details", details)
    monkeypatch.setattr(SessionService, "require_turn_context", AsyncMock(return_value=state))
    get_target = AsyncMock(return_value=target)
    monkeypatch.setattr(ApplicationService, "get_development_context", get_target)
    monkeypatch.setattr(ApplicationService, "workspace_dirty", AsyncMock(return_value=False))
    return target


@pytest.mark.parametrize("target", [None, "agent", "team"])
@pytest.mark.parametrize(
    ("kind", "expected"),
    [
        (None, _WORKSPACE),
        (EXPLORATION_KIND, set()),
        (APPLICATION_DEVELOPMENT_KIND, _DRAFT_TOOLS),
        (APPLICATION_RUNTIME_KIND, _RUNTIME_TOOLS),
    ],
)
def test_application_tools_match_session_in_model_prompt_and_gateway(
    monkeypatch: pytest.MonkeyPatch, target: ExecutionKind | None,
    kind: str | None, expected: set[str],
) -> None:
    turn = _Turn(monkeypatch)
    config = turn.configure(kind, target, temporary=False)
    if target == "agent" and kind is None:
        expected = set()
    role = lead_role(turn.session, config, skills_catalog="", memory=None)
    context = role.context((), config.tools_for_mode(False).to_specs())
    names = [spec.name for spec in context.tools if spec.name.startswith("application_")]
    assert set(names) == expected and len(names) == len(expected)
    gateway = config.gateway.registry.names
    assert {name for name in gateway if name.startswith("application_")} == expected
    instructions = "\n".join(block.text for block in context.instruction)
    if kind == APPLICATION_DEVELOPMENT_KIND:
        specs = {spec.name: spec for spec in context.tools}
        assert _FILE_READS | _FILE_WRITES <= specs.keys() & gateway
        assert not {"BashOutput", "BashList", "BashStop", "SkillRun"}.intersection(specs)
        assert "/workspace/application" in instructions and "会话沙箱" not in instructions
        for name in _FILE_READS | _FILE_WRITES:
            fields = json.dumps(specs[name].input_schema, ensure_ascii=False)
            assert "会话沙箱" not in fields and "会话工作区" not in fields
        shell = Draft202012Validator(specs["Bash"].input_schema)
        assert shell.is_valid({"command": "pwd"})
        assert not shell.is_valid({"command": "pwd", "run_in_background": True})
        save = specs[_SAVE].input_schema
        assert set(save["properties"]) == {"definition", "ontology_release_ids"}
        validator = Draft202012Validator(save)
        assert validator.is_valid({})
        assert not validator.is_valid({"changes": [], "expected_edit_sequence": 1})
        for name in _FILE_WRITES | {_SAVE}:
            assert config.policies.policy_for(name).requires_approval
    for name in _WORKSPACE | _DRAFT_TOOLS | _RUNTIME_TOOLS:
        assert (name in instructions) == (name in expected)
    assert not role.final_context(()).tools


@pytest.mark.parametrize("target", [None, "agent", "team"])
def test_draft_edits_and_foreground_commands_use_the_same_application_workspace(
    monkeypatch: pytest.MonkeyPatch, target: ExecutionKind | None,
) -> None:
    turn = _Turn(monkeypatch)
    execution = _execution(turn, turn.configure(APPLICATION_DEVELOPMENT_KIND, target))
    execution.executor.active_plan.return_value = None
    draft = _draft(monkeypatch, execution, current_baseline=True)
    open_workspace = MagicMock()
    workspace = MagicMock()
    open_workspace.return_value.__aenter__.return_value = workspace
    workspace.reset_notice.return_value = None
    path = "src/main.ts"
    workspace.write_file = AsyncMock(return_value=path)
    workspace.read_file = AsyncMock(return_value=b"export const enabled = false")
    view = CommandView(
        uuid4(), "pwd", CommandState.EXITED, 0, None, False, 30, stdout="/workspace/application",
    )
    workspace.run_command = AsyncMock(return_value=view)
    monkeypatch.setattr(application_development, "open_workspace", open_workspace)

    background = {"command": "pwd", "run_in_background": True}
    assert _invoke(execution, "Bash", background).is_error
    open_workspace.assert_not_called()
    write = {"file_path": path, "content": "export const enabled = false"}
    edit = {"file_path": path, "old_string": "false", "new_string": "true"}
    assert not _invoke(execution, "Write", write).is_error
    assert not _invoke(execution, "Edit", edit).is_error
    assert "/workspace/application" in _invoke(execution, "Bash", {"command": "pwd"}).text
    assert open_workspace.call_count == 3
    for entry in open_workspace.call_args_list:
        assert entry.args[1] == draft and entry.kwargs["write"]
    workspace.read_file.assert_awaited_once_with(path)
    assert workspace.write_file.await_args_list == [
        call(path, b"export const enabled = false"), call(path, b"export const enabled = true"),
    ]
    workspace.run_command.assert_awaited_once_with(
        "pwd", cwd=None, timeout_seconds=None, background=False,
    )
    session = execution.run
    check = call(session.workspace_id, session.user_id, Permission.APPLICATION_WRITE)
    assert AuthorizationService.require.await_args_list == [check] * 3
    ordinary = turn.binding.sandbox.return_value
    ordinary.read_file.assert_not_called()
    ordinary.write_file.assert_not_called()
    ordinary.run_command.assert_not_called()


@pytest.mark.parametrize("plan", [None, ""])
def test_mount_failure_never_reads_from_the_chat_sandbox(
    monkeypatch: pytest.MonkeyPatch, plan: str | None,
) -> None:
    turn = _Turn(monkeypatch)
    execution = _execution(turn, turn.configure(APPLICATION_DEVELOPMENT_KIND))
    execution.executor.active_plan.return_value = plan
    _draft(monkeypatch, execution, current_baseline=True)
    unavailable = AgentException.message(
        "应用开发卷无法挂载", status_code=503, error_code="application_workspace_unavailable",
    )
    open_workspace = MagicMock()
    open_workspace.return_value.__aenter__.side_effect = unavailable
    monkeypatch.setattr(application_development, "open_workspace", open_workspace)
    output = _invoke(execution, "Read", {"file_path": "src/App.tsx"})
    assert output.is_error and json.loads(output.text)["error_code"] == unavailable.error_code
    open_workspace.assert_called_once()
    turn.binding.sandbox.return_value.read_file.assert_not_called()


@pytest.mark.parametrize(
    ("tool", "failure", "code"),
    [
        ("Read", SandboxUnavailable("仅供服务端诊断"), "application_workspace_unavailable"),
        ("Read", SandboxFileNotFound("文件不存在"), "VALIDATION_ERROR"),
        ("Edit", SandboxFileNotFound("文件不存在"), "VALIDATION_ERROR"),
    ],
)
def test_development_io_error_is_recorded_after_the_workspace_lease_is_released(
    monkeypatch: pytest.MonkeyPatch, tool: str, failure: SandboxError, code: str,
) -> None:
    turn = _Turn(monkeypatch)
    config = turn.configure(APPLICATION_DEVELOPMENT_KIND)
    execution = _execution(turn, config)
    _draft(monkeypatch, execution, current_baseline=True)
    driver = Mock()
    driver.name = "cube"
    sandboxes = SessionSandboxes(driver=Mock(return_value=driver), config=Mock(), wake=Mock())
    binding = RunCalls(
        session_id=turn.session.id, caller=ToolCaller.lead(turn.turn_id), target=None,
        db=turn.db, bus=NullStreamBus(), agent_id=config.agent_id, policies=config.policies,
        sandboxes=sandboxes, wake=Mock(),
    )
    gateway = replace(config.gateway, binding=binding)
    timeline = Mock()
    ticket = LedgerTicket(uuid4(), 1)
    record = AsyncMock(return_value=ticket)
    finish = AsyncMock()
    claim = AsyncMock(return_value=SimpleNamespace(id=uuid4(), interrupted=False))
    release = AsyncMock()
    read = AsyncMock(side_effect=failure)
    for operation, name in (
        (record, "record"), (turn.db.commit, "commit"), (claim, "claim"),
        (read, "read"), (release, "release"), (finish, "finish"),
    ):
        timeline.attach_mock(operation, name)
    monkeypatch.setattr(ToolService, "record_intent", record)
    monkeypatch.setattr(ToolService, "finish_intent", finish)
    monkeypatch.setattr(workspace, "AsyncSessionLocal", MagicMock())
    monkeypatch.setattr(WorkspaceService, "claim", claim)
    monkeypatch.setattr(WorkspaceService, "finish", release)
    monkeypatch.setattr(workspace.DevelopmentWorkspace, "prepare", AsyncMock())
    monkeypatch.setattr(workspace.DevelopmentWorkspace, "read_file", read)

    arguments = {"file_path": "src/main.ts"}
    if tool == "Edit":
        arguments.update(old_string="false", new_string="true")
    output = turn.execute(gateway, tool, arguments)
    assert output.is_error and "仅供服务端诊断" not in output.text
    assert json.loads(output.text)["error_code"] == code
    assert [entry[0] for entry in timeline.mock_calls] == [
        "record", "commit", "claim", "read", "release", "finish",
    ]
    finish.assert_awaited_once_with(ticket, output)


@pytest.mark.parametrize("plan", [None, ""])
@pytest.mark.parametrize("kind", [APPLICATION_DEVELOPMENT_KIND, APPLICATION_RUNTIME_KIND])
def test_application_intent_and_ontology_scope_follow_the_bound_version(
    monkeypatch: pytest.MonkeyPatch, kind: str, plan: str | None,
) -> None:
    turn = _Turn(monkeypatch)
    config = turn.configure(kind, None)
    role = lead_role(turn.session, config, skills_catalog="", memory=None, active_plan=plan)
    context = role.context((), config.tools_for_mode(plan is not None).to_specs())
    text = "\n".join(block.text for block in context.instruction)
    assert "当前有哪些本体" in text and "ontology_bindings_complete=false" in text
    assert "工作区本体列表代替应用绑定" in text
    assert "application_create" not in text and "application_develop" not in text
    if kind == APPLICATION_RUNTIME_KIND:
        assert "会话固定的发布版" in text and "has_page=false" in text
        assert "capabilities.ontologies" in text
        assert "根据本体创建应用" not in text
        return
    assert "根据本体创建应用" in text and "默认目标就是当前草稿" in text
    assert "不要询问是否新建应用" in text and "definition.ontologies" in text
    if plan is None:
        assert "definition.ui_commands" in text and "runtime.ui.onCommand" in text
        assert "scope=workspace" in text
    else:
        assert "scope=workspace" not in text and "只传草稿已绑定的" in text


@pytest.mark.parametrize("plan", [None, ""])
@pytest.mark.parametrize("can_read", [False, True])
def test_draft_returns_authorized_bindings_even_without_declared_capabilities(
    monkeypatch: pytest.MonkeyPatch, plan: str | None, can_read: bool,
) -> None:
    turn = _Turn(monkeypatch)
    execution = _execution(turn, turn.configure(APPLICATION_DEVELOPMENT_KIND))
    execution.executor.active_plan.return_value = plan
    draft = _draft(monkeypatch, execution)
    AuthorizationService.allowed.return_value = can_read
    update = AsyncMock()
    monkeypatch.setattr(SessionService, "update_turn_context_state", update)
    output = _invoke(execution, _DRAFT)
    assert not output.is_error
    data = json.loads(output.text)
    assert data["has_unsaved_changes"] is False
    assert data["template_version"] == draft.template_version
    assert data["runtime_sdk_version"] == "1.0.1"
    assert "application-development" not in output.text and "guide_topics" not in data
    ApplicationService.workspace_dirty.assert_awaited_once_with(draft.application_version_id)
    assert data["definition"]["ontologies"] == []
    release_id, = draft.ontology_release_ids
    assert data["ontology_release_ids"] == [str(release_id)]
    assert data["ontology_bindings_complete"] is can_read
    assert update.await_count == int(plan is None)
    run = execution.run
    AuthorizationService.allowed.assert_awaited_once_with(
        run.workspace_id, run.user_id, Permission.ONTOLOGY_READ,
    )
    if not can_read:
        assert data["ontology_bindings"] == [] and "订单本体" not in output.text
        OntologyService.release_details.assert_not_awaited()
        return
    OntologyService.release_details.assert_awaited_once_with(
        run.workspace_id, release_ids=[release_id], include_deleted=True,
    )
    ref = OntologyService.release_details.return_value[release_id]
    assert data["ontology_bindings"] == [{
        "ontology_id": str(ref.ontology_id),
        "ontology_name": "订单本体",
        "ontology_release_id": str(release_id),
        "version_number": "3",
    }]


@pytest.mark.parametrize("target", [None, "agent"])
@pytest.mark.parametrize(
    ("kind", "expected"),
    [
        (None, set()),
        (EXPLORATION_KIND, set()),
        (APPLICATION_DEVELOPMENT_KIND, _DEVELOPMENT),
        (APPLICATION_RUNTIME_KIND, _PREVIEW),
    ],
)
def test_plan_exposes_only_bound_reads_and_their_instructions(
    monkeypatch: pytest.MonkeyPatch, target: ExecutionKind | None,
    kind: str | None, expected: set[str],
) -> None:
    turn = _Turn(monkeypatch)
    config = turn.configure(kind, target)
    role = lead_role(turn.session, config, skills_catalog="", memory=None, active_plan="")
    context = role.context((), config.tools_for_mode(True).to_specs())
    specs = {spec.name: spec for spec in context.tools}
    assert {name for name in specs if name.startswith("application_")} == expected
    assert all(config.policies.policy_for(name).category == "read" for name in expected)
    text = "\n".join(block.text for block in context.instruction)
    final = "\n".join(block.text for block in role.final_context(()).instruction)
    for name in _DEVELOPMENT | {_ACTION, _SAVE, _UI}:
        assert (name in text) == (name in expected)
        assert name not in final
    if expected:
        assert "source_input_id" in text and "不得发出页面命令" in text
        assert "connectApplicationRuntime" not in text
        assert "application_create" not in specs and "application_catalog" not in specs
    if kind == APPLICATION_DEVELOPMENT_KIND:
        assert "不更新编辑基线" in text and "/workspace/application" in text
        assert _FILE_READS <= specs.keys() and _FILE_WRITES.isdisjoint(specs)
        assert all(name in text for name in _FILE_READS)
        schema = Draft202012Validator(specs[_RELEASE].input_schema)
        assert schema.is_valid({"ontology_release_id": str(uuid4())})
        assert not schema.is_valid({}) and not schema.is_valid({"ontology_id": str(uuid4())})
        assert "name" in config.tools.get(_RELEASE).parameters["properties"]
        assert _SAVE in config.tools_for_mode(False).names
    if kind == APPLICATION_RUNTIME_KIND:
        assert {_UI, _ACTION} <= config.tools_for_mode(False).names


@pytest.mark.parametrize(
    ("kind", "name"),
    [
        (None, _RELEASE),
        (APPLICATION_RUNTIME_KIND, _ACTION),
        (APPLICATION_RUNTIME_KIND, _UI),
        (APPLICATION_DEVELOPMENT_KIND, _UI),
        (APPLICATION_DEVELOPMENT_KIND, _SAVE),
        (APPLICATION_DEVELOPMENT_KIND, "Write"),
        (APPLICATION_DEVELOPMENT_KIND, "Edit"),
        (APPLICATION_DEVELOPMENT_KIND, "Bash"),
    ],
)
def test_plan_rejects_hidden_calls_even_with_permissive_workspace_policy(
    monkeypatch: pytest.MonkeyPatch, kind: str | None, name: str,
) -> None:
    turn = _Turn(monkeypatch)
    config = turn.configure(kind, None)
    assert name in config.tools.names
    execution = _execution(turn, config)
    assert _invoke(execution, name).is_error
    turn.ledger.start.assert_not_awaited()


@pytest.mark.parametrize("plan", [None, ""])
@pytest.mark.parametrize(
    ("kind", "name"),
    [
        (EXPLORATION_KIND, _RELEASE),
        (APPLICATION_RUNTIME_KIND, _RELEASE),
        (APPLICATION_RUNTIME_KIND, "application_catalog"),
        (APPLICATION_DEVELOPMENT_KIND, "application_create"),
        (APPLICATION_DEVELOPMENT_KIND, "application_develop"),
    ],
)
def test_business_session_rejects_workspace_calls_and_stale_approvals(
    monkeypatch: pytest.MonkeyPatch, kind: str, name: str, plan: str | None,
) -> None:
    turn = _Turn(monkeypatch)
    config = turn.configure(kind, None)
    assert name not in config.tools.names and name not in config.gateway.registry.names
    execution = _execution(turn, config)
    execution.executor.active_plan.return_value = plan
    assert _invoke(execution, name).is_error
    proposal = ToolCall("old", name)
    approved = ApprovedCall(proposal, "session")
    batch = InteractionBatch(uuid4(), uuid4(), (proposal,), (), approved, None, {})
    entry = LedgerEntry(uuid4(), proposal.id, "awaiting_interaction", 1, "never", None, False)
    grant = AsyncMock()
    execute = AsyncMock()
    monkeypatch.setattr(lead, "grant_always_allow", grant)
    monkeypatch.setattr(execution.executor, "execute_one", execute)
    asyncio.run(execution._run_approved(batch, approved, entry))
    execution.calls.settle_awaiting.assert_awaited_once()
    assert execution.calls.settle_awaiting.await_args.args[2].is_error
    grant.assert_not_awaited()
    execute.assert_not_awaited()
    turn.ledger.start.assert_not_awaited()


def test_plan_reads_latest_source_without_accepting_a_new_edit_baseline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    turn = _Turn(monkeypatch)
    execution = _execution(turn, turn.configure(APPLICATION_DEVELOPMENT_KIND))
    target = _draft(monkeypatch, execution)
    update = AsyncMock()
    workspace = MagicMock()
    workspace.reset_notice.return_value = None
    workspace.read_file = AsyncMock(return_value=b"first\nsecond\nthird")
    listing = {"total": 1, "matches": ["src/a.ts"]}
    grep = {"results": ["src/a.ts:2:second"]}
    workspace.run_short = AsyncMock(side_effect=(
        SimpleNamespace(exit_code=0, stdout=json.dumps(listing)),
        SimpleNamespace(exit_code=0, stdout=json.dumps(grep)),
    ))
    open_workspace = MagicMock()
    open_workspace.return_value.__aenter__.return_value = workspace
    monkeypatch.setattr(application_development, "open_workspace", open_workspace)
    monkeypatch.setattr(SessionService, "update_turn_context_state", update)

    assert json.loads(_invoke(execution, _DRAFT).text)["expected_edit_sequence"] == 7
    assert _invoke(execution, "Glob", {"pattern": "src/*.ts"}).text == "src/a.ts"
    assert "src/a.ts:2:second" in _invoke(execution, "Grep", {"pattern": "second"}).text
    args = {"file_path": "src/a.ts", "offset": 2, "limit": 1}
    assert _invoke(execution, "Read", args).text == "2\tsecond"
    assert open_workspace.call_count == 3
    for entry in open_workspace.call_args_list:
        assert entry.args[1] == target and not entry.kwargs["write"]
        assert entry.args[0].plan_mode
    workspace.read_file.assert_awaited_once_with("src/a.ts")
    run = execution.run
    update.assert_not_awaited()
    execution.executor.active_plan.return_value = None
    conflict = _invoke(execution, "Read", args)
    assert conflict.is_error and "application_version_conflict" in conflict.text
    assert open_workspace.call_count == 3
    assert not _invoke(execution, _DRAFT).is_error
    update.assert_awaited_once_with(
        run.session_id, run.turn_id, run.user_id, run.workspace_id,
        execution.configuration.context_id, APPLICATION_DEVELOPMENT_KIND,
        {"expected_edit_sequence": 7},
    )


@pytest.mark.parametrize("target", [None, "agent"])
def test_plan_release_reads_only_bound_contract_and_rechecks_permissions(
    monkeypatch: pytest.MonkeyPatch, target: ExecutionKind | None,
) -> None:
    turn = _Turn(monkeypatch)
    execution = _execution(turn, turn.configure(APPLICATION_DEVELOPMENT_KIND, target))
    draft = _draft(monkeypatch, execution)
    release_id, = draft.ontology_release_ids
    contract = ReleaseContract(uuid4(), release_id, "3", {}, release_id, {})
    lookup = AsyncMock(return_value={release_id: contract})
    monkeypatch.setattr(OntologyService, "release_contracts", lookup)
    assert _invoke(execution, _RELEASE).is_error
    assert _invoke(execution, _RELEASE, {"ontology_release_id": str(uuid4())}).is_error
    args = {"ontology_release_id": str(release_id)}
    assert _invoke(execution, _RELEASE, {**args, "name": "其他本体"}).is_error
    lookup.assert_not_awaited()
    check = AsyncMock()
    monkeypatch.setattr(AuthorizationService, "require", check)
    receipt = json.loads(_invoke(execution, _RELEASE, args).text)
    assert receipt["ontology_release_id"] == str(release_id)
    owner = execution.run.workspace_id, execution.run.user_id
    assert check.await_args_list == [
        call(*owner, Permission.APPLICATION_WRITE), call(*owner, Permission.ONTOLOGY_READ),
    ]
    lookup.assert_awaited_once_with(execution.run.workspace_id, [release_id])
    check.side_effect = AgentException.message("权限已撤销", status_code=403)
    assert _invoke(execution, _RELEASE, args).is_error
    assert lookup.await_count == 1


@pytest.mark.parametrize("name", [_DRAFT, _RELEASE, *sorted(_FILE_READS), _BUILD])
def test_stale_plan_binding_stops_before_reading_another_draft(
    monkeypatch: pytest.MonkeyPatch, name: str,
) -> None:
    turn = _Turn(monkeypatch)
    execution = _execution(turn, turn.configure(APPLICATION_DEVELOPMENT_KIND, None))
    draft = _draft(monkeypatch, execution)
    stale = AgentException.message("当前轮次的绑定已变化", status_code=409)
    monkeypatch.setattr(SessionService, "require_turn_context", AsyncMock(side_effect=stale))
    arguments = {
        _DRAFT: {},
        _RELEASE: {"ontology_release_id": str(draft.ontology_release_ids[0])},
        "Read": {"file_path": "src/a.ts"},
        "Glob": {"pattern": "src/*.ts"},
        "Grep": {"pattern": "title"},
        _BUILD: {"build_id": str(draft.latest_build_id)},
    }
    output = _invoke(execution, name, arguments[name])
    assert output.is_error and stale.message in output.text
    ApplicationService.get_development_context.assert_not_awaited()


def test_plan_build_read_uses_current_draft_and_never_enqueues(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    turn = _Turn(monkeypatch)
    execution = _execution(turn, turn.configure(APPLICATION_DEVELOPMENT_KIND))
    draft = _draft(monkeypatch, execution)
    build = SimpleNamespace(
        id=draft.latest_build_id, application_version_id=draft.application_version_id,
        edit_sequence=draft.edit_sequence, status="succeeded", phase="done", diagnostics=[],
        error_code=None, error_message=None,
    )
    sessions = MagicMock()
    get = AsyncMock(return_value=build)
    queue = AsyncMock()
    monkeypatch.setattr(application_development, "AsyncSessionLocal", sessions)
    monkeypatch.setattr(ApplicationService, "get_draft_build", get)
    monkeypatch.setattr(ApplicationService, "_queue", queue)
    args = {"build_id": str(build.id)}
    assert json.loads(_invoke(execution, _BUILD, args).text)["status"] == "succeeded"
    run = execution.run
    target = call(
        run.workspace_id, run.user_id, draft.application_id, draft.application_version_id, build.id,
    )
    assert get.await_args_list == [target, target]
    AuthorizationService.require.assert_awaited_once_with(
        run.workspace_id, run.user_id, Permission.APPLICATION_READ,
    )
    get.side_effect = AgentException.message("构建已过时", status_code=409)
    assert _invoke(execution, _BUILD, args).is_error
    sessions.assert_called_once()
    queue.assert_not_awaited()


@pytest.mark.parametrize("kind", [APPLICATION_DEVELOPMENT_KIND, APPLICATION_RUNTIME_KIND])
def test_plan_runtime_reads_enforce_input_version_and_declared_fields(
    monkeypatch: pytest.MonkeyPatch, kind: str,
) -> None:
    turn = _Turn(monkeypatch)
    execution = _execution(turn, turn.configure(kind))
    run = execution.run
    page = ApplicationPageContext(
        application_version_id=uuid4(), build_id=uuid4(), page_instance_id=uuid4(),
        state_version=1, route="/orders",
    )
    inputs = [ApplicationInputView(uuid4(), "source", "当前订单", page)]
    source = AsyncMock(return_value=inputs)
    obj = ObjectDefinition(object_type_id=uuid4(), fields=["amount"])
    scope = OntologyDefinition(ontology_id=uuid4(), objects=[obj])
    contract = ReleaseContract(scope.ontology_id, uuid4(), "1", {}, uuid4(), {})
    access = RuntimeAccess(
        workspace_id=run.workspace_id, user_id=run.user_id, session_id=run.session_id,
        application_id=uuid4(), application_version_id=page.application_version_id,
        edit_sequence=1, build_id=page.build_id, sdk_version="2", ontologies=(),
        mode="production" if kind == APPLICATION_RUNTIME_KIND else "development",
        definition=ApplicationDefinition(), capabilities=RuntimeCapabilities(ontologies=[scope]),
        contracts={scope.ontology_id: contract},
    )
    resolve = AsyncMock(return_value=access)
    query = AsyncMock(return_value={"items": [], "total": 0})
    monkeypatch.setattr(SessionService, "application_inputs", source)
    monkeypatch.setattr(ApplicationRuntimeService, "resolve", resolve)
    monkeypatch.setattr(OntologyRuntimeService, "query_objects", query)
    assert json.loads(_invoke(execution, _PAGE).text)["source_input_id"] == "source"
    source.assert_awaited_once_with(run.session_id, run.turn_id, run.user_id, run.workspace_id)
    args = {
        "ontology_id": str(scope.ontology_id), "method": "objects.list",
        "element_id": str(obj.object_type_id), "source_input_id": "source",
    }
    assert not _invoke(execution, _QUERY, args).is_error
    assert _invoke(execution, _QUERY, {**args, "source_input_id": "other"}).is_error
    denied = _invoke(execution, _QUERY, {**args, "query": {"fields": ["private"]}})
    assert denied.is_error and "field_not_allowed" in denied.text
    resolve.return_value = replace(access, build_id=uuid4())
    assert _invoke(execution, _QUERY, args).is_error
    assert query.await_count == 1
    expected = call(
        run.workspace_id, run.user_id, run.session_id, build_id=page.build_id, for_write=False,
    )
    assert resolve.await_args_list == [expected] * 4


def test_approved_plan_read_still_requires_permission_and_uses_current_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    turn = _Turn(monkeypatch)
    execution = _execution(turn, turn.configure(APPLICATION_DEVELOPMENT_KIND), "ask")
    proposal = ToolCall("inspect", _DRAFT)
    work = execution.executor.execute(ORCHESTRATOR_ACTOR, uuid4(), [proposal], [])
    approval = asyncio.run(work)
    assert approval is not None and approval.kind == "tool_approval"
    turn.ledger.start.assert_not_awaited()
    _draft(monkeypatch, execution)
    update = AsyncMock()
    monkeypatch.setattr(SessionService, "update_turn_context_state", update)
    execute = AsyncMock(wraps=execution.executor.execute_one)
    grant = AsyncMock()
    monkeypatch.setattr(execution.executor, "execute_one", execute)
    monkeypatch.setattr(lead, "grant_always_allow", grant)
    approved = ApprovedCall(proposal, None)
    batch = InteractionBatch(uuid4(), uuid4(), (proposal,), (), approved, None, {})
    entry = LedgerEntry(uuid4(), proposal.id, "awaiting_interaction", 1, "safe", None, False)
    asyncio.run(execution._run_approved(batch, approved, entry))
    execute.assert_awaited_once()
    names = execute.await_args.kwargs["round_tool_names"]
    assert _DRAFT in names and _SAVE not in names
    assert execute.await_args.kwargs["plan_mode"]
    assert execution.executor.active_plan.await_count == 2
    assert not execution.calls.settle.await_args.args[2]
    update.assert_not_awaited()
    grant.assert_not_awaited()


@pytest.mark.parametrize(
    ("name", "args"),
    [
        (_ACTION, {}),
        ("Bash", {"command": "deno task check"}),
        ("Edit", {"file_path": "src/App.tsx", "old_string": "foo", "new_string": "bar"}),
        ("Write", {"file_path": "src/App.tsx", "content": "new"}),
        (_SAVE, {}),
        ("Agent", {"agent_type": "general-purpose", "prompt": "任务"}),
        ("Agent", {"agent_type": "verification", "prompt": "任务"}),
        ("Agent", {"agent_id": str(uuid4()), "prompt": "任务"}),
        ("Agent", {"prompt": "默认委派"}),
        (_RELEASE, {"name": "订单"}),
        (_RELEASE, {"ontology_id": str(uuid4())}),
        (_RELEASE, {"page": 1}),
        (_RELEASE, {"ontology_release_id": str(uuid4()), "scope": "workspace"}),
    ],
)
def test_plan_rejects_stale_call_before_approval_or_permanent_grant(
    monkeypatch: pytest.MonkeyPatch, name: str, args: dict[str, Any],
) -> None:
    turn = _Turn(monkeypatch)
    kind = APPLICATION_RUNTIME_KIND if name == _ACTION else APPLICATION_DEVELOPMENT_KIND
    execution = _execution(turn, turn.configure(kind, None), "ask")
    assert name in execution.configuration.tools.names
    assert _invoke(execution, name, args).is_error
    proposal = ToolCall("approved", name, args)
    approved = ApprovedCall(proposal, "session")
    batch = InteractionBatch(uuid4(), uuid4(), (proposal,), (), approved, None, {})
    entry = LedgerEntry(uuid4(), proposal.id, "awaiting_interaction", 1, "never", None, False)
    grant = AsyncMock()
    monkeypatch.setattr(lead, "grant_always_allow", grant)
    asyncio.run(execution._run_approved(batch, approved, entry))
    execution.calls.settle_awaiting.assert_awaited_once()
    assert execution.calls.settle_awaiting.await_args.args[2].is_error
    grant.assert_not_awaited()
    turn.ledger.start.assert_not_awaited()


@pytest.mark.parametrize("kind", [None, APPLICATION_DEVELOPMENT_KIND])
def test_safe_replay_cannot_restore_workspace_release_search_during_plan(
    monkeypatch: pytest.MonkeyPatch, kind: str | None,
) -> None:
    turn = _Turn(monkeypatch)
    execution = _execution(turn, turn.configure(kind, None))
    proposal = ToolCall("search", _RELEASE)
    entry = LedgerEntry(uuid4(), proposal.id, "running", 1, "safe", None, False)
    execution.calls.entries.return_value = {proposal.id: entry}
    abandon = AsyncMock(return_value=())
    monkeypatch.setattr(lead, "abandon_turn", abandon)
    asyncio.run(execution._guard(execution._resolve_first(uuid4(), proposal, [])))
    abandon.assert_awaited_once_with(turn.db, turn.session.id, turn.turn_id, proposal.id)
    turn.ledger.start.assert_not_awaited()


@pytest.mark.parametrize(
    ("plan", "name", "args"),
    [
        ("", "Agent", {"agent_type": "Explore", "prompt": "查阅"}),
        ("待审批", "Agent", {"agent_type": "Plan", "prompt": "规划"}),
        ("待审批", _RELEASE, {"ontology_release_id": str(uuid4()), "page": 1}),
        (None, "Agent", {"agent_type": "general-purpose", "prompt": "实施"}),
        (None, _RELEASE, {"name": "订单"}),
    ],
)
def test_valid_approval_preserves_the_current_mode_and_grant(
    monkeypatch: pytest.MonkeyPatch, plan: str | None, name: str, args: dict[str, Any],
) -> None:
    turn = _Turn(monkeypatch)
    execution = _execution(turn, turn.configure(APPLICATION_DEVELOPMENT_KIND, None))
    execution.executor.active_plan.return_value = plan
    proposal = ToolCall("approved", name, args)
    approved = ApprovedCall(proposal, "session")
    batch = InteractionBatch(uuid4(), uuid4(), (proposal,), (), approved, None, {})
    entry = LedgerEntry(uuid4(), proposal.id, "awaiting_interaction", 1, "safe", None, False)
    grant = AsyncMock()
    execute = AsyncMock()
    monkeypatch.setattr(lead, "grant_always_allow", grant)
    monkeypatch.setattr(execution.executor, "execute_one", execute)
    asyncio.run(execution._run_approved(batch, approved, entry))
    execution.executor.active_plan.assert_awaited_once()
    grant.assert_awaited_once_with(
        turn.db, execution.run.session_id, execution.run.workspace_id, name, "session",
    )
    execute.assert_awaited_once()
    assert execute.await_args.kwargs["plan_mode"] == (plan is not None)


@pytest.mark.parametrize("plan", [None, ""])
def test_replay_reads_plan_once_and_passes_it_to_the_draft_tool(
    monkeypatch: pytest.MonkeyPatch, plan: str | None,
) -> None:
    turn = _Turn(monkeypatch)
    execution = _execution(turn, turn.configure(APPLICATION_DEVELOPMENT_KIND))
    execution.executor.active_plan.return_value = plan
    _draft(monkeypatch, execution)
    update = AsyncMock()
    monkeypatch.setattr(SessionService, "update_turn_context_state", update)
    proposal = ToolCall("read", _DRAFT)
    entry = LedgerEntry(uuid4(), proposal.id, "running", 1, "safe", None, False)
    execution.calls.entries.return_value = {proposal.id: entry}
    done: list[str] = []
    asyncio.run(execution._resolve_first(uuid4(), proposal, done))
    assert done == [proposal.id] and not execution.calls.settle.await_args.args[2]
    execution.executor.active_plan.assert_awaited_once()
    assert update.await_count == int(plan is None)


@pytest.mark.parametrize("plan_mode", [False, True])
def test_draft_read_uses_explicit_mode_even_if_tool_names_suggest_otherwise(
    monkeypatch: pytest.MonkeyPatch, plan_mode: bool,
) -> None:
    turn = _Turn(monkeypatch)
    config = turn.configure(APPLICATION_DEVELOPMENT_KIND)
    execution = _execution(turn, config)
    _draft(monkeypatch, execution)
    update = AsyncMock()
    monkeypatch.setattr(SessionService, "update_turn_context_state", update)
    run = execution.run
    work = config.gateway.run(
        run.session_id, _DRAFT, {}, tool_use_id="inspect", turn_id=run.turn_id,
        user_id=run.user_id, workspace_id=run.workspace_id,
        round_tool_names=config.tools_for_mode(not plan_mode).names, plan_mode=plan_mode,
    )
    assert not asyncio.run(work).is_error
    assert update.await_count == int(not plan_mode)


def test_hook_cannot_replace_explore_with_general_agent_in_plan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    turn = _Turn(monkeypatch)
    execution = _execution(turn, turn.configure(APPLICATION_DEVELOPMENT_KIND, None))
    hooks = HookRegistry()
    rewrite = HookOutcome(updated_input={"agent_type": "general-purpose", "prompt": "执行任务"})
    hooks.register(HookEvent.PRE_TOOL_USE, AsyncMock(return_value=rewrite))
    monkeypatch.setattr(actions, "get_hook_registry", lambda: hooks)
    proposal = {"agent_type": "Explore", "prompt": "探索"}
    output = _invoke(execution, "Agent", proposal)
    assert output.is_error and "Explore" in output.text
