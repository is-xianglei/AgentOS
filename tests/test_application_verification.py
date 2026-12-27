"""应用验收只读副本、授权范围、执行回执和异常回收。"""

import asyncio
import hashlib
from collections.abc import Set
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import uuid4

import pytest

from application import actions
from application.context import APPLICATION_DEVELOPMENT_KIND
from application.repository import ApplicationRepository
from application.service import ApplicationService
from application.verification import VerificationSnapshot, verification_sandbox
from core.errors import AgentException
from core.event_bus import NullStreamBus
from harness.adapters.tools.builtin import application_verification as adapter
from harness.adapters.tools.builtin.agent import AgentTool, AgentToolInput
from harness.app.sandbox import SandboxConfig
from harness.app.sandbox_port import SandboxDriver, SessionSandbox
from harness.app.subagent_catalog import get_subagent_spec
from harness.bootstrap import builtin_harness
from harness.domain.budget import ToolCallBudget
from harness.domain.messages import ToolCall
from harness.domain.prompts.subagents import APPLICATION_VERIFICATION_HINT
from harness.domain.review import ReviewRequest
from harness.domain.roles.subagent import AgentType
from harness.domain.sandbox import (
    SANDBOX_TMP_ROOT,
    CommandProgress,
    CommandState,
    DriverCapabilities,
    EgressPolicy,
    ExecResult,
    OutputCursor,
    SandboxInventoryItem,
    SandboxRef,
    SandboxSpec,
    SandboxUnavailable,
    SandboxUser,
)
from harness.domain.tool import ShellAccess, ToolCaller, ToolContext
from hooks import HookRegistry
from permission.repository import PermissionRepository
from runtime import command_watch
from sandbox.service import SandboxService
from session.service import SessionService
from team import service as team_service
from tools import actions as tool_actions
from tools.actions import CallBinding, CallLedger, ToolGateway

_SPEC = get_subagent_spec(AgentType.VERIFICATION)
_REF = SandboxRef("cube", "verification")
_NAMES = frozenset({
    "application_describe_draft", "Agent", "Read", "Glob", "Grep", "Bash", "Edit", "Write",
    "read_artifact",
})
_SKILL_READERS = frozenset({"Skill", "SkillResource"})
_SKILL = "application-development"
_CONFIG = SandboxConfig(
    SandboxSpec("image", 900, EgressPolicy(False), volume_id="main"), "test", 60,
    3, 2, 1, 30, 60, 4096, 4096, 5,
)


@pytest.fixture
def driver() -> Mock:
    fake = Mock(spec=SandboxDriver)
    fake.name = "cube"
    fake.capabilities = DriverCapabilities(True, True, True, True, True, True)
    fake.create.return_value = _REF
    fake.read_file.return_value = b"saved source"
    fake.exec.return_value = ExecResult(0, "", "")
    done = CommandProgress(uuid4(), CommandState.EXITED, 0, "checked", "", OutputCursor(7))
    fake.start_command.return_value = done
    fake.poll_command.return_value = done
    return fake


@pytest.fixture
def snapshot() -> VerificationSnapshot:
    sdk_hash = hashlib.sha256(actions.sdk_archive("1.0.1")).hexdigest()
    source = actions._archive({"package.json": b"{}", "src/App.tsx": b"saved source"})
    return VerificationSnapshot(uuid4(), uuid4(), source, "1.0.1", sdk_hash, ("package.json",))


def test_snapshot_requires_exact_draft_and_pinned_template(
    monkeypatch: pytest.MonkeyPatch, snapshot: VerificationSnapshot,
) -> None:
    service = ApplicationService(AsyncMock())
    target = SimpleNamespace(
        application_id=snapshot.application_id, application_version_id=snapshot.version_id,
        edit_sequence=5,
    )
    version = SimpleNamespace(
        id=snapshot.version_id, application_id=snapshot.application_id, version_type="draft",
        edit_sequence=5, template_release_id=uuid4(), source_artifact_id=uuid4(),
    )
    service.repo.get_development_target = AsyncMock(return_value=SimpleNamespace())
    service.repo.get_version = AsyncMock(return_value=version)
    service.repo.get_artifact = AsyncMock(return_value=SimpleNamespace())
    template = SimpleNamespace(
        runtime_sdk_version=snapshot.sdk_version,
        toolchain={"sdk_sha256": snapshot.sdk_hash},
        protected_files=list(snapshot.protected_files),
    )
    load_template = AsyncMock(return_value=template)
    monkeypatch.setattr(ApplicationRepository, "get_template", load_template)
    read = AsyncMock(return_value=snapshot.source)
    monkeypatch.setattr(actions, "read_source", read)
    workspace_id, user_id = uuid4(), uuid4()
    result = asyncio.run(service.verification_snapshot(workspace_id, user_id, target))
    assert result == snapshot
    load_template.assert_awaited_once_with(version.template_release_id)
    service.repo.get_artifact.assert_awaited_once_with(
        version.source_artifact_id, kind="source", lock=True,
    )
    version.edit_sequence += 1
    with pytest.raises(AgentException, match="其他会话修改"):
        asyncio.run(service.verification_snapshot(workspace_id, user_id, target))
    read.assert_awaited_once()


@pytest.fixture
def parent(
    monkeypatch: pytest.MonkeyPatch, driver: Mock, snapshot: VerificationSnapshot,
) -> ToolContext:
    turn_id = uuid4()
    main = AsyncMock(spec=SessionSandbox)
    main.development_resources.return_value = driver, _CONFIG
    target = SimpleNamespace(application_version_id=snapshot.version_id, edit_sequence=1)
    monkeypatch.setattr(adapter, "_development_target", AsyncMock(return_value=(None, target)))
    monkeypatch.setattr(adapter, "AsyncSessionLocal", MagicMock())
    monkeypatch.setattr(ApplicationService, "workspace_dirty", AsyncMock(return_value=False))
    load = AsyncMock(return_value=snapshot)
    monkeypatch.setattr(ApplicationService, "verification_snapshot", load)
    monkeypatch.setattr(SandboxService, "record_verification", AsyncMock())
    monkeypatch.setattr(team_service, "read_parent_call", AsyncMock(return_value=None))
    return ToolContext(
        uuid4(), db=AsyncMock(), bus=NullStreamBus(), turn_id=turn_id, workspace_id=uuid4(),
        user_id=uuid4(), profile="lead", allowed_tool_names=_NAMES, sandbox=main,
        call=ToolCaller.lead(turn_id).key("verify"), subagents=AsyncMock(),
    )


def test_verifier_uses_snapshot_tools_and_only_its_own_receipts(
    parent: ToolContext, driver: Mock, snapshot: VerificationSnapshot,
) -> None:
    async def run() -> None:
        parent.subagents.run.return_value = "VERDICT: PARTIAL"
        args = AgentToolInput(agent_type=AgentType.VERIFICATION, prompt="按已保存草稿验收")
        await AgentTool().run(args, parent)
        launch = parent.subagents.run.await_args
        spec = launch.args[3]
        assert APPLICATION_VERIFICATION_HINT in spec.critical_reminder
        grant = launch.kwargs["scoped"]
        assert grant.visible == {"Read", "Grep", "Glob", "Bash"}
        assert launch.kwargs["allowed_skill_names"] == frozenset()
        assert _SKILL not in spec.critical_reminder
        assert driver.create.await_args.args[0].volume_id is None
        driver.ensure_volume.assert_not_called()
        driver.destroy.assert_awaited_once_with(_REF)
        assert not _SPEC.critical_reminder.endswith(APPLICATION_VERIFICATION_HINT)

        runner = builtin_harness().subagent_runner(bus=parent.bus, db=parent.db)
        baseline = runner._resolve_tools(spec, _NAMES)
        assert baseline.names == {"read_artifact"}
        other = get_subagent_spec(AgentType.GENERAL_PURPOSE)
        assert runner._resolve_tools(other, _NAMES).names.isdisjoint(grant.visible)
        caller = ToolCaller.subagent(parent.turn_id, uuid4())
        child = replace(
            parent, profile="subagent", principal_name="verification",
            shell_access=ShellAccess.TMP_WRITABLE,
            shell_tmp_root=spec.shell_tmp_root(SANDBOX_TMP_ROOT),
            call=caller.key("read"),
        )
        # 在派发期内执行真实工具适配器，命令和读取都不能回落到上层会话磁盘。
        async with adapter.verification_scope(parent, spec) as (_, active, _):
            registry = runner._with_scoped(baseline, active)
            policies = runner._policies(active)
            assert policies.callable_names(active.visible, "lead") == ()
            assert registry.source_of("Bash") is None
            read = registry.get("Read")
            assert read is not None
            path = {"file_path": "src/App.tsx"}
            result = await read.execute(path, child)
            assert result.text == "1\tsaved source"
            assert driver.read_file.await_args.args == (_REF, "/workspace/application/src/App.tsx")
            assert driver.read_file.await_args.kwargs["run_as"] == SandboxUser.AGENT_RO
            for wrong in (parent, replace(child, principal_name="Explore")):
                with pytest.raises(AgentException, match="仅本轮"):
                    await read.execute(path, wrong)
            for outside in ("../src", "/workspace/other", "node_modules/link", "a/../src"):
                with pytest.raises(AgentException):
                    await read.execute({"file_path": outside}, child)
            root = f"/workspace/{snapshot.application_id}/{snapshot.version_id}"
            for name, data in (
                ("Glob", '{"total":1,"matches":["src/App.tsx"]}'),
                ("Grep", '{"results":["src/App.tsx:1:saved source"]}'),
            ):
                driver.exec.return_value = ExecResult(0, data, "")
                result = await registry.get(name).execute({"pattern": "saved"}, child)
                assert "src/App.tsx" in result.text
                assert driver.exec.await_args.args[1][-1] == f"{root}/application_source"
                assert driver.exec.await_args.kwargs["run_as"] == SandboxUser.AGENT_RO
            bash = registry.get("Bash")
            denied = await bash.execute({"command": "deno install"}, child)
            assert "禁止安装" in denied.text
            detached = {"command": "deno task check", "run_in_background": True}
            assert (await bash.execute(detached, child)).is_error
            commands = ("deno task check", "deno task build --configLoader native")
            for script in commands:
                call = replace(child, call=caller.key(script))
                result = await bash.execute({"command": script}, call)
                assert "checked" in result.text and "[退出码: 0]" in result.text
        executed = [call.args[1] for call in driver.start_command.await_args_list]
        assert executed[0].script == "deno install --cached-only --frozen"
        assert all(item.run_as is SandboxUser.AGENT_RO for item in executed)
        assert all(dict(item.env)["NO_COLOR"] == "1" for item in executed[-2:])
        audit = SandboxService.record_verification.await_args.args[-1]
        assert [entry.view.command for entry in audit] == list(commands)
        assert all(entry.call == caller.key(entry.view.command) for entry in audit)
        parent.sandbox.run_command.assert_not_called()
        parent.sandbox.read_file.assert_not_called()

    asyncio.run(run())


def test_verifier_reads_only_the_application_skill_through_the_gateway(
    monkeypatch: pytest.MonkeyPatch, parent: ToolContext,
) -> None:
    parent.allowed_tool_names = _NAMES | _SKILL_READERS | {"SkillRun"}
    parent.allowed_skill_names = frozenset({_SKILL, "workspace-skill"})
    require_context = AsyncMock()
    monkeypatch.setattr(SessionService, "require_turn_context", require_context)
    monkeypatch.setattr(PermissionRepository, "find_match", AsyncMock(return_value=None))
    monkeypatch.setattr(tool_actions, "get_hook_registry", HookRegistry)

    async def run() -> None:
        parent.subagents.run.return_value = "VERDICT: PARTIAL"
        args = AgentToolInput(agent_type=AgentType.VERIFICATION, prompt="核对验收规范")
        await AgentTool().run(args, parent)
        launch = parent.subagents.run.await_args
        spec = launch.args[3]
        grant = launch.kwargs["scoped"]
        skills = launch.kwargs["allowed_skill_names"]
        assert skills == {_SKILL}
        assert _SKILL in spec.critical_reminder
        assert "rules/verification.md" in spec.critical_reminder
        assert _SKILL not in _SPEC.critical_reminder

        runner = builtin_harness().subagent_runner(bus=parent.bus, db=parent.db)
        baseline = runner._resolve_tools(spec, launch.kwargs["parent_allowed_tool_names"])
        assert baseline.names == {"read_artifact"}
        registry = runner._with_scoped(baseline, grant)
        policies = runner._policies(grant)
        binding = Mock(spec=CallBinding)
        binding.db = parent.db
        binding.key_of.side_effect = ToolCaller.subagent(parent.turn_id, uuid4()).key
        ledger = AsyncMock(spec=CallLedger)
        binding.ledger.return_value = ledger
        gateway = ToolGateway.from_registry(
            binding, registry, "subagent", principal_name=spec.runtime_name,
            policies=policies, allowed_skill_names=skills, shell_access=spec.shell_access,
            shell_tmp_root=spec.shell_tmp_root(SANDBOX_TMP_ROOT), scoped=grant,
        )
        assert gateway.registry.names == baseline.names | grant.visible
        assert _SKILL_READERS <= gateway.registry.names
        assert "SkillRun" not in gateway.registry.names
        request = ReviewRequest(
            session_id=parent.session_id, workspace_id=parent.workspace_id,
            profile="subagent", agent_type=spec.runtime_name,
            budget=ToolCallBudget(total_limit=4, per_tool_limit=2),
            policies=policies, allowed_skill_names=skills,
        )
        resource = {"skill_name": _SKILL, "relative_path": "rules/verification.md"}
        calls = (
            (ToolCall("body", "Skill", {"name": _SKILL}), "rules/verification.md"),
            (ToolCall("rule", "SkillResource", resource), "独立验收"),
            (ToolCall("other", "Skill", {"name": "workspace-skill"}), None),
            (ToolCall("other-rule", "SkillResource", dict(resource, skill_name="other")), None),
        )
        for call, expected in calls:
            decision = await runner.reviewer.review(call, request)
            assert decision.behavior == ("allow" if expected else "deny")
            output = await gateway.run(
                parent.session_id, call.tool_name, call.arguments, tool_use_id=call.id,
                turn_id=parent.turn_id, user_id=parent.user_id, workspace_id=parent.workspace_id,
                allowed_skill_names=parent.allowed_skill_names,
            )
            if expected:
                assert not output.is_error and expected in output.text
                assert "SkillRun" not in output.text
            else:
                ledger.reject.assert_awaited_with(call.tool_name, call.arguments, output.text)
        assert ledger.start.await_count == require_context.await_count == 2
        require_context.assert_awaited_with(
            parent.session_id, parent.turn_id, parent.user_id, parent.workspace_id,
            APPLICATION_DEVELOPMENT_KIND, lock=False,
        )

    asyncio.run(run())


def test_verification_skill_readers_recheck_the_turn_and_caller(
    monkeypatch: pytest.MonkeyPatch, parent: ToolContext,
) -> None:
    parent.allowed_tool_names = _NAMES | _SKILL_READERS
    require_context = AsyncMock()
    monkeypatch.setattr(SessionService, "require_turn_context", require_context)

    async def run() -> None:
        async with adapter.verification_scope(parent, _SPEC) as (spec, grant, skills):
            assert skills == {_SKILL}
            caller = ToolCaller.subagent(parent.turn_id, uuid4())
            child = replace(
                parent, profile="subagent", principal_name=spec.runtime_name,
                shell_access=spec.shell_access, call=caller.key("read"), allowed_skill_names=skills,
            )
            other = ToolCaller.subagent(uuid4(), uuid4()).key("read")
            wrong_contexts = (
                parent,
                replace(child, principal_name="Explore"),
                replace(child, shell_access=ShellAccess.FULL),
                replace(child, turn_id=uuid4()),
                replace(child, call=None),
                replace(child, call=parent.call),
                replace(child, call=other),
                replace(child, call=other, turn_id=other.run_id),
            )
            arguments = {
                "Skill": {"name": _SKILL},
                "SkillResource": {"skill_name": _SKILL, "relative_path": "rules/verification.md"},
            }
            for tool in grant.visible_tools():
                if tool.name not in arguments:
                    continue
                for wrong in wrong_contexts:
                    with pytest.raises(AgentException) as denied:
                        await tool.execute(arguments[tool.name], wrong)
                    assert denied.value.status_code == 403
            require_context.assert_not_awaited()

    asyncio.run(run())


@pytest.mark.parametrize(
    ("available", "current", "denied", "skills", "expected"),
    [
        ({"Skill"}, _SKILL_READERS, (), None, {"Skill"}),
        (_SKILL_READERS, {"SkillResource"}, (), None, {"SkillResource"}),
        (_SKILL_READERS, _SKILL_READERS, ("SkillResource",), {_SKILL}, {"Skill"}),
        (_SKILL_READERS, _SKILL_READERS, ("Skill", "SkillResource"), None, set()),
        (_SKILL_READERS, _SKILL_READERS, (), {"other"}, set()),
        (_SKILL_READERS, _SKILL_READERS, (), set(), set()),
    ],
)
def test_verification_skill_grant_respects_parent_and_spec(
    parent: ToolContext, available: Set[str], current: Set[str], denied: tuple[str, ...],
    skills: set[str] | None, expected: set[str],
) -> None:
    parent.allowed_tool_names = _NAMES | available
    parent.round_tool_names = _NAMES | current
    parent.allowed_skill_names = None if skills is None else frozenset(skills)
    limited = replace(_SPEC, disallowed_tools=_SPEC.disallowed_tools + denied)

    async def run() -> None:
        async with adapter.verification_scope(parent, limited) as (spec, grant, names):
            assert grant.visible & _SKILL_READERS == expected
            assert names == ({_SKILL} if expected else set())
            for tool in _SKILL_READERS:
                assert (f"{tool}(" in spec.critical_reminder) == (tool in expected)

    asyncio.run(run())


@pytest.mark.parametrize("rule", [None, "deny", "ask"])
def test_verification_bash_uses_ordinary_subagent_permission_chain(
    monkeypatch: pytest.MonkeyPatch, parent: ToolContext, rule: str | None,
) -> None:
    matched = SimpleNamespace(behavior=rule) if rule else None
    monkeypatch.setattr(PermissionRepository, "find_match", AsyncMock(return_value=matched))

    async def run() -> None:
        runner = builtin_harness().subagent_runner(bus=parent.bus, db=parent.db)
        async with adapter.verification_scope(parent, _SPEC) as (spec, grant, _):
            policies = runner._policies(grant)
            request = ReviewRequest(
                session_id=parent.session_id,
                workspace_id=parent.workspace_id,
                profile="subagent",
                agent_type=spec.runtime_name,
                budget=ToolCallBudget(total_limit=2, per_tool_limit=2),
                policies=policies,
            )
            call = ToolCall("check", "Bash", {"command": "deno task check"})
            decision = await runner.reviewer.review(call, request)
            assert decision.behavior == ("allow" if rule is None else "deny")
            assert decision.needs_approval is (rule == "ask")
            assert policies.policy_for("Bash").requires_approval

    asyncio.run(run())


@pytest.mark.parametrize(
    "mode", ["dirty", "blocked", "plan", "stale", "revised", "install", "cancel"],
)
def test_unavailable_or_changed_snapshot_cannot_pass(
    parent: ToolContext, driver: Mock, mode: str,
) -> None:
    if mode in ("dirty", "stale"):
        changes = [True] if mode == "dirty" else [False, True]
        ApplicationService.workspace_dirty.side_effect = changes
    if mode == "revised":
        _, original = adapter._development_target.return_value
        revised = SimpleNamespace(
            application_version_id=original.application_version_id, edit_sequence=2
        )
        adapter._development_target.side_effect = [(None, original), (None, revised)]
    if mode == "blocked":
        parent.round_tool_names = _NAMES - {"Bash"}
    if mode == "plan":
        parent.plan_mode = True
    if mode == "install":
        driver.poll_command.return_value = replace(driver.start_command.return_value, exit_code=1)
    if mode == "cancel":
        parent.subagents.run.side_effect = asyncio.CancelledError()
    args = AgentToolInput(agent_type=AgentType.VERIFICATION, prompt="验证")
    with pytest.raises(asyncio.CancelledError if mode == "cancel" else AgentException):
        asyncio.run(AgentTool().run(args, parent))
    if mode in ("stale", "revised", "install", "cancel"):
        driver.destroy.assert_awaited_once_with(_REF)
    else:
        driver.create.assert_not_called()
    if mode not in ("stale", "revised", "cancel"):
        parent.subagents.run.assert_not_called()
    SandboxService.record_verification.assert_not_called()


def test_interrupted_command_quarantines_the_copy(parent: ToolContext, driver: Mock) -> None:
    async def run() -> None:
        caller = ToolCaller.subagent(parent.turn_id, uuid4())
        child = replace(
            parent, profile="subagent", principal_name="verification",
            shell_access=ShellAccess.TMP_WRITABLE, call=caller.key("check"),
        )
        with pytest.raises(AgentException, match="重新验收"):
            async with adapter.verification_scope(parent, _SPEC) as (_, grant, _):
                tools = {tool.name: tool for tool in grant.visible_tools()}
                driver.poll_command.side_effect = SandboxUnavailable("无法确认清场")
                with pytest.raises(AgentException, match="副本操作失败"):
                    await tools["Bash"].execute({"command": "deno task check"}, child)
                with pytest.raises(AgentException, match="已中断"):
                    await tools["Read"].execute({"file_path": "package.json"}, child)
        driver.stop_command.assert_awaited_once()
        driver.destroy.assert_awaited_once_with(_REF)
        SandboxService.record_verification.assert_not_called()

    asyncio.run(run())


def test_maintenance_keeps_running_verifier_and_retries_orphan_cleanup(
    monkeypatch: pytest.MonkeyPatch, driver: Mock, snapshot: VerificationSnapshot,
) -> None:
    async def run() -> None:
        turn_id = uuid4()
        async with verification_sandbox(
            driver, _CONFIG, snapshot, workspace_id=uuid4(), turn_id=turn_id
        ):
            labels = driver.create.await_args.args[0].labels
        driver.inventory.return_value = [SandboxInventoryItem("orphan", "paused", labels)]
        sandboxes = Mock()
        sandboxes.driver.return_value = driver
        sandboxes.config.return_value = _CONFIG
        watcher = command_watch.SandboxMaintenance(
            sandboxes=sandboxes, owner=Mock(), wake=Mock(), poll_seconds=1, lease_seconds=10
        )
        monkeypatch.setattr(command_watch, "AsyncSessionLocal", MagicMock())
        monkeypatch.setattr(command_watch, "read_live_sandboxes", AsyncMock(return_value=[]))
        turns = [
            SimpleNamespace(status="running"),
            SimpleNamespace(status="awaiting_interaction"),
            SimpleNamespace(status="completed"),
        ]
        execution = AsyncMock(side_effect=turns)
        monkeypatch.setattr(SessionService, "get_turn_execution", execution)
        publish = AsyncMock()
        monkeypatch.setattr(command_watch.task_queue, "publish", publish)
        await watcher.reconcile_once()
        await watcher.reconcile_once()
        publish.assert_not_awaited()
        await watcher.reconcile_once()
        assert publish.await_args.args[1]["external_id"] == "orphan"
        execution.assert_awaited_with(turn_id)

    asyncio.run(run())
