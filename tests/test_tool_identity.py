"""工具执行时必须使用运行时身份,不能信任模型提交的身份字段。"""

from types import SimpleNamespace
from typing import Any

import pytest

from core.events import ORCHESTRATOR_ACTOR, teammate_actor
from harness.adapters.tools.builtin import task as task_tools
from harness.adapters.tools.builtin import team as team_tools
from harness.adapters.tools.builtin_provider import builtin_tool_set
from harness.domain.tool import ToolContext, ToolOutput
from tests.fixtures.run_sync_session import RunSyncSession
from tools import actions as tool_actions_module
from tools.actions import ToolExecutor
from tools.service import ToolService

pytestmark = pytest.mark.anyio


def _ctx(principal_name: str = "alice", team: Any = None) -> ToolContext:
    return ToolContext(
        session_id=1, db=RunSyncSession(), principal_name=principal_name, team=team
    )


def _stub_call_records(monkeypatch: pytest.MonkeyPatch, failed: list[str] | None = None) -> None:
    """调用记录换成替身：建记录得到空对象，失败原因记入 failed，成功收尾不落库。"""
    reasons = failed if failed is not None else []
    monkeypatch.setattr(ToolService, "open_call", lambda self, *a, **kw: SimpleNamespace())
    monkeypatch.setattr(ToolService, "fail_call", lambda self, record, msg: reasons.append(msg))
    monkeypatch.setattr(ToolService, "finish_call", lambda self, record, output: None)


class _RecordingMailbox:
    """团队邮箱替身：记下团队写工具传入的关键字参数，不做 I/O。"""

    def __init__(self) -> None:
        self.calls: dict[str, dict[str, Any]] = {}

    async def spawn(self, session_id: int, **kwargs: Any) -> dict[str, Any]:
        self.calls["spawn"] = kwargs
        return {}

    async def send(self, session_id: int, **kwargs: Any) -> dict[str, Any]:
        self.calls["send"] = kwargs
        return {}


async def test_team_spawn_default_uses_canonical_agent_type() -> None:
    mailbox = _RecordingMailbox()

    args = team_tools.TeamSpawnInput(name="worker", role="执行", prompt="处理任务")
    await team_tools.TeamSpawnTool().run(args, _ctx("lead", mailbox))

    assert args.agent_type == "general-purpose"
    assert mailbox.calls["spawn"]["agent_type"] == "general-purpose"
    assert mailbox.calls["spawn"]["creator_id"] == "lead"


async def test_send_message_ignores_forged_sender() -> None:
    mailbox = _RecordingMailbox()

    args = team_tools.SendMessageInput(sender="mallory", recipient="bob", content="hello")
    await team_tools.SendMessageTool().run(args, _ctx("alice", mailbox))

    assert mailbox.calls["send"]["sender"] == "alice"
    assert mailbox.calls["send"]["recipient"] == "bob"


async def test_task_create_ignores_forged_owner(monkeypatch) -> None:
    captured = {}

    class FakeTaskService:
        def __init__(self, db):
            pass

        def create(self, **kwargs):
            captured.update(kwargs)
            return SimpleNamespace(task=SimpleNamespace(), snapshot=None)

    monkeypatch.setattr(task_tools, "TaskService", FakeTaskService)
    monkeypatch.setattr(task_tools, "_task_data", lambda task: {})

    args = task_tools.TaskCreateInput(subject="任务", owner="mallory")
    await task_tools.TaskCreateTool().run(args, _ctx("alice"))

    assert captured["owner"] == "alice"


async def test_task_update_ignores_forged_owner(monkeypatch) -> None:
    captured = {}

    class FakeTaskService:
        def __init__(self, db):
            pass

        def update(self, **kwargs):
            captured.update(kwargs)
            return SimpleNamespace(task=SimpleNamespace(), snapshot=None)

    monkeypatch.setattr(task_tools, "TaskService", FakeTaskService)
    monkeypatch.setattr(task_tools, "_task_data", lambda task: {})

    args = task_tools.TaskUpdateInput(id=1, owner="mallory")
    await task_tools.TaskUpdateTool().run(args, _ctx("alice"))

    assert captured["owner"] == "alice"


async def test_tool_executor_injects_actor_identity(monkeypatch) -> None:
    captured = []

    class FakeHooks:
        async def trigger(self, context):
            return []

    class FakeTool:
        async def execute(self, data, ctx):
            captured.append(ctx.principal_name)
            return ToolOutput.ok("ok")

    class FakeRegistry:
        names = frozenset({"fake"})

        def get(self, name):
            assert name == "fake"
            return FakeTool()

    monkeypatch.setattr(tool_actions_module, "get_hook_registry", lambda: FakeHooks())
    _stub_call_records(monkeypatch)
    service = ToolExecutor(RunSyncSession(), FakeRegistry(), builtin_tool_set())
    await service.run(1, "fake", {}, actor=ORCHESTRATOR_ACTOR)
    await service.run(1, "fake", {}, actor=teammate_actor("alice", run_id="run-1"))

    assert captured == ["lead", "alice"]


async def test_tool_executor_rejects_user_agent_control_plane_call(monkeypatch) -> None:
    denied = []

    class FakeHooks:
        async def trigger(self, context):
            return []

    class FakeRegistry:
        names = frozenset({"TeamCreate"})

    monkeypatch.setattr(tool_actions_module, "get_hook_registry", lambda: FakeHooks())
    _stub_call_records(monkeypatch, denied)
    service = ToolExecutor(RunSyncSession(), FakeRegistry(), builtin_tool_set())
    output = await service.run(
        1,
        "TeamCreate",
        {},
        actor=ORCHESTRATOR_ACTOR,
        profile="user_agent",
        principal_name="agent:7",
    )

    assert "能力策略拒绝" in output.text
    assert denied and "profile=user_agent" in denied[0]


@pytest.mark.parametrize(
    ("allowed_skill_names", "skill_name", "should_run"),
    [
        (None, "private-skill", False),
        (frozenset(), "private-skill", False),
        (frozenset({"other-skill"}), "private-skill", False),
        (frozenset({"private-skill"}), "private-skill", True),
    ],
)
async def test_user_agent_skill_tools_require_bound_skill(
    monkeypatch, allowed_skill_names, skill_name, should_run
) -> None:
    called = []

    class FakeHooks:
        async def trigger(self, context):
            return []

    class FakeTool:
        async def execute(self, data, ctx):
            called.append(data)
            return ToolOutput.ok("ok")

    class FakeRegistry:
        names = frozenset({"SkillRun"})

        def get(self, name):
            assert name == "SkillRun"
            return FakeTool()

    monkeypatch.setattr(tool_actions_module, "get_hook_registry", lambda: FakeHooks())
    _stub_call_records(monkeypatch)
    service = ToolExecutor(RunSyncSession(), FakeRegistry(), builtin_tool_set())
    output = await service.run(
        1,
        "SkillRun",
        {"skill_name": skill_name, "relative_path": "scripts/check.py"},
        actor=ORCHESTRATOR_ACTOR,
        profile="user_agent",
        principal_name="agent:7",
        allowed_skill_names=allowed_skill_names,
    )

    assert (called != []) is should_run
    if should_run:
        assert output.text == "ok"
    else:
        assert "已绑定的 skill" in output.text


@pytest.mark.parametrize("profile", ["subagent", "workflow_node", "teammate", "orchestrator"])
async def test_non_lead_skill_tools_require_explicit_allowlist(monkeypatch, profile) -> None:
    """子运行身份没有 Skill 白名单时不能默认访问整个工作区。"""
    called = []

    class FakeHooks:
        async def trigger(self, context):
            return []

    class FakeTool:
        async def execute(self, data, ctx):
            called.append(data)
            return ToolOutput.ok("ok")

    class FakeRegistry:
        names = frozenset({"SkillRun"})

        def get(self, name):
            return FakeTool()

    monkeypatch.setattr(tool_actions_module, "get_hook_registry", lambda: FakeHooks())
    _stub_call_records(monkeypatch)
    service = ToolExecutor(RunSyncSession(), FakeRegistry(), builtin_tool_set())
    output = await service.run(
        1,
        "SkillRun",
        {"skill_name": "workspace-secret", "relative_path": "scripts/check.py"},
        actor=ORCHESTRATOR_ACTOR,
        profile=profile,
        principal_name="worker",
    )

    assert not called
    assert "已绑定的 skill" in output.text
