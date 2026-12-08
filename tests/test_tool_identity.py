"""工具执行时必须使用运行时身份,不能信任模型提交的身份字段。"""

from types import SimpleNamespace
from typing import Any

import pytest

from core.events import ORCHESTRATOR_ACTOR, teammate_actor
from harness.adapters.tools.builtin import task as task_tools
from harness.adapters.tools.builtin import team as team_tools
from harness.adapters.tools.builtin_provider import builtin_tool_set
from harness.domain.tool import ToolContext, ToolOutput
from tools import actions as tool_actions_module
from tools.actions import ToolExecutor

pytestmark = pytest.mark.anyio


def _ctx(principal_name: str = "alice") -> ToolContext:
    async def write(script, *args, **kwargs):
        return script(SimpleNamespace(), *args, **kwargs)

    return ToolContext(session_id=1, principal_name=principal_name, write=write)


class _RecordingLedger:
    """调用记录替身：失败原因记入 failed，其余落库动作不做任何事。"""

    def __init__(self, failed: list[str] | None = None) -> None:
        self.failed = failed if failed is not None else []

    async def reject(self, tool_name: str, input_args: dict[str, Any], message: str) -> None:
        self.failed.append(message)

    async def start(self, tool_name: str, input_args: dict[str, Any]) -> object:
        return object()

    async def fail(self, ref: object, message: str) -> None:
        self.failed.append(message)

    async def finish(self, ref: object, output: ToolOutput) -> None:
        return None


class _RecordingTeamService:
    """团队服务替身：记下团队写工具传入的关键字参数。"""

    calls: dict[str, dict[str, Any]] = {}

    def __init__(self, db: Any) -> None:
        pass

    def spawn_member(self, session_id: int, **kwargs: Any) -> tuple[Any, Any]:
        self.calls["spawn"] = kwargs
        return SimpleNamespace(), SimpleNamespace(wake=())

    def member_responses(self, members: list[Any]) -> list[Any]:
        return [_Dumped() for _ in members]

    def send(self, session_id: int, **kwargs: Any) -> Any:
        self.calls["send"] = kwargs
        return SimpleNamespace(messages=(SimpleNamespace(),), wake=())


@pytest.fixture
def team_service(monkeypatch: pytest.MonkeyPatch) -> type[_RecordingTeamService]:
    _RecordingTeamService.calls = {}
    monkeypatch.setattr(team_tools, "TeamService", _RecordingTeamService)
    monkeypatch.setattr(
        team_tools.TeamMessageResponse, "model_validate", staticmethod(lambda value: _Dumped())
    )
    return _RecordingTeamService


class _Dumped:
    def model_dump(self, **kwargs: Any) -> dict[str, Any]:
        return {}


async def test_team_spawn_default_uses_canonical_agent_type(team_service) -> None:
    args = team_tools.TeamSpawnInput(name="worker", role="执行", prompt="处理任务")
    await team_tools.TeamSpawnTool().run(args, _ctx("lead"))

    assert args.agent_type == "general-purpose"
    assert team_service.calls["spawn"]["agent_type"] == "general-purpose"
    assert team_service.calls["spawn"]["creator_id"] == "lead"


async def test_send_message_ignores_forged_sender(team_service) -> None:
    args = team_tools.SendMessageInput(sender="mallory", recipient="bob", content="hello")
    await team_tools.SendMessageTool().run(args, _ctx("alice"))

    assert team_service.calls["send"]["sender"] == "alice"
    assert team_service.calls["send"]["recipient"] == "bob"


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
    service = ToolExecutor(FakeRegistry(), builtin_tool_set())
    await service.run(1, "fake", {}, ledger=_RecordingLedger(), read=None, actor=ORCHESTRATOR_ACTOR)
    await service.run(
        1,
        "fake",
        {},
        ledger=_RecordingLedger(),
        read=None,
        actor=teammate_actor("alice"),
    )

    assert captured == ["lead", "alice"]


async def test_tool_executor_rejects_user_agent_control_plane_call(monkeypatch) -> None:
    denied = []

    class FakeHooks:
        async def trigger(self, context):
            return []

    class FakeRegistry:
        names = frozenset({"TeamCreate"})

    monkeypatch.setattr(tool_actions_module, "get_hook_registry", lambda: FakeHooks())
    service = ToolExecutor(FakeRegistry(), builtin_tool_set())
    output = await service.run(
        1,
        "TeamCreate",
        {},
        ledger=_RecordingLedger(denied),
        read=None,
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
    service = ToolExecutor(FakeRegistry(), builtin_tool_set())
    output = await service.run(
        1,
        "SkillRun",
        {"skill_name": skill_name, "relative_path": "scripts/check.py"},
        ledger=_RecordingLedger(),
        read=None,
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
    service = ToolExecutor(FakeRegistry(), builtin_tool_set())
    output = await service.run(
        1,
        "SkillRun",
        {"skill_name": "workspace-secret", "relative_path": "scripts/check.py"},
        ledger=_RecordingLedger(),
        read=None,
        actor=ORCHESTRATOR_ACTOR,
        profile=profile,
        principal_name="worker",
    )

    assert not called
    assert "已绑定的 skill" in output.text
