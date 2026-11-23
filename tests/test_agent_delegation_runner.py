"""SubAgentRunner 运行被委派 Agent 的测试:工具三方交集、档位区分、事件与运行记录、被拒摘要。

LLM、权限规则查询与工具执行全部打桩,只保留运行器自身的裁剪、裁决与收尾逻辑。
"""

import json
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

import pytest

from agent.service import AgentRuntimeConfig
from harness.adapters.tools.builtin.agent import AgentTool, AgentToolInput
from harness.adapters.tools.builtin_provider import builtin_tool_set
from harness.app.loop import StepResult
from harness.app.ports import ModelTurnResult
from harness.app.subagent_catalog import build_agent_spec, get_subagent_spec
from harness.bootstrap import IsolatedSubAgentLauncher, default_harness
from harness.domain.messages import AssistantMessage, ToolCall
from harness.domain.review import PLAN_MODE_ALLOWED_TOOLS
from harness.domain.roles.subagent import AgentType, SubAgentSpec
from harness.domain.tool import ToolContext, ToolOutput
from permission.service import PermissionService
from runtime.subagent import SubAgentRunner
from tests.fixtures.harness_factory import (
    agent_call,
    install_unit_of_work,
    make_subagent_runner,
    root_fence,
)
from tests.fixtures.run_sync_session import RunSyncSession, ScriptUnitOfWork
from tests.fixtures.subagent_runs import RecordingRunRepo
from tools.actions import ToolGateway

pytestmark = pytest.mark.anyio

_SID = 42
_TURN = uuid4()
# 子运行沿用根运行（父回合）的围栏、指回父回合里的那次 Agent 调用。
_ROOT: dict[str, Any] = {"fence": root_fence(_TURN), "parent": agent_call(_TURN)}
# 白名单故意混入 delegate 不可调的 TeamList 与全局禁用的 Agent,
# 用来验证有效工具 = 白名单 ∩ delegate 档位 ∩ 父 Agent 本轮生效集。
_WHITELIST = ("Read", "Write", "Grep", "Bash", "Skill", "SkillRun", "TeamList", "Agent")
_NORMAL_ROUND = builtin_tool_set().without("ExitPlanMode", "WritePlan").names
_PLAN_ROUND = builtin_tool_set().only(*PLAN_MODE_ALLOWED_TOOLS).names


def _config(**overrides: Any) -> AgentRuntimeConfig:
    values: dict[str, Any] = {
        "agent_id": 7,
        "system_prompt": "你是审稿人",
        "model_name": None,
        "tool_runtime_names": _WHITELIST,
        "skill_ids": (),
        "skill_names": (),
        "name": "审稿人",
        "description": None,
    }
    values.update(overrides)
    return AgentRuntimeConfig(**values)


def _delegate_spec() -> SubAgentSpec:
    return build_agent_spec(_config(), display_name="delegate-审稿人", tool_profile="delegate")


class _RecordingBus:
    # 没有事件流，落库水位为空。
    folded_offset = None

    async def reserve(self) -> None:
        return None

    async def release(self, offset: Any) -> None:
        return None

    def __init__(self) -> None:
        self.events: list[Any] = []

    async def emit(self, event: Any) -> dict[str, Any]:
        self.events.append(event)
        return {}


class _FakeDb(RunSyncSession):
    async def commit(self) -> None:
        return None

    async def flush(self) -> None:
        return None


class _FakeAssembler:
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.last_result = ModelTurnResult(text="报告", stop_reason="end_turn")


@dataclass
class _LoopCapture:
    """替身 ReAct 循环收到的工具集与网关。"""

    tool_registry: Any = None
    tool_gateway: Any = None


async def _capture_loop(
    capture: _LoopCapture,
    tool_registry: Any,
    tool_gateway: Any,
) -> tuple[str, int]:
    capture.tool_registry = tool_registry
    capture.tool_gateway = tool_gateway
    return "报告", 1


def _stub_runner(
    monkeypatch: pytest.MonkeyPatch,
    *,
    fake_loop: bool = True,
) -> tuple[SubAgentRunner, RecordingRunRepo, _RecordingBus, _LoopCapture]:
    """构造跳过 LLM 的运行器;fake_loop=False 时保留真实 ReAct 循环与工具裁决。"""
    db = _FakeDb()
    # 动态权限的读脚本经工作单元网关:替身在同一个会话替身上执行脚本。
    install_unit_of_work(monkeypatch, lambda bus: ScriptUnitOfWork(db, bus))
    runner = make_subagent_runner(bus=_RecordingBus(), llm=object())
    repo = RecordingRunRepo()
    monkeypatch.setattr("team.service.SubAgentRunRepository", lambda _db: repo)
    capture = _LoopCapture()
    monkeypatch.setattr("runtime.subagent.TurnEventAssembler", _FakeAssembler)
    if fake_loop:

        async def _fake_loop(*args: Any, **kwargs: Any) -> tuple[str, int]:
            # 位置参数顺序见 SubAgentRunner.run 对 _run_react_loop 的调用。
            return await _capture_loop(capture, args[5], args[6])

        monkeypatch.setattr(runner, "_run_react_loop", _fake_loop)
    return runner, repo, runner.bus, capture  # type: ignore[return-value]


# ---------- 工具:白名单 ∩ delegate 档位 ∩ 父 Agent 本轮生效集 ----------


@pytest.mark.parametrize(
    ("parent_round", "expected"),
    [
        (_NORMAL_ROUND, {"Read", "Write", "Grep", "Bash", "Skill", "SkillRun"}),
        # Plan Mode 只读:本轮生效集里没有 Write/Bash/SkillRun,被委派方也拿不到。
        (_PLAN_ROUND, {"Read", "Grep", "Skill"}),
    ],
)
async def test_delegate_tools_are_three_way_intersection(
    monkeypatch: pytest.MonkeyPatch,
    parent_round: frozenset[str],
    expected: set[str],
) -> None:
    runner, _, _, capture = _stub_runner(monkeypatch)

    await runner.run(
        _SID, "审稿", _delegate_spec(), parent_allowed_tool_names=parent_round, **_ROOT
    )

    assert capture.tool_registry.names == expected
    assert capture.tool_gateway.registry.names == expected
    assert capture.tool_gateway.context.profile == "delegate"
    assert "Agent" not in capture.tool_registry.names
    assert "TeamList" not in capture.tool_registry.names


@pytest.mark.parametrize(
    ("spec", "expected_profile"),
    [
        (
            build_agent_spec(_config(), display_name="wf-审稿人", tool_profile="workflow_node"),
            "workflow_node",
        ),
        # 旧调用:带 agent_id 但未声明档位,保持按工作流节点裁决。
        (
            SubAgentSpec(
                agent_type=AgentType.GENERAL_PURPOSE,
                system_prompt="人格",
                display_name="wf-审稿人",
                agent_id=2,
                agent_name="审稿人",
                allowed_tools=_WHITELIST,
            ),
            "workflow_node",
        ),
        (get_subagent_spec(AgentType.EXPLORE), "subagent"),
    ],
)
async def test_profile_is_explicit_and_legacy_default_is_unchanged(
    monkeypatch: pytest.MonkeyPatch,
    spec: SubAgentSpec,
    expected_profile: str,
) -> None:
    runner, _, _, capture = _stub_runner(monkeypatch)

    await runner.run(_SID, "任务", spec, **_ROOT)

    assert capture.tool_gateway.context.profile == expected_profile


# ---------- 事件与运行记录 ----------


async def test_delegate_run_record_and_events_carry_agent_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runner, repo, bus, _ = _stub_runner(monkeypatch)

    await runner.run(_SID, "审稿", _delegate_spec(), **_ROOT)

    assert repo.create_kwargs == [
        {
            "member_name": "delegate-审稿人",
            "agent_id": 7,
            "agent_name": "审稿人",
            "run_id": _TURN,
            "caller_key": "lead",
            "tool_use_id": "agent-call",
        }
    ]
    # 子运行帧的外层：父键是发起它的调用，显示名是 Agent 名原文（不带 delegate- 前缀），task 只在 turn_start。
    turn_start = bus.events[0].to_dict()
    assert turn_start == {
        "type": "subagent_event",
        "sub_type": "turn_start",
        "session_id": _SID,
        "parent_id": "agent-call",
        "sub_run_id": "run-11",
        "agent_id": 7,
        "agent_name": "审稿人",
        "task": "审稿",
    }
    last = bus.events[-1].to_dict()
    assert last["type"] == "subagent_event"
    assert (last["parent_id"], last["sub_run_id"], last["agent_id"], last["agent_name"]) == (
        "agent-call",
        "run-11",
        7,
        "审稿人",
    )
    assert "task" not in last


# ---------- ask 坍缩为拒绝,结果末尾追加被拒摘要 ----------


def _script_llm(runner: SubAgentRunner, tool_calls: list[ToolCall]) -> None:
    """第一轮按给定 tool_use 调工具,第二轮给出最终文本。"""
    results = [
        ModelTurnResult(tool_calls=tool_calls, stop_reason="tool_use"),
        ModelTurnResult(text="子 Agent 结论", stop_reason="end_turn"),
    ]

    class _ScriptedStep:
        async def run(self, context: Any, settings: Any) -> StepResult:
            result = results.pop(0)
            blocks = AssistantMessage.from_turn(result.text, result.tool_calls).to_content()
            return StepResult(llm_result=result, assistant_blocks=blocks)

    runner._model_step = lambda assembler: _ScriptedStep()  # type: ignore[method-assign]


def _script_permissions(
    monkeypatch: pytest.MonkeyPatch,
    runner: SubAgentRunner,
    behaviors: dict[str, str],
) -> tuple[list[str | None], list[str]]:
    """动态权限按工具名给出 allow/ask/deny;返回 (评估时的 agent_type, 实际执行的工具)。"""
    evaluated_agent_types: list[str | None] = []
    executed: list[str] = []

    def _evaluate(
        self, session_id, tool_name, tool_input=None, agent_type=None, workspace_id=None, *, policy
    ):
        evaluated_agent_types.append(agent_type)
        return behaviors[tool_name]

    async def _gateway_run(self, session_id, tool_name, input_args, **kwargs):
        executed.append(tool_name)
        return ToolOutput.ok("工具输出")

    # 审核员持有的权限服务由组装根注入，按类替换动态权限查询。
    monkeypatch.setattr(PermissionService, "evaluate", _evaluate)
    monkeypatch.setattr(ToolGateway, "run", _gateway_run)
    return evaluated_agent_types, executed


_DENIAL_SCRIPT = [
    ToolCall(id="t1", tool_name="Read", arguments={"file_path": "a.py"}),
    ToolCall(id="t2", tool_name="Write", arguments={"file_path": "b.py", "content": "x" * 500}),
    ToolCall(id="t3", tool_name="Bash", arguments={"command": "ls"}),
    ToolCall(id="t4", tool_name="Agent", arguments={"prompt": "再派一个"}),
]


async def test_denied_calls_are_summarized_at_end_of_delegate_report(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runner, repo, _, _ = _stub_runner(monkeypatch, fake_loop=False)
    _script_llm(runner, list(_DENIAL_SCRIPT))
    agent_types, executed = _script_permissions(
        monkeypatch, runner, {"Read": "allow", "Write": "ask", "Bash": "deny"}
    )

    report = await runner.run(_SID, "审稿", _delegate_spec(), **_ROOT)

    # ask 坍缩为拒绝:只有 Read 真正执行;Agent 在静态能力层就被拒,不进动态权限。
    assert executed == ["Read"]
    # 权限规则评估参照 Workflow 节点,用运行标识作 agent_type。
    assert agent_types == ["delegate-审稿人"] * 3
    body, summary = report.split("\n\n[运行时附注]")
    assert body == "子 Agent 结论"
    lines = summary.splitlines()[1:]
    assert len(lines) == 3
    assert lines[0].startswith("- Write {")
    assert lines[0].endswith("…(已截断):需要用户审批,被委派的 Agent 没有审批通道")
    assert lines[1] == f"- Bash {json.dumps({'command': 'ls'})}:权限策略拒绝执行该工具调用"
    assert lines[2].startswith("- Agent ")
    assert lines[2].endswith("工具能力策略拒绝执行: tool=Agent, profile=delegate")
    # 运行记录与交回默认 Agent 的结果一致。
    assert repo.reports == [report]


async def test_no_denial_means_no_summary(monkeypatch: pytest.MonkeyPatch) -> None:
    runner, _, _, _ = _stub_runner(monkeypatch, fake_loop=False)
    _script_llm(runner, [ToolCall(id="t1", tool_name="Read", arguments={"file_path": "a.py"})])
    _script_permissions(monkeypatch, runner, {"Read": "allow"})

    report = await runner.run(_SID, "审稿", _delegate_spec(), **_ROOT)

    assert report == "子 Agent 结论"


async def test_workflow_member_report_is_unchanged_even_with_denials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """被拒摘要只属于委派路径,Workflow 成员的输出保持原样。"""
    runner, _, _, _ = _stub_runner(monkeypatch, fake_loop=False)
    _script_llm(runner, [ToolCall(id="t2", tool_name="Write", arguments={"file_path": "b.py"})])
    _script_permissions(monkeypatch, runner, {"Write": "ask"})
    spec = build_agent_spec(_config(), display_name="wf-审稿人", tool_profile="workflow_node")

    report = await runner.run(_SID, "审稿", spec, **_ROOT)

    assert report == "子 Agent 结论"


# ---------- 端到端:Agent 工具 → 真实 _dispatch → 真实运行器 ----------


_ROOT_CTX: dict[str, Any] = {"fence": _ROOT["fence"], "call": _ROOT["parent"]}


async def test_plan_round_keeps_write_away_from_delegated_agent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """即使 Agent 绑了 Write,父 Agent 本轮处于 Plan Mode 时,被委派方也拿不到 Write。"""
    capture = _LoopCapture()

    class _FakeAgentDefinitionService:
        def __init__(self, db: object) -> None:
            pass

        def get_runtime_config(self, workspace_id: int, agent_id: int) -> AgentRuntimeConfig:
            return _config()

    async def _fake_loop(self: SubAgentRunner, *args: Any, **kwargs: Any) -> tuple[str, int]:
        return await _capture_loop(capture, args[5], args[6])

    monkeypatch.setattr("agent.service.AgentDefinitionService", _FakeAgentDefinitionService)
    monkeypatch.setattr("team.service.SubAgentRunRepository", lambda db: RecordingRunRepo())
    monkeypatch.setattr("runtime.subagent.TurnEventAssembler", _FakeAssembler)
    monkeypatch.setattr(SubAgentRunner, "_run_react_loop", _fake_loop)
    # 子运行的读写经工作单元网关：替身在同一个会话替身上执行脚本。
    install_unit_of_work(monkeypatch, lambda bus: ScriptUnitOfWork(_FakeDb(), bus))
    ctx = ToolContext(
        session_id=_SID,
        bus=_RecordingBus(),  # type: ignore[arg-type]
        read=ScriptUnitOfWork(object()).read,
        workspace_id=3,
        profile="lead",
        allowed_tool_names=builtin_tool_set().names,
        round_tool_names=_PLAN_ROUND,
        # 真实启动器：经组装根装配真实的子代理运行器（不开数据库会话）。
        subagents=IsolatedSubAgentLauncher(default_harness()),
        **_ROOT_CTX,
    )

    output = await AgentTool().run(AgentToolInput(agent_id=7, prompt="审稿"), ctx)

    assert json.loads(output)["report"] == "报告"
    assert capture.tool_registry.names == {"Read", "Grep", "Skill"}
    assert "Write" not in capture.tool_gateway.registry.names
