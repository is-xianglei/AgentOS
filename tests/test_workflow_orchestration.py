"""Workflow 编排运行时与发消息入口的单元测试(AC3–AC10)。

全程 Fake/monkeypatch,不碰真实数据库与 LLM:
- 三种编排器的输入形状、并发隔离、汇总/路由与失败语义;
- 发消息准入（SessionService._session_for_message）的 Workflow 锁定规则与 effective_workflow_id 判据。
"""

import asyncio
import logging
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from pydantic import BaseModel

from agent.service import AgentRuntimeConfig
from api import deps as api_deps
from core.errors import AgentException
from core.events import (
    BlockType,
    EventType,
    WorkflowPhase,
    WorkflowProgressInfo,
    WorkflowProgressStatus,
)
from core.wake import WakeHint
from harness.app.ports import ModelEventKind, ModelSettings, ModelStreamEvent, ModelTurnResult
from harness.domain.context import Context
from runtime.scripts.admission import Admitted
from runtime.scripts.subagent import SubAgentRunStart
from runtime.workflow import (
    MEMBER_DISPLAY_NAME_MAX_LENGTH,
    LlmRoutingOrchestrator,
    ParallelOrchestrator,
    SequentialOrchestrator,
    WorkflowNeedsAttention,
    WorkflowRuntime,
    build_member_display_name,
    member_call,
)
from session import api as session_api
from session import service as session_service_module
from session.schemas import SessionSendMessageRequest
from session.service import MessagePreview, ModelOptionsView, SessionService, TurnClaim
from team.service import ParentCallState
from tests.fixtures.harness_factory import (
    install_runtime_classes,
    make_workflow_runtime,
    root_fence,
)
from tests.fixtures.in_memory_session_store import InMemorySessionStore
from tests.fixtures.in_memory_uow import InMemoryUnitOfWork
from tests.fixtures.request_uow import ScriptGateway
from tests.fixtures.run_sync_session import RunSyncSession
from workflow import service as workflow_service_module
from workflow.models import WorkflowMode
from workflow.service import WorkflowPlan, WorkflowPlanMember

pytestmark = pytest.mark.anyio

_SESSION_ID = 42
_WORKFLOW_ID = 9
_USER_ID = 1
_WORKSPACE_ID = 1
_QUESTION = "帮我评估这个方案"

_MEMBER = WorkflowPhase.MEMBER
_ROUTING = WorkflowPhase.ROUTING
_MERGING = WorkflowPhase.MERGING
_RUNNING = WorkflowProgressStatus.RUNNING
_DONE = WorkflowProgressStatus.DONE
_FAILED = WorkflowProgressStatus.FAILED


# ---------- 替身 ----------


def _config(agent_id: int, name: str, description: str | None = None) -> AgentRuntimeConfig:
    return AgentRuntimeConfig(
        agent_id=agent_id,
        system_prompt=f"你是{name}",
        model_name=None,
        tool_runtime_names=(),
        skill_ids=(),
        skill_names=(),
        name=name,
        description=description,
    )


class _RecordingBus:
    """替身 StreamBus:只记录 emit 的事件对象,不入队。"""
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


def _progress(bus: _RecordingBus) -> list[WorkflowProgressInfo]:
    """按顺序取出 bus 上全部进度事件的 payload。"""
    return [e.progress for e in bus.events if e.type is EventType.WORKFLOW_PROGRESS]


def _progress_of(
    bus: _RecordingBus, phase: WorkflowPhase, agent_id: int | None = None
) -> list[WorkflowProgressStatus]:
    """某个 (phase, agent_id) 节点在 bus 上的状态序列。"""
    return [p.status for p in _progress(bus) if p.phase is phase and p.agent_id == agent_id]


class _Uow:
    """工作单元网关替身:读脚本直接执行(测试按模块替换 read_runtime_config),写脚本只记下脚本名、围栏与实参。"""

    def __init__(self) -> None:
        self.writes: list[tuple[str, Any, tuple[Any, ...]]] = []

    async def read(self, script: Any, /, *args: Any) -> Any:
        return script(None, *args)

    async def write(self, fence: Any, script: Any, /, *args: Any) -> None:
        self.writes.append((script.__name__, fence, args))


@dataclass
class _MemberCall:
    display_name: str
    prompt: str
    runner: Any
    # 执行器被调用时 bus 上已有的事件数与 spec 携带的 agent_id,供进度事件顺序 / 透传断言。
    bus_len_at_call: int = 0
    agent_id: int | None = None
    # 子运行沿用的根运行围栏与指回的父调用。
    fence: Any = None
    parent: Any = None


# 编排器的成员运行器工厂由组装根注入;当前用例的替身由 _Harness 登记在这里,
# _deps 传给编排器的工厂按登记值构造,未建 _Harness 的用例不会触达成员执行。
_member_runner_cls: Any = None


def _member_runners(*, bus: Any) -> Any:
    return _member_runner_cls(bus=bus)


class _Harness:
    """把 AgentDefinitionService 替身接到 runtime.workflow 模块上,登记成员运行器与独立会话替身,并记录调用。"""

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        configs: dict[int, AgentRuntimeConfig],
        *,
        outputs: dict[str, str] | None = None,
        failing: set[str] = frozenset(),
        cancelling: set[str] = frozenset(),
        disabled_ids: set[int] = frozenset(),
        rendezvous: int | None = None,
    ) -> None:
        """rendezvous 非空时,执行器替身进入后要等齐该数量的成员才返回:串行实现会在此死等。

        cancelling 中的成员在执行器里抛 CancelledError,模拟客户端断开导致的任务取消。
        """
        self.calls: list[_MemberCall] = []
        self.config_requests: list[int] = []
        self.timeouts = 0
        outputs = outputs or {}
        harness = self
        arrived = 0
        all_arrived = asyncio.Event()

        def _read_runtime_config(
            db: object, workspace_id: int, agent_id: int
        ) -> AgentRuntimeConfig:
            harness.config_requests.append(agent_id)
            if agent_id in disabled_ids:
                raise AgentException.message("Agent已停用", status_code=409)
            return configs[agent_id]

        class _FakeSubAgentRunner:
            def __init__(self, *, bus: Any) -> None:
                self.bus = bus

            async def run(self, session_id: int, prompt: str, spec: Any, **kwargs: Any) -> str:
                nonlocal arrived
                harness.calls.append(
                    _MemberCall(
                        spec.display_name,
                        prompt,
                        self,
                        bus_len_at_call=len(getattr(self.bus, "events", ())),
                        agent_id=spec.agent_id,
                        fence=kwargs["fence"],
                        parent=kwargs["parent"],
                    )
                )
                if rendezvous is not None:
                    arrived += 1
                    if arrived >= rendezvous:
                        all_arrived.set()
                    # 超时防死锁:串行实现下第 1 个成员永远等不到其余成员,在此超时失败。
                    try:
                        await asyncio.wait_for(all_arrived.wait(), timeout=1.0)
                    except TimeoutError:
                        harness.timeouts += 1
                        raise
                if spec.display_name in failing:
                    raise RuntimeError("成员内部故障：含敏感堆栈细节")
                if spec.display_name in cancelling:
                    raise asyncio.CancelledError()
                return outputs.get(spec.display_name, f"{spec.display_name}的结论")

        monkeypatch.setattr("runtime.workflow.read_runtime_config", _read_runtime_config)
        monkeypatch.setattr(f"{__name__}._member_runner_cls", _FakeSubAgentRunner)

    def names(self) -> list[str]:
        return [call.display_name for call in self.calls]


class _FakeLLM:
    """LLM 替身:stream() 产出一段固定文本,complete_structured() 返回预设的路由选择。"""

    def __init__(self, *, merged_text: str = "汇总结论", choice: int | None = None) -> None:
        self.merged_text = merged_text
        self.choice = choice
        self.stream_prompts: list[str] = []
        self.structured_prompts: list[str] = []
        self.fail_structured = False
        # 置 True 时对应调用抛 CancelledError,模拟 LLM 调用中途被取消。
        self.cancel_stream = False
        self.cancel_structured = False
        # 绑定 bus 后,记录每次 LLM 调用时 bus 上已有的事件数,供进度事件顺序断言。
        self.bus: _RecordingBus | None = None
        self.stream_bus_len: list[int] = []
        self.structured_bus_len: list[int] = []

    def _bus_len(self) -> int:
        return len(self.bus.events) if self.bus is not None else 0

    async def stream(
        self,
        context: Context[None],
        settings: ModelSettings,
    ) -> AsyncIterator[ModelStreamEvent]:
        self.stream_prompts.append(context.messages[-1].text)
        self.stream_bus_len.append(self._bus_len())
        if self.cancel_stream:
            raise asyncio.CancelledError()
        yield ModelStreamEvent(ModelEventKind.BLOCK_START, block_ref=0, block_type=BlockType.TEXT)
        yield ModelStreamEvent(ModelEventKind.TEXT_DELTA, block_ref=0, text=self.merged_text)
        yield ModelStreamEvent(ModelEventKind.BLOCK_STOP, block_ref=0)
        yield ModelStreamEvent(
            ModelEventKind.TURN_RESULT,
            result=ModelTurnResult(text=self.merged_text, stop_reason="end_turn"),
        )

    async def complete_structured[T: BaseModel](
        self,
        context: Context[T],
        settings: ModelSettings,
    ) -> T:
        output_format = context.require_output_type()
        self.structured_prompts.append(context.messages[-1].text)
        self.structured_bus_len.append(self._bus_len())
        if self.cancel_structured:
            raise asyncio.CancelledError()
        if self.fail_structured:
            raise RuntimeError("路由模型不可用")
        return output_format(agent_id=self.choice)


_CONFIGS = {
    1: _config(1, "分析师", "擅长拆解问题与列出风险"),
    2: _config(2, "审稿人", "擅长审阅方案并给出修改意见"),
    3: _config(3, "总结者", "擅长归纳结论"),
}


def _members(*agent_ids: int) -> tuple[WorkflowPlanMember, ...]:
    """冻结计划里的成员:名称取冻结时的 Agent 名(与运行配置的 name 相同)。"""
    return tuple(
        WorkflowPlanMember(agent_id=agent_id, name=_CONFIGS[agent_id].name)
        for agent_id in agent_ids
    )


def _deps(
    members: tuple[WorkflowPlanMember, ...],
    bus: _RecordingBus | None = None,
    *,
    plan: WorkflowPlan | None = None,
    progress: dict[str, ParentCallState] | None = None,
    uow: _Uow | None = None,
) -> dict:
    turn_id = uuid4()
    return {
        "uow": uow or _Uow(),
        "fence": root_fence(turn_id),
        "bus": bus or _RecordingBus(),
        "user_id": _USER_ID,
        "workspace_id": _WORKSPACE_ID,
        "session_id": _SESSION_ID,
        "turn_id": turn_id,
        "workflow_id": _WORKFLOW_ID,
        "plan": plan or WorkflowPlan(mode=WorkflowMode.SEQUENTIAL, members=members),
        "progress": progress,
        "runners": _member_runners,
    }


# ---------- Sequential(AC3 / AC7 / AC10) ----------


async def test_sequential_passes_original_question_and_previous_output(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC3:第 1 个成员只收到原始提问;第 N 个同时收到原始提问与第 N-1 个成员输出。"""
    harness = _Harness(monkeypatch, _CONFIGS)
    orchestrator = SequentialOrchestrator(**_deps(_members(1, 2, 3)))

    result = await orchestrator.run(_QUESTION)

    assert harness.names() == ["wf-分析师", "wf-审稿人", "wf-总结者"]
    first, second, third = harness.calls
    assert first.prompt == _QUESTION
    assert _QUESTION in second.prompt
    assert "wf-分析师的结论" in second.prompt
    # 不累积更早的输出:第 3 个只带第 2 个的结果,不带第 1 个的。
    assert "wf-审稿人的结论" in third.prompt
    assert "wf-分析师的结论" not in third.prompt
    assert result.text == "wf-总结者的结论"
    # 最终文本以编排者文本块推送;进度事件另有专门用例覆盖,这里过滤掉。
    types = [
        event.type
        for event in orchestrator.bus.events
        if event.type is not EventType.WORKFLOW_PROGRESS
    ]
    assert types == [EventType.BLOCK_START, EventType.TEXT_DELTA, EventType.BLOCK_STOP]


async def test_sequential_aborts_remaining_members_on_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC10(Sequential):任一成员失败即整体失败,后续成员不再执行,响应不含异常细节。"""
    harness = _Harness(monkeypatch, _CONFIGS, failing={"wf-审稿人"})
    orchestrator = SequentialOrchestrator(**_deps(_members(1, 2, 3)))

    with pytest.raises(AgentException) as exc_info:
        await orchestrator.run(_QUESTION)

    assert harness.names() == ["wf-分析师", "wf-审稿人"]
    assert exc_info.value.message.startswith("顺序编排已中止")
    assert exc_info.value.details["member_name"] == "审稿人"
    assert exc_info.value.details["workflow_id"] == _WORKFLOW_ID
    assert "敏感堆栈细节" not in exc_info.value.message
    assert "敏感堆栈细节" not in str(exc_info.value.details)


async def test_sequential_aborts_when_member_agent_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC7:成员 Agent 停用时 get_runtime_config 抛 409,顺序编排中止并指明是哪个成员。"""
    harness = _Harness(monkeypatch, _CONFIGS, disabled_ids={2})
    orchestrator = SequentialOrchestrator(**_deps(_members(1, 2, 3)))

    with pytest.raises(AgentException) as exc_info:
        await orchestrator.run(_QUESTION)

    assert exc_info.value.status_code == 409
    assert "Agent已停用" in exc_info.value.message
    assert exc_info.value.details["agent_id"] == 2
    # 停用成员本身与其后续成员均未执行。
    assert harness.names() == ["wf-分析师"]


# ---------- Parallel(AC4 / AC6 / AC10) ----------


async def test_parallel_runs_all_members_as_own_subruns_and_merges(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC4:全部成员执行,每个成员是自己的子运行(各自的运行器、沿用回合围栏、指回各自的成员步骤),
    汇总输入先落库,汇总 LLM 被调用且入参含全部成员输出。"""
    harness = _Harness(monkeypatch, _CONFIGS)
    llm = _FakeLLM(merged_text="综合三位成员的结论")
    deps = _deps(_members(1, 2, 3))
    orchestrator = ParallelOrchestrator(llm=llm, **deps)

    result = await orchestrator.run(_QUESTION)

    assert sorted(harness.names()) == ["wf-分析师", "wf-审稿人", "wf-总结者"]
    assert all(call.prompt == _QUESTION for call in harness.calls)
    # 成员不共用运行器,不持有数据库会话;写都带回合的检查点围栏。
    assert len({id(call.runner) for call in harness.calls}) == 3
    assert all(call.fence == deps["fence"] for call in harness.calls)
    assert sorted(call.parent.tool_use_id for call in harness.calls) == [
        "member:1",
        "member:2",
        "member:3",
    ]
    assert deps["uow"].writes == [
        ("record_workflow_merge", deps["fence"], (deps["turn_id"], (1, 2, 3), None))
    ]
    assert len(llm.stream_prompts) == 1
    merge_prompt = llm.stream_prompts[0]
    assert _QUESTION in merge_prompt
    for name in ("wf-分析师的结论", "wf-审稿人的结论", "wf-总结者的结论"):
        assert name in merge_prompt
    assert result.text == "综合三位成员的结论"
    deltas = [e for e in orchestrator.bus.events if e.type is EventType.TEXT_DELTA]
    assert [e.text for e in deltas] == ["综合三位成员的结论"]


async def test_parallel_tolerates_partial_failure(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """AC10(Parallel):单个成员失败不中止其余;汇总只含成功结果,失败详情只进日志。"""
    harness = _Harness(monkeypatch, _CONFIGS, failing={"wf-审稿人"})
    llm = _FakeLLM()
    orchestrator = ParallelOrchestrator(llm=llm, **_deps(_members(1, 2, 3)))

    with caplog.at_level(logging.ERROR, logger="runtime.workflow"):
        result = await orchestrator.run(_QUESTION)

    assert sorted(harness.names()) == ["wf-分析师", "wf-审稿人", "wf-总结者"]
    merge_prompt = llm.stream_prompts[0]
    assert "wf-分析师的结论" in merge_prompt
    assert "wf-总结者的结论" in merge_prompt
    assert "审稿人" not in merge_prompt
    assert "敏感堆栈细节" not in merge_prompt
    assert result.text == "汇总结论"
    failures = [r for r in caplog.records if "并行编排成员执行失败" in r.message]
    assert len(failures) == 1
    assert failures[0].workflow_id == _WORKFLOW_ID
    assert failures[0].agent_id == 2
    assert failures[0].exc_info is not None


async def test_parallel_raises_when_all_members_fail(monkeypatch: pytest.MonkeyPatch) -> None:
    """AC10(Parallel):全部成员失败才判整体失败,且不会调用汇总 LLM。"""
    _Harness(monkeypatch, _CONFIGS, failing={"wf-分析师", "wf-审稿人"})
    llm = _FakeLLM()
    orchestrator = ParallelOrchestrator(llm=llm, **_deps(_members(1, 2)))

    with pytest.raises(AgentException) as exc_info:
        await orchestrator.run(_QUESTION)

    assert exc_info.value.message == "并行编排的全部成员均执行失败"
    assert exc_info.value.details["workflow_id"] == _WORKFLOW_ID
    assert llm.stream_prompts == []


async def test_parallel_requires_at_least_two_members(monkeypatch: pytest.MonkeyPatch) -> None:
    """AC6:并行模式少于 2 个成员时拒绝运行,任何成员都不执行。"""
    harness = _Harness(monkeypatch, _CONFIGS)
    orchestrator = ParallelOrchestrator(llm=_FakeLLM(), **_deps(_members(1)))

    with pytest.raises(AgentException) as exc_info:
        await orchestrator.run(_QUESTION)

    assert "至少需要2个成员" in exc_info.value.message
    assert harness.calls == []


async def test_parallel_members_actually_overlap(monkeypatch: pytest.MonkeyPatch) -> None:
    """AC4(并发性):三个成员的执行区间必须重叠。

    替身进入后等齐全部成员才返回;若 gather 被改成串行 for,前两个成员会在会合点超时失败,
    汇总入参就缺它们的输出——因此断言三份输出全部进入汇总提示词。
    """
    harness = _Harness(monkeypatch, _CONFIGS, rendezvous=3)
    llm = _FakeLLM()
    orchestrator = ParallelOrchestrator(llm=llm, **_deps(_members(1, 2, 3)))

    result = await orchestrator.run(_QUESTION)

    assert len(harness.calls) == 3
    assert harness.timeouts == 0
    merge_prompt = llm.stream_prompts[0]
    for name in ("wf-分析师的结论", "wf-审稿人的结论", "wf-总结者的结论"):
        assert name in merge_prompt
    assert result.text == "汇总结论"


async def test_parallel_fails_whole_when_member_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC7(Parallel):配置期任一成员不可运行即整体失败,不派发任何成员、不调汇总 LLM。"""
    harness = _Harness(monkeypatch, _CONFIGS, disabled_ids={2})
    llm = _FakeLLM()
    orchestrator = ParallelOrchestrator(llm=llm, **_deps(_members(1, 2, 3)))

    with pytest.raises(AgentException) as exc_info:
        await orchestrator.run(_QUESTION)

    assert exc_info.value.status_code == 409
    assert "Agent已停用" in exc_info.value.message
    assert exc_info.value.details == {"workflow_id": _WORKFLOW_ID, "agent_id": 2}
    assert harness.calls == []
    assert llm.stream_prompts == []


def test_member_display_name_is_truncated_to_column_width() -> None:
    """subagent_runs.member_name 为 String(120),而 Agent 名可达 128 字符,拼前缀后必须截断。"""
    long_name = "甲" * 128
    display_name = build_member_display_name(long_name)
    assert display_name.startswith("wf-")
    assert len(display_name) == MEMBER_DISPLAY_NAME_MAX_LENGTH
    assert build_member_display_name("分析师") == "wf-分析师"


# ---------- LlmRouting(AC5 / AC6 / AC10) ----------


async def test_routing_executes_only_selected_member(monkeypatch: pytest.MonkeyPatch) -> None:
    """AC5:仅被路由选中的成员执行,路由提示词包含各成员描述。"""
    harness = _Harness(monkeypatch, _CONFIGS)
    llm = _FakeLLM(choice=2)
    orchestrator = LlmRoutingOrchestrator(llm=llm, **_deps(_members(1, 2, 3)))

    result = await orchestrator.run(_QUESTION)

    assert harness.names() == ["wf-审稿人"]
    assert harness.calls[0].prompt == _QUESTION
    assert result.text == "wf-审稿人的结论"
    routing_prompt = llm.structured_prompts[0]
    assert _QUESTION in routing_prompt
    for description in ("擅长拆解问题与列出风险", "擅长审阅方案并给出修改意见", "擅长归纳结论"):
        assert description in routing_prompt


async def test_routing_rejects_choice_outside_members(monkeypatch: pytest.MonkeyPatch) -> None:
    """AC5/AC10:路由返回不在成员列表中的 id 时抛中文异常,不回落第一个成员,执行器零调用。"""
    harness = _Harness(monkeypatch, _CONFIGS)
    orchestrator = LlmRoutingOrchestrator(llm=_FakeLLM(choice=99), **_deps(_members(1, 2)))

    with pytest.raises(AgentException) as exc_info:
        await orchestrator.run(_QUESTION)

    assert "不在Workflow成员列表中" in exc_info.value.message
    assert exc_info.value.details["chosen_agent_id"] == 99
    assert harness.calls == []


async def test_routing_decision_failure_is_fatal(monkeypatch: pytest.MonkeyPatch) -> None:
    """AC10(Routing):路由决策失败即整体失败,执行器零调用,响应不含底层异常。"""
    harness = _Harness(monkeypatch, _CONFIGS)
    llm = _FakeLLM(choice=1)
    llm.fail_structured = True
    orchestrator = LlmRoutingOrchestrator(llm=llm, **_deps(_members(1, 2)))

    with pytest.raises(AgentException) as exc_info:
        await orchestrator.run(_QUESTION)

    assert exc_info.value.message == "智能路由决策失败"
    assert "路由模型不可用" not in str(exc_info.value.details)
    assert harness.calls == []


async def test_routing_requires_at_least_two_members(monkeypatch: pytest.MonkeyPatch) -> None:
    """AC6:路由模式少于 2 个成员时拒绝运行,不调用路由 LLM。"""
    llm = _FakeLLM(choice=1)
    _Harness(monkeypatch, _CONFIGS)
    orchestrator = LlmRoutingOrchestrator(llm=llm, **_deps(_members(1)))

    with pytest.raises(AgentException) as exc_info:
        await orchestrator.run(_QUESTION)

    assert "至少需要2个成员" in exc_info.value.message
    assert llm.structured_prompts == []


# ---------- 进度事件(09-04 AC1–AC5) ----------


async def test_sequential_emits_member_progress_with_ordinal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC1:三成员各一条 running/done,ordinal 1/2/3、total 恒 3,running 早于执行器、done 晚于返回。"""
    harness = _Harness(monkeypatch, _CONFIGS)
    bus = _RecordingBus()
    orchestrator = SequentialOrchestrator(**_deps(_members(1, 2, 3), bus))

    await orchestrator.run(_QUESTION)

    progress = _progress(bus)
    assert [
        (p.phase, p.status, p.agent_id, p.member_name, p.ordinal, p.total) for p in progress
    ] == [
        (_MEMBER, _RUNNING, 1, "分析师", 1, 3),
        (_MEMBER, _DONE, 1, "分析师", 1, 3),
        (_MEMBER, _RUNNING, 2, "审稿人", 2, 3),
        (_MEMBER, _DONE, 2, "审稿人", 2, 3),
        (_MEMBER, _RUNNING, 3, "总结者", 3, 3),
        (_MEMBER, _DONE, 3, "总结者", 3, 3),
    ]
    # 执行器被调用时,该成员的 running 已在 bus 上(第 N 个成员调用时已有 2N-1 条事件),
    # 而 done 只能在返回后出现,故调用时刻 bus 长度恰为 running 的条数。
    assert [call.bus_len_at_call for call in harness.calls] == [1, 3, 5]


async def test_sequential_emits_failed_before_abort(monkeypatch: pytest.MonkeyPatch) -> None:
    """AC1:失败成员有 failed、无 done;后续成员零条进度;整体仍按既有语义抛错。"""
    _Harness(monkeypatch, _CONFIGS, failing={"wf-审稿人"})
    bus = _RecordingBus()
    orchestrator = SequentialOrchestrator(**_deps(_members(1, 2, 3), bus))

    with pytest.raises(AgentException, match="顺序编排已中止"):
        await orchestrator.run(_QUESTION)

    assert _progress_of(bus, _MEMBER, 1) == [_RUNNING, _DONE]
    assert _progress_of(bus, _MEMBER, 2) == [_RUNNING, _FAILED]
    assert _progress_of(bus, _MEMBER, 3) == []
    failed = [p for p in _progress(bus) if p.status is _FAILED]
    assert failed[0].ordinal == 2 and failed[0].total == 3


def _config_failed_events(bus: _RecordingBus, agent_id: int) -> list[WorkflowProgressInfo]:
    """取出某成员的 member 进度,并断言配置期失败的形状:恰一条 failed、无 running、不带成员名与序号。"""
    events = [p for p in _progress(bus) if p.phase is _MEMBER and p.agent_id == agent_id]
    assert [p.status for p in events] == [_FAILED]
    failed = events[0]
    assert failed.member_name is None
    assert failed.ordinal is None and failed.total is None
    assert "member_name" not in failed.to_dict()
    return events


async def test_sequential_config_failure_emits_failed_without_running(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """配置期失败(成员停用)发 member/failed 且无 running 配对;失败节点只带 agent_id,后续成员零条。"""
    harness = _Harness(monkeypatch, _CONFIGS, disabled_ids={2})
    bus = _RecordingBus()
    orchestrator = SequentialOrchestrator(**_deps(_members(1, 2, 3), bus))

    with pytest.raises(AgentException, match="顺序编排已中止"):
        await orchestrator.run(_QUESTION)

    assert _progress_of(bus, _MEMBER, 1) == [_RUNNING, _DONE]
    _config_failed_events(bus, 2)
    assert _progress_of(bus, _MEMBER, 3) == []
    assert harness.names() == ["wf-分析师"]


async def test_parallel_config_failure_emits_failed_and_dispatches_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Parallel 配置期失败:该成员恰一条 failed,其余成员零条进度,零成员派发、零条 merging。"""
    harness = _Harness(monkeypatch, _CONFIGS, disabled_ids={2})
    llm = _FakeLLM()
    bus = _RecordingBus()
    orchestrator = ParallelOrchestrator(llm=llm, **_deps(_members(1, 2, 3), bus))

    with pytest.raises(AgentException, match="Agent已停用"):
        await orchestrator.run(_QUESTION)

    assert _progress_of(bus, _MEMBER, 1) == []
    _config_failed_events(bus, 2)
    assert _progress_of(bus, _MEMBER, 3) == []
    assert _progress_of(bus, _MERGING) == []
    assert harness.calls == []
    assert llm.stream_prompts == []


async def test_routing_config_failure_emits_failed_before_routing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Routing 配置期失败:该成员恰一条 failed,尚未进入决策,零条 routing 进度、不调决策 LLM。"""
    harness = _Harness(monkeypatch, _CONFIGS, disabled_ids={2})
    llm = _FakeLLM(choice=1)
    bus = _RecordingBus()
    orchestrator = LlmRoutingOrchestrator(llm=llm, **_deps(_members(1, 2, 3), bus))

    with pytest.raises(AgentException, match="Agent已停用"):
        await orchestrator.run(_QUESTION)

    assert [(p.phase, p.status, p.agent_id) for p in _progress(bus)] == [(_MEMBER, _FAILED, 2)]
    _config_failed_events(bus, 2)
    assert harness.calls == []
    assert llm.structured_prompts == []


async def test_parallel_emits_running_for_all_before_dispatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC2:派发前三条 member/running 均已发出,任何执行器调用时 bus 上都已有这三条。"""
    harness = _Harness(monkeypatch, _CONFIGS)
    bus = _RecordingBus()
    orchestrator = ParallelOrchestrator(llm=_FakeLLM(), **_deps(_members(1, 2, 3), bus))

    await orchestrator.run(_QUESTION)

    first_three = _progress(bus)[:3]
    assert [(p.phase, p.status) for p in first_three] == [(_MEMBER, _RUNNING)] * 3
    assert sorted(p.agent_id for p in first_three) == [1, 2, 3]
    assert all(p.ordinal is None and p.total is None for p in first_three)
    assert len(harness.calls) == 3
    assert all(call.bus_len_at_call >= 3 for call in harness.calls)


async def test_parallel_emits_failed_for_single_member_and_merging(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC2:失败成员 failed、其余 done;merging/running 在全部终态之后、汇总 LLM 之前;merging/done 最后。"""
    _Harness(monkeypatch, _CONFIGS, failing={"wf-审稿人"})
    llm = _FakeLLM()
    bus = _RecordingBus()
    llm.bus = bus
    orchestrator = ParallelOrchestrator(llm=llm, **_deps(_members(1, 2, 3), bus))

    result = await orchestrator.run(_QUESTION)

    assert result.text == "汇总结论"
    assert _progress_of(bus, _MEMBER, 1) == [_RUNNING, _DONE]
    assert _progress_of(bus, _MEMBER, 2) == [_RUNNING, _FAILED]
    assert _progress_of(bus, _MEMBER, 3) == [_RUNNING, _DONE]
    assert _progress_of(bus, _MERGING) == [_RUNNING, _DONE]
    progress_events = [e for e in bus.events if e.type is EventType.WORKFLOW_PROGRESS]
    member_terminal_idx = max(
        bus.events.index(e)
        for e in progress_events
        if e.progress.phase is _MEMBER and e.progress.status is not _RUNNING
    )
    merging_running_idx = bus.events.index(
        next(
            e
            for e in progress_events
            if e.progress.phase is _MERGING and e.progress.status is _RUNNING
        )
    )
    assert member_terminal_idx < merging_running_idx < llm.stream_bus_len[0]
    # merging/done 是最后一条事件,晚于汇总文本块。
    last = bus.events[-1]
    assert last.type is EventType.WORKFLOW_PROGRESS
    assert (last.progress.phase, last.progress.status) == (_MERGING, _DONE)
    text_idx = max(i for i, e in enumerate(bus.events) if e.type is EventType.TEXT_DELTA)
    assert text_idx < len(bus.events) - 1


async def test_parallel_all_failed_skips_merging(monkeypatch: pytest.MonkeyPatch) -> None:
    """AC2:全部成员失败时各有一条 failed,零条 merging 事件。"""
    _Harness(monkeypatch, _CONFIGS, failing={"wf-分析师", "wf-审稿人"})
    bus = _RecordingBus()
    orchestrator = ParallelOrchestrator(llm=_FakeLLM(), **_deps(_members(1, 2), bus))

    with pytest.raises(AgentException, match="全部成员均执行失败"):
        await orchestrator.run(_QUESTION)

    assert _progress_of(bus, _MEMBER, 1) == [_RUNNING, _FAILED]
    assert _progress_of(bus, _MEMBER, 2) == [_RUNNING, _FAILED]
    assert [p for p in _progress(bus) if p.phase is _MERGING] == []


async def test_parallel_merge_failure_emits_merging_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """汇总 LLM 未产出文本时发 merging/failed 再抛错,不发 merging/done。"""
    _Harness(monkeypatch, _CONFIGS)
    bus = _RecordingBus()
    orchestrator = ParallelOrchestrator(llm=_FakeLLM(merged_text=""), **_deps(_members(1, 2), bus))

    with pytest.raises(AgentException, match="并行编排汇总失败"):
        await orchestrator.run(_QUESTION)

    assert _progress_of(bus, _MERGING) == [_RUNNING, _FAILED]


async def test_routing_emits_routing_then_only_selected_member(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC3:routing/running 早于决策调用;routing/done 带选中成员;只有选中成员有 member 进度。"""
    _Harness(monkeypatch, _CONFIGS)
    llm = _FakeLLM(choice=3)
    bus = _RecordingBus()
    llm.bus = bus
    orchestrator = LlmRoutingOrchestrator(llm=llm, **_deps(_members(1, 2, 3), bus))

    await orchestrator.run(_QUESTION)

    progress = _progress(bus)
    assert [(p.phase, p.status, p.agent_id, p.member_name) for p in progress] == [
        (_ROUTING, _RUNNING, None, None),
        (_ROUTING, _DONE, 3, "总结者"),
        (_MEMBER, _RUNNING, 3, "总结者"),
        (_MEMBER, _DONE, 3, "总结者"),
    ]
    assert all(p.ordinal is None and p.total is None for p in progress)
    # routing/running 是 bus 上第一条事件,决策调用时它已在 bus 上。
    assert llm.structured_bus_len == [1]
    assert _progress_of(bus, _MEMBER, 1) == []
    assert _progress_of(bus, _MEMBER, 2) == []


async def test_routing_decision_failure_emits_routing_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC3:决策失败发 routing/failed,零条 member 进度。"""
    _Harness(monkeypatch, _CONFIGS)
    llm = _FakeLLM(choice=1)
    llm.fail_structured = True
    bus = _RecordingBus()
    orchestrator = LlmRoutingOrchestrator(llm=llm, **_deps(_members(1, 2), bus))

    with pytest.raises(AgentException, match="智能路由决策失败"):
        await orchestrator.run(_QUESTION)

    assert [(p.phase, p.status) for p in _progress(bus)] == [
        (_ROUTING, _RUNNING),
        (_ROUTING, _FAILED),
    ]


async def test_routing_choice_outside_members_emits_routing_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC3:选出的 agent_id 不在成员表同样是 routing/failed,不回落成员、零条 member 进度。"""
    _Harness(monkeypatch, _CONFIGS)
    bus = _RecordingBus()
    orchestrator = LlmRoutingOrchestrator(llm=_FakeLLM(choice=99), **_deps(_members(1, 2), bus))

    with pytest.raises(AgentException, match="不在Workflow成员列表中"):
        await orchestrator.run(_QUESTION)

    assert [(p.phase, p.status) for p in _progress(bus)] == [
        (_ROUTING, _RUNNING),
        (_ROUTING, _FAILED),
    ]


async def test_member_spec_carries_agent_id(monkeypatch: pytest.MonkeyPatch) -> None:
    """AC4/AC5:交给 SubAgentRunner 的 spec 携带成员 Agent 主键,与配置一一对应。"""
    harness = _Harness(monkeypatch, _CONFIGS)
    orchestrator = SequentialOrchestrator(**_deps(_members(1, 2, 3)))

    await orchestrator.run(_QUESTION)

    assert [(call.display_name, call.agent_id) for call in harness.calls] == [
        ("wf-分析师", 1),
        ("wf-审稿人", 2),
        ("wf-总结者", 3),
    ]


async def test_progress_events_serialize_as_main_frames_with_member_id() -> None:
    """进度事件序列化:编排者在主线上、不带归属,progress 只输出非 None 字段;成员节点带 member_id
    (成员子运行的父键),merging 不带。"""
    bus = _RecordingBus()
    orchestrator = SequentialOrchestrator(**_deps(_members(1), bus))

    await orchestrator._emit_progress(_MEMBER, _RUNNING, config=_CONFIGS[2], ordinal=2, total=3)
    await orchestrator._emit_progress(_MERGING, _RUNNING)

    member_event, merging_event = (e.to_dict() for e in bus.events)
    assert member_event == {
        "type": "workflow_progress",
        "session_id": _SESSION_ID,
        "progress": {
            "phase": "member",
            "status": "running",
            "agent_id": 2,
            "member_name": "审稿人",
            "ordinal": 2,
            "total": 3,
            "member_id": "member:2",
        },
    }
    assert merging_event == {
        "type": "workflow_progress",
        "session_id": _SESSION_ID,
        "progress": {"phase": "merging", "status": "running"},
    }


# ---------- 取消路径:CancelledError 一律不发 failed(09-04 R3) ----------


def _failed_progress(bus: _RecordingBus) -> list[WorkflowProgressInfo]:
    return [p for p in _progress(bus) if p.status is _FAILED]


async def test_sequential_member_cancel_emits_no_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    """Sequential 成员执行被取消:重抛 CancelledError,进度中只有该成员的 running,没有 failed。"""
    _Harness(monkeypatch, _CONFIGS, cancelling={"wf-分析师"})
    bus = _RecordingBus()
    orchestrator = SequentialOrchestrator(**_deps(_members(1, 2), bus))

    with pytest.raises(asyncio.CancelledError):
        await orchestrator.run(_QUESTION)

    assert _failed_progress(bus) == []
    assert [(p.phase, p.status, p.agent_id) for p in _progress(bus)] == [(_MEMBER, _RUNNING, 1)]


async def test_parallel_member_cancel_emits_no_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    """Parallel 某成员被取消:gather 收集后重抛 CancelledError,零条 failed、零条 merging。"""
    _Harness(monkeypatch, _CONFIGS, cancelling={"wf-审稿人"})
    llm = _FakeLLM()
    bus = _RecordingBus()
    orchestrator = ParallelOrchestrator(llm=llm, **_deps(_members(1, 2), bus))

    with pytest.raises(asyncio.CancelledError):
        await orchestrator.run(_QUESTION)

    assert _failed_progress(bus) == []
    assert _progress_of(bus, _MEMBER, 2) == [_RUNNING]
    assert _progress_of(bus, _MERGING) == []
    assert llm.stream_prompts == []


async def test_parallel_merge_cancel_emits_no_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    """Parallel 汇总 LLM 调用被取消:重抛 CancelledError,merging 只有 running,没有 failed / done。"""
    _Harness(monkeypatch, _CONFIGS)
    llm = _FakeLLM()
    llm.cancel_stream = True
    bus = _RecordingBus()
    orchestrator = ParallelOrchestrator(llm=llm, **_deps(_members(1, 2), bus))

    with pytest.raises(asyncio.CancelledError):
        await orchestrator.run(_QUESTION)

    assert _failed_progress(bus) == []
    assert _progress_of(bus, _MEMBER, 1) == [_RUNNING, _DONE]
    assert _progress_of(bus, _MEMBER, 2) == [_RUNNING, _DONE]
    assert _progress_of(bus, _MERGING) == [_RUNNING]


async def test_routing_decision_cancel_emits_no_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    """Routing 决策 LLM 调用被取消:重抛 CancelledError,routing 只有 running,零条 member。"""
    harness = _Harness(monkeypatch, _CONFIGS)
    llm = _FakeLLM(choice=1)
    llm.cancel_structured = True
    bus = _RecordingBus()
    orchestrator = LlmRoutingOrchestrator(llm=llm, **_deps(_members(1, 2), bus))

    with pytest.raises(asyncio.CancelledError):
        await orchestrator.run(_QUESTION)

    assert _failed_progress(bus) == []
    assert [(p.phase, p.status) for p in _progress(bus)] == [(_ROUTING, _RUNNING)]
    assert harness.calls == []


# ---------- 发消息入口(AC8 / AC9) ----------


@dataclass
class _FakeSession:
    id: int = _SESSION_ID
    lifecycle: str = "active"
    agent_id: int | None = None
    workflow_id: int | None = None
    team_definition_id: int | None = None
    user_id: int = _USER_ID
    workspace_id: int = _WORKSPACE_ID


@dataclass
class _FakeSessionRepo:
    """只覆盖准入取会话一步用到的仓储方法。"""

    session: _FakeSession | None = None
    created: list[dict[str, Any]] = field(default_factory=list)

    def get(self, session_id: int) -> _FakeSession | None:
        return self.session

    def get_for_update(self, session_id: int) -> _FakeSession | None:
        return self.session

    def create(self, **fields: Any) -> _FakeSession:
        self.created.append(fields)
        self.session = _FakeSession(
            id=100,
            agent_id=fields["agent_id"],
            workflow_id=fields["workflow_id"],
        )
        return self.session


def _session_service(repo: _FakeSessionRepo) -> SessionService:
    service = SessionService.__new__(SessionService)
    service.db = object()
    service.repo = repo
    # 模型选项规则独立覆盖，本组仅验证既有工作流锁定与编排入口。
    service.apply_model_options = Mock()
    return service


def _prepare(service: SessionService, session_id: int | None, *args: Any, **kwargs: Any) -> Any:
    """准入的取会话与校验一步（入队握手之前）：不加会话行锁、不改状态。"""
    content, user_id, workspace_id = args
    return service._session_for_message(
        session_id,
        content,
        user_id,
        workspace_id,
        kwargs.get("agent_id"),
        kwargs.get("workflow_id"),
        kwargs.get("team_definition_id"),
    )


def _install_domain_fakes(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    """替换准入里局部导入的 WorkflowService / AgentDefinitionService,记录复检调用。"""
    calls = SimpleNamespace(workflow=[], agent=[])

    class _FakeWorkflowService:
        def __init__(self, db: object) -> None:
            pass

        def require_runnable(self, workflow_id: int, workspace_id: int) -> object:
            calls.workflow.append(workflow_id)
            return SimpleNamespace(id=workflow_id)

    class _FakeAgentDefinitionService:
        def __init__(self, db: object) -> None:
            pass

        def require_runnable(self, agent_id: int, workspace_id: int) -> object:
            calls.agent.append(agent_id)
            return SimpleNamespace(id=agent_id)

    monkeypatch.setattr("workflow.service.WorkflowService", _FakeWorkflowService)
    monkeypatch.setattr("agent.service.AgentDefinitionService", _FakeAgentDefinitionService)
    return calls


async def test_prepare_new_session_with_workflow_checks_and_locks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC8①:首轮带 workflow_id 新建会话时先复检 Workflow 可运行,并把 workflow_id 写入会话。"""
    calls = _install_domain_fakes(monkeypatch)
    repo = _FakeSessionRepo()
    service = _session_service(repo)

    session = _prepare(service,
        None, _QUESTION, _USER_ID, _WORKSPACE_ID, workflow_id=_WORKFLOW_ID
    )

    assert calls.workflow == [_WORKFLOW_ID]
    assert calls.agent == []
    assert repo.created[0]["workflow_id"] == _WORKFLOW_ID
    assert repo.created[0]["agent_id"] is None
    assert session.workflow_id == _WORKFLOW_ID
    assert session.lifecycle == "active"


async def test_prepare_existing_workflow_session_rechecks_without_workflow_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC8②:第二轮只带 session_id,仍按会话锁定的 workflow 复检,不静默降级。"""
    calls = _install_domain_fakes(monkeypatch)
    repo = _FakeSessionRepo(session=_FakeSession(workflow_id=_WORKFLOW_ID))
    service = _session_service(repo)

    session = _prepare(service, _SESSION_ID, _QUESTION, _USER_ID, _WORKSPACE_ID)

    assert calls.workflow == [_WORKFLOW_ID]
    assert session is repo.session


def test_effective_workflow_id_falls_back_to_locked_session() -> None:
    """AC8②(API 判据):请求体不带 workflow_id 时取会话锁定值;带时以请求体为准;都无则 None。"""
    locked = _FakeSession(workflow_id=_WORKFLOW_ID)
    assert SessionService.resolve_effective_workflow_id(None, locked) == _WORKFLOW_ID
    assert SessionService.resolve_effective_workflow_id(_WORKFLOW_ID, None) == _WORKFLOW_ID
    assert SessionService.resolve_effective_workflow_id(None, _FakeSession()) is None
    assert SessionService.resolve_effective_workflow_id(None, None) is None


async def test_prepare_plain_agent_request_never_touches_workflow(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC8③:不带 workflow_id 且会话无 workflow 的请求,不触发任何 WorkflowService 调用。"""
    calls = _install_domain_fakes(monkeypatch)
    repo = _FakeSessionRepo(session=_FakeSession(agent_id=3))
    service = _session_service(repo)

    _prepare(service, _SESSION_ID, _QUESTION, _USER_ID, _WORKSPACE_ID, agent_id=3)
    _prepare(_session_service(_FakeSessionRepo()),
        None, _QUESTION, _USER_ID, _WORKSPACE_ID
    )

    assert calls.workflow == []
    assert calls.agent == [3]


async def test_prepare_rejects_agent_and_workflow_together(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC9:workflow_id 与 agent_id 同时传入被拒绝,且不进入任何域校验。"""
    calls = _install_domain_fakes(monkeypatch)
    service = _session_service(_FakeSessionRepo())

    with pytest.raises(AgentException) as exc_info:
        _prepare(service,
            None, _QUESTION, _USER_ID, _WORKSPACE_ID, agent_id=1, workflow_id=_WORKFLOW_ID
        )

    assert exc_info.value.message == "同一次请求不能同时指定Agent和Workflow"
    assert exc_info.value.status_code == 400
    assert calls.workflow == [] and calls.agent == []


async def test_prepare_rejects_switching_workflow_on_existing_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC9:已锁定 Workflow 的会话再传不同 workflow_id 返回 409;锁定 Agent 的会话传 workflow_id 同样 409。"""
    _install_domain_fakes(monkeypatch)
    locked_workflow = _session_service(_FakeSessionRepo(session=_FakeSession(workflow_id=5)))
    locked_agent = _session_service(_FakeSessionRepo(session=_FakeSession(agent_id=3)))

    for service in (locked_workflow, locked_agent):
        with pytest.raises(AgentException) as exc_info:
            _prepare(service,
                _SESSION_ID, _QUESTION, _USER_ID, _WORKSPACE_ID, workflow_id=_WORKFLOW_ID
            )
        assert exc_info.value.status_code == 409
        assert exc_info.value.message == "已有会话不能切换Workflow"


# ---------- send_message 分发(AC8,API 层) ----------


class _FakeRuntimeFactory:
    """替身 AgentRuntime / WorkflowRuntime:记录构造与 start 入参,返回执行句柄。"""

    def __init__(self) -> None:
        self.constructed = 0
        self.run_kwargs: list[dict[str, Any]] = []
        factory = self

        class _Runtime:
            def __init__(self, db: object, user_id: int, workspace_id: int) -> None:
                factory.constructed += 1

            async def start(self, session_id: int | None, content: str, **kwargs: Any):
                factory.run_kwargs.append(kwargs)
                return SimpleNamespace(turn_id=uuid4(), session_id=_SESSION_ID)

        self.cls = _Runtime


def _install_api_fakes(
    monkeypatch: pytest.MonkeyPatch,
    session: _FakeSession | None,
) -> tuple[_FakeRuntimeFactory, _FakeRuntimeFactory, list[int]]:
    """替换 get_agent_service 装配用的两个运行时，以及 session.api 内的 SessionService 与 WorkflowService。"""
    workflow_rt = _FakeRuntimeFactory()
    agent_rt = _FakeRuntimeFactory()
    workflow_checks: list[int] = []

    class _FakeSessionService:
        def __init__(self, db: object) -> None:
            pass

        def require_write_access(self, session_id: int, user_id: int, ws: int):
            return session

        resolve_effective_workflow_id = staticmethod(SessionService.resolve_effective_workflow_id)

    class _FakeWorkflowService:
        def __init__(self, db: object) -> None:
            pass

        def require_runnable(self, workflow_id: int, workspace_id: int) -> object:
            workflow_checks.append(workflow_id)
            return SimpleNamespace(id=workflow_id)

    async def _fake_follow(handle: Any, read: Any):
        yield {"type": "run_started", "turn_id": str(handle.turn_id)}

    monkeypatch.setattr(session_api, "follow_execution", _fake_follow)
    install_runtime_classes(monkeypatch, agent=agent_rt.cls, workflow=workflow_rt.cls)
    # 发言的前置校验是 session 域的读脚本，按名替换它用到的两个服务。
    monkeypatch.setattr(session_service_module, "SessionService", _FakeSessionService)
    monkeypatch.setattr(workflow_service_module, "WorkflowService", _FakeWorkflowService)
    return workflow_rt, agent_rt, workflow_checks


async def _call_send_message(payload: SessionSendMessageRequest) -> list[str]:
    """经真实的 get_agent_service 装配后直接调用路由函数,抽干 SSE 生成器,返回各帧文本。"""
    db, user = RunSyncSession(), SimpleNamespace(id=_USER_ID)
    requests: Any = object()
    agent_service = await api_deps.get_agent_service(requests, user, _WORKSPACE_ID)  # type: ignore[arg-type]
    response = await session_api.send_message(
        payload,
        ScriptGateway(db),  # type: ignore[arg-type]
        user,  # type: ignore[arg-type]
        _WORKSPACE_ID,
        agent_service,
    )
    return [chunk async for chunk in response.body_iterator]


async def test_send_message_first_round_with_workflow_dispatches_workflow_runtime(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC8①:首轮带 workflow_id → 前置复检 Workflow、构造 WorkflowRuntime,AgentRuntime 不构造。"""
    workflow_rt, agent_rt, checks = _install_api_fakes(monkeypatch, session=None)

    frames = await _call_send_message(
        SessionSendMessageRequest(content=_QUESTION, workflow_id=_WORKFLOW_ID)
    )

    assert checks == [_WORKFLOW_ID]
    assert workflow_rt.constructed == 1 and agent_rt.constructed == 0
    assert workflow_rt.run_kwargs == [{"workflow_id": _WORKFLOW_ID}]
    assert len(frames) == 1 and frames[0].startswith("data: ")


async def test_send_message_second_round_without_workflow_id_still_dispatches_workflow(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC8②:第二轮只带 session_id,会话已锁定 workflow → 仍走 WorkflowRuntime(防静默降级)。"""
    locked = _FakeSession(workflow_id=_WORKFLOW_ID)
    workflow_rt, agent_rt, checks = _install_api_fakes(monkeypatch, session=locked)

    await _call_send_message(SessionSendMessageRequest(session_id=_SESSION_ID, content=_QUESTION))

    assert workflow_rt.constructed == 1 and agent_rt.constructed == 0
    assert workflow_rt.run_kwargs == [{"workflow_id": _WORKFLOW_ID}]
    # 已有会话不再前置复检,复检由 Service 的准入负责。
    assert checks == []


async def test_send_message_plain_agent_request_dispatches_agent_runtime(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC8③:纯 Agent 请求 → AgentRuntime,WorkflowRuntime 不构造,WorkflowService 零调用。"""
    workflow_rt, agent_rt, checks = _install_api_fakes(
        monkeypatch, session=_FakeSession(agent_id=3)
    )

    await _call_send_message(
        SessionSendMessageRequest(session_id=_SESSION_ID, agent_id=3, content=_QUESTION)
    )

    assert agent_rt.constructed == 1 and workflow_rt.constructed == 0
    assert agent_rt.run_kwargs == [{"agent_id": 3}]
    assert checks == []


async def test_send_message_rejects_workflow_switch_and_mixing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC9(API 层):锁定 Agent 的会话带 workflow_id → 409;agent_id 与 workflow_id 同传 → 拒绝。"""
    workflow_rt, agent_rt, _ = _install_api_fakes(monkeypatch, session=_FakeSession(agent_id=3))

    with pytest.raises(AgentException) as switch_exc:
        await _call_send_message(
            SessionSendMessageRequest(
                session_id=_SESSION_ID, workflow_id=_WORKFLOW_ID, content=_QUESTION
            )
        )
    with pytest.raises(AgentException) as mix_exc:
        await _call_send_message(
            SessionSendMessageRequest(agent_id=1, workflow_id=_WORKFLOW_ID, content=_QUESTION)
        )

    assert switch_exc.value.status_code == 409
    assert (mix_exc.value.status_code, mix_exc.value.message) == (
        400,
        "同一次请求不能同时指定Agent和Workflow",
    )
    assert workflow_rt.constructed == 0 and agent_rt.constructed == 0


# ---------- WorkflowRuntime.start / _produce(准入、生命周期与失败终态) ----------


@dataclass
class _FakeTurn:
    id: Any = field(default_factory=uuid4)
    status: str = "running"


class _FakeRequests:
    """请求网关替身:准入前的读交回会话冻结的模型选项;入队写记下目标与发言,网关提交之后交出唤醒提示。"""

    def __init__(self) -> None:
        self.turn = _FakeTurn()
        self.log: list[str] = []
        self.targets: list[Any] = []
        self.messages: list[tuple[str, Any]] = []
        self.hinted: list[WakeHint] = []

    async def read(self, script: Any, /, *args: Any) -> Any:
        assert script.__name__ == "preview_message"
        self.log.append("preview")
        options = ModelOptionsView(_WORKSPACE_ID, _USER_ID, "standard", "fast", None, {})
        return MessagePreview(session=None, options=options)

    async def write(self, fence: Any, script: Any, /, *args: Any) -> Any:
        assert fence is None and script.__name__ == "admit_message"
        target, content, additional_context = args
        assert additional_context is None, "Workflow 会话不执行 UserPromptSubmit"
        self.log.append("admit")
        self.targets.append(target)
        self.messages.append(("user", content))
        self.hinted.append(WakeHint("turn", self.turn.id))
        return Admitted(
            session_id=_SESSION_ID, turn_id=self.turn.id, start_offset=0, input_id=None
        )


def _make_runtime(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[WorkflowRuntime, _FakeRequests]:
    """构造带替身依赖的 WorkflowRuntime(请求路径用)。"""
    requests = _FakeRequests()
    runtime = make_workflow_runtime(requests, user_id=_USER_ID, workspace_id=_WORKSPACE_ID)
    runtime.bus = _RecordingBus()  # type: ignore[assignment]
    # 模型解析器由组装根注入;准入阶段只验证配置,这里换成不查库的替身。
    resolve = AsyncMock(return_value=None)

    async def _for_session(session: Any, scenario: str) -> None:
        requests.log.append(f"model:{scenario}")
        await resolve(session, scenario)

    runtime.models = SimpleNamespace(for_session=_for_session)
    return runtime, requests


async def test_runtime_start_commits_admission_then_hints_scheduler(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """准入:读脚本校验 → 事务之外校验模型配置 → 写脚本入队建 queued 回合,网关提交之后把唤醒提示交给调度器;
    不在请求里启动执行。"""
    runtime, requests = _make_runtime(monkeypatch)
    launched: list[dict[str, Any]] = []

    async def _fake_launch(**kwargs: Any) -> Any:
        launched.append(kwargs)

    monkeypatch.setattr("runtime.workflow.launch_turn_execution", _fake_launch)

    handle = await runtime.start(None, _QUESTION, workflow_id=_WORKFLOW_ID)

    assert requests.log == ["preview", "model:workflow", "admit"]
    ((target,),) = [requests.targets]
    assert (target.session_id, target.workflow_id, target.model_options) == (
        None,
        _WORKFLOW_ID,
        None,
    )
    assert requests.messages == [("user", _QUESTION)]
    assert requests.hinted == [WakeHint("turn", requests.turn.id)]
    assert launched == []
    assert (handle.turn_id, handle.input_id) == (requests.turn.id, None)


# ---------- WorkflowRuntime 执行体(工作单元网关、逐步落库与续跑) ----------


_PLAN = WorkflowPlan(mode=WorkflowMode.SEQUENTIAL, members=_members(1, 2))


class _MemoryWorkflow:
    """内存现场上的 Workflow 回合:会话、起始发言与认领;执行体经内存工作单元读写。"""

    def __init__(self) -> None:
        self.store = InMemorySessionStore()
        self.store.create_session(_SESSION_ID, workspace_id=_WORKSPACE_ID, user_id=_USER_ID)
        self.store.sessions[_SESSION_ID].workflow_id = _WORKFLOW_ID
        self.bus = _RecordingBus()
        self.uow = InMemoryUnitOfWork(self.store, bus=self.bus, workflows={_WORKFLOW_ID: _PLAN})

    async def claim(self, *, fresh: bool = True, attempt: int = 1) -> TurnClaim:
        admission = await self.store.admit_message(
            _SESSION_ID, _QUESTION, _USER_ID, _WORKSPACE_ID, workflow_id=_WORKFLOW_ID
        )
        await self.store.claim_turn_lease(admission.turn_id, "owner-w", 30)
        return TurnClaim(
            turn_id=admission.turn_id,
            session_id=_SESSION_ID,
            user_id=_USER_ID,
            workspace_id=_WORKSPACE_ID,
            owner="owner-w",
            attempt=attempt,
            start_offset=0,
            fresh=fresh,
            workflow_id=_WORKFLOW_ID,
        )

    def runtime(self, monkeypatch: pytest.MonkeyPatch) -> WorkflowRuntime:
        runtime = make_workflow_runtime(
            self.uow, user_id=_USER_ID, workspace_id=_WORKSPACE_ID, llm=_FakeLLM()
        )
        runtime.bus = self.bus  # type: ignore[assignment]
        runtime.lease_owner = "owner-w"
        runtime.uow = self.uow  # type: ignore[assignment]
        runtime._resolve_scope = AsyncMock(  # type: ignore[method-assign]
            return_value=SimpleNamespace(faults=(), scoped=())
        )
        return runtime


async def test_runtime_produce_freezes_plan_runs_members_and_completes_in_one_write(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """后台执行成功路径:冻结计划(阶段推进到 tools)→ 成员各自是子运行 → 最终回复与完成同一个终态脚本;
    不持有数据库会话,事件同形。"""
    harness = _Harness(monkeypatch, _CONFIGS)
    workflow = _MemoryWorkflow()
    claim = await workflow.claim()
    runtime = workflow.runtime(monkeypatch)
    runtime._runners = _member_runners  # type: ignore[assignment]

    await runtime._produce(claim)

    assert harness.names() == ["wf-分析师", "wf-审稿人"]
    assert [name for name, _ in workflow.uow.writes] == [
        "freeze_workflow_plan",
        "complete_workflow_turn",
    ]
    _, terminal = workflow.uow.writes[-1]
    assert (terminal.lock, terminal.run_id) == ("terminal", claim.turn_id)
    assert workflow.store.session_messages(_SESSION_ID)[-1] == (
        "assistant",
        [{"kind": "text", "text": "wf-审稿人的结论"}],
    )
    assert workflow.store.turns[claim.turn_id].status == "completed"
    events = [event.to_dict() for event in workflow.bus.events]
    assert [event["type"] for event in events if event["type"] != "workflow_progress"] == [
        "session_ready",
        "turn_start",
        "block_start",
        "text_delta",
        "block_stop",
        "turn_end",
    ]


async def test_runtime_marks_failed_and_emits_error_on_orchestrator_exception(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """失败路径:编排器抛 AgentException → 终态脚本把回合与会话标 failed,error 事件带中文消息。"""
    _Harness(monkeypatch, _CONFIGS, failing={"wf-分析师"})
    workflow = _MemoryWorkflow()
    claim = await workflow.claim()
    runtime = workflow.runtime(monkeypatch)
    runtime._runners = _member_runners  # type: ignore[assignment]

    await runtime._produce(claim)

    assert [name for name, _ in workflow.uow.writes][-1] == "end_workflow_turn"
    assert workflow.store.turns[claim.turn_id].status == "failed"
    assert await workflow.store.status_of(_SESSION_ID) == "failed"
    events = [event.to_dict() for event in workflow.bus.events]
    error_events = [event for event in events if event["type"] == "error"]
    assert len(error_events) == 1
    assert error_events[0]["error"]["message"] == "顺序编排已中止：Workflow成员执行失败"
    assert error_events[0]["error"]["code"] == "WORKFLOW_RUN_FAILED"
    assert events[-1]["type"] == "error"


async def test_runtime_resume_announces_and_skips_completed_members(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """续跑:先发 run_resumed;计划已冻结、第一个成员已完成时直接取回它的报告,只执行第二个成员。"""
    harness = _Harness(monkeypatch, _CONFIGS)
    workflow = _MemoryWorkflow()
    claim = await workflow.claim(fresh=False, attempt=2)
    workflow.uow.workflow_plans[claim.turn_id] = _PLAN
    first = await workflow.uow._w_open_subagent_run(
        SubAgentRunStart(
            _SESSION_ID, "wf-分析师", _QUESTION, 1, member_call(claim.turn_id, 1), "分析师"
        )
    )
    await workflow.uow._w_finish_subagent_run(first.value, "已落库的结论", None, 7)
    runtime = workflow.runtime(monkeypatch)
    runtime._runners = _member_runners  # type: ignore[assignment]

    await runtime._produce(claim)

    assert harness.names() == ["wf-审稿人"]
    assert "已落库的结论" in harness.calls[0].prompt
    events = [event.to_dict() for event in workflow.bus.events]
    assert events[1]["type"] == "run_resumed" and events[1]["attempt"] == 2
    assert "freeze_workflow_plan" not in [name for name, _ in workflow.uow.writes]
    assert workflow.store.turns[claim.turn_id].status == "completed"


async def test_runtime_rejects_interaction_claim() -> None:
    """Workflow 不挂起:认领到人工交互已决定的回合属数据错误,不启动执行。"""
    runtime = make_workflow_runtime(object(), user_id=_USER_ID, workspace_id=_WORKSPACE_ID)
    claim = TurnClaim(
        turn_id=uuid4(),
        session_id=_SESSION_ID,
        user_id=_USER_ID,
        workspace_id=_WORKSPACE_ID,
        owner="owner-w",
        attempt=1,
        start_offset=0,
        interaction=True,
        workflow_id=_WORKFLOW_ID,
    )

    with pytest.raises(AgentException, match="不会挂起"):
        await runtime.launch_turn(claim)


# ---------- 编排逐步落库与续跑(§13.1) ----------


def _state(status: str, report: str | None = None, *, unsafe: bool = False) -> ParentCallState:
    return ParentCallState(
        status=status, report=report, member_name="wf-成员", unsafe_effects=unsafe
    )


async def test_routing_records_decision_before_running_member(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """路由的模型调用在脚本之外,决策随后一次写落库(带回合围栏),之后才发 routing/done、执行选中的成员。"""
    harness = _Harness(monkeypatch, _CONFIGS)
    llm = _FakeLLM(choice=2)
    bus = _RecordingBus()
    deps = _deps(_members(1, 2), bus)

    await LlmRoutingOrchestrator(llm=llm, **deps).run(_QUESTION)

    assert deps["uow"].writes == [
        ("record_workflow_route", deps["fence"], (deps["turn_id"], 2, None))
    ]
    assert harness.names() == ["wf-审稿人"]


async def test_routing_resumes_with_recorded_decision_without_rerouting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """续跑时路由决策已落库:不再调路由模型、不重写决策,直接执行选中的成员;成员已完成则取回报告。"""
    harness = _Harness(monkeypatch, _CONFIGS)
    llm = _FakeLLM(choice=1)
    plan = WorkflowPlan(mode=WorkflowMode.LLM_ROUTING, members=_members(1, 2), routed_agent_id=2)
    deps = _deps(_members(1, 2), plan=plan)

    result = await LlmRoutingOrchestrator(llm=llm, **deps).run(_QUESTION)

    assert llm.structured_prompts == [] and deps["uow"].writes == []
    assert harness.names() == ["wf-审稿人"] and result.text == "wf-审稿人的结论"

    done = _deps(
        _members(1, 2),
        plan=plan,
        progress={member_call(uuid4(), 2).tool_use_id: _state("succeeded", "已落库的报告")},
    )
    resumed = await LlmRoutingOrchestrator(llm=llm, **done).run(_QUESTION)

    assert harness.names() == ["wf-审稿人"] and resumed.text == "已落库的报告"


async def test_parallel_resumes_only_unfinished_members_and_keeps_failed_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """续跑并行编排:已成功的成员取回报告、不重跑;已失败的照旧不参与汇总;只派发没跑完的成员,
    汇总输入按计划顺序落库。"""
    harness = _Harness(monkeypatch, _CONFIGS)
    llm = _FakeLLM()
    progress = {
        "member:1": _state("succeeded", "分析师已落库"),
        "member:2": _state("failed"),
        "member:3": _state("running"),
    }
    deps = _deps(_members(1, 2, 3), progress=progress)

    await ParallelOrchestrator(llm=llm, **deps).run(_QUESTION)

    assert harness.names() == ["wf-总结者"]
    assert deps["uow"].writes == [
        ("record_workflow_merge", deps["fence"], (deps["turn_id"], (1, 3), None))
    ]
    assert "分析师已落库" in llm.stream_prompts[0] and "wf-总结者的结论" in llm.stream_prompts[0]


async def test_parallel_resumes_from_recorded_merge_inputs(monkeypatch: pytest.MonkeyPatch) -> None:
    """汇总输入已落库:不再派发任何成员,用已落库的报告直接汇总。"""
    harness = _Harness(monkeypatch, _CONFIGS)
    llm = _FakeLLM()
    plan = WorkflowPlan(
        mode=WorkflowMode.PARALLEL, members=_members(1, 2), merge_agent_ids=(2,)
    )
    progress = {"member:1": _state("failed"), "member:2": _state("succeeded", "审稿已落库")}
    deps = _deps(_members(1, 2), plan=plan, progress=progress)

    await ParallelOrchestrator(llm=llm, **deps).run(_QUESTION)

    assert harness.calls == [] and deps["uow"].writes == []
    assert "审稿已落库" in llm.stream_prompts[0] and "分析师" not in llm.stream_prompts[0]


async def test_in_progress_member_with_unsafe_effects_needs_attention(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """进行中的成员按 Agent 工具的对账规则:账本里有 safe 以外的已执行效果时不重跑,抛 WorkflowNeedsAttention。"""
    harness = _Harness(monkeypatch, _CONFIGS)
    progress = {
        "member:1": _state("succeeded", "第一步"),
        "member:2": _state("running", unsafe=True),
    }

    with pytest.raises(WorkflowNeedsAttention) as exc_info:
        await SequentialOrchestrator(**_deps(_members(1, 2, 3), progress=progress)).run(_QUESTION)

    assert exc_info.value.member.agent_id == 2
    assert harness.calls == []


async def test_sequential_resume_aborts_on_member_that_already_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """顺序编排续跑时某成员已失败(上次执行在写终态之前中断):照旧中止,不重跑它,后续成员不执行。"""
    harness = _Harness(monkeypatch, _CONFIGS)
    progress = {"member:1": _state("succeeded", "第一步"), "member:2": _state("failed")}

    with pytest.raises(AgentException, match="顺序编排已中止"):
        await SequentialOrchestrator(**_deps(_members(1, 2, 3), progress=progress)).run(_QUESTION)

    assert harness.calls == []
