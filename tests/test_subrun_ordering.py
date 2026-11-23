"""子运行帧与父卡帧的先后（D9，docs/stream-attribution-design.md 3.3、3.5、4.1～4.3、15.1 第 3 条）。

父卡帧（Agent 工具的主线 tool_use、Workflow 成员的 running 进度）先于挂在它下面的任何 subagent_event；父卡收尾帧
（主线 tool_result、成员的 done / failed）存在时，子运行自己的 turn_end 或 error 先于它。parent_id 等于父卡上的键：
Agent 子代理为主线 tool_use 的 tool.id（模型给出重复 ID、被装配器改写时跟着改写后的值走），成员为成员卡的 member_id。
reducer 不另加「父卡收尾即收口」的补偿规则，这里守住发出端。

lead 回合与 Workflow 回合都经组装根的工厂装配（tests/fixtures/harness_factory.py）：子运行由真实的启动器与运行器执行，
模型解析器与记忆 Provider 在组装根上换成替身；事务脚本由内存工作单元解释到内存现场上，事件出口是按序记下帧的替身，
帧的先后即 sequence 的先后（总线按 emit 的先后分配 sequence）。不连库、不调真实模型。
"""

import asyncio
from collections.abc import AsyncIterator, Callable
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import UUID

import pytest

from agent.service import AgentRuntimeConfig
from core.errors import AgentException
from core.events import BlockType, ToolInfo
from harness.app.memory_port import MemoryProvider
from harness.app.ports import (
    ModelEventKind,
    ModelStreamEvent,
    ModelTurnResult,
    ResolvedModel,
    ToolCallReviewer,
)
from harness.domain.memory import MemoryRecall, MemoryWriteTicket, TurnRef
from harness.domain.messages import ToolCall
from harness.domain.review import Decision, ReviewRequest
from hooks import HookRegistry
from runtime import agent as agent_module
from runtime import lead as lead_module
from runtime.turn_config import TurnConfiguration
from session.service import ModelOptionsView, TurnClaim
from skill.service import SkillService
from tests.fixtures.harness_factory import (
    bind_test_execution,
    harness_for_tests,
    install_unit_of_work,
    make_agent_runtime,
    make_workflow_runtime,
)
from tests.fixtures.in_memory_session_store import InMemorySessionStore
from tests.fixtures.in_memory_uow import InMemoryUnitOfWork
from tools import actions as tool_actions
from workflow.models import WorkflowMode
from workflow.service import WorkflowPlan, WorkflowPlanMember

pytestmark = pytest.mark.anyio

_SESSION_ID = 7
_USER_ID = 3
_WORKSPACE_ID = 2
_WORKFLOW_ID = 9
_OWNER = "owner-ordering"
_QUESTION = "帮我看看这个方案"


# ---------- 替身 ----------


class _RecordingBus:
    """父执行的事件出口替身：按 emit 的先后记下线路帧；没有事件流，落库水位为空。"""

    folded_offset = None

    def __init__(self) -> None:
        self.frames: list[dict[str, Any]] = []

    async def emit(self, event: Any) -> dict[str, Any]:
        self.frames.append(event.to_dict())
        return {}

    async def reserve(self) -> None:
        return None

    async def release(self, offset: Any) -> None:
        return None


class _Uow(InMemoryUnitOfWork):
    """内存工作单元，补上子运行与 Workflow 编排要读的两个脚本：会话冻结的模型选项、成员运行配置。"""

    def __init__(self, store: InMemorySessionStore, bus: _RecordingBus, **kwargs: Any) -> None:
        super().__init__(store, bus=bus, **kwargs)
        self.configs: dict[int, AgentRuntimeConfig] = {}
        self.disabled: set[int] = set()

    async def _r_read_session_options(self, session_id: int) -> ModelOptionsView:
        view = await self._session_view(session_id)
        return ModelOptionsView(
            workspace_id=view.workspace_id,
            user_id=view.user_id,
            mode_slug=view.mode_slug,
            thinking_effort=view.thinking_effort,
            model_provider_id=view.model_provider_id,
            extra=dict(view.extra),
        )

    async def _r_read_runtime_config(self, workspace_id: int, agent_id: int) -> AgentRuntimeConfig:
        if agent_id in self.disabled:
            raise AgentException.message("Agent已停用", {"agent_id": agent_id}, status_code=409)
        return self.configs[agent_id]


class _ScriptedLLM:
    """模型替身：像真实客户端一样先流出块事件（文本、tool_use）再给终局结果，脚本里的异常在开流之前抛出。

    reply 按调用的 Context 给出这一步（子运行之间共用一个客户端，按系统指令区分成员）；块事件之间让出一次，
    并行成员的帧因此交错。
    """

    provider = "anthropic"
    model = "claude-ordering"

    def __init__(self, reply: Callable[[Any], ModelTurnResult | Exception]) -> None:
        self._reply = reply

    async def stream(self, context: Any, settings: Any) -> AsyncIterator[ModelStreamEvent]:
        step = self._reply(context)
        if isinstance(step, Exception):
            raise step
        ref = 0
        if step.text:
            yield ModelStreamEvent(
                ModelEventKind.BLOCK_START, block_ref=ref, block_type=BlockType.TEXT
            )
            await asyncio.sleep(0)
            yield ModelStreamEvent(ModelEventKind.TEXT_DELTA, block_ref=ref, text=step.text)
            await asyncio.sleep(0)
            yield ModelStreamEvent(ModelEventKind.BLOCK_STOP, block_ref=ref)
            ref += 1
        for call in step.tool_calls:
            yield ModelStreamEvent(
                ModelEventKind.BLOCK_START, block_ref=ref, block_type=BlockType.TOOL_USE
            )
            yield ModelStreamEvent(
                ModelEventKind.TOOL_USE,
                block_ref=ref,
                tool=ToolInfo(id=call.id, name=call.tool_name, input=call.arguments),
            )
            ref += 1
        yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=step)


def _in_order(*steps: ModelTurnResult | Exception) -> Callable[[Any], ModelTurnResult | Exception]:
    remaining = list(steps)
    return lambda context: remaining.pop(0)


class _FixedResolver:
    """模型解析器替身：每个场景都给同一个模型客户端（子运行经它拿模型，与生产同一条路径）。"""

    def __init__(self, client: _ScriptedLLM) -> None:
        self._client = client

    async def resolve(self, *args: Any, **kwargs: Any) -> ResolvedModel:
        return ResolvedModel.from_client(self._client)  # type: ignore[arg-type]


class _NoMemory(MemoryProvider):
    """记忆替身：不召回、不继承、不写入。"""

    async def recall(self, turn: TurnRef, fence: Any) -> MemoryRecall | None:
        return None

    async def inherited(self, turn: TurnRef) -> MemoryRecall | None:
        return None

    def on_turn_completed(self, db: Any, turn: TurnRef) -> MemoryWriteTicket | None:
        return None

    async def after_commit(self, ticket: MemoryWriteTicket) -> None:
        return None


class _AllowAll(ToolCallReviewer):
    """lead 的审核员替身：一律放行，审核规则链由 tool_review 黄金测试覆盖。"""

    async def review(self, call: ToolCall, request: ReviewRequest) -> Decision:
        return Decision.allow(call.arguments, source="test")


def _harness(sub_llm: _ScriptedLLM) -> Any:
    """测试默认装配，模型解析器与记忆 Provider 换成替身（Harness 字段级替换，与接外部实现同一个口子）。"""
    return harness_for_tests(
        models=lambda read: _FixedResolver(sub_llm),
        memory=lambda uow, detached, models: _NoMemory(),
    )


# ---------- 帧的查找 ----------


def _index(frames: list[dict[str, Any]], match: Callable[[dict[str, Any]], bool]) -> int:
    (position,) = [i for i, frame in enumerate(frames) if match(frame)]
    return position


def _sub_positions(frames: list[dict[str, Any]], parent_id: str) -> list[int]:
    return [
        i
        for i, frame in enumerate(frames)
        if frame["type"] == "subagent_event" and frame["parent_id"] == parent_id
    ]


def _sub_terminal(frames: list[dict[str, Any]], parent_id: str) -> tuple[int, dict[str, Any]]:
    """挂在这个父卡下的子运行的终止帧（turn_end 或 error，恰好一个）。"""
    (found,) = [
        (i, frame)
        for i, frame in enumerate(frames)
        if frame["type"] == "subagent_event"
        and frame["parent_id"] == parent_id
        and frame["sub_type"] in ("turn_end", "error")
    ]
    return found


# ---------- lead 回合：Agent 工具 ----------


_EXPLORE_REPORT = "共 12 处"


def _agent_call(tool_use_id: str, prompt: str) -> ToolCall:
    return ToolCall(
        id=tool_use_id, tool_name="Agent", arguments={"agent_type": "Explore", "prompt": prompt}
    )


async def _run_lead(
    monkeypatch: pytest.MonkeyPatch,
    lead: list[ModelTurnResult],
    sub_llm: _ScriptedLLM,
) -> _RecordingBus:
    """跑一个 lead 回合（准入之后的后台执行体）：Agent 工具经真实网关、启动器与子代理运行器执行。"""

    async def _configure(
        read: Any,
        session: Any,
        *,
        injected: Any,
        tools: Any,
        subagents: Any,
        binding: Any,
        **_: Any,
    ) -> TurnConfiguration:
        return TurnConfiguration.for_lead(
            binding, tools=tools, subagents=subagents, model=ResolvedModel.from_client(injected)
        )

    monkeypatch.setattr(agent_module, "configure_turn", _configure)
    monkeypatch.setattr(lead_module, "get_hook_registry", HookRegistry)
    monkeypatch.setattr(tool_actions, "get_hook_registry", HookRegistry)
    monkeypatch.setattr(SkillService, "get_catalog", Mock(return_value=""))
    store = InMemorySessionStore()
    store.create_session(_SESSION_ID, workspace_id=_WORKSPACE_ID, user_id=_USER_ID)
    admission = await store.admit_message(_SESSION_ID, _QUESTION, _USER_ID, _WORKSPACE_ID)
    await store.claim_turn_lease(admission.turn_id, _OWNER, 30)
    bus = _RecordingBus()
    uow = _Uow(store, bus)
    # 子代理运行器经组装根按父执行的事件出口构造网关：换成同一个内存现场。
    install_unit_of_work(monkeypatch, lambda _bus: uow)
    runtime = make_agent_runtime(
        uow,
        user_id=_USER_ID,
        workspace_id=_WORKSPACE_ID,
        harness=_harness(sub_llm),
        llm=_ScriptedLLM(_in_order(*lead)),
        reviewer=_AllowAll(),
        memory=_NoMemory(),
    )
    bind_test_execution(runtime, uow, bus, _OWNER)
    await runtime._produce(_SESSION_ID, admission.turn_id)
    return bus


async def test_agent_tool_card_precedes_subagent_events_and_result_follows_turn_end(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """一次响应里两个 Agent 调用给了同一个 ID：第二个被改写，各自的子运行挂在自己的父卡上；父卡 tool_use 先于
    子运行的任何帧，子运行的 turn_end 先于父卡的 tool_result，之后不再有这个子运行的帧。"""
    lead = [
        ModelTurnResult(
            text="我派两个子代理去查",
            tool_calls=[_agent_call("toolu_dup", "查读取方"), _agent_call("toolu_dup", "查写入方")],
            stop_reason="tool_use",
        ),
        ModelTurnResult(text="都查完了", stop_reason="end_turn"),
    ]
    sub_llm = _ScriptedLLM(
        lambda context: ModelTurnResult(text=_EXPLORE_REPORT, stop_reason="end_turn")
    )

    frames = (await _run_lead(monkeypatch, lead, sub_llm)).frames

    cards = [frame for frame in frames if frame["type"] == "tool_use"]
    card_ids = [card["tool"]["id"] for card in cards]
    assert card_ids == ["toolu_dup", "toolu_dup_1"]
    sub_runs = []
    for card_id, prompt in zip(card_ids, ["查读取方", "查写入方"], strict=True):
        card = _index(frames, lambda f, i=card_id: f["type"] == "tool_use" and f["tool"]["id"] == i)
        result = _index(
            frames, lambda f, i=card_id: f["type"] == "tool_result" and f["tool"]["id"] == i
        )
        positions = _sub_positions(frames, card_id)
        assert positions, f"父卡 {card_id} 下没有子运行帧"
        assert card < positions[0]
        start = frames[positions[0]]
        assert (start["sub_type"], start["agent_id"], start["agent_name"], start["task"]) == (
            "turn_start",
            None,
            "Explore",
            prompt,
        )
        end, terminal = _sub_terminal(frames, card_id)
        assert terminal["sub_type"] == "turn_end"
        assert end < result and positions[-1] == end
        assert frames[result]["tool"]["is_error"] is False
        assert {frames[i]["sub_run_id"] for i in positions} == {start["sub_run_id"]}
        sub_runs.append(start["sub_run_id"])
    assert len(set(sub_runs)) == 2
    # 子运行帧只挂在这两张父卡上，主线收尾在全部父卡收尾之后。
    assert {f["parent_id"] for f in frames if f["type"] == "subagent_event"} == set(card_ids)
    assert frames[-1]["type"] == "turn_end"


async def test_subagent_failure_error_precedes_parent_tool_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """子代理调模型失败：子运行的 error（致命）先于父卡的 tool_result（is_error），之后不再有它的帧；
    异常继续上抛，主线 error 在最后。"""
    lead = [
        ModelTurnResult(tool_calls=[_agent_call("toolu_fail", "查读取方")], stop_reason="tool_use")
    ]
    sub_llm = _ScriptedLLM(lambda context: RuntimeError("子代理模型不可用"))

    frames = (await _run_lead(monkeypatch, lead, sub_llm)).frames

    card = _index(frames, lambda f: f["type"] == "tool_use" and f["tool"]["id"] == "toolu_fail")
    result = _index(
        frames, lambda f: f["type"] == "tool_result" and f["tool"]["id"] == "toolu_fail"
    )
    positions = _sub_positions(frames, "toolu_fail")
    assert card < positions[0]
    end, terminal = _sub_terminal(frames, "toolu_fail")
    assert terminal["sub_type"] == "error"
    assert terminal["error"]["code"] == "SUBAGENT_RUN_FAILED" and terminal["error"]["fatal"] is True
    assert end < result and positions[-1] == end
    assert frames[result]["tool"]["is_error"] is True
    main_error = _index(frames, lambda f: f["type"] == "error")
    assert result < main_error
    assert "turn_end" not in [frame["type"] for frame in frames]


# ---------- Workflow 回合：成员卡 ----------


def _config(agent_id: int, name: str) -> AgentRuntimeConfig:
    return AgentRuntimeConfig(
        agent_id=agent_id,
        system_prompt=f"你是{name}",
        model_name=None,
        tool_runtime_names=(),
        skill_ids=(),
        skill_names=(),
        name=name,
        description=f"{name}的职责",
    )


_CONFIGS = {11: _config(11, "撰稿人"), 12: _config(12, "审稿人"), 13: _config(13, "校对")}


def _member_reply(failing: frozenset[str] = frozenset()) -> Callable[[Any], Any]:
    """成员按系统指令里的名字作答；failing 里的成员调模型失败。"""

    def reply(context: Any) -> ModelTurnResult | Exception:
        (name,) = [
            config.name
            for config in _CONFIGS.values()
            if config.system_prompt in context.instruction
        ]
        if name in failing:
            return RuntimeError(f"{name}的模型不可用")
        return ModelTurnResult(text=f"{name}的结论", stop_reason="end_turn")

    return reply


async def _run_workflow(
    monkeypatch: pytest.MonkeyPatch,
    mode: WorkflowMode,
    agent_ids: tuple[int, ...],
    *,
    failing: frozenset[str] = frozenset(),
    disabled: frozenset[int] = frozenset(),
) -> list[dict[str, Any]]:
    """跑一个 Workflow 回合（调度器认领之后的执行体）：成员经组装根的子代理运行器执行。"""
    plan = WorkflowPlan(
        mode=mode,
        members=tuple(
            WorkflowPlanMember(agent_id=agent_id, name=_CONFIGS[agent_id].name)
            for agent_id in agent_ids
        ),
    )
    store = InMemorySessionStore()
    store.create_session(_SESSION_ID, workspace_id=_WORKSPACE_ID, user_id=_USER_ID)
    store.sessions[_SESSION_ID].workflow_id = _WORKFLOW_ID
    bus = _RecordingBus()
    uow = _Uow(store, bus, workflows={_WORKFLOW_ID: plan})
    uow.configs = dict(_CONFIGS)
    uow.disabled = set(disabled)
    install_unit_of_work(monkeypatch, lambda _bus: uow)
    admission = await store.admit_message(
        _SESSION_ID, _QUESTION, _USER_ID, _WORKSPACE_ID, workflow_id=_WORKFLOW_ID
    )
    await store.claim_turn_lease(admission.turn_id, _OWNER, 30)
    runtime = make_workflow_runtime(
        uow,
        user_id=_USER_ID,
        workspace_id=_WORKSPACE_ID,
        harness=_harness(_ScriptedLLM(_member_reply(failing))),
        llm=_ScriptedLLM(lambda context: ModelTurnResult(text="汇总", stop_reason="end_turn")),
    )
    runtime.bus = bus  # type: ignore[assignment]
    runtime.lease_owner = _OWNER
    runtime.uow = uow  # type: ignore[assignment]
    runtime._resolve_scope = AsyncMock(  # type: ignore[method-assign]
        return_value=SimpleNamespace(faults=(), scoped=())
    )
    await runtime._produce(_claim(admission.turn_id))
    return bus.frames


def _claim(turn_id: UUID) -> TurnClaim:
    return TurnClaim(
        turn_id=turn_id,
        session_id=_SESSION_ID,
        user_id=_USER_ID,
        workspace_id=_WORKSPACE_ID,
        owner=_OWNER,
        attempt=1,
        start_offset=0,
        fresh=True,
        workflow_id=_WORKFLOW_ID,
    )


def _member_frames(frames: list[dict[str, Any]], agent_id: int) -> list[tuple[int, dict[str, Any]]]:
    """某个成员节点的进度帧（位置与 progress）。"""
    return [
        (i, frame["progress"])
        for i, frame in enumerate(frames)
        if frame["type"] == "workflow_progress"
        and frame["progress"]["phase"] == "member"
        and frame["progress"]["agent_id"] == agent_id
    ]


def _assert_member_card(
    frames: list[dict[str, Any]], agent_id: int, terminal_status: str, sub_terminal: str
) -> tuple[int, int]:
    """成员卡 running 先于挂它的子运行的任何帧；子运行的终止帧先于卡的 done / failed，之后不再有它的帧。

    返回 (running 的位置, 卡收尾的位置)。
    """
    member_id = f"member:{agent_id}"
    (running, running_progress), (closing, closing_progress) = _member_frames(frames, agent_id)
    assert (running_progress["status"], closing_progress["status"]) == ("running", terminal_status)
    assert running_progress["member_id"] == closing_progress["member_id"] == member_id
    positions = _sub_positions(frames, member_id)
    assert positions, f"成员卡 {member_id} 下没有子运行帧"
    assert running < positions[0]
    start = frames[positions[0]]
    assert (start["sub_type"], start["agent_id"], start["agent_name"]) == (
        "turn_start",
        agent_id,
        _CONFIGS[agent_id].name,
    )
    end, terminal = _sub_terminal(frames, member_id)
    assert terminal["sub_type"] == sub_terminal
    assert end < closing and positions[-1] == end
    return running, closing


async def test_sequential_member_running_precedes_events_and_terminal_follows_turn_end(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """顺序模式：每个成员卡 running → 挂它的子运行（parent_id 即 member_id）→ 子运行 turn_end → 卡 done；
    后一个成员的卡在前一个收尾之后才开始。"""
    frames = await _run_workflow(monkeypatch, WorkflowMode.SEQUENTIAL, (11, 12))

    first = _assert_member_card(frames, 11, "done", "turn_end")
    second = _assert_member_card(frames, 12, "done", "turn_end")
    assert first[1] < second[0]
    assert {f["parent_id"] for f in frames if f["type"] == "subagent_event"} == {
        "member:11",
        "member:12",
    }
    assert frames[-1]["type"] == "turn_end"


async def test_parallel_members_all_running_before_any_event_and_failed_after_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """并行模式：全部成员卡的 running 在任何子运行帧之前；失败成员的子运行 error 先于它的卡 failed，
    成功成员的 turn_end 先于它的卡 done；其余成员照常汇总。"""
    frames = await _run_workflow(
        monkeypatch, WorkflowMode.PARALLEL, (11, 12, 13), failing=frozenset({"审稿人"})
    )

    first_sub = min(i for i, frame in enumerate(frames) if frame["type"] == "subagent_event")
    runnings = [_assert_member_card(frames, 11, "done", "turn_end")[0]]
    runnings.append(_assert_member_card(frames, 12, "failed", "error")[0])
    runnings.append(_assert_member_card(frames, 13, "done", "turn_end")[0])
    assert max(runnings) < first_sub
    # 三个子运行交错写，靠 sub_run_id 区分；失败成员的 error 是致命的。
    _, error = _sub_terminal(frames, "member:12")
    assert error["error"]["code"] == "SUBAGENT_RUN_FAILED" and error["error"]["fatal"] is True
    assert len({f["sub_run_id"] for f in frames if f["type"] == "subagent_event"}) == 3
    assert frames[-1]["type"] == "turn_end"


async def test_config_failed_member_has_member_id_and_no_subagent_events(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """配置期失败（成员停用）：卡只有一条 failed，带 agent_id 与 member_id、不带 member_name，没有 running，
    也没有挂它的子运行帧；之前的成员照常完成，主线随后发 error。"""
    frames = await _run_workflow(
        monkeypatch, WorkflowMode.SEQUENTIAL, (11, 12), disabled=frozenset({12})
    )

    _assert_member_card(frames, 11, "done", "turn_end")
    ((failed, progress),) = _member_frames(frames, 12)
    assert progress == {
        "phase": "member",
        "status": "failed",
        "agent_id": 12,
        "member_id": "member:12",
    }
    assert _sub_positions(frames, "member:12") == []
    main_error = _index(frames, lambda f: f["type"] == "error")
    assert failed < main_error
    assert frames[main_error]["error"]["code"] == "WORKFLOW_RUN_FAILED"
