"""内存现场与内存工作单元：不连数据库、不打桩 SessionService，跑通主 Agent 回合。

运行时不持有数据库会话：请求路径（准入）与执行体的事务脚本都由内存工作单元（tests/fixtures/in_memory_uow.py）
解释到同一个内存现场上。第一轮「工具调用 → 回答」：断言内存里的消息序列、轮次与会话状态、每个时点的写脚本；
第二轮的历史超过阈值，触发压缩并条件写回快照；准入经请求网关建 queued 回合或注入活跃回合。
"""

from collections.abc import AsyncIterator
from dataclasses import replace
from typing import Any
from unittest.mock import Mock

import pytest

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
from harness.domain.tool import ToolOutput
from hooks import HookRegistry
from runtime import agent as agent_module
from runtime import lead as lead_module
from runtime.agent import AgentRuntime
from runtime.turn_config import TurnConfiguration
from skill.service import SkillService
from tests.fixtures.harness_factory import bind_test_execution, make_agent_runtime
from tests.fixtures.in_memory_session_store import InMemorySessionStore, MemorySnapshot
from tests.fixtures.in_memory_uow import InMemoryUnitOfWork

pytestmark = pytest.mark.anyio

_SESSION_ID = 7
_USER_ID = 3
_WORKSPACE_ID = 2
_ECHO_CALL = ToolCall(id="call-1", tool_name="echo", arguments={"text": "北京"})


class _ScriptedLLM:
    """模型替身：按脚本依次给出终局结果，记下每次请求的消息。"""

    provider = "anthropic"
    model = "claude-memory-store"

    def __init__(self, *results: ModelTurnResult) -> None:
        self._results = list(results)
        self.requests: list[Any] = []

    async def stream(self, context: Any, settings: Any) -> AsyncIterator[ModelStreamEvent]:
        self.requests.append(context)
        yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=self._results.pop(0))


class _NoMemory(MemoryProvider):
    """记忆替身：不召回、不写入，让回合只经过会话存储。"""

    async def recall(self, turn: TurnRef, fence: Any) -> MemoryRecall | None:
        return None

    async def inherited(self, turn: TurnRef) -> MemoryRecall | None:
        return None

    def on_turn_completed(self, db: Any, turn: TurnRef) -> MemoryWriteTicket | None:
        return None

    async def after_commit(self, ticket: MemoryWriteTicket) -> None:
        return None


class _AllowAll(ToolCallReviewer):
    """审核员替身：一律放行，审核规则链由 tool_review 黄金测试覆盖。"""

    async def review(self, call: ToolCall, request: ReviewRequest) -> Decision:
        return Decision.allow(call.arguments, source="test")


class _EchoGateway:
    """工具网关替身：工具调用记录属 tools 域，这里只记下调用并给出固定输出。"""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def run(
        self, session_id: int, tool_name: str, arguments: dict[str, Any], **_: Any
    ) -> ToolOutput:
        self.calls.append((tool_name, arguments))
        return ToolOutput.ok("晴")


def _install(monkeypatch: pytest.MonkeyPatch, gateway: _EchoGateway) -> None:
    """把会话以外的协作者换成替身：回合配置的查库、Hook、任务基线与 Skill 目录。

    团队邮箱与 lead 收件箱沿用组装根工厂的不做 I/O 替身。
    """

    async def _configure(
        db: Any,
        session: Any,
        *,
        injected: Any,
        tools: Any,
        subagents: Any,
        binding: Any,
        **_: Any,
    ) -> TurnConfiguration:
        configuration = TurnConfiguration.for_lead(
            binding,
            tools=tools,
            subagents=subagents,
            model=ResolvedModel.from_client(injected),
        )
        return replace(configuration, gateway=gateway)

    monkeypatch.setattr(agent_module, "configure_turn", _configure)
    monkeypatch.setattr(lead_module, "get_hook_registry", HookRegistry)
    monkeypatch.setattr(SkillService, "get_catalog", Mock(return_value=""))


_OWNER = "owner-test"


def _runtime(store: InMemorySessionStore, llm: _ScriptedLLM) -> AgentRuntime:
    """请求路径与执行体都经内存工作单元，落到同一个内存现场上。"""
    runtime = make_agent_runtime(
        InMemoryUnitOfWork(store),
        user_id=_USER_ID,
        workspace_id=_WORKSPACE_ID,
        llm=llm,
        reviewer=_AllowAll(),
        memory=_NoMemory(),
    )
    bind_test_execution(runtime, InMemoryUnitOfWork(store), runtime.bus, _OWNER)
    return runtime


async def _start_turn(store: InMemorySessionStore, content: str) -> Any:
    """请求阶段的准入经同一个存储建 queued 回合，再像调度器那样认领租约。"""
    admission = await store.admit_message(_SESSION_ID, content, _USER_ID, _WORKSPACE_ID)
    await store.claim_turn_lease(admission.turn_id, _OWNER, 30)
    return store.turns[admission.turn_id]


async def test_lead_turn_runs_against_in_memory_store(monkeypatch: pytest.MonkeyPatch) -> None:
    """工具调用 → 回答：消息、轮次与会话状态全部落进内存存储，次序与数据库实现一致。"""
    gateway = _EchoGateway()
    _install(monkeypatch, gateway)
    store = InMemorySessionStore()
    store.create_session(_SESSION_ID, workspace_id=_WORKSPACE_ID, user_id=_USER_ID)
    llm = _ScriptedLLM(
        ModelTurnResult(tool_calls=[_ECHO_CALL], stop_reason="tool_use"),
        ModelTurnResult(text="北京今天晴。", stop_reason="end_turn"),
    )
    turn = await _start_turn(store, "北京天气怎么样？")

    runtime = _runtime(store, llm)
    await runtime._produce(_SESSION_ID, turn.id)

    assert store.session_messages(_SESSION_ID) == [
        ("user", "北京天气怎么样？"),
        (
            "assistant",
            [{"kind": "tool_use", "id": "call-1", "name": "echo", "input": {"text": "北京"}}],
        ),
        (
            "tool",
            {
                "tool_use_id": "call-1",
                "tool_name": "echo",
                "input_args": {"text": "北京"},
                "output": "晴",
                "is_error": False,
            },
        ),
        ("assistant", [{"kind": "text", "text": "北京今天晴。"}]),
    ]
    assert gateway.calls == [("echo", {"text": "北京"})]
    final = store.messages[-1]
    assert (final.provider, final.model) == ("anthropic", "claude-memory-store")
    assert store.turns[turn.id].status == "completed"
    assert store.turns[turn.id].completed_message_id == final.id
    assert await store.status_of(_SESSION_ID) == "idle"
    assert store.snapshots == []
    # 第二次模型调用看到的上下文就是存储里的完整本轮消息，说明加载也走了内存实现。
    assert len(llm.requests[1].messages) == 3
    # 运行时不持有事务：准备阶段的配置是读脚本，之后每个时点是一个写脚本。
    assert [name for name, _ in runtime.uow.writes] == [  # type: ignore[union-attr]
        "begin_turn_round",
        "append_turn_message",
        "record_call_result",
        "begin_turn_round",
        "append_turn_message",
        "complete_turn",
    ]


async def test_second_turn_compacts_history_into_snapshot(monkeypatch: pytest.MonkeyPatch) -> None:
    """历史超过阈值时压缩，摘要经 save_compact_snapshot 写进内存存储，水位是上一轮最后一条消息。"""
    _install(monkeypatch, _EchoGateway())
    store = InMemorySessionStore()
    store.create_session(_SESSION_ID, workspace_id=_WORKSPACE_ID, user_id=_USER_ID)
    first = _ScriptedLLM(
        ModelTurnResult(tool_calls=[_ECHO_CALL], stop_reason="tool_use"),
        ModelTurnResult(text="北京今天晴。", stop_reason="end_turn"),
    )
    turn = await _start_turn(store, "北京天气怎么样？")
    await _runtime(store, first)._produce(_SESSION_ID, turn.id)
    watermark = store.messages[-1].id

    second = _ScriptedLLM(ModelTurnResult(text="上海多云。", stop_reason="end_turn"))
    runtime = _runtime(store, second)
    compact_llm = _ScriptedLLM(ModelTurnResult(text="问过北京天气，答复晴。"))
    runtime.compact_service.model = ResolvedModel.from_client(compact_llm)  # type: ignore[arg-type]
    runtime.compact_service.threshold = 1
    turn = await _start_turn(store, "那上海呢？")
    await runtime._produce(_SESSION_ID, turn.id)

    summary = "[Conversation compressed.]\n\n问过北京天气，答复晴。"
    assert store.snapshots == [
        MemorySnapshot(
            session_id=_SESSION_ID,
            messages=[{"role": "user", "content": summary}],
            summary=summary,
            through_message_id=watermark,
        )
    ]
    # 本轮请求 = 快照摘要 + 本轮用户消息；落库的消息不受压缩影响。
    assert [m.to_content() for m in second.requests[0].messages] == [summary, "那上海呢？"]
    assert store.session_messages(_SESSION_ID)[-2:] == [
        ("user", "那上海呢？"),
        ("assistant", [{"kind": "text", "text": "上海多云。"}]),
    ]
    # 再加载一次：上下文以快照替换水位及之前的消息，不再重复带上第一轮。
    history, current, through = await store.load_context_for_turn(store.turns[turn.id])
    assert history == [{"role": "user", "content": summary}]
    assert through == watermark
    assert [row["role"] for row in current] == ["user", "assistant"]


async def test_in_memory_admission_queues_turn_or_injects() -> None:
    """准入：没有活跃回合时以发言为起始消息建 queued 回合并交回唤醒提示；有活跃回合时发言排队、带 input_id。"""
    store = InMemorySessionStore()
    session = store.create_session(_SESSION_ID, workspace_id=_WORKSPACE_ID, user_id=_USER_ID)
    assert await store.latest_turn_id(_SESSION_ID) is None

    first = await store.admit_message(_SESSION_ID, "第一问", _USER_ID, _WORKSPACE_ID)
    turn = store.turns[first.turn_id]
    assert (turn.origin, turn.status, first.input_id) == ("user", "queued", None)
    assert [wake.run_id for wake in first.wake] == [turn.id]
    assert store.session_messages(_SESSION_ID) == [("user", "第一问")]
    assert await store.status_of(session.id) == "running"

    await store.claim_turn_lease(turn.id, "owner-a", 30)
    assert turn.status == "running"
    second = await store.admit_message(_SESSION_ID, "补一句", _USER_ID, _WORKSPACE_ID)
    assert (second.turn_id, second.input_id, second.wake) == (turn.id, 1, ())
    assert store.pending_inputs == [(1, _SESSION_ID, "补一句")]


async def test_start_admits_through_request_gateway() -> None:
    """准入经请求网关：读脚本取会话生效的模式，写脚本入队；没有活跃回合时建 queued 回合（提示随提交交出），
    回合执行中再发言注入它、带 input_id，不交提示。"""
    store = InMemorySessionStore()
    store.create_session(_SESSION_ID, workspace_id=_WORKSPACE_ID, user_id=_USER_ID)
    runtime = _runtime(store, _ScriptedLLM())

    first = await runtime.start(_SESSION_ID, "你好")
    await store.claim_turn_lease(first.turn_id, _OWNER, 30)
    second = await runtime.start(_SESSION_ID, "补一句")

    requests = runtime.requests
    assert [name for name, _ in requests.writes] == ["admit_message", "admit_message"]  # type: ignore[attr-defined]
    assert (first.input_id, store.turns[first.turn_id].status) == (None, "running")
    assert (second.turn_id, second.input_id) == (first.turn_id, 1)
    assert store.pending_inputs == [(1, _SESSION_ID, "补一句")]
