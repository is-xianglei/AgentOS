"""RunStreamBus:offset 跨执行连续、并发 emit 的顺序、租约丢失后停写、projection 与裁剪后重发快照。"""

import asyncio
from uuid import uuid4

import pytest

from core.errors import LeaseLostError
from core.event_bus import RunStreamBus
from core.events import (
    ORCHESTRATOR_ACTOR,
    BlockType,
    RunEvent,
    StreamEvent,
    ToolInfo,
    subagent_actor,
)
from core.run_state import TurnState, fold_all, restore
from session.service import TurnExecutionState
from runtime import turn_follow
from runtime.scripts import follow as follow_scripts

pytestmark = pytest.mark.anyio

_SID = 3
_TURN = "turn-bus"
_LEAD = ORCHESTRATOR_ACTOR


class _Counter:
    """替身 session_turns.last_event_offset:跨执行共享,只增不减。"""

    def __init__(self) -> None:
        self.last = 0

    def reserve(self, count: int) -> int:
        first = self.last + 1
        self.last += count
        return first

    def take_one(self) -> int:
        return self.reserve(1)


class _Offsets:
    """替身 RunOffsets:每次预留 4 个;lose_after 次后抛 LeaseLostError。"""

    def __init__(self, counter: _Counter, *, lose_after: int | None = None) -> None:
        self._counter = counter
        self._next = 0
        self._remaining = 0
        self._taken = 0
        self._lose_after = lose_after

    async def take(self) -> int:
        if self._lose_after is not None and self._taken >= self._lose_after:
            raise LeaseLostError("执行租约已失效")
        if self._remaining == 0:
            self._next, self._remaining = self._counter.reserve(4), 4
        self._taken += 1
        self._remaining -= 1
        self._next += 1
        return self._next - 1


async def _events(store) -> list[dict]:
    return [event for _, event in (await store.capture(_TURN)).entries]


async def test_offsets_continue_across_executions(run_store_factory) -> None:
    store = run_store_factory()
    counter = _Counter()
    first = RunStreamBus(store, _TURN, _Offsets(counter), TurnState())
    await first.emit(RunEvent.run_started(_TURN, _SID))
    await first.emit(StreamEvent.turn_start(_LEAD, _SID))
    await first.close()
    await first.write_terminal(RunEvent.run_end(_TURN, "awaiting_interaction"), counter.take_one())

    capture = await store.capture(_TURN)
    resumed = restore(capture.projection, [event for _, event in capture.entries])
    second = RunStreamBus(store, _TURN, _Offsets(counter), resumed)
    await second.emit(RunEvent.run_started(_TURN, _SID))
    await second.close()
    await second.write_terminal(RunEvent.run_end(_TURN, "completed"), counter.take_one())

    sequences = [event["sequence"] for event in await _events(store)]
    assert sequences == sorted(sequences) and len(set(sequences)) == len(sequences)
    assert sequences[:3] == [1, 2, 5]  # 第一次执行预留未用的 3、4 不复用
    assert sequences[-1] == counter.last
    assert second.state.status == "completed" and second.state.execution_start_offset == 6


async def test_concurrent_emit_keeps_stream_order_equal_to_offset(run_store_factory) -> None:
    store = run_store_factory()
    bus = RunStreamBus(store, _TURN, _Offsets(_Counter()), TurnState())

    async def _member(run_id: str) -> None:
        actor = subagent_actor("general-purpose", run_id=run_id)
        for index in range(20):
            await bus.emit(StreamEvent.block_stop(actor, _SID, index))
            await asyncio.sleep(0)

    await asyncio.gather(*(_member(f"run-{i}") for i in range(4)))
    await bus.close()
    sequences = [event["sequence"] for event in await _events(store)]

    assert sequences == list(range(1, 81))


async def test_delta_coalescing_and_timer_flush(run_store_factory) -> None:
    store = run_store_factory()
    bus = RunStreamBus(store, _TURN, _Offsets(_Counter()), TurnState())
    for part in "一二三四五":
        await bus.emit(StreamEvent.text_delta(_LEAD, _SID, 0, part))
    await asyncio.sleep(0.2)  # 不调用 close,靠计时器刷出缓冲尾巴
    events = await _events(store)

    assert len(events) < 5
    assert "".join(event["text"] for event in events) == "一二三四五"
    await bus.close()


async def test_lease_lost_stops_writes_and_notifies(run_store_factory) -> None:
    store = run_store_factory()
    lost: list[bool] = []
    bus = RunStreamBus(
        store,
        _TURN,
        _Offsets(_Counter(), lose_after=3),
        TurnState(),
        on_lease_lost=lambda: lost.append(True),
    )
    for index in range(6):
        await bus.emit(StreamEvent.block_stop(_LEAD, _SID, index))
    await bus.close()

    assert [event["sequence"] for event in await _events(store)] == [1, 2, 3]
    assert lost == [True] and bus.lease_lost is True


def _result(tool_id: str) -> StreamEvent:
    return StreamEvent.tool_result(
        _LEAD, _SID, ToolInfo(id=tool_id, name="echo", output="ok", is_error=False)
    )


async def test_reserved_offset_holds_later_events_until_filled(run_store_factory) -> None:
    """预留的 offset 写出之前，之后分配的事件排队等它：事件流按 offset 有序，reducer 不会把预留的当迟到丢掉。"""
    store = run_store_factory()
    bus = RunStreamBus(store, _TURN, _Offsets(_Counter()), TurnState())
    await bus.emit(StreamEvent.text_delta(_LEAD, _SID, 0, "先说"))
    await bus.emit(StreamEvent.text_delta(_LEAD, _SID, 0, "一句"))
    offset = await bus.reserve()
    await bus.emit(StreamEvent.block_stop(_LEAD, _SID, 1))
    held = await _events(store)
    event = _result("e1")
    event.sequence = offset
    await bus.emit(event)
    await bus.close()
    events = await _events(store)

    # 缓冲里的增量在预留之前刷出，拿到更小的 offset。
    assert [e["type"] for e in held] == ["text_delta"] * len(held) and offset == held[-1]["sequence"] + 1
    assert [e["sequence"] for e in events] == sorted(e["sequence"] for e in events)
    assert [e["type"] for e in events][-2:] == ["tool_result", "block_stop"]
    assert events[-2]["sequence"] == offset and bus.folded_offset == events[-1]["sequence"]


async def test_released_reservation_lets_held_events_through(run_store_factory) -> None:
    """写库回滚、预留的事件不会发出：释放后排队的事件立即写出，预留的 offset 成为跳号；重复释放是空操作。"""
    store = run_store_factory()
    bus = RunStreamBus(store, _TURN, _Offsets(_Counter()), TurnState())
    offset = await bus.reserve()
    await bus.emit(StreamEvent.block_stop(_LEAD, _SID, 0))
    assert await _events(store) == []
    await bus.release(offset)
    await bus.release(offset)
    await bus.close()

    assert [e["sequence"] for e in await _events(store)] == [offset + 1]


async def test_close_writes_events_held_behind_an_unreleased_reservation(run_store_factory) -> None:
    store = run_store_factory()
    bus = RunStreamBus(store, _TURN, _Offsets(_Counter()), TurnState())
    first = await bus.reserve()
    second = await bus.reserve()
    late = _result("e2")
    late.sequence = second
    await bus.emit(late)
    await bus.emit(StreamEvent.block_stop(_LEAD, _SID, 0))
    assert await _events(store) == []
    await bus.close()

    assert [(e["type"], e["sequence"]) for e in await _events(store)] == [
        ("tool_result", second),
        ("block_stop", second + 1),
    ]
    assert first == second - 1


async def test_event_with_unreserved_sequence_is_dropped(run_store_factory, caplog) -> None:
    store = run_store_factory()
    bus = RunStreamBus(store, _TURN, _Offsets(_Counter()), TurnState())
    stray = _result("e1")
    stray.sequence = 7
    await bus.emit(stray)
    await bus.emit(StreamEvent.block_stop(_LEAD, _SID, 0))
    await bus.close()

    assert [e["type"] for e in await _events(store)] == ["block_stop"]
    assert "不是本次执行预留的" in caplog.text


async def test_reserve_after_lease_lost_returns_none(run_store_factory) -> None:
    store = run_store_factory()
    bus = RunStreamBus(store, _TURN, _Offsets(_Counter(), lose_after=0), TurnState())

    assert await bus.reserve() is None and bus.lease_lost is True


async def test_projection_checkpoint_on_key_events(run_store_factory) -> None:
    store = run_store_factory()
    bus = RunStreamBus(store, _TURN, _Offsets(_Counter()), TurnState())
    await bus.emit(RunEvent.run_started(_TURN, _SID))
    await bus.emit(StreamEvent.block_stop(_LEAD, _SID, 0))
    capture = await store.capture(_TURN)

    assert capture.projection is not None and capture.projection["last_offset"] == 1
    assert restore(capture.projection, [e for _, e in capture.entries]) == bus.state


async def test_subscription_resends_snapshot_after_maxlen_trim(
    run_store_factory, monkeypatch: pytest.MonkeyPatch
) -> None:
    """MAXLEN 调小后,订阅方游标被裁剪越过,重发快照仍能还原写入方的最终状态。"""
    store = run_store_factory(maxlen=128)
    counter = _Counter()
    turn_id = uuid4()
    bus = RunStreamBus(store, str(turn_id), _Offsets(counter), TurnState())
    finished = False

    async def _read(script, _turn_id):
        """跟随方探测执行状态的读入口替身：不连数据库，按本测试的写入进度给出状态。"""
        assert script is follow_scripts.turn_execution
        return TurnExecutionState(turn_id, _SID, "completed", not finished, counter.last)

    monkeypatch.setattr(turn_follow, "get_run_event_store", lambda: store)
    monkeypatch.setattr(turn_follow, "STREAM_BLOCK_MS", 200)
    await bus.emit(RunEvent.run_started(str(turn_id), _SID))
    await bus.emit(StreamEvent.turn_start(_LEAD, _SID))
    subscriber = turn_follow.subscribe_turn(turn_id, _read)
    first = await anext(subscriber)

    # 订阅方停在快照游标处不读,写入方写到远超 MAXLEN,Stream 头部越过游标。
    for i in range(600):
        await bus.emit(StreamEvent.block_start(_LEAD, _SID, i, BlockType.TEXT))
        await bus.emit(StreamEvent.text_delta(_LEAD, _SID, i, f"段{i}"))
    await bus.close()
    await bus.write_terminal(RunEvent.run_end(str(turn_id), "completed"), counter.take_one())
    finished = True

    frames = [first, *[frame async for frame in subscriber]]

    assert first["type"] == "run_snapshot"
    resent = [i for i, frame in enumerate(frames) if frame["type"] == "run_snapshot"]
    assert len(resent) >= 2
    rebuilt = fold_all(TurnState.from_dict(frames[resent[-1]]["state"]), frames[resent[-1] + 1 :])
    assert rebuilt == bus.state
    assert len(bus.state.actors[0].blocks) == 600
    assert frames[-1]["type"] == "run_end"
