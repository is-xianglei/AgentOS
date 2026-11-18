"""SSE 跟随:流式接口从本次执行起点跟随,订阅接口先发快照再跟随,读到 run_end 结束。

两条路径共用 _tail:XREAD BLOCK 等新事件;Stream 头部被裁剪越过游标时重发 run_snapshot;
已离开执行(不在执行中、也不待调度器认领或续跑)却迟迟等不到 run_end(写入方与补写方都失败)时,按数据库状态合成 run_end;
待认领(queued)与中断后待续跑(running 而租约已过期)的运行还会有事件与 run_end,与执行中一样继续等。
lead 回合与队友激活的事件流形状相同,只是执行状态分别从 session_turns 与 team_activations 读取。
会话团队流只承载通知(新激活、新的自动回合),按游标持续跟随,不会结束。
"""

import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any
from uuid import UUID

from core.events import RunEvent
from core.run_events import (
    START_CURSOR,
    STREAM_BLOCK_MS,
    RunEventStore,
    cursor_key,
    get_run_event_store,
)
from core.run_state import TurnState, restore, snapshot_frame
from database.engine import AsyncSessionLocal
from harness.app.agent_service import ExecutionHandle
from harness.app.session_port import TurnExecutionState
from runtime.execution import run_end_status, run_in_session
from runtime.team import team_stream_key
from team.service import TeamService

logger = logging.getLogger(__name__)

# 无执行中任务时最多空等几轮阻塞读(每轮 STREAM_BLOCK_MS),覆盖取消方等待本地任务收尾的窗口。
_ORPHAN_IDLE_POLLS = 3


# 按执行 ID 读业务状态与是否有执行中的任务;lead 回合与队友激活各一个实现。
type ExecutionProbe = Callable[[UUID], Awaitable[TurnExecutionState | None]]


async def _turn_execution(turn_id: UUID) -> TurnExecutionState | None:
    return await run_in_session(lambda store: store.get_turn_execution(turn_id))


async def _activation_execution(activation_id: UUID) -> TurnExecutionState | None:
    async with AsyncSessionLocal() as db:
        return await db.run_sync(
            lambda sync_db: TeamService(sync_db).get_activation_execution(activation_id)
        )


def _synth_run_end(
    turn_id: UUID,
    execution: TurnExecutionState | None,
    sequence: int,
) -> dict[str, Any]:
    """写入方与回收方都没写出 run_end 时，按数据库状态补一个；查不到轮次则视为中断。"""
    if execution is not None:
        status = run_end_status(execution.status)
        offset = execution.last_event_offset
    else:
        status = "interrupted"
        offset = sequence
    event = RunEvent.run_end(str(turn_id), status)
    event.sequence = offset
    return event.to_dict()


async def _capture_state(store: RunEventStore, turn_id: UUID) -> tuple[TurnState, str, bool]:
    capture = await store.capture(str(turn_id))
    state = restore(capture.projection, [event for _, event in capture.entries])
    return state, capture.tail_cursor, capture.exists


async def _trimmed_past(store: RunEventStore, turn_id: UUID, cursor: str) -> bool:
    """游标所指 entry 已被裁剪:Stream 首条比游标还新,中间可能丢了事件。"""
    if cursor == START_CURSOR:
        return False
    first = await store.first_cursor(str(turn_id))
    return first is not None and cursor_key(first) > cursor_key(cursor)


async def _tail(
    store: RunEventStore,
    turn_id: UUID,
    cursor: str,
    last_seq: int,
    probe: ExecutionProbe,
    ended: dict[str, Any] | None = None,
) -> AsyncIterator[dict[str, Any]]:
    """ended 是已折叠进快照、但尚未下发的最近一次 run_end(订阅时执行方正在清租约)。"""
    idle_polls = 0
    while True:
        batch = await store.wait(str(turn_id), cursor, timeout_ms=STREAM_BLOCK_MS)
        if not batch:
            # 读超时：仍有执行中的任务就继续等；否则补发已知的 run_end，
            # 连续空等若干轮仍无结果时按数据库状态合成 run_end。
            execution = await probe(turn_id)
            if execution is not None and execution.live:
                idle_polls = 0
                continue
            if ended is not None:
                yield ended
                return
            idle_polls += 1
            if idle_polls >= _ORPHAN_IDLE_POLLS:
                yield _synth_run_end(turn_id, execution, last_seq)
                return
            continue
        idle_polls = 0
        # 游标已被裁剪越过时增量事件不连续，改发一帧完整快照并从快照尾部继续跟随。
        if await _trimmed_past(store, turn_id, cursor):
            state, cursor, _ = await _capture_state(store, turn_id)
            last_seq = state.last_offset
            ended = state.run_end
            yield snapshot_frame(str(turn_id), state)
            continue
        for entry_cursor, event in batch:
            cursor = entry_cursor
            sequence = event.get("sequence")
            # 迟到或重复的事件(sequence 不大于已发出的)不再下发,与 reducer 的折叠规则一致。
            if not isinstance(sequence, int) or sequence <= last_seq:
                continue
            last_seq = sequence
            if event.get("type") == "run_started":
                ended = None
            yield event
            if event.get("type") == "run_end":
                return


async def follow_execution(handle: ExecutionHandle) -> AsyncIterator[dict[str, Any]]:
    """流式接口:新回合从执行起点跟随,第一帧是带 turn_id 的 run_started(调度器认领之后才有)。

    发言注入了已有的活跃回合时(handle.input_id 非空),第一帧是 input_queued(带 input_id 与 turn_id),
    之后按订阅接口的语义跟随该回合:先发 run_snapshot,再跟随到它的 run_end;发言若越过了它的最后一个
    轮次边界,由后继回合认领,客户端按活跃轮次接口找到后继再订阅。
    """
    if handle.input_id is not None:
        yield {
            "type": "input_queued",
            "session_id": handle.session_id,
            "turn_id": str(handle.turn_id),
            "input_id": handle.input_id,
        }
        async for event in subscribe_turn(handle.turn_id):
            yield event
        return
    store = get_run_event_store()
    async for event in _tail(
        store, handle.turn_id, handle.start_cursor, handle.start_offset, _turn_execution
    ):
        yield event


async def subscribe_turn(turn_id: UUID) -> AsyncIterator[dict[str, Any]]:
    """订阅 lead 回合:先发 run_snapshot,再跟随;已无执行中任务且已有 run_end 时补发后结束。"""
    async for event in _subscribe(turn_id, _turn_execution):
        yield event


async def subscribe_activation(activation_id: UUID) -> AsyncIterator[dict[str, Any]]:
    """订阅队友激活:语义与 subscribe_turn 相同,事件的 turn_id 字段即激活 ID。"""
    async for event in _subscribe(activation_id, _activation_execution):
        yield event


async def follow_team_notifications(
    session_id: int,
    after: str | None,
) -> AsyncIterator[dict[str, Any]]:
    """跟随会话团队流:从 after 游标之后(缺省从流里现存的第一条)持续推送,每帧带 cursor 供续订。"""
    store = get_run_event_store()
    key = team_stream_key(session_id)
    cursor = after or START_CURSOR
    while True:
        batch = await store.wait(key, cursor, timeout_ms=STREAM_BLOCK_MS)
        for entry_cursor, event in batch:
            cursor = entry_cursor
            yield {**event, "cursor": entry_cursor}


async def _subscribe(turn_id: UUID, probe: ExecutionProbe) -> AsyncIterator[dict[str, Any]]:
    store = get_run_event_store()
    state, cursor, exists = await _capture_state(store, turn_id)
    execution = await probe(turn_id)
    executing = execution is not None and execution.live
    if not exists and not executing:
        # key 已过期:明确告知客户端改用消息历史接口加载。
        if execution is not None:
            status = run_end_status(execution.status)
            offset = execution.last_event_offset
        else:
            status = "interrupted"
            offset = 0
        event = RunEvent.run_end(str(turn_id), status, expired=True)
        event.sequence = offset
        yield event.to_dict()
        return
    yield snapshot_frame(str(turn_id), state)
    if state.run_end is not None and not executing:
        yield state.run_end
        return
    async for event in _tail(store, turn_id, cursor, state.last_offset, probe, state.run_end):
        yield event
