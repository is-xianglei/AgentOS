"""SSE 跟随:流式接口从本次执行起点跟随,订阅接口先发快照再跟随,读到 run_end 结束。

发言注入了已有回合时，流式接口按这条输入跟随：跟随的回合以终态结束而输入
不是它认领的,就切到负责这条输入的回合(认领它的后继,或还没认领时会话的活跃回合),推一帧 run_switched 再按订阅语义
跟随,直到认领该输入的回合结束;回合挂起等人(run_end 为 awaiting_interaction)时与新回合的流一样在此结束。

两条路径共用 _tail:XREAD BLOCK 等新事件;Stream 头部被裁剪越过游标时重发 run_snapshot;
执行已结束却迟迟等不到 run_end（写入方与补写方都失败）时，按数据库状态合成 run_end；
事件按写入 Stream 的先后到达,不带编号,也不按编号去重;
待启动（queued）的运行由写入请求直接启动。
lead 回合与队友激活的事件流形状相同,只是执行状态分别从 session_turns 与 team_activations 读取。
跟随请求使用自己的 AsyncSession 读取运行状态，读完即关闭会话。
会话团队流只承载通知(新激活、新的自动回合),按游标持续跟随,不会结束。
"""

import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any
from uuid import UUID

from core.context_usage import restore_context_window
from core.events import MODEL_ATTEMPT_DISCARDED, RunEvent
from core.run_events import (
    START_CURSOR,
    STREAM_BLOCK_MS,
    RunEventStore,
    cursor_key,
    get_run_event_store,
)
from core.run_state import TurnState, restore, snapshot_frame
from core.storage_names import team_stream_key
from database.engine import AsyncSessionLocal
from harness.app.agent_service import ExecutionHandle
from runtime.execution import run_end_status
from runtime.operations.follow import activation_execution, input_turn, turn_execution
from session.service import TurnExecutionState

logger = logging.getLogger(__name__)

# 无执行中任务时最多空等几轮阻塞读(每轮 STREAM_BLOCK_MS),覆盖取消方等待本地任务收尾的窗口。
_ORPHAN_IDLE_POLLS = 3


# 按执行 ID 读业务状态与是否有执行中的任务;lead 回合与队友激活各一个实现。
type ExecutionProbe = Callable[[UUID], Awaitable[TurnExecutionState | None]]


def _turn_probe() -> ExecutionProbe:
    async def probe(turn_id: UUID) -> TurnExecutionState | None:
        async with AsyncSessionLocal() as db:
            return await turn_execution(db, turn_id)

    return probe


def _activation_probe() -> ExecutionProbe:
    async def probe(activation_id: UUID) -> TurnExecutionState | None:
        async with AsyncSessionLocal() as db:
            return await activation_execution(db, activation_id)

    return probe


def _synth_run_end(
    turn_id: UUID,
    execution: TurnExecutionState | None,
) -> dict[str, Any]:
    """写入方与回收方都没写出 run_end 时，按数据库状态补一个；查不到轮次则视为中断。"""
    status = run_end_status(execution.status) if execution is not None else "interrupted"
    event = RunEvent.run_end(str(turn_id), status)
    event.sequence = execution.last_event_offset if execution is not None else 0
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
    *,
    next_run: bool = False,
) -> AsyncIterator[dict[str, Any]]:
    """ended 是已折叠进快照、但尚未下发的最近一次 run_end。

    next_run 为 True 时跟随下一次运行:读到 run_started 之前的 run_end(awaiting_interaction)不下发。
    人工交互决定之后回合一定会继续(被认领执行,或被停止并另写终态的 run_end),挂起的 run_end 不会是结尾。
    """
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
                yield _synth_run_end(turn_id, execution)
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
            if not isinstance(sequence, int) or sequence <= last_seq:
                continue
            last_seq = sequence
            if event.get("type") == "run_started":
                ended = None
                next_run = False
            if (
                next_run
                and event.get("type") == "run_end"
                and event.get("status") == "awaiting_interaction"
            ):
                # 跟随决定之后的下一次运行:挂起那次执行的 run_end 晚于决定写出,不是本次跟随的结尾
                # 决定对应的下一次运行，其 run_end 不代表本次跟随结束。
                continue
            if event.get("type") == MODEL_ATTEMPT_DISCARDED:
                snapshot = event.get("snapshot")
                if not isinstance(snapshot, dict):
                    continue
                # 撤回帧内嵌的快照和下方的增量事件均绕过了状态折叠。
                data = snapshot.get("state")
                if isinstance(data, dict) and data.get("context_usage") is not None:
                    window = restore_context_window(data["context_usage"])
                    snapshot = {**snapshot, "state": {**data, "context_usage": window}}
                yield snapshot
                continue
            if event.get("type") == "context_usage":
                window = restore_context_window(event.get("context_window"))
                event = {**event, "context_window": window}
            yield event
            if event.get("type") == "run_end":
                return


async def follow_execution(
    handle: ExecutionHandle,
) -> AsyncIterator[dict[str, Any]]:
    """流式接口：新回合从执行起点跟随，第一帧是带 turn_id 的 run_started。

    发言注入了已有的活跃回合时(handle.input_id 非空),第一帧是 input_queued(带 input_id、client_input_id 与
    turn_id),之后按这条输入跟随(_follow_input)。人工交互的决定从决定时的位置跟随下一次运行;同一决定的重放
    与提问被取消按订阅语义返回现状(handle.follow)。read 执行探测用的读取操作。
    """
    if handle.follow == "subscribe":
        async for event in subscribe_turn(handle.turn_id):
            yield event
        return
    if handle.input_id is not None:
        yield {
            "type": "input_queued",
            "session_id": str(handle.session_id),
            "turn_id": str(handle.turn_id),
            "input_id": str(handle.input_id),
            "client_input_id": handle.client_input_id,
        }
        async for event in _follow_input(
            handle.session_id, handle.turn_id, handle.input_id, handle.client_input_id
        ):
            yield event
        return
    store = get_run_event_store()
    async for event in _tail(
        store,
        handle.turn_id,
        handle.start_cursor,
        0,
        _turn_probe(),
        next_run=handle.follow == "next_run",
    ):
        yield event


async def _follow_input(
    session_id: UUID,
    turn_id: UUID,
    input_id: UUID,
    client_input_id: str | None,
) -> AsyncIterator[dict[str, Any]]:
    """按订阅语义跟随负责这条输入的回合(快照、之后的事件、run_end),直到认领它的回合结束。

    读到的 run_end 是终态而输入不是这个回合认领的(越过了它的最后一个轮次边界,由终态在同一事务建的后继认领;
    或回合被停止,排队的发言交给后继),按库里的事实切到负责它的回合:推一帧 run_switched(带新 turn_id 与
    previous_turn_id)再跟随。run_end 一定在终态提交之后写出,此时读到的认领关系已是终态之后的事实。
    挂起等人(awaiting_interaction)不是终态:流在这里结束,与新回合的流一致;决定之后同一回合在第一个轮次边界
    认领排队的发言,由决定接口的流跟随。输入没有回合负责(会话已归档)时结束。
    """
    current = turn_id
    while True:
        ended: dict[str, Any] | None = None
        async for event in subscribe_turn(current):
            if event.get("type") == "run_end":
                ended = event
            yield event
        if ended is None or ended.get("status") == "awaiting_interaction":
            return
        async with AsyncSessionLocal() as db:
            target = await input_turn(db, input_id)
        if target is None or target == current:
            return
        yield {
            "type": "run_switched",
            "session_id": str(session_id),
            "turn_id": str(target),
            "input_id": str(input_id),
            "client_input_id": client_input_id,
            "previous_turn_id": str(current),
        }
        current = target


async def subscribe_turn(turn_id: UUID) -> AsyncIterator[dict[str, Any]]:
    """订阅 lead 回合:先发 run_snapshot,再跟随;已无执行中任务且已有 run_end 时补发后结束。"""
    async for event in _subscribe(turn_id, _turn_probe()):
        yield event


async def subscribe_activation(activation_id: UUID) -> AsyncIterator[dict[str, Any]]:
    """订阅队友激活:语义与 subscribe_turn 相同,事件的 turn_id 字段即激活 ID。"""
    async for event in _subscribe(activation_id, _activation_probe()):
        yield event


async def follow_team_notifications(
    session_id: UUID,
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
        status = run_end_status(execution.status) if execution is not None else "interrupted"
        event = RunEvent.run_end(str(turn_id), status, expired=True)
        event.sequence = execution.last_event_offset if execution is not None else 0
        yield event.to_dict()
        return
    yield snapshot_frame(str(turn_id), state)
    if state.run_end is not None and not executing:
        yield state.run_end
        return
    async for event in _tail(
        store,
        turn_id,
        cursor,
        state.last_offset,
        probe,
        state.run_end,
    ):
        yield event
