"""本地后台执行与 Run 事件流收尾。"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Protocol
from uuid import UUID

from sqlalchemy import func, text, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from core.errors import AgentException, DatabaseTimeoutError
from core.event_bus import OffsetSource, RunStreamBus
from core.events import BusEvent, RunEvent, StreamEvent
from core.run_events import START_CURSOR, get_run_event_store
from core.run_state import TurnState, restore
from core.wake import WakeHint
from database.engine import AsyncSessionLocal
from database.errors import database_timeout_error
from harness.app.agent_service import ExecutionHandle
from harness.app.ports import ModelOutputLimitError, ModelToolArgumentsError
from runtime.operations.admission import Admitted
from runtime.operations.interaction import stop_waiting_turn
from session.models import SessionTurnRecord
from session.service import ClientInputReplay, SessionService, TurnLaunch, TurnTermination
from team.models import ACTIVATION_ACTIVE_STATUSES, TeamActivationRecord
from team.service import ActivationLaunch

logger = logging.getLogger(__name__)
LOCAL_STOP_TIMEOUT_SECONDS = 5.0
OFFSET_RESERVATION = 32

type TurnFailureEvent = Callable[[Exception], StreamEvent]


class WakeLauncher(Protocol):
    """已提交的唤醒由组装根提供的团队运行时接手。"""

    async def launch_turn(self, launch: TurnLaunch) -> None: ...

    async def launch_activation(self, launch: ActivationLaunch) -> None: ...


_wake_launcher: Callable[[], WakeLauncher] | None = None


def register_wake_launcher(factory: Callable[[], WakeLauncher]) -> None:
    """延迟取得运行时，避免工具注册阶段就创建默认装配。"""
    global _wake_launcher
    _wake_launcher = factory


class _DatabaseOffsetSource(OffsetSource):
    """从独立游标表原子预留连续事件序号，不与运行会话的行锁冲突。"""

    def __init__(
        self,
        model: type[SessionTurnRecord | TeamActivationRecord],
        run_id: UUID,
    ) -> None:
        self._model = model
        self._run_id = run_id
        self._run_type = "turn" if model is SessionTurnRecord else "activation"
        self._next = 0
        self._remaining = 0
        self.reserved_through = 0

    async def take(self) -> int:
        if self._remaining == 0:
            async with AsyncSessionLocal() as db:
                last_offset = await db.scalar(
                    text(
                        "INSERT INTO runtime.run_event_offsets (run_type, run_id, last_offset) "
                        "VALUES (:run_type, :run_id, :reservation) "
                        "ON CONFLICT (run_type, run_id) DO UPDATE "
                        "SET last_offset = run_event_offsets.last_offset + :reservation "
                        "RETURNING last_offset"
                    ),
                    {
                        "run_type": self._run_type,
                        "run_id": self._run_id,
                        "reservation": OFFSET_RESERVATION,
                    },
                )
                if last_offset is None:
                    raise RuntimeError(f"运行记录不存在，无法分配事件序号：{self._run_id}")
                await db.commit()
            self._next = last_offset - OFFSET_RESERVATION + 1
            self._remaining = OFFSET_RESERVATION
            self.reserved_through = last_offset
        offset = self._next
        self._next += 1
        self._remaining -= 1
        return offset


@dataclass
class _Execution:
    run_id: UUID
    session_id: UUID
    start_cursor: str
    offset_model: type[SessionTurnRecord | TeamActivationRecord]
    failure_event: TurnFailureEvent | None = None
    task: asyncio.Task[None] | None = None
    bus: RunStreamBus | None = None
    cancel_requested: bool = False
    finishing: bool = False
    resume_wake: WakeHint | None = None


_executions: dict[UUID, _Execution] = {}
_shutting_down = False
_execution_slots = asyncio.Semaphore(settings.run_max_local_executions)
_slot_holders: set[asyncio.Task[None]] = set()
_pending_wakes: ContextVar[list[WakeHint] | None] = ContextVar("pending_wakes", default=None)
_committed_wakes: ContextVar[list[WakeHint] | None] = ContextVar("committed_wakes", default=None)
_pending_after_commit: ContextVar[list[Callable[[], Awaitable[None]]] | None] = ContextVar(
    "pending_after_commit",
    default=None,
)


@asynccontextmanager
async def _hold_execution_slot() -> AsyncIterator[None]:
    """按实际任务跟踪持槽状态，避免子任务继承负责人的释放权。"""
    task = asyncio.current_task()
    assert task is not None
    await _execution_slots.acquire()
    _slot_holders.add(task)
    try:
        yield
    finally:
        if task in _slot_holders:
            _slot_holders.remove(task)
            _execution_slots.release()


@asynccontextmanager
async def release_execution_slot() -> AsyncIterator[None]:
    """负责人等队友时让出执行槽。取消时直接收尾，不必排在仍在执行的队友之后。"""
    task = asyncio.current_task()
    if task is None or task not in _slot_holders:
        yield
        return
    _slot_holders.remove(task)
    _execution_slots.release()
    try:
        yield
    finally:
        if not task.cancelling():
            await _execution_slots.acquire()
            _slot_holders.add(task)


async def launch_turn_execution(
    *,
    turn_id: UUID,
    session_id: UUID,
    body: Callable[[RunStreamBus, AsyncSession], Awaitable[None]],
    failure_event: TurnFailureEvent | None = None,
) -> ExecutionHandle:
    """在本进程启动一个 lead 或 Workflow 回合。"""
    return await _launch(turn_id, session_id, body, SessionTurnRecord, failure_event)


async def launch_activation_execution(
    *,
    activation_id: UUID,
    session_id: UUID,
    body: Callable[[RunStreamBus, AsyncSession], Awaitable[None]],
) -> ExecutionHandle:
    """在本进程启动一次队友激活。"""
    return await _launch(activation_id, session_id, body, TeamActivationRecord)


def wake(wakes: Iterable[WakeHint], /) -> None:
    """把提交后的唤醒交给当前执行收集，或在请求路径直接启动。"""
    values = list(wakes)
    if not values:
        return
    pending = _pending_wakes.get()
    if pending is not None:
        pending.extend(values)
        return
    asyncio.create_task(dispatch_wakes(values), name="run-wake-dispatch")


def defer_after_commit(action: Callable[[], Awaitable[None]]) -> None:
    """登记数据库提交后执行的异步动作。"""
    actions = _pending_after_commit.get()
    if actions is None:
        raise RuntimeError("提交后动作只能在后台执行期间登记")
    actions.append(action)


async def commit_tool_batch(db: AsyncSession) -> None:
    """提交当前执行已完成的批次，保留其唤醒提示直到执行收尾。"""
    try:
        await db.commit()
    except AgentException as exc:
        if exc.error_code != "task_queue_unavailable":
            raise
        logger.exception("工具批次已提交，后台任务派发未确认")

    pending = _pending_wakes.get()
    committed = _committed_wakes.get()
    if pending is not None and committed is not None:
        committed.extend(pending)
        pending.clear()


async def dispatch_wakes(wakes: Iterable[WakeHint]) -> None:
    """把已提交的待启动回合或队友激活转为本进程后台执行。"""
    from team.service import TeamService

    if _wake_launcher is None:
        raise RuntimeError("尚未登记后台运行唤醒入口")
    starter = _wake_launcher()
    for hint in wakes:
        if hint.kind == "turn":
            previous = _executions.get(hint.run_id)
            if previous is not None and previous.task is not None and not previous.task.done():
                # 审批沿用同一个回合 ID。先让旧执行写完终态，再按数据库状态认领续跑。
                # 唤醒也可能来自旧执行本身，不能在这里等待它或提前把 queued 改为 running。
                previous.resume_wake = hint
                continue
        try:
            async with AsyncSessionLocal() as db:
                launch: TurnLaunch | ActivationLaunch | None
                if hint.kind == "turn":
                    launch = await SessionService(db).start_queued_turn(hint.run_id)
                else:
                    launch = await TeamService(db).start_queued_activation(hint.run_id)
                await db.commit()
            if launch is None:
                continue
            if isinstance(launch, TurnLaunch):
                await starter.launch_turn(launch)
            else:
                await starter.launch_activation(launch)
        except Exception:
            logger.exception(
                "启动唤醒的运行失败",
                extra={"run_id": str(hint.run_id), "run_kind": hint.kind},
            )


async def _launch(
    run_id: UUID,
    session_id: UUID,
    body: Callable[[RunStreamBus, AsyncSession], Awaitable[None]],
    offset_model: type[SessionTurnRecord | TeamActivationRecord],
    failure_event: TurnFailureEvent | None = None,
) -> ExecutionHandle:
    if _shutting_down:
        raise AgentException.message("服务正在关闭，请稍后重试", status_code=503)
    existing = _executions.get(run_id)
    if existing is not None and existing.task is not None and not existing.task.done():
        return ExecutionHandle(run_id, session_id, existing.start_cursor)

    start_cursor = await stream_cursor(run_id)
    execution = _Execution(run_id, session_id, start_cursor, offset_model, failure_event)
    execution.task = asyncio.create_task(_run(execution, body), name=f"run:{run_id}")
    _executions[run_id] = execution
    execution.task.add_done_callback(lambda task: _on_done(execution, task))
    logger.info(
        "后台执行已启动",
        extra={"run_id": str(run_id), "session_id": session_id},
    )
    return ExecutionHandle(run_id, session_id, start_cursor)


async def stream_cursor(run_id: UUID) -> str:
    """返回事件流尾部游标；读取失败时从头跟随。"""
    try:
        return await get_run_event_store().last_cursor(str(run_id)) or START_CURSOR
    except Exception:
        logger.exception("读取 Run 事件流尾部游标失败，从头跟随", extra={"run_id": str(run_id)})
        return START_CURSOR


async def commit_admission(db: AsyncSession, admitted: Admitted | ClientInputReplay) -> ExecutionHandle:
    """提交准入事务。并发重复发言只跟随已有回合，由首次提交方负责唤醒。"""
    await db.commit()
    if isinstance(admitted, Admitted) and admitted.wake:
        await dispatch_wakes(admitted.wake)
    return admitted_handle(admitted)


def admitted_handle(admitted: Admitted | ClientInputReplay) -> ExecutionHandle:
    """把准入或幂等重放结果转换为流式接口句柄。"""
    if isinstance(admitted, ClientInputReplay):
        return ExecutionHandle(
            turn_id=admitted.turn_id,
            session_id=admitted.session_id,
            start_cursor=START_CURSOR,
            input_id=None if admitted.started else admitted.input_id,
            client_input_id=admitted.client_input_id,
            follow="subscribe" if admitted.started else "start",
        )
    return ExecutionHandle(
        turn_id=admitted.turn_id,
        session_id=admitted.session_id,
        start_cursor=START_CURSOR,
        input_id=admitted.input_id,
        client_input_id=admitted.client_input_id,
    )


def _on_done(execution: _Execution, task: asyncio.Task[None]) -> None:
    if _executions.get(execution.run_id) is execution:
        if (
            task.cancelled()
            and not execution.finishing
            and execution.offset_model is TeamActivationRecord
        ):
            # 首次调度前就被取消时，协程的 finally 没有机会执行。保留任务引用直至补偿结束。
            execution.finishing = True
            execution.task = asyncio.create_task(
                _recover_activation(execution, cancelled=True),
                name=f"stop-activation:{execution.run_id}",
            )
            execution.task.add_done_callback(lambda done: _on_done(execution, done))
            return
        _executions.pop(execution.run_id, None)
        if (
            execution.resume_wake is not None
            and not _shutting_down
            and not execution.cancel_requested
        ):
            asyncio.create_task(
                dispatch_wakes((execution.resume_wake,)),
                name=f"resume-turn:{execution.run_id}",
            )
    if task.cancelled():
        return
    exc = task.exception()
    if exc is not None:
        logger.error(
            "后台执行出现未处理异常，错误类型=%s",
            type(exc).__name__,
            exc_info=exc,
            extra={"run_id": str(execution.run_id)},
        )


async def _run(
    execution: _Execution,
    body: Callable[[RunStreamBus, AsyncSession], Awaitable[None]],
) -> None:
    try:
        await _run_with_events(execution, body)
    except (asyncio.CancelledError, Exception) as exc:
        # 事件流尚未初始化就被取消时，也要结束已经转入 running 的激活。
        if execution.offset_model is TeamActivationRecord:
            execution.finishing = True
            await _recover_activation(execution, cancelled=isinstance(exc, asyncio.CancelledError))
        raise


async def _run_with_events(
    execution: _Execution,
    body: Callable[[RunStreamBus, AsyncSession], Awaitable[None]],
) -> None:
    run_key = str(execution.run_id)
    store = get_run_event_store()
    state = TurnState()
    try:
        await store.persist(run_key)
        capture = await store.capture(run_key)
        state = restore(capture.projection, [event for _, event in capture.entries])
    except Exception:
        logger.exception("读取 Run 事件流 projection 失败，按空状态继续", extra={"run_id": run_key})

    offsets = _DatabaseOffsetSource(execution.offset_model, execution.run_id)
    bus = RunStreamBus(
        store,
        run_key,
        offsets,
        state,
    )
    execution.bus = bus
    failure_event = execution.failure_event
    activation = execution.offset_model is TeamActivationRecord
    status = None if activation or failure_event is not None else "failed"
    cancelled = False
    pending_wakes: list[WakeHint] = []
    wake_token = _pending_wakes.set(pending_wakes)
    committed_wakes: list[WakeHint] = []
    committed_wake_token = _committed_wakes.set(committed_wakes)
    pending_after_commit: list[Callable[[], Awaitable[None]]] = []
    after_commit_token = _pending_after_commit.set(pending_after_commit)
    committed = False
    try:
        async with _hold_execution_slot():
            try:
                async with AsyncSessionLocal() as db:
                    await bus.emit(RunEvent.run_started(run_key, execution.session_id))
                    if state.attempt > 0 or state.last_offset > 0:
                        async with AsyncSessionLocal() as read_db:
                            watermark, sub_run_watermarks = await _resume_watermarks(
                                read_db, execution
                            )
                        await bus.emit(
                            RunEvent.run_resumed(
                                run_key,
                                attempt=max(bus.state.attempt, 2),
                                watermark=watermark,
                                sub_run_watermarks=sub_run_watermarks,
                            )
                        )
                    try:
                        await body(bus, db)
                    except Exception as exc:
                        execution.finishing = True
                        if failure_event is None or isinstance(
                            exc, (SQLAlchemyError, DatabaseTimeoutError)
                        ):
                            raise
                        failure_context: dict[str, object] = {
                            "session_id": execution.session_id,
                            "turn_id": run_key,
                        }
                        if isinstance(exc, ModelToolArgumentsError):
                            failure_context.update(
                                {
                                    "tool_name": exc.tool_name,
                                    "tool_call_id": exc.tool_call_id,
                                    "arguments_source": exc.arguments_source,
                                    "argument_type": exc.argument_type,
                                    "argument_length": exc.argument_length,
                                    "error_position": exc.error_position,
                                }
                            )
                        if isinstance(exc, ModelOutputLimitError):
                            failure_context.update(
                                {
                                    "reason": exc.reason,
                                    "status": exc.status,
                                    "tool_name": exc.tool_name,
                                    "tool_call_id": exc.tool_call_id,
                                    "arguments_source": exc.arguments_source,
                                    "argument_type": exc.argument_type,
                                    "argument_length": exc.argument_length,
                                }
                            )
                        logger.exception(
                            "处理会话消息失败",
                            extra=failure_context,
                        )
                        # 业务或模型异常时尽量保留已经写入的消息和工具账本。
                        await _stage_turn_failure(db, execution, bus, failure_event(exc))
                    execution.finishing = True
                    try:
                        await db.commit()
                    except AgentException as exc:
                        if exc.error_code != "task_queue_unavailable":
                            raise
                        # 事务已经提交，不能再写失败终态或丢掉本回合登记的后继唤醒。
                        logger.exception("回合已提交，后台任务派发未确认，运行 ID=%s", run_key)
                    committed = True
                    status = await _run_status(db, execution.run_id)
                    if not activation and status == "queued":
                        # 审批可能赶在提交后的状态读取之前。这里结束的是上一次挂起的执行。
                        status = "awaiting_interaction"
            except Exception as exc:
                execution.finishing = True
                failure = database_timeout_error(exc) or exc
                logger.exception(
                    "后台执行失败",
                    extra={
                        "session_id": execution.session_id,
                        "run_id": run_key,
                        "error_type": type(failure).__name__,
                    },
                )
                if not committed:
                    pending_wakes.clear()
                    pending_after_commit.clear()
                    if failure_event is not None:
                        status = await _finish_failed_turn(execution, bus, failure_event(failure))
                        committed = status is not None
                        if not committed:
                            pending_wakes.clear()
            if committed:
                for action in pending_after_commit:
                    try:
                        await action()
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        logger.exception(
                            "执行数据库提交后的动作失败",
                            extra={"run_id": run_key},
                        )
    except asyncio.CancelledError:
        cancelled = True
        if not committed:
            pending_wakes.clear()
    finally:
        execution.finishing = True
        _pending_after_commit.reset(after_commit_token)
        _pending_wakes.reset(wake_token)
        _committed_wakes.reset(committed_wake_token)
        stopped = cancelled or execution.cancel_requested
        if activation and (status is None or status in ACTIVATION_ACTIVE_STATUSES):
            status = await stop_activation_execution(execution.run_id, cancelled=stopped)
        await bus.close()
        # 回合由取消接口另写终态，激活只有当前执行负责收尾。
        if status is not None and (activation or not stopped):
            event = RunEvent.run_end(
                run_key, run_end_status(status), cancelled=stopped and status == "interrupted"
            )
            try:
                await bus.write_terminal(event)
                await store.expire(run_key, settings.run_stream_ttl_seconds)
            except Exception:
                logger.exception("写入 Run 终态事件失败", extra={"run_id": run_key})
        try:
            await _persist_last_event_offset(
                execution.offset_model,
                execution.run_id,
                offsets.reserved_through,
            )
        except Exception:
            logger.exception("持久化事件序号上界失败", extra={"run_id": run_key})
        if committed_wakes or pending_wakes:
            await dispatch_wakes(committed_wakes + pending_wakes)
        execution.bus = None
        logger.info(
            "后台执行已结束",
            extra={"run_id": run_key, "status": status, "cancelled": cancelled},
        )


async def _recover_activation(execution: _Execution, *, cancelled: bool) -> None:
    """事件流初始化前失败或取消，已通知的订阅者也应收到终态。"""
    status = await stop_activation_execution(execution.run_id, cancelled=cancelled)
    if execution.bus is None and status in ("failed", "interrupted"):
        event = RunEvent.run_end(
            str(execution.run_id), status, cancelled=cancelled and status == "interrupted",
        )
        await _write_detached_end(TeamActivationRecord, execution.run_id, event, ())


async def stop_activation_execution(activation_id: UUID, *, cancelled: bool) -> str | None:
    """执行会话已经退出，另开事务回收未完成的激活，提交后再唤醒普通邮箱收件人。"""
    from team.service import TeamService

    try:
        async with AsyncSessionLocal.begin() as db:
            team = TeamService(db)
            wakes = await team.stop_activation(activation_id, cancelled=cancelled)
            state = await team.get_activation_execution(activation_id)
        if wakes:
            await dispatch_wakes(wakes)
        return state.status if state is not None else None
    except Exception:
        logger.exception(
            "持久化队友激活异常终态失败",
            extra={"activation_id": str(activation_id), "cancelled": cancelled},
        )
        return None


async def _finish_failed_turn(
    execution: _Execution,
    bus: RunStreamBus,
    event: StreamEvent,
) -> str | None:
    """原执行会话已关闭并回滚，在独立事务里补终态。"""
    try:
        async with AsyncSessionLocal.begin() as db:
            await _stage_turn_failure(db, execution, bus, event)
            return await _run_status(db, execution.run_id)
    except Exception:
        logger.exception(
            "持久化交互轮次异常终态失败",
            extra={"session_id": execution.session_id, "turn_id": str(execution.run_id)},
        )
        # 数据库仍可能留着活跃轮次，保留停止入口，不向客户端伪报终态。
        return None


async def _stage_turn_failure(
    db: AsyncSession, execution: _Execution, bus: RunStreamBus, event: StreamEvent,
) -> None:
    """写终态，并登记提交后才发出的错误事件与后继唤醒。"""
    wakes = await SessionService(db).fail_turn(execution.session_id, execution.run_id)
    if wakes is None:
        return
    wake(wakes)
    defer_after_commit(lambda: bus.emit(event))


async def _run_status(db: AsyncSession, run_id: UUID) -> str:
    turn = await SessionService(db).get_turn_execution(run_id)
    if turn is not None:
        return turn.status
    from team.service import TeamService

    activation = await TeamService(db).get_activation_execution(run_id)
    return "failed" if activation is None else activation.status


async def _resume_watermarks(
    db: AsyncSession,
    execution: _Execution,
) -> tuple[int, dict[str, int]]:
    """读取各条持久化历史对应的事件水位，续跑时丢弃上次未落库的内容。"""
    from team.service import TeamService

    team = TeamService(db)
    sub_run_watermarks = await team.sub_run_stream_watermarks(execution.run_id)
    if execution.offset_model is SessionTurnRecord:
        from workflow.service import WorkflowService

        session_watermark = await SessionService(db).turn_stream_watermark(execution.run_id)
        workflow_watermark = await WorkflowService(db).turn_stream_watermark(execution.run_id)
        return max(session_watermark, workflow_watermark), sub_run_watermarks
    return await team.activation_stream_watermark(execution.run_id), sub_run_watermarks


def run_end_status(status: str) -> str:
    """将仍标记为 running 的异常结束映射为中断。"""
    return "interrupted" if status == "running" else status


async def write_detached_run_end(
    run_id: UUID,
    termination: TurnTermination,
    *,
    cancelled: bool,
    closing: tuple[BusEvent, ...] = (),
) -> None:
    """数据库终态提交后，按序补写收尾事件和 run_end。"""
    run_key = str(run_id)
    event = RunEvent.run_end(
        run_key,
        run_end_status(termination.status),
        cancelled=cancelled,
    )
    await _write_detached_end(SessionTurnRecord, run_id, event, closing)


async def _write_detached_end(
    model: type[SessionTurnRecord | TeamActivationRecord],
    run_id: UUID,
    event: RunEvent,
    closing: tuple[BusEvent, ...],
) -> None:
    """回合和激活各自在自己的运行记录上分配、保存补发的终态序号。"""
    run_key = str(run_id)
    offsets = _DatabaseOffsetSource(model, run_id)
    try:
        store = get_run_event_store()
        for item in (*closing, event):
            item.sequence = await offsets.take()
            await store.append(run_key, json.dumps(item.to_dict(), ensure_ascii=False))
        await store.expire(run_key, settings.run_stream_ttl_seconds)
        await _persist_last_event_offset(model, run_id, offsets.reserved_through)
    except Exception:
        logger.exception("补写 Run 终态事件失败", extra={"run_id": run_key})


async def _persist_last_event_offset(
    model: type[SessionTurnRecord | TeamActivationRecord],
    run_id: UUID,
    offset: int,
) -> None:
    """把已预留的序号上界写回运行记录，供无 Stream 时合成终态使用。"""
    async with AsyncSessionLocal() as db:
        await db.execute(
            update(model)
            .where(model.id == run_id)
            .values(last_event_offset=func.greatest(model.last_event_offset, offset))
        )
        await db.commit()


async def cancel_turn(
    db: AsyncSession,
    session_id: UUID,
    turn_id: UUID,
    wake: Callable[[Iterable[WakeHint]], None],
) -> TurnTermination:
    """停止本地执行并写入轮次取消终态。"""
    execution = _executions.get(turn_id)
    if execution is not None and execution.session_id != session_id:
        execution = None
    if execution is not None and execution.task is not None and not execution.task.done():
        # 开始收尾后由数据库决定停止请求是否还能生效，避免打断已提交的后继唤醒。
        if not execution.finishing or execution.resume_wake is not None:
            # 若审批后还在等旧执行结束，先阻止完成回调抢在停止事务之前认领同一回合。
            execution.cancel_requested = True
        if not execution.finishing:
            execution.task.cancel()
        await asyncio.wait({execution.task}, timeout=LOCAL_STOP_TIMEOUT_SECONDS)

    service = SessionService(db)
    session, turn = await service.lock_turn_for_cancel(session_id, turn_id)
    if turn.status == "awaiting_interaction":
        termination = await stop_waiting_turn(db, turn)
    else:
        termination = await service.finish_turn_cancel(session, turn)
    await db.commit()
    if execution is not None:
        execution.cancel_requested = True
    await write_detached_run_end(
        termination.turn_id,
        termination,
        cancelled=True,
        closing=termination.closing,
    )
    if termination.wake:
        wake(termination.wake)
    return termination


def stop_accepting_executions() -> None:
    """关闭阶段停止接受新的后台执行。"""
    global _shutting_down
    _shutting_down = True


async def shutdown_executions(timeout: float = LOCAL_STOP_TIMEOUT_SECONDS) -> None:
    """取消本进程尚未完成的后台执行。"""
    tasks: set[asyncio.Task[None]] = set()
    for execution in _executions.values():
        if execution.task is not None and not execution.task.done():
            if not execution.finishing or execution.offset_model is SessionTurnRecord:
                execution.cancel_requested = True
                execution.task.cancel()
            tasks.add(execution.task)
    if tasks:
        deadline = asyncio.get_running_loop().time() + timeout
        await asyncio.wait(tasks, timeout=timeout)
        # 首次调度前取消会在完成回调里创建补偿任务，关闭数据库前需在剩余时限内等它提交。
        pending = [
            run.task for run in _executions.values()
            if run.finishing and run.task is not None and run.task not in tasks
        ]
        if pending:
            remaining = max(0, deadline - asyncio.get_running_loop().time())
            await asyncio.wait(pending, timeout=remaining)
        logger.info("进程退出，已停止本地后台执行", extra={"count": len(tasks)})


def local_execution_count() -> int:
    """返回本进程正在执行的运行数。"""
    return sum(
        1
        for execution in _executions.values()
        if execution.task is not None and not execution.task.done()
    )


def local_execution_task(run_id: UUID) -> asyncio.Task[None] | None:
    """返回本进程中指定运行的后台任务。"""
    execution = _executions.get(run_id)
    return None if execution is None else execution.task
