"""工作单元网关：事务脚本的唯一执行入口（docs/short-transaction-design.md §5）。

write：开短会话并立即检出连接 → 置脚本作用域（G1）→ run_sync 里先执行围栏、再执行脚本并 flush →
提交、关闭会话 → 按序发出脚本交回的事件，再交出唤醒提示。read：REPEATABLE READ 只读事务里执行读脚本。
任何异常都回滚（关闭会话即回滚），事件与提示一条不发；围栏失租时回滚之后通知事件总线，再重抛。
工作单元在内部任务里执行，调用方被取消时等它结束再重抛取消，取消只落在两个工作单元之间（§5.4）。
"""

import asyncio
import logging
import time
from collections.abc import Callable, Coroutine, Mapping
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, Concatenate

from sqlalchemy import event
from sqlalchemy.engine import Engine
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import Session
from sqlalchemy.pool import Pool

from core.errors import AgentException, LeaseLostError
from core.event_bus import RunBus
from core.wake import RUN_KINDS, RunKind
from harness.app.uow_port import FenceCheck, Outcome, RunFence, SchedulerHints

logger = logging.getLogger(__name__)

# G2：脚本（含围栏与 flush）超过这个耗时记告警，只观测、不拦截。
SLOW_SCRIPT_SECONDS = 0.1
# 读脚本一个快照：多查询组合读到一致状态，误写由数据库拒绝（§5.3）。
_READ_ONLY_OPTIONS = {"isolation_level": "REPEATABLE READ", "postgresql_readonly": True}

type SessionMaker = async_sessionmaker[AsyncSession]


@dataclass
class _ScriptScope:
    """正在执行的脚本：G1 据此识别脚本内的连接检出，G2 据此累计行数。"""

    name: str
    rows: int = 0


# greenlet 继承调用任务的 context，脚本里触发的 SQLAlchemy 事件读得到它；只在工作单元的内部任务里设置。
_ACTIVE_SCRIPT: ContextVar[_ScriptScope | None] = ContextVar("uow_active_script", default=None)


class NestedConnectionError(RuntimeError):
    """事务脚本里又检出了一条数据库连接（G1）。"""


@event.listens_for(Pool, "checkout")
def _forbid_checkout_in_script(dbapi_connection: Any, record: Any, proxy: Any) -> None:
    """G1：本会话的连接在进入脚本前已经检出，脚本作用域里的任何检出都是另开连接。"""
    scope = _ACTIVE_SCRIPT.get()
    if scope is not None:
        raise NestedConnectionError(f"事务脚本 {scope.name} 内不得再检出数据库连接")


@event.listens_for(Engine, "after_cursor_execute")
def _count_script_rows(
    conn: Any,
    cursor: Any,
    statement: str,
    parameters: Any,
    context: Any,
    executemany: bool,
) -> None:
    """G2：累计脚本里各语句返回或影响的行数，随耗时告警一起记录。"""
    scope = _ACTIVE_SCRIPT.get()
    if scope is not None and cursor.rowcount > 0:
        scope.rows += cursor.rowcount


class SqlUnitOfWork:
    """UnitOfWork 的 SQLAlchemy 实现：全仓唯一持有 AsyncSession 的地方，由组装根按执行构造。

    fences 按运行种类注册所属域的围栏函数，网关因此不导入任何 feature 包；构造时即校验种类齐全。
    """

    def __init__(
        self,
        sessions: SessionMaker,
        *,
        bus: RunBus,
        hints: SchedulerHints,
        fences: Mapping[RunKind, FenceCheck],
    ) -> None:
        missing = [kind for kind in RUN_KINDS if kind not in fences]
        if missing:
            raise AgentException.message(f"围栏注册表缺少运行种类：{'、'.join(missing)}")
        self._sessions = sessions
        self._bus = bus
        self._hints = hints
        self._fences = dict(fences)

    async def write[**P, T](
        self,
        fence: RunFence | None,
        script: Callable[Concatenate[Session, P], Outcome[T]],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> T:
        name = _script_name(script)

        def body(db: Session) -> Outcome[T]:
            if fence is not None:
                self._fences[fence.kind](db, fence)
            outcome = script(db, *args, **kwargs)
            if not isinstance(outcome, Outcome):
                raise TypeError(
                    f"写脚本 {name} 必须返回 Outcome，实际返回 {type(outcome).__name__}"
                )
            db.flush()
            return outcome

        return await _finish_despite_cancel(self._write(name, body))

    async def read[**P, T](
        self,
        script: Callable[Concatenate[Session, P], T],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> T:
        name = _script_name(script)

        def body(db: Session) -> T:
            value = script(db, *args, **kwargs)
            if isinstance(value, Outcome):
                raise TypeError(f"读脚本 {name} 不得返回 Outcome：只读事务产生不了事件与唤醒提示")
            # 未 flush 的 ORM 改动同样交给只读事务拒绝，而不是在关闭会话时被静默丢弃。
            db.flush()
            return value

        return await _finish_despite_cancel(self._read(name, body))

    async def _write[T](self, name: str, body: Callable[[Session], Outcome[T]]) -> T:
        try:
            async with self._sessions() as session:
                await session.connection()
                outcome = await _run_script(session, name, body)
                await session.commit()
        except LeaseLostError:
            # 退出 async with 时会话已关闭、事务已回滚，此后才让事件总线停止写入。
            self._bus.mark_lease_lost()
            raise
        await self._publish(name, outcome)
        return outcome.value

    async def _read[T](self, name: str, body: Callable[[Session], T]) -> T:
        async with self._sessions() as session:
            await session.connection(execution_options=_READ_ONLY_OPTIONS)
            # 只读事务没有可提交的内容，关闭会话即回滚。
            return await _run_script(session, name, body)

    async def _publish(self, name: str, outcome: Outcome[Any]) -> None:
        """提交之后按序发出事件、交出唤醒提示。

        数据已经提交，数据库是唯一事实来源：单条失败只记日志，不把一次成功的写变成异常，
        免得调用方当作失败去重试非幂等的脚本。
        """
        for bus_event in outcome.events:
            try:
                await self._bus.emit(bus_event)
            except Exception:
                logger.exception("提交后发出事件失败，脚本=%s", name, extra={"script": name})
        for wake in outcome.wake:
            try:
                self._hints.hint(wake)
            except Exception:
                logger.exception(
                    "提交后交出唤醒提示失败，脚本=%s，运行=%s:%s",
                    name,
                    wake.kind,
                    wake.run_id,
                    extra={"script": name},
                )


async def _run_script[T](session: AsyncSession, name: str, body: Callable[[Session], T]) -> T:
    """置脚本作用域后进入 run_sync（G1）；计时，超过阈值记告警（G2）。"""
    scope = _ScriptScope(name)
    token = _ACTIVE_SCRIPT.set(scope)
    started = time.perf_counter()
    try:
        return await session.run_sync(body)
    finally:
        elapsed_ms = round((time.perf_counter() - started) * 1000)
        _ACTIVE_SCRIPT.reset(token)
        if elapsed_ms > SLOW_SCRIPT_SECONDS * 1000:
            logger.warning(
                "事务脚本耗时过长：脚本=%s，耗时=%d 毫秒，行数=%d",
                name,
                elapsed_ms,
                scope.rows,
                extra={"script": name, "elapsed_ms": elapsed_ms, "rows": scope.rows},
            )


async def _finish_despite_cancel[T](work: Coroutine[Any, Any, T]) -> T:
    """在内部任务里把工作单元跑完：调用方被取消时等它结束，再把取消重抛给调用方（§5.4）。

    不延后时，取消会打断脚本里的语句或提交，连接被作废、提交结果未知；延后之后，提交了的一定发出了事件，
    没提交的一定回滚了。等待时长由数据库超时封顶。
    """
    task = asyncio.create_task(work)
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        if task.cancelled():
            # 内部任务自身被取消（如事件循环关停时统一取消），没有可等的了。
            raise
        await _wait_ignoring_cancel(task)
        _log_discarded_failure(task)
        raise


async def _wait_ignoring_cancel(task: asyncio.Task[Any]) -> None:
    """等内部任务结束；等待期间调用方再次被取消也继续等。"""
    while not task.done():
        try:
            await asyncio.wait((task,))
        except asyncio.CancelledError:
            continue


def _log_discarded_failure(task: asyncio.Task[Any]) -> None:
    """调用方已取消、拿不到结果：工作单元若以异常结束，记日志后丢弃。"""
    if task.cancelled():
        return
    error = task.exception()
    if error is not None:
        logger.warning(
            "调用方已取消，工作单元随后以异常结束：%s",
            type(error).__name__,
            exc_info=error,
        )


def _script_name(script: Callable[..., object]) -> str:
    """守卫与日志用的脚本名：模块加限定名；拿不到限定名时退回 repr。"""
    qualname = getattr(script, "__qualname__", None)
    if qualname is None:
        return repr(script)
    module = getattr(script, "__module__", None)
    return f"{module}.{qualname}" if module else qualname
