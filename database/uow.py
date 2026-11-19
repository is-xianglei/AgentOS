"""工作单元网关：事务脚本的唯一执行入口（docs/short-transaction-design.md §5）。

write：开短会话并立即检出连接 → 置脚本作用域（G1）→ run_sync 里先执行围栏、再执行脚本并 flush →
提交、关闭会话 → 按序发出脚本交回的事件，再交出唤醒提示。read：REPEATABLE READ 只读事务里执行读脚本。
任何异常都回滚（关闭会话即回滚），事件与提示一条不发；围栏失租时回滚之后通知事件总线，再重抛。
工作单元在内部任务里执行，调用方被取消时等它结束再重抛取消，取消只落在两个工作单元之间（§5.4）。
脚本交回的值在提交之前检查，含 ORM 实例即抛 TypeError 并回滚（R8 的运行时部分，§3.2）。

时限（§5.4、§14）：等连接、等锁、单条语句、事务内空闲由引擎的连接池与连接参数给出（database/engine.py），
事务总时长由网关在每条语句之前核对；脚本可用 script_limits 显式放宽单条语句与总时长。撞上时限或锁冲突时
事务已整体回滚，网关把驱动异常转成 DatabaseTimeoutError，调用方按失败处理。锁冲突（等锁超时、死锁）先换新事务
重做一次：脚本只有数据库副作用（R1～R4）、不改入参，事件与提示提交后才发出，重做与第一次执行没有区别；
其余时限出自脚本本身或进程过载，立即重做无益，直接报错。

三种网关共用一份私有实现，公开端口分开（harness/app/uow_port.py）：
- SqlUnitOfWork 属于一次执行：事件总线与调度器提示口必填，write 收围栏，写脚本返回 Outcome；
- DetachedSqlUnitOfWork 不属于任何执行（调度器认领、进程级的 MCP OAuth 存储、HTTP 请求）：write 不收围栏，
  写脚本直接返回值，产生不了事件与唤醒提示；交回 Outcome 在提交之前报错回滚；
- RequestSqlUnitOfWork 是 HTTP 请求里要唤醒运行的写：不带围栏，写脚本返回 Outcome，唤醒提示交给调度器，
  交回事件在提交之前报错回滚（请求路径没有事件流的写入权）。
"""

import asyncio
import dataclasses
import logging
import time
from collections.abc import Callable, Coroutine, Iterable, Mapping
from contextlib import AbstractAsyncContextManager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from datetime import time as time_of_day
from decimal import Decimal
from functools import cache
from typing import Any, Concatenate
from uuid import UUID

from pydantic import BaseModel
from sqlalchemy import event, inspect, text
from sqlalchemy.engine import Engine, Row
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapper, Session
from sqlalchemy.pool import Pool

from core.errors import AgentException, DatabaseTimeoutError, LeaseLostError
from core.event_bus import RunBus
from core.wake import RUN_KINDS, RunKind, WakeHint
from database.engine import milliseconds
from harness.app.uow_port import (
    FenceCheck,
    Outcome,
    RunFence,
    SchedulerHints,
    declared_limits,
)

logger = logging.getLogger(__name__)

# G2：脚本（含围栏与 flush）超过这个耗时记告警，只观测、不拦截。
SLOW_SCRIPT_SECONDS = 0.1
# 读脚本一个快照：多查询组合读到一致状态，误写由数据库拒绝（§5.3）。
_READ_ONLY_OPTIONS = {"isolation_level": "REPEATABLE READ", "postgresql_readonly": True}
# R8 运行时检查下探的层数上限：覆盖「列表 → 值对象 → 字段容器 → 嵌套值对象」这类形状，
# 不展开更深的 JSON；原子值走快速路径，开销随元素个数线性增长。
_ENTITY_SCAN_DEPTH = 6
_ATOMIC_TYPES: frozenset[type] = frozenset(
    {
        str,
        int,
        float,
        bool,
        bytes,
        type(None),
        Decimal,
        UUID,
        date,
        datetime,
        time_of_day,
        timedelta,
    }
)
# 类型是否为映射类（其实例即 ORM 实例，含不继承项目 Base 的映射类），按类型缓存。
_MAPPED_TYPES: dict[type, bool] = {}

# 打开一个短会话的工厂：生产路径是 async_sessionmaker，测试可给共享连接的工厂。
type SessionMaker = Callable[[], AbstractAsyncContextManager[AsyncSession]]

# 脚本声明了更长的单条语句上限时，在事务开头设置；SET LOCAL 随事务结束恢复，连接归还时不留痕迹。
_SET_STATEMENT_TIMEOUT = text("SELECT set_config('statement_timeout', :value, true)")


@dataclass(frozen=True)
class _UnitLimits:
    """一个工作单元的时限：statement_seconds 为空表示沿用连接上的全局值。"""

    statement_seconds: float | None
    transaction_seconds: float


@dataclass(frozen=True)
class _LimitFailure:
    """撞上数据库时限或锁冲突：reason 进日志与错误详情，text 是给调用方的中文消息，retry 表示换新事务重做一次。"""

    reason: str
    text: str
    retry: bool = False


# 按 SQLSTATE 识别：服务器回了错误，事务一定没有提交。连接断开等没有 SQLSTATE 的错误提交结果未知，不在此列，
# 原样抛给调用方（§5.4：执行体按失败处理，终态脚本在锁内按库重读收敛）。
_SQLSTATE_FAILURES: dict[str, _LimitFailure] = {
    "55P03": _LimitFailure("lock_timeout", "数据库繁忙：等待数据锁超时，请稍后重试", retry=True),
    "40P01": _LimitFailure("deadlock", "数据库繁忙：与其他操作发生锁冲突，请稍后重试", retry=True),
    "57014": _LimitFailure("statement_timeout", "数据库繁忙：语句执行超时，请稍后重试"),
    "25P03": _LimitFailure(
        "idle_in_transaction_timeout", "数据库事务空闲超时，已被数据库断开，请稍后重试"
    ),
}
_POOL_TIMEOUT = _LimitFailure("pool_timeout", "数据库繁忙：等待数据库连接超时，请稍后重试")
_TRANSACTION_TIMEOUT = _LimitFailure(
    "transaction_timeout", "数据库事务超过时长上限，已回滚，请稍后重试"
)


class _TransactionDeadline(Exception):
    """脚本的事务超过总时长上限：在下一条语句执行之前抛出，网关转成 DatabaseTimeoutError。"""


@dataclass
class _ScriptScope:
    """正在执行的脚本：G1 据此识别脚本内的连接检出，G2 据此累计行数，事务总时长据 deadline 核对。"""

    name: str
    deadline: float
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


@event.listens_for(Engine, "before_cursor_execute")
def _enforce_transaction_deadline(
    conn: Any,
    cursor: Any,
    statement: str,
    parameters: Any,
    context: Any,
    executemany: bool,
) -> None:
    """事务总时长上限：脚本里的每条语句执行之前核对，过了截止时间就抛出，整个事务回滚。

    在语句边界核对即可封顶：执行中的语句由 statement_timeout 打断，语句之间的空闲由 idle 超时断开，
    事务最长持续总时长上限再加一条语句的上限。不用 PostgreSQL 17 的 transaction_timeout：服务器版本无关，
    且脚本声明的放宽由网关一处执行。
    """
    scope = _ACTIVE_SCRIPT.get()
    if scope is not None and time.monotonic() > scope.deadline:
        raise _TransactionDeadline(f"事务脚本 {scope.name} 超过事务总时长上限")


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


class _Gateway:
    """三种网关共用的私有实现：开短会话并立即检出连接、置脚本作用域、提交或回滚、读脚本的只读事务，
    以及时限：transaction_seconds 是事务总时长的全局上限，脚本声明的时限优先。"""

    def __init__(self, sessions: SessionMaker, *, transaction_seconds: float) -> None:
        if transaction_seconds <= 0:
            raise AgentException.message("事务总时长上限必须大于 0")
        self._sessions = sessions
        self._transaction_seconds = transaction_seconds

    def _limits(self, script: Callable[..., object]) -> _UnitLimits:
        declared = declared_limits(script)
        if declared is None:
            return _UnitLimits(None, self._transaction_seconds)
        return _UnitLimits(declared.statement_seconds, declared.transaction_seconds)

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
            _reject_entities(name, "返回值", value)
            # 未 flush 的 ORM 改动同样交给只读事务拒绝，而不是在关闭会话时被静默丢弃。
            db.flush()
            return value

        return await _finish_despite_cancel(name, self._read(name, self._limits(script), body))

    async def _read[T](self, name: str, limits: _UnitLimits, body: Callable[[Session], T]) -> T:
        async def once() -> T:
            async with self._sessions() as session:
                await session.connection(execution_options=_READ_ONLY_OPTIONS)
                # 只读事务没有可提交的内容，关闭会话即回滚。
                return await _run_script(session, name, limits, body)

        return await _within_limits(name, once)

    async def _commit[T](self, name: str, limits: _UnitLimits, body: Callable[[Session], T]) -> T:
        """在一个短事务里执行 body 并提交；任何异常都随关闭会话回滚。"""

        async def once() -> T:
            async with self._sessions() as session:
                await session.connection()
                value = await _run_script(session, name, limits, body)
                await session.commit()
            return value

        return await _within_limits(name, once)


class SqlUnitOfWork(_Gateway):
    """UnitOfWork 的 SQLAlchemy 实现：属于一次执行，由组装根按执行构造。

    fences 按运行种类注册所属域的围栏函数，网关因此不导入任何 feature 包；构造时即校验种类齐全。
    bus 是本执行的事件出口（失租时据此停写），hints 是本进程调度器的提示口，两者都必填。
    """

    def __init__(
        self,
        sessions: SessionMaker,
        *,
        bus: RunBus,
        hints: SchedulerHints,
        fences: Mapping[RunKind, FenceCheck],
        transaction_seconds: float,
    ) -> None:
        missing = [kind for kind in RUN_KINDS if kind not in fences]
        if missing:
            raise AgentException.message(f"围栏注册表缺少运行种类：{'、'.join(missing)}")
        super().__init__(sessions, transaction_seconds=transaction_seconds)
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
            # 返回值与事件都在会话关闭之后才被使用。
            _reject_entities(name, "返回值", outcome.value)
            _reject_entities(name, "事件", outcome.events)
            db.flush()
            return outcome

        return await _finish_despite_cancel(name, self._write(name, self._limits(script), body))

    async def _write[T](
        self, name: str, limits: _UnitLimits, body: Callable[[Session], Outcome[T]]
    ) -> T:
        try:
            outcome = await self._commit(name, limits, body)
        except LeaseLostError:
            # 会话已关闭、事务已回滚，此后才让事件总线停止写入。
            self._bus.mark_lease_lost()
            raise
        await self._publish(name, outcome)
        return outcome.value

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
        _hand_over(self._hints, name, outcome.wake)


class RequestSqlUnitOfWork(_Gateway):
    """RequestUnitOfWork 的 SQLAlchemy 实现：HTTP 请求里要唤醒运行的写，由组装根构造。

    不属于任何执行：没有围栏，也没有事件出口（事件流的 offset 由执行在租约内分配，请求路径无权写入）。
    写脚本交回事件即在提交之前报错回滚，不静默丢弃；唤醒提示提交后交给调度器提示口，hints 必填。
    """

    def __init__(
        self, sessions: SessionMaker, *, hints: SchedulerHints, transaction_seconds: float
    ) -> None:
        super().__init__(sessions, transaction_seconds=transaction_seconds)
        self._hints = hints

    async def write[**P, T](
        self,
        fence: None,
        script: Callable[Concatenate[Session, P], Outcome[T]],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> T:
        name = _script_name(script)
        if fence is not None:
            raise TypeError(f"写脚本 {name} 在请求路径上执行，不代表任何运行，不得带围栏")

        def body(db: Session) -> Outcome[T]:
            outcome = script(db, *args, **kwargs)
            if not isinstance(outcome, Outcome):
                raise TypeError(
                    f"写脚本 {name} 必须返回 Outcome，实际返回 {type(outcome).__name__}"
                )
            if outcome.events:
                raise TypeError(f"写脚本 {name} 交回了事件：请求路径没有事件流的写入权")
            _reject_entities(name, "返回值", outcome.value)
            db.flush()
            return outcome

        return await _finish_despite_cancel(name, self._write(name, self._limits(script), body))

    async def _write[T](
        self, name: str, limits: _UnitLimits, body: Callable[[Session], Outcome[T]]
    ) -> T:
        outcome = await self._commit(name, limits, body)
        _hand_over(self._hints, name, outcome.wake)
        return outcome.value


def _hand_over(hints: SchedulerHints, name: str, wakes: Iterable[WakeHint]) -> None:
    """提交之后把唤醒提示逐个交给调度器提示口；单条失败只记日志，提示丢了只多一个轮询周期的延迟。"""
    for wake in wakes:
        try:
            hints.hint(wake)
        except Exception:
            logger.exception(
                "提交后交出唤醒提示失败，脚本=%s，提示=%s",
                name,
                wake,
                extra={"script": name},
            )


class DetachedSqlUnitOfWork(_Gateway):
    """DetachedUnitOfWork 的 SQLAlchemy 实现：不属于任何执行，没有围栏、事件出口与调度器提示口。

    写脚本直接返回值；交回 Outcome 说明脚本想发事件或唤醒提示，这里没有出口，提交之前报错回滚，不静默丢弃。
    """

    async def write[**P, T](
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
                raise TypeError(
                    f"写脚本 {name} 不得返回 Outcome：网关不属于任何执行，没有事件出口与调度器提示口"
                )
            _reject_entities(name, "返回值", value)
            db.flush()
            return value

        return await _finish_despite_cancel(name, self._commit(name, self._limits(script), body))


async def _within_limits[T](name: str, once: Callable[[], Coroutine[Any, Any, T]]) -> T:
    """执行一次工作单元；撞上数据库时限或锁冲突时转成 DatabaseTimeoutError，锁冲突先换新事务重做一次。"""
    try:
        return await once()
    except (DBAPIError, PoolTimeoutError, _TransactionDeadline) as exc:
        failure = _limit_failure(exc)
        if failure is None:
            raise
        if not failure.retry:
            raise _limit_error(name, failure) from exc
        logger.warning(
            "事务脚本遇到锁冲突，事务已回滚，换新事务重做一次：脚本=%s，原因=%s",
            name,
            failure.reason,
            extra={"script": name, "reason": failure.reason},
        )
    try:
        return await once()
    except (DBAPIError, PoolTimeoutError, _TransactionDeadline) as exc:
        failure = _limit_failure(exc)
        if failure is None:
            raise
        raise _limit_error(name, failure) from exc


def _limit_failure(exc: Exception) -> _LimitFailure | None:
    if isinstance(exc, _TransactionDeadline):
        return _TRANSACTION_TIMEOUT
    if isinstance(exc, PoolTimeoutError):
        return _POOL_TIMEOUT
    sqlstate = getattr(getattr(exc, "orig", None), "sqlstate", None)
    return _SQLSTATE_FAILURES.get(sqlstate) if isinstance(sqlstate, str) else None


def _limit_error(name: str, failure: _LimitFailure) -> DatabaseTimeoutError:
    """记一条中文告警（只有脚本名与原因，不含 SQL、参数与连接信息），返回给调用方的错误。"""
    logger.warning(
        "事务脚本撞上数据库时限，事务已回滚：脚本=%s，原因=%s",
        name,
        failure.reason,
        extra={"script": name, "reason": failure.reason},
    )
    return DatabaseTimeoutError(failure.text, {"reason": failure.reason})


async def _run_script[T](
    session: AsyncSession, name: str, limits: _UnitLimits, body: Callable[[Session], T]
) -> T:
    """置脚本作用域后进入 run_sync（G1）；计时，超过阈值记告警（G2）。

    事务总时长从这里起算（连接已检出）；脚本声明了单条语句上限时，先在本事务里 SET LOCAL，不计入脚本的行数。
    """
    deadline = time.monotonic() + limits.transaction_seconds
    if limits.statement_seconds is not None:
        value = str(milliseconds(limits.statement_seconds))
        await session.execute(_SET_STATEMENT_TIMEOUT, {"value": value})
    scope = _ScriptScope(name, deadline=deadline)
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


async def _finish_despite_cancel[T](name: str, work: Coroutine[Any, Any, T]) -> T:
    """在内部任务里把工作单元跑完：调用方被取消时等它结束，再把取消重抛给调用方（§5.4）。

    不延后时，取消会打断脚本里的语句或提交，连接被作废、提交结果未知；延后之后，提交了的一定发出了事件，
    没提交的一定回滚了。等待时长由数据库超时封顶。
    内部任务的结局只由这里取走：用 asyncio.wait 等而不用 asyncio.shield。Python 3.14 起外层先被取消时，shield
    会把内部任务随后的异常另报给事件循环（exception in shielded future），失租这类预期结局也被报成未处理异常。
    """
    task = asyncio.create_task(work)
    try:
        await asyncio.wait((task,))
    except asyncio.CancelledError:
        await _wait_ignoring_cancel(task)
        _log_discarded_failure(name, task)
        raise
    # 内部任务被取消（如事件循环关停时统一取消）时，这里同样抛 CancelledError。
    return task.result()


async def _wait_ignoring_cancel(task: asyncio.Task[Any]) -> None:
    """等内部任务结束；等待期间调用方再次被取消也继续等。"""
    while not task.done():
        try:
            await asyncio.wait((task,))
        except asyncio.CancelledError:
            continue


def _log_discarded_failure(name: str, task: asyncio.Task[Any]) -> None:
    """调用方已取消、拿不到结果：工作单元若以异常结束，在这里取走异常并记日志后丢弃。

    失租是预期结局（围栏拒绝写入、事务已回滚、事件总线已停写，终态由清除租约的一方负责），只记信息日志；
    其余异常记告警并带堆栈。
    """
    if task.cancelled():
        return
    error = task.exception()
    if error is None:
        return
    if isinstance(error, LeaseLostError):
        logger.info(
            "调用方已取消，工作单元因执行租约失效未提交：脚本=%s，原因=%s",
            name,
            error.details.get("reason"),
            extra={
                "script": name,
                "run_id": error.details.get("run_id"),
                "reason": error.details.get("reason"),
            },
        )
        return
    logger.warning(
        "调用方已取消，工作单元随后以异常结束：脚本=%s，错误类型=%s",
        name,
        type(error).__name__,
        exc_info=error,
        extra={"script": name},
    )


def _reject_entities(name: str, what: str, value: object) -> None:
    """R8：脚本交回的值里有 ORM 实例就抛 TypeError，在脚本内抛出因而整个事务回滚。

    会话关闭后实例的未加载属性一访问就抛错，改了也不会落库，所以实体只能留在脚本里，交回值对象。
    """
    found = _find_entity(value, _ENTITY_SCAN_DEPTH, {})
    if found is not None:
        where, entity = found
        raise TypeError(
            f"事务脚本 {name} 的{what}{where} 是 ORM 实例 {entity}：会话关闭后不可用，请改为返回值对象"
        )


def _find_entity(value: object, budget: int, seen: dict[int, int]) -> tuple[str, str] | None:
    """在 value 里找 ORM 实例，返回（相对 value 的位置，实体类名）。

    budget 是还能下探的层数；同一对象已按不少于当前的余量查过就跳过，环与共享引用不会重复展开。
    位置只在找到时才格式化，没有实例的大结果集只付遍历的开销。
    """
    kind = type(value)
    if kind in _ATOMIC_TYPES:
        return None
    mapped = _MAPPED_TYPES.get(kind)
    if mapped is None:
        mapped = _MAPPED_TYPES[kind] = isinstance(inspect(kind, raiseerr=False), Mapper)
    if mapped:
        return "", kind.__name__
    ident = id(value)
    if budget == 0 or seen.get(ident, -1) >= budget:
        return None
    seen[ident] = budget
    for template, members in _members(value, kind):
        for locator, member in members:
            if type(member) in _ATOMIC_TYPES:
                continue
            found = _find_entity(member, budget - 1, seen)
            if found is not None:
                return template.format(locator) + found[0], found[1]
    return None


def _members(value: Any, kind: type) -> tuple[tuple[str, Iterable[tuple[object, object]]], ...]:
    """可能装着实例的成员，按（位置模板，(定位, 成员) 序列）分组：序列与集合的元素、dict 的值与键、
    Pydantic 模型与 dataclass 的字段。Row 按序列展开，``select(实体)`` 的结果行里装的就是实例。
    常见的精确类型先判，省掉抽象基类的 isinstance。
    """
    if kind is list or kind is tuple:
        return (("[{}]", enumerate(value)),)
    if kind is dict:
        return ("[{!r}]", value.items()), ("[键 {!r}]", zip(value, value))
    if isinstance(value, BaseModel):
        extra = value.__pydantic_extra__ or {}
        return (".{}", value.__dict__.items()), (".{}", extra.items())
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        names = _dataclass_field_names(kind)
        return ((".{}", ((name, getattr(value, name)) for name in names)),)
    if isinstance(value, (list, tuple, Row)):
        return (("[{}]", enumerate(value)),)
    if isinstance(value, dict):
        return ("[{!r}]", value.items()), ("[键 {!r}]", zip(value, value))
    if isinstance(value, (set, frozenset)):
        return (("{{元素}}", zip(value, value)),)
    return ()


@cache
def _dataclass_field_names(kind: type) -> tuple[str, ...]:
    return tuple(field.name for field in dataclasses.fields(kind))


def _script_name(script: Callable[..., object]) -> str:
    """守卫与日志用的脚本名：模块加限定名；拿不到限定名时退回 repr。"""
    qualname = getattr(script, "__qualname__", None)
    if qualname is None:
        return repr(script)
    module = getattr(script, "__module__", None)
    return f"{module}.{qualname}" if module else qualname
