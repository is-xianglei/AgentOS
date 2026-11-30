"""工作单元端口：事务脚本的唯一执行入口与它的值类型（docs/short-transaction-design.md §5）。

数据层是同步的事务脚本：写脚本 ``def x(db: Session, *args) -> Outcome[T]``，读脚本 ``def x(db: Session, *args) -> T``。
动作层只经 ``UnitOfWork`` 执行脚本：write 先执行围栏（锁运行行、校验租约）再执行脚本并提交，
提交后才按序发出脚本交回的事件与唤醒提示；read 在 REPEATABLE READ 只读事务里执行。
不属于任何执行的进程级组件（调度器认领、MCP OAuth 存储）与 HTTP 请求用 ``DetachedUnitOfWork``：write 不收围栏，
写脚本 ``def x(db: Session, *args) -> T`` 直接返回值，产生不了事件与唤醒提示。HTTP 请求里要唤醒运行的写
（人工交互的决定与取消、建会话）用 ``RequestUnitOfWork``：唤醒提示提交后交给调度器，请求路径没有事件流的写入权。
端口分开，一个本该属于执行的网关不会因为漏传事件总线而退化成「没有出口」的网关。
实现在 database/uow.py，只在组装根实例化；Session 只作类型标注，本模块加载期不依赖 SQLAlchemy。
"""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Concatenate, Literal, Protocol
from uuid import UUID

from core.errors import LeaseLostError
from core.events import BusEvent
from core.wake import RUN_KINDS, RunKind, WakeHint

if TYPE_CHECKING:
    # 仅作类型标注：脚本收同步 Session，应用层加载期不导入 SQLAlchemy。
    from sqlalchemy.orm import Session

# checkpoint 只改运行行的普通列，terminal 要改键列（如 completed_message_id），锁级别不同（§5.2）。
type FenceLock = Literal["checkpoint", "terminal"]
_FENCE_LOCKS: tuple[FenceLock, ...] = ("checkpoint", "terminal")
_KIND_LABELS: dict[RunKind, str] = {"turn": "轮次", "activation": "激活"}


@dataclass(frozen=True)
class Outcome[T]:
    """写脚本的返回值：业务结果加提交后才发出的事件与唤醒提示，回滚时两者一并丢弃。"""

    value: T
    events: tuple[BusEvent, ...] = ()
    wake: tuple[WakeHint, ...] = ()


@dataclass(frozen=True)
class RunLease:
    """围栏锁住运行行后读到的租约状态；clock 是加锁之后取的数据库时钟。"""

    status: str
    owner: str | None
    expires_at: datetime | None
    clock: datetime


@dataclass(frozen=True)
class RunFence:
    """一次写所代表的运行：网关在脚本之前锁运行行，校验租约属于 owner、未过期、状态在 allow 内。

    子代理与 Workflow 成员用根运行的 run_id。
    """

    kind: RunKind
    run_id: UUID
    owner: str
    lock: FenceLock = "checkpoint"
    allow: frozenset[str] = frozenset({"running"})

    def __post_init__(self) -> None:
        if self.kind not in RUN_KINDS:
            raise ValueError(f"未知的运行种类: {self.kind}")
        if self.lock not in _FENCE_LOCKS:
            raise ValueError(f"未知的围栏锁级别: {self.lock}")
        if not self.allow:
            raise ValueError("围栏允许的运行状态不能为空")

    @property
    def exclusive(self) -> bool:
        """终态取 FOR UPDATE；检查点取 FOR NO KEY UPDATE，与外键检查和入队握手的 KEY SHARE 兼容。"""
        return self.lock == "terminal"

    def verify(self, lease: RunLease | None) -> None:
        """在锁内校验租约，任一不满足抛 LeaseLostError；lease 为 None 表示运行行不存在。"""
        violation = self._violation(lease)
        if violation is None:
            return
        reason, text = violation
        raise LeaseLostError.message(
            f"{_KIND_LABELS[self.kind]} {self.run_id} 的执行租约已丢失：{text}",
            {"kind": self.kind, "run_id": str(self.run_id), "reason": reason},
        )

    def _violation(self, lease: RunLease | None) -> tuple[str, str] | None:
        if lease is None:
            return "missing", "运行不存在"
        if lease.owner != self.owner:
            return "owner", "租约已不属于本执行"
        if lease.expires_at is None or lease.expires_at <= lease.clock:
            return "expired", "租约已过期"
        if lease.status not in self.allow:
            return "status", f"运行状态 {lease.status} 不允许本次写入"
        return None


# 所属域提供的围栏函数：按 fence.exclusive 锁运行行并调用 fence.verify；由组装根按运行种类注册。
type FenceCheck = Callable[[Session, RunFence], None]

# 脚本函数上记录显式时限的属性名，由 script_limits 写入、网关读取。
_LIMITS_ATTRIBUTE = "__script_limits__"


@dataclass(frozen=True)
class ScriptLimits:
    """脚本显式声明的数据库时限（秒），取代全局的单条语句上限与事务总时长上限（§14）。

    只给数据量随库或随用户增长的批量脚本用：默认时限对事务脚本已经足够，需要更长时间的脚本在定义处写明，不靠全局放宽。
    网关在事务开头 ``SET LOCAL statement_timeout``（事务结束即恢复），并按 transaction_seconds 核对总时长。
    """

    statement_seconds: float
    transaction_seconds: float

    def __post_init__(self) -> None:
        if not 0 < self.statement_seconds <= self.transaction_seconds:
            raise ValueError("脚本时限须满足 0 < 单条语句上限 <= 事务总时长上限")


def script_limits[F: Callable[..., object]](
    *, statement_seconds: float, transaction_seconds: float
) -> Callable[[F], F]:
    """装饰事务脚本，声明它需要的单条语句与事务总时长上限（秒）；函数本身不变。"""
    limits = ScriptLimits(statement_seconds, transaction_seconds)

    def mark(script: F) -> F:
        setattr(script, _LIMITS_ATTRIBUTE, limits)
        return script

    return mark


def declared_limits(script: Callable[..., object]) -> ScriptLimits | None:
    """脚本用 script_limits 声明的时限；没有声明时为 None，网关按全局时限执行。"""
    limits = getattr(script, _LIMITS_ATTRIBUTE, None)
    return limits if isinstance(limits, ScriptLimits) else None


class SchedulerHints(Protocol):
    """调度器提示口：网关提交后逐个交出唤醒提示。只置位、不做 I/O、不建任务（§9）。"""

    def hint(self, wake: WakeHint) -> None: ...


class UnitOfWork(Protocol):
    """事务脚本的唯一执行入口。一个工作单元只执行一个脚本，调用方被取消时工作单元照常跑完（§5.4）。"""

    async def write[**P, T](
        self,
        fence: RunFence | None,
        script: Callable[Concatenate[Session, P], Outcome[T]],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> T:
        """fence 为空表示不代表任何运行的写（HTTP、调度器认领、取消、回收），由脚本按业务规则自行加锁。"""
        ...

    async def read[**P, T](
        self,
        script: Callable[Concatenate[Session, P], T],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> T:
        """不校验租约；返回值是值对象，读脚本产生不了事件。"""
        ...


class DetachedUnitOfWork(Protocol):
    """不属于任何执行的事务脚本入口：没有围栏、事件出口与调度器提示口。

    写脚本直接返回值；返回 Outcome 由 R8 静态检查与网关运行时检查双重拒绝（报错回滚）。
    """

    async def write[**P, T](
        self,
        script: Callable[Concatenate[Session, P], T],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> T:
        """一个短事务：执行脚本并提交，返回脚本的返回值。"""
        ...

    async def read[**P, T](
        self,
        script: Callable[Concatenate[Session, P], T],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> T:
        """与 UnitOfWork.read 相同。"""
        ...


class RequestUnitOfWork(Protocol):
    """不属于任何执行、需要唤醒运行的写入口：HTTP 请求（人工交互的决定与取消、建会话），以及沙箱维护循环写后台命令的
    终态与完成通知。没有围栏与事件出口。

    写脚本交回 Outcome，唤醒提示提交后交给本进程调度器。请求路径没有事件流的写入权（事件流的 offset 由执行在
    租约内分配），写脚本交回事件即报错回滚，不静默丢弃；清租约的一方（取消、提问被取消）在脚本里为 run_end
    预留 offset，提交后由动作层补写进该轮次的事件流。
    """

    async def write[**P, T](
        self,
        fence: None,
        script: Callable[Concatenate[Session, P], Outcome[T]],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> T:
        """fence 恒为 None（请求不代表任何运行）：与属于执行的写同形，R8 据此识别写脚本必须返回 Outcome。"""
        ...

    async def read[**P, T](
        self,
        script: Callable[Concatenate[Session, P], T],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> T:
        """与 UnitOfWork.read 相同。"""
        ...
