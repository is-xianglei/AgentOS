"""执行包装层的事务脚本（docs/short-transaction-design.md §5、§13.2）：租约、心跳、offset 预留、持有者收尾与用户取消。

lead 回合（session_turns）与队友激活（team_activations）的租约操作各是一个短事务，经不属于任何执行的网关提交
（runtime/execution.py 的 TurnLeases、ActivationLeases）；租约归属由脚本按 owner 条件写校验，不经围栏：收尾只看持有者、
不看到期，与之前的租约语义一致。半截回答由动作层在脚本之外从执行体内存或事件流取好，作为参数传入，脚本在锁内按落库水位
过滤（§13.2）。用户取消是请求路径上要唤醒运行的写，经请求网关（RequestUnitOfWork）。
"""

from uuid import UUID

from sqlalchemy.orm import Session

from harness.app.uow_port import Outcome
from runtime.scripts.interaction import stop_waiting_turn
from session.service import MessageDraft, SessionService, TurnExecutionState, TurnTermination
from team.service import ActivationTermination, TeamService

# ---------- lead 回合的租约 ----------


def renew_turn_lease(db: Session, turn_id: UUID, owner: str, lease_seconds: float) -> bool:
    """心跳续约；返回 False 表示租约已不属于 owner。"""
    return SessionService(db).renew_turn_lease(turn_id, owner, lease_seconds)


def reserve_turn_offsets(db: Session, turn_id: UUID, owner: str, count: int) -> int:
    """在租约内预留 count 个连续 offset，返回首个；租约丢失时抛 LeaseLostError。"""
    return SessionService(db).reserve_turn_offsets(turn_id, owner, count)


def verify_turn_lease(db: Session, turn_id: UUID, owner: str) -> None:
    """读脚本：只读校验租约归属，不属于 owner 时抛 LeaseLostError。"""
    SessionService(db).verify_turn_lease(turn_id, owner)


def finish_turn_execution(
    db: Session,
    session_id: int,
    turn_id: UUID,
    owner: str,
    partial: tuple[MessageDraft, ...],
    cancelled: bool,
    hand_back: bool,
) -> TurnTermination | None:
    """持有者收尾：为 run_end 分配 offset，仍是 running 时补写在途内容再按中断收尾；进程关闭时只交还租约（None）。

    后继回合的唤醒提示随 TurnTermination.wake 交回，执行包装层在 run_end 写入、租约清除之后才交给调度器。
    """
    return SessionService(db).finish_turn_execution(
        session_id,
        turn_id,
        owner,
        partial=list(partial),
        cancelled=cancelled,
        hand_back=hand_back,
    )


def release_turn_lease(db: Session, turn_id: UUID, owner: str) -> None:
    """清除 owner 自己的租约；已被他人清除时为空操作。"""
    SessionService(db).release_turn_lease(turn_id, owner)


# ---------- 队友激活的租约 ----------


def renew_activation_lease(db: Session, activation_id: UUID, owner: str, lease_seconds: float) -> bool:
    return TeamService(db).renew_activation_lease(activation_id, owner, lease_seconds)


def reserve_activation_offsets(db: Session, activation_id: UUID, owner: str, count: int) -> int:
    return TeamService(db).reserve_activation_offsets(activation_id, owner, count)


def verify_activation_lease(db: Session, activation_id: UUID, owner: str) -> None:
    """读脚本：只读校验激活租约归属。"""
    TeamService(db).verify_activation_lease(activation_id, owner)


def finish_activation_execution(
    db: Session, activation_id: UUID, owner: str
) -> ActivationTermination:
    return TeamService(db).finish_activation_execution(activation_id, owner)


def release_activation_lease(db: Session, activation_id: UUID, owner: str) -> None:
    TeamService(db).release_activation_lease(activation_id, owner)


# ---------- 用户取消（请求路径，要唤醒后继回合的写经请求网关） ----------


def read_turn_execution(db: Session, session_id: int, turn_id: UUID) -> TurnExecutionState:
    """读脚本：属于该会话的轮次的执行状态；轮次不存在或不属于该会话时 404「交互轮次不存在」。"""
    return SessionService(db).get_session_turn_execution(session_id, turn_id)


def cancel_turn_execution(
    db: Session,
    session_id: int,
    turn_id: UUID,
    partial: tuple[MessageDraft, ...],
) -> Outcome[TurnTermination]:
    """用户取消（停止按钮）未终结的轮次：锁轮次行（FOR UPDATE）校验可取消，仍是 running 时补写落库水位之后的在途
    内容，悬空的 tool_use 补「已取消」，清租约并为 run_end 分配 offset，轮次 interrupted；有未消费输入时同一事务建
    后继回合，唤醒提示随 Outcome 交回（停止不停放队列，P1）。持有者此后的写都会在围栏处失租。
    等人的轮次（awaiting_interaction）与暂停点取消同一条收尾（stop_waiting_turn）：暂停点与请求一并取消，
    终态另带 run_end 之前补写的会话快照与 turn_end。按锁内看到的状态分派：决定先提交的已是 queued，走待认领的路径。

    partial 由动作层在脚本之外从事件流快照取好（跨进程取消）；脚本在锁内按落库水位过滤，不大于水位的丢弃，
    所以事件流读到的是取消之前还是之后的快照都不会重复补写（§13.2）。等人的轮次挂起时已全部落库，不用它。
    """
    service = SessionService(db)
    session, turn = service.lock_turn_for_cancel(session_id, turn_id)
    if turn.status == "awaiting_interaction":
        return stop_waiting_turn(db, turn)
    termination = service.finish_turn_cancel(session, turn, list(partial))
    return Outcome(termination, wake=termination.wake)
