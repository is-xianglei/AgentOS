"""事务内暂存待派发的任务。只在内存保留到最外层事务结束，不写任务队列表。"""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session, SessionTransaction
from sqlalchemy.util.concurrency import await_only

_PENDING = "agentos_pending_tasks"
_COMMITTED = "agentos_committed_tasks"


@dataclass(frozen=True)
class TaskRequest:
    name: str
    payload: dict[str, Any]
    msg_id: str
    recoverable: bool


def defer_task(
    db: AsyncSession,
    name: str,
    payload: dict[str, Any],
    msg_id: str,
    *,
    recoverable: bool = False,
) -> None:
    """按当前事务登记任务。仅有持久业务记录且能补发时才允许标为可恢复。"""
    session = db.sync_session
    transaction = session.get_nested_transaction() or session.get_transaction()
    if transaction is None:
        raise RuntimeError("派发任务前必须先开启业务事务")
    pending = session.info.setdefault(_PENDING, {})
    requests = pending.setdefault(transaction, [])
    requests.append(TaskRequest(name, payload, msg_id, recoverable))


def register_dispatcher(dispatch: Callable[[list[TaskRequest]], Awaitable[None]]) -> None:
    """保存点提交时仅合并到外层，回滚或关闭时丢弃。连接归还池后才等待发布确认。"""

    @event.listens_for(Session, "after_commit")
    def on_commit(session: Session) -> None:
        pending = session.info.get(_PENDING)
        if not pending:
            return
        nested = session.get_nested_transaction()
        if nested is not None:
            requests = pending.pop(nested, [])
            pending.setdefault(nested.parent, []).extend(requests)
            return
        session.info[_COMMITTED] = pending.pop(session.get_transaction(), [])

    @event.listens_for(Session, "after_transaction_end")
    def on_end(session: Session, transaction: SessionTransaction) -> None:
        pending = session.info.get(_PENDING)
        if pending is None:
            return
        if transaction.parent is not None:
            pending.pop(transaction, None)
            return
        session.info.pop(_PENDING)
        requests = session.info.pop(_COMMITTED, [])
        if requests:
            # AsyncSession 的同步事件运行在 SQLAlchemy 的 greenlet 中，提交调用方等到派发结束。
            await_only(dispatch(requests))
