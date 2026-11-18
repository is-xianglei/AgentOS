"""PG 测试里建 lead 回合的共用写法：走准入与调度器认领的同一条路（docs/short-transaction-design.md §8.3、§9）。

准入把发言入队、建 queued 回合；调度器认领时取得租约、进入 running。测试不经调度器时用 start_lead_turn
一步做完这两件事；调用方负责提交。
"""

from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from session.actions import DatabaseSessionStore
from session.service import SessionService


async def start_lead_turn(
    db: AsyncSession,
    session_id: int,
    user_id: int,
    workspace_id: int,
    content: str,
    owner: str,
    lease_seconds: float = 60.0,
) -> UUID:
    """发言入队建 queued 回合（发言即起始消息），再像调度器那样认领租约，返回轮次 ID；不提交。"""
    store = DatabaseSessionStore(db)
    admission = await store.admit_message(session_id, content, user_id, workspace_id)
    assert admission.input_id is None, "会话已有活跃回合，发言被注入而不是新建回合"
    await store.claim_turn_lease(admission.turn_id, owner, lease_seconds)
    return admission.turn_id


async def complete_lead_turn(
    db: AsyncSession,
    session_id: int,
    turn_id: UUID,
    reply_message_id: int,
    owner: str | None = None,
) -> None:
    """按完成终态收尾（终态脚本同一条写法：锁轮次、写终态、检查未消费输入建后继）；owner 非空时
    像执行包装层写完 run_end 那样清掉它的租约。不提交。"""

    def complete(sync_db: Any) -> None:
        service = SessionService(sync_db)
        service.complete_turn(session_id, turn_id, reply_message_id)
        if owner is not None:
            service.release_turn_lease(turn_id, owner)

    await db.run_sync(complete)


__all__ = ["complete_lead_turn", "start_lead_turn"]
