"""PG 测试里建 lead 回合的共用写法：走准入与调度器认领的同一条路（docs/short-transaction-design.md §8.3、§9）。

准入把发言入队、建 queued 回合；调度器认领时取得租约、进入 running。测试不经调度器时用 start_lead_turn
一步做完这两件事；调用方负责提交。
"""

from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from session.models import SessionRecord, SessionTurnRecord
from session.repository import SessionRepository
from session.service import SessionService, TurnTermination
from tests.fixtures.run_sync_session import RunSyncProxy


class LeaseTestStore(RunSyncProxy):
    """PG 用例布置现场用的会话服务代理：在调用方的会话里经 run_sync 调用同步的 SessionService（不提交），另补上
    调度器认领租约、执行方加锁隔离与交互取消后清租约的写法，让用例不经调度器、交互脚本也能布置这些现场（生产路径
    分别是认领脚本、终态脚本与交互脚本）。"""

    def __init__(self, db: AsyncSession) -> None:
        super().__init__(db, SessionService)
        self.db = db

    async def claim_turn_lease(self, turn_id: UUID, owner: str, lease_seconds: float) -> int:
        """像调度器那样认领租约（待认领的进入 running），返回认领时的 offset；已有持有者时 409。"""
        offset = await self.db.run_sync(
            lambda sync_db: SessionRepository(sync_db).claim_turn_lease(
                turn_id, owner, lease_seconds
            )
        )
        if offset is None:
            raise AgentException.message(
                "该轮次已有执行中的任务", {"turn_id": str(turn_id)}, status_code=409
            )
        return offset

    async def lock_owned_turn(
        self, session_id: int, turn_id: UUID, owner: str
    ) -> tuple[SessionRecord, SessionTurnRecord]:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).lock_owned_turn(session_id, turn_id, owner)
        )

    async def release_turn_for_detached_end(
        self, session: SessionRecord, turn: SessionTurnRecord
    ) -> TurnTermination:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).release_turn_for_detached_end(
                session, turn, successor_turn_id=None
            )
        )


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
    store = LeaseTestStore(db)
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


__all__ = ["LeaseTestStore", "complete_lead_turn", "start_lead_turn"]
