"""plan 域的动作层（docs/short-transaction-design.md §3.1）：运行时读写计划的转发器。

数据层 PlanService 是同步的；运行时持有 AsyncSession，PlanRecords 在调用方的事务里经 run_sync 原样转发，
读写规则都在 PlanService，事务边界与加锁时点不变。第 2 步过渡层，运行时改走网关后删除（§18）。
"""

from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from plan.models import SessionPlanRecord
from plan.service import PlanService


class PlanRecords:
    """运行时读写会话计划（Plan Mode）的入口，绑定传入的数据库会话。"""

    def __init__(self, db: AsyncSession) -> None:
        self.db = db

    async def get_active(self, session_id: int) -> SessionPlanRecord | None:
        return await self.db.run_sync(lambda sync_db: PlanService(sync_db).get_active(session_id))

    async def get_active_required(self, session_id: int) -> SessionPlanRecord:
        return await self.db.run_sync(
            lambda sync_db: PlanService(sync_db).get_active_required(session_id)
        )

    async def enter(self, session_id: int, turn_id: UUID) -> SessionPlanRecord:
        return await self.db.run_sync(
            lambda sync_db: PlanService(sync_db).enter(session_id, turn_id)
        )

    async def approve_exit(
        self,
        session_id: int,
        turn_id: UUID,
        user_id: int,
        allowed_prompts: list[dict[str, str]],
        feedback: str | None,
        edited_plan: str | None,
    ) -> SessionPlanRecord:
        return await self.db.run_sync(
            lambda sync_db: PlanService(sync_db).approve_exit(
                session_id,
                turn_id,
                user_id,
                allowed_prompts,
                feedback,
                edited_plan,
            )
        )

    async def reject_exit(
        self,
        session_id: int,
        feedback: str | None,
        edited_plan: str | None,
    ) -> SessionPlanRecord:
        return await self.db.run_sync(
            lambda sync_db: PlanService(sync_db).reject_exit(session_id, feedback, edited_plan)
        )
