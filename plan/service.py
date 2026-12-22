"""Plan Mode 的数据层；模块末尾是 HTTP 接口经 AsyncSession 的 read 执行的读取操作。"""

from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from plan.models import SessionPlanRecord
from plan.repository import PlanRepository
from plan.schemas import SessionPlanResponse


class PlanService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = PlanRepository(db)

    async def get_active(self, session_id: UUID) -> SessionPlanRecord | None:
        return await self.repo.get_active(session_id)

    async def get_latest(self, session_id: UUID) -> SessionPlanRecord | None:
        return await self.repo.get_latest(session_id)

    async def get_active_required(
        self,
        session_id: UUID,
        *,
        for_update: bool = False,
    ) -> SessionPlanRecord:
        """要求会话处于 Plan Mode；写入和审批前传 for_update=True 锁住计划行。"""
        plan = await self.repo.get_active(session_id, for_update=for_update)
        if plan is None:
            raise AgentException.message("当前会话未处于Plan Mode")
        return plan

    async def enter(
        self,
        session_id: UUID,
        turn_id: UUID,
        previous_mode: str = "default",
    ) -> SessionPlanRecord:
        """进入 Plan Mode。

        还没有进行中的计划时没有行可锁，并发进入最终由部分唯一索引
        uq_session_plans_one_active 兜底。
        """
        if await self.repo.get_active(session_id, for_update=True) is not None:
            raise AgentException.message("当前会话已经处于Plan Mode")
        return await self.repo.create(session_id, turn_id, previous_mode)

    async def write(self, session_id: UUID, content: str) -> SessionPlanRecord:
        """整体替换计划正文，每次写入版本号加一。"""
        content = content.strip()
        if not content:
            raise AgentException.message("计划正文不能为空")
        if len(content) > 500_000:
            raise AgentException.message("计划正文不能超过500000字符")
        plan = await self.get_active_required(session_id, for_update=True)
        return await self.repo.update_content(plan, content)

    async def reject_exit(
        self,
        session_id: UUID,
        feedback: str | None,
        edited_plan: str | None,
    ) -> SessionPlanRecord:
        """用户拒绝退出，计划保持进行中，记录反馈和可能附带的改稿。"""
        plan = await self.get_active_required(session_id, for_update=True)
        return await self.repo.record_feedback(plan, feedback, edited_plan)

    async def approve_exit(
        self,
        session_id: UUID,
        turn_id: UUID,
        user_id: UUID,
        allowed_prompts: list[dict[str, str]],
        feedback: str | None,
        edited_plan: str | None,
    ) -> SessionPlanRecord:
        """用户批准计划并退出 Plan Mode。"""
        plan = await self.get_active_required(session_id, for_update=True)
        # 用户批准时可能附带改稿，按最终生效的正文判断是否为空。
        final_content = edited_plan if edited_plan is not None else plan.content
        if not final_content.strip():
            raise AgentException.message("计划正文为空，不能退出Plan Mode")
        return await self.repo.approve(
            plan,
            turn_id,
            user_id,
            allowed_prompts,
            feedback,
            edited_plan,
        )


# ---------- 数据库操作：HTTP 接口经 AsyncSession 直接执行，交回值对象 ----------


async def read_latest_plan(
    db: AsyncSession,
    session_id: UUID,
    user_id: UUID,
    workspace_id: UUID,
) -> SessionPlanResponse | None:
    """可读会话当前或最近的计划；从未进入过 Plan Mode 时为 None。"""
    # 局部导入：session.service 经 tools.service 与内置工具回到本模块，模块级导入成环。
    from session.service import SessionService

    sessions = SessionService(db)
    session = await sessions.get_required(session_id)
    if not await sessions.check_access(session, user_id, workspace_id):
        raise AgentException.message("无权限访问该会话", status_code=403)
    plan = await PlanService(db).get_latest(session_id)
    if plan is None:
        return None
    return SessionPlanResponse.model_validate(plan)
