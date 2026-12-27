"""会话归属、共享权限和当前执行上下文校验。"""

from dataclasses import dataclass
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from department.service import DepartmentService
from group.service import GroupService
from harness.domain.collaboration import Collaboration
from session.contexts import SessionContextView
from session.models import SessionRecord, SessionTurnRecord
from session.repository import SessionRepository
from session.schemas import ContextWindowResponse
from workspace.service import WorkspaceService


@dataclass(frozen=True)
class TurnExecutionState:
    """轮次的业务状态与进程内执行状态。"""

    turn_id: UUID
    session_id: UUID
    status: str
    executing: bool
    last_event_offset: int = 0
    context_window: ContextWindowResponse | None = None
    context_compacted: bool = False

    @property
    def live(self) -> bool:
        """执行中或等待本进程启动；跟随方据此继续等，不合成 run_end。"""
        return self.executing or self.status in {"queued", "running"}


def require_session_owner(session: SessionRecord) -> tuple[UUID, UUID]:
    """后台回合只能使用会话自身的用户和工作区归属。"""
    if session.user_id is None or session.workspace_id is None:
        raise AgentException.message("会话缺少用户或工作区归属", status_code=409)
    return session.user_id, session.workspace_id


class SessionAccessService:
    def __init__(self, db: AsyncSession) -> None:
        """初始化会话服务依赖。"""
        self.db = db
        self.repo = SessionRepository(db)

    async def get_required(self, session_id: UUID) -> SessionRecord:
        """查询会话，不存在时抛出业务错误。"""
        session = await self.repo.get(session_id)
        if session is None:
            raise AgentException.message("会话不存在")
        return session

    async def get_turn_required(self, turn_id: UUID) -> SessionTurnRecord:
        """查询交互轮次，不存在时抛出业务错误。"""
        turn = await self.repo.get_turn(turn_id)
        if turn is None:
            raise AgentException.message("交互轮次不存在")
        return turn

    async def check_access(
        self,
        session: SessionRecord,
        user_id: UUID,
        workspace_id: UUID,
    ) -> bool:
        """检查用户是否有权读取某个会话。

        访问规则：
        1. 会话的创建者
        2. 会话在 shared_with 列表中的用户
        3. 会话可见性为 workspace 且用户是该工作区成员
        4. 会话可见性为 public
        5. 用户直属部门或任一有效祖先在部门共享范围内
        6. 用户是任一有效共享群组的正式成员
        无可信用户或工作区归属的历史会话默认拒绝，避免跨租户自动认领。
        """
        if session.workspace_id != workspace_id or session.user_id is None:
            return False

        try:
            membership = await WorkspaceService(self.db).require_active_membership(
                workspace_id,
                user_id,
            )
        except AgentException:
            return False

        if session.user_id == user_id:
            return True
        if str(user_id) in session.shared_with:
            return True
        if session.visibility == "public":
            return True
        if session.visibility == "workspace":
            return True

        # 部门与群组判断需要额外查询，放在最后，且共享列表为空时直接跳过。
        if session.shared_with_departments:
            in_shared_department = await DepartmentService(
                self.db
            ).is_department_in_shared_departments(
                workspace_id,
                membership.department_id,
                [UUID(item) for item in session.shared_with_departments],
            )
            if in_shared_department:
                return True

        if not session.shared_with_groups:
            return False
        return await GroupService(self.db).is_user_in_groups(
            workspace_id,
            user_id,
            [UUID(item) for item in session.shared_with_groups],
        )

    async def check_write_access(
        self,
        session: SessionRecord,
        user_id: UUID,
        workspace_id: UUID,
    ) -> bool:
        """共享仅授予读取权；写入、删除和恢复运行只允许会话创建者。"""
        if session.workspace_id != workspace_id or session.user_id != user_id:
            return False
        return await WorkspaceService(self.db).is_active_member(workspace_id, user_id)

    async def require_read_access(
        self,
        session_id: UUID,
        user_id: UUID,
        workspace_id: UUID,
    ) -> SessionRecord:
        """返回当前用户可读的会话，否则拒绝访问。"""
        session = await self.get_required(session_id)
        if not await self.check_access(session, user_id, workspace_id):
            raise AgentException.message("无权限访问该会话", status_code=403)
        return session

    async def require_write_access(
        self,
        session_id: UUID,
        user_id: UUID,
        workspace_id: UUID,
    ) -> SessionRecord:
        """返回当前用户拥有的会话，共享读取者不能修改。"""
        session = await self.get_required(session_id)
        if not await self.check_write_access(session, user_id, workspace_id):
            raise AgentException.message("只有会话创建者可以执行该操作", status_code=403)
        return session

    async def require_active_context(
        self, session_id: UUID, user_id: UUID, workspace_id: UUID
    ) -> SessionContextView:
        """会话所有者可在当前工作区使用活跃的领域上下文。"""
        from session.contexts import active_context

        session = await self.require_write_access(session_id, user_id, workspace_id)
        if session.lifecycle == "archived":
            raise AgentException.message(
                "会话已归档", status_code=409, error_code="session_archived"
            )
        context = await active_context(self.db, session_id)
        if context is None:
            raise AgentException.message("会话未绑定活跃上下文", status_code=409)
        return SessionContextView.of(context)

    async def _lock_turn(self, turn_id: UUID) -> SessionTurnRecord:
        turn = await self.repo.get_turn_for_update(turn_id)
        if turn is None:
            raise AgentException.message("交互轮次不存在")
        return turn

    async def mailbox_context(
        self,
        session_id: UUID,
        turn_id: UUID,
        *,
        lock: bool = False,
    ) -> tuple[Collaboration, bool] | None:
        """按真实运行定位团队分工。普通会话和自动收件继续使用常驻邮箱。"""
        turn = await self._lock_turn(turn_id) if lock else await self.get_turn_required(turn_id)
        if turn.session_id != session_id or turn.status != "running":
            raise AgentException.message("团队通信所属轮次已失效", status_code=409)
        target = turn.execution_target or {}
        if turn.origin != "user" or target.get("type") != "team":
            return None
        if not turn.collaboration:
            raise AgentException.message("本轮没有团队分工", status_code=409)
        state = Collaboration.model_validate(turn.collaboration)
        if state.phase not in ("working", "reviewing", "integrating"):
            raise AgentException.message("本轮不接受新的团队消息", status_code=409)
        return state, bool(target.get("temporary"))
