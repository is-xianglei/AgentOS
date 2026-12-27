"""工作区成员校验和部门归属，供组织与授权服务在调用方事务内使用。"""

from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from user.directory_service import UserDirectoryService
from workspace.models import WorkspaceMemberRecord
from workspace.repository import WorkspaceMemberRepository, WorkspaceRepository


class MembershipService:
    def __init__(self, db: AsyncSession) -> None:
        self.db = db
        self.repo = WorkspaceRepository(db)
        self.member_repo = WorkspaceMemberRepository(db)
        self.user_service = UserDirectoryService(db)

    async def require_active_membership(
        self,
        workspace_id: UUID,
        user_id: UUID,
    ) -> WorkspaceMemberRecord:
        """要求工作区存在且未停用，用户已接受邀请正式加入；是各域成员校验的统一入口。"""
        workspace = await self.repo.get_by_id(workspace_id)
        if workspace is None or workspace.is_deleted:
            raise AgentException.message("当前工作区不存在", status_code=403)
        if workspace.suspended:
            raise AgentException.message(
                "当前工作区已被停用",
                status_code=403,
                error_code="WORKSPACE_SUSPENDED",
            )
        member = await self.member_repo.get_by_workspace_and_user(workspace_id, user_id)
        if member is None or member.joined_at is None:
            raise AgentException.message(
                "当前用户不是该工作区的有效成员",
                status_code=403,
                error_code="WORKSPACE_MEMBER_REQUIRED",
            )
        user = await self.user_service.get_user(user_id)
        if user.suspended:
            raise AgentException.message(
                "用户已被禁用",
                status_code=403,
                error_code="USER_SUSPENDED",
            )
        return member

    async def lock_for_authorization(self, workspace_id: UUID) -> None:
        """串行化成员与授权写入，在同一把工作区行锁下检查最后一位管理员。"""
        workspace = await self.repo.lock(workspace_id)
        if workspace is None or workspace.is_deleted or workspace.suspended:
            raise AgentException.message("工作区不可用", status_code=403)

    async def has_active_members(self, workspace_id: UUID, member_ids: list[UUID]) -> bool:
        if not member_ids:
            return False
        members = await self.member_repo.list_by_workspace(workspace_id)
        user_ids = [m.user_id for m in members if m.id in member_ids and m.joined_at]
        users = await self.user_service.list_users_by_ids(user_ids)
        return any(not user.suspended for user in users)

    async def require_active_user_ids(
        self,
        workspace_id: UUID,
        user_ids: list[UUID],
    ) -> list[WorkspaceMemberRecord]:
        """校验一组用户都是当前工作区的有效成员，并返回去重后的成员记录。"""
        unique_ids = list(dict.fromkeys(user_ids))
        members = await self.member_repo.list_by_user_ids(workspace_id, unique_ids)
        found_ids = {member.user_id for member in members}
        missing_ids = [user_id for user_id in unique_ids if user_id not in found_ids]
        if missing_ids:
            raise AgentException.message(
                "共享或组织目标包含非工作区成员",
                {"user_ids": missing_ids},
                status_code=400,
                error_code="WORKSPACE_MEMBER_TARGET_INVALID",
            )
        users = await self.user_service.list_users_by_ids(unique_ids)
        users_by_id = {user.id: user for user in users}
        unavailable_ids = [user_id for user_id in unique_ids if user_id not in users_by_id]
        if unavailable_ids:
            raise AgentException.message(
                "组织目标包含不存在或已删除的用户",
                {"user_ids": unavailable_ids},
                status_code=400,
                error_code="USER_TARGET_INVALID",
            )
        suspended_ids = [user.id for user in users if user.suspended]
        if suspended_ids:
            raise AgentException.message(
                "不能将已停用账号加入组织关系",
                {"user_ids": suspended_ids},
                status_code=409,
                error_code="USER_SUSPENDED",
            )
        return members

    async def list_active_member_user_ids(
        self,
        workspace_id: UUID,
        *,
        department_id: UUID | None,
        candidate_user_ids: list[UUID] | None,
    ) -> list[UUID]:
        """供已完成鉴权的调用方组合组织筛选，只返回工作区正式成员的用户 ID。"""
        user_ids = await self.member_repo.list_active_user_ids(
            workspace_id, department_id=department_id, candidate_user_ids=candidate_user_ids
        )
        users = await self.user_service.list_users_by_ids(user_ids)
        return [user.id for user in users if not user.suspended]

    async def list_members_by_department_ids(
        self,
        workspace_id: UUID,
        department_ids: list[UUID],
    ) -> list[tuple[WorkspaceMemberRecord, dict[str, object]]]:
        """供 DepartmentService 在完成权限校验后读取部门成员。"""
        members = await self.member_repo.list_by_department_ids(workspace_id, department_ids)
        return await self._attach_users(members)

    async def has_members_in_department_ids(
        self,
        workspace_id: UUID,
        department_ids: list[UUID],
    ) -> bool:
        members = await self.member_repo.list_by_department_ids(workspace_id, department_ids)
        return bool(members)

    async def require_member_user_available(
        self,
        workspace_id: UUID,
        user_id: UUID,
    ) -> WorkspaceMemberRecord:
        """读取成员关系并拒绝将已停用账号继续用于组织操作。"""
        member = await self.get_member(workspace_id, user_id)
        user = await self.user_service.get_user(user_id)
        if user.suspended:
            raise AgentException.message(
                "不能将已停用账号加入组织关系",
                {"user_id": user_id},
                status_code=409,
                error_code="USER_SUSPENDED",
            )
        return member

    async def set_member_department(
        self,
        workspace_id: UUID,
        user_id: UUID,
        department_id: UUID | None,
        job_title: str | None,
    ) -> WorkspaceMemberRecord:
        """由 DepartmentService 校验组织规则后写入本域的成员记录。"""
        member = await self.get_member(workspace_id, user_id)
        if member.joined_at is None:
            raise AgentException.message(
                "待接受邀请的用户不能分配部门",
                status_code=409,
                error_code="WORKSPACE_INVITATION_PENDING",
            )
        member.department_id = department_id
        member.job_title = job_title
        return await self.member_repo.update(member)

    async def get_member(self, workspace_id: UUID, user_id: UUID) -> WorkspaceMemberRecord:
        member = await self.member_repo.get_by_workspace_and_user(workspace_id, user_id)
        if member is None:
            raise AgentException.message(
                "成员不存在",
                status_code=404,
                error_code="WORKSPACE_MEMBER_NOT_FOUND",
            )
        return member

    async def _attach_users(
        self,
        members: list[WorkspaceMemberRecord],
    ) -> list[tuple[WorkspaceMemberRecord, dict[str, object]]]:
        """批量查出成员对应的用户摘要；用户已被软删除的成员不出现在结果中。"""
        users = await self.user_service.list_users_by_ids([member.user_id for member in members])
        by_id = {user.id: user for user in users}
        result: list[tuple[WorkspaceMemberRecord, dict[str, object]]] = []
        for member in members:
            user = by_id.get(member.user_id)
            if user is None:
                continue
            result.append(
                (
                    member,
                    {
                        "username": user.username,
                        "email": user.email,
                        "full_name": user.full_name,
                        "avatar_url": user.avatar_url,
                    },
                )
            )
        return result
