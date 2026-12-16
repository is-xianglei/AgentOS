"""工作区域的数据层：工作区与成员的业务规则；模块末尾是 HTTP 接口经 AsyncSession 直接执行的数据库操作。"""

from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.schemas import RoleSummary
from authorization.service import AuthorizationService
from core.errors import AgentException
from database.integrity import unique_conflicts
from user.service import UserService
from workspace.models import WorkspaceMemberRecord, WorkspaceRecord
from workspace.repository import WorkspaceMemberRepository, WorkspaceRepository
from workspace.schemas import (
    WorkspaceCreateRequest,
    WorkspaceMemberDetailResponse,
    WorkspaceMemberResponse,
    WorkspaceResponse,
)

# 工作区名称与标识的唯一索引（含已软删除的工作区）：建工作区与注册按它识别冲突（flush 抛 IntegrityError），
# 不靠先查后插。
WORKSPACE_NAME_INDEX = "ix_workspaces_name"
WORKSPACE_SLUG_INDEX = "ix_workspaces_slug"
WORKSPACE_IDENTIFIER_INDEXES = frozenset({WORKSPACE_NAME_INDEX, WORKSPACE_SLUG_INDEX})
# 成员关系的唯一索引 (workspace_id, user_id)，含已软删除的成员（重新邀请复用旧行）：并发邀请同一用户按它识别。
MEMBER_INDEX = "ix_workspace_members_workspace_user"


class _Unset:
    """参数哨兵：区分“未传”与“显式传 None”，便于 PATCH 语义把字段清空。"""


UNSET = _Unset()


class WorkspaceService:
    """维护工作区及其成员，在成员关系变更时协同授权域。"""

    def __init__(self, db: AsyncSession):
        self.db = db
        self.authz = AuthorizationService(db)
        self.repo = WorkspaceRepository(db)
        self.member_repo = WorkspaceMemberRepository(db)
        self.user_service = UserService(db)

    async def create_workspace(
        self,
        creator_user_id: UUID,
        name: str,
        slug: str,
        display_name: str,
        workspace_type: str = "team",
        logo_url: str | None = None,
        industry: str | None = None,
        company_size: str | None = None,
        billing_email: str | None = None,
    ) -> WorkspaceRecord:
        """创建工作区，并在同一事务中把创建者登记为 Admin。

        名称与标识是否被占用只由唯一索引判定，flush 抛 IntegrityError，由写入操作 create_workspace 转成 409。
        """
        return await self._insert_with_admin(
            creator_user_id,
            name=name,
            slug=slug,
            display_name=display_name,
            workspace_type=workspace_type,
            logo_url=logo_url,
            industry=industry,
            company_size=company_size,
            billing_email=billing_email,
        )

    async def create_personal_workspace(
        self,
        creator_user_id: UUID,
        username: str,
        full_name: str | None,
    ) -> WorkspaceRecord:
        """注册时建个人工作区并把用户登记为 Admin，名称与标识随用户名生成。

        不先查后插：已软删除的工作区仍占着唯一索引、并发注册在插入前都查不到对方，冲突只由唯一索引判定，
        flush 抛 IntegrityError（索引见 WORKSPACE_IDENTIFIER_INDEXES），由注册脚本转成 409。
        """
        return await self._insert_with_admin(
            creator_user_id,
            name=f"{username}_personal",
            slug=f"{username}-personal",
            display_name=f"{full_name or username}的个人空间",
            workspace_type="personal",
        )

    async def _insert_with_admin(self, creator_user_id: UUID, **values: Any) -> WorkspaceRecord:
        workspace = await self.repo.create(**values)
        member = await self.member_repo.create(
            workspace_id=workspace.id,
            user_id=creator_user_id,
            joined_at=datetime.now(UTC),
        )
        await self.authz.initialize_admin(workspace.id, member.id, creator_user_id)
        return workspace

    async def get_workspace(self, workspace_id: UUID) -> WorkspaceRecord:
        workspace = await self.repo.get_by_id(workspace_id)
        if workspace is None or workspace.is_deleted:
            raise AgentException.message("工作区不存在")
        return workspace

    async def lock_for_quota(self, workspace_id: UUID) -> None:
        """锁住工作区行，串行化按工作区统计的配额核对（如会话沙箱数）；工作区不存在或已删除时报错。"""
        workspace = await self.repo.lock(workspace_id)
        if workspace is None or workspace.is_deleted:
            raise AgentException.message("工作区不存在")

    async def filter_existing_ids(self, workspace_ids: list[UUID]) -> set[UUID]:
        """返回其中未删除的工作区 ID；不存在或已删除的不报错，直接不出现在结果中。"""
        existing_ids = await self.repo.list_existing_ids(list(dict.fromkeys(workspace_ids)))
        return set(existing_ids)

    async def get_display_names_by_ids(self, workspace_ids: list[UUID]) -> dict[UUID, str]:
        """按 ID 批量取工作区展示名；已删除或不存在的工作区不出现在结果中，由调用方决定怎么显示。"""
        workspaces = await self.repo.list_by_ids(list(dict.fromkeys(workspace_ids)))
        display_names: dict[UUID, str] = {}
        for workspace in workspaces:
            display_names[workspace.id] = workspace.display_name
        return display_names

    async def list_workspaces(
        self,
        limit: int = 100,
        offset: int = 0,
    ) -> list[WorkspaceRecord]:
        return await self.repo.list_all(limit=limit, offset=offset)

    async def list_user_workspace_memberships(
        self,
        user_id: UUID,
    ) -> list[WorkspaceMemberRecord]:
        """返回已经正式加入且工作区仍可用的成员关系。"""
        memberships = await self.member_repo.list_by_user(user_id)
        active_memberships: list[WorkspaceMemberRecord] = []
        for member in memberships:
            workspace = member.workspace
            # 全局软删除过滤会让指向已删除工作区的已加载关系表现为 None。
            if workspace is None or workspace.is_deleted or workspace.suspended:
                continue
            active_memberships.append(member)
        return active_memberships

    async def list_user_workspaces(self, user_id: UUID) -> list[WorkspaceRecord]:
        """仅返回已经正式加入且仍可用的工作区。"""
        memberships = await self.list_user_workspace_memberships(user_id)
        return [member.workspace for member in memberships]

    async def update_workspace(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        display_name: str | None | _Unset = UNSET,
        logo_url: str | None | _Unset = UNSET,
        industry: str | None | _Unset = UNSET,
        company_size: str | None | _Unset = UNSET,
        billing_email: str | None | _Unset = UNSET,
        settings: dict | None | _Unset = UNSET,
    ) -> WorkspaceRecord:
        """部分更新工作区，要求编辑权限；未传的字段保持不变。

        display_name 不可清空，传 None 时忽略；settings 传 None 时重置为空字典。
        """
        await self.authz.require(workspace_id, actor_user_id, Permission.WORKSPACE_UPDATE)
        workspace = await self.get_workspace(workspace_id)
        if not isinstance(display_name, _Unset) and display_name is not None:
            workspace.display_name = display_name
        if not isinstance(logo_url, _Unset):
            workspace.logo_url = logo_url
        if not isinstance(industry, _Unset):
            workspace.industry = industry
        if not isinstance(company_size, _Unset):
            workspace.company_size = company_size
        if not isinstance(billing_email, _Unset):
            workspace.billing_email = billing_email
        if not isinstance(settings, _Unset):
            workspace.settings = settings or {}
        return await self.repo.update(workspace)

    async def delete_workspace(self, workspace_id: UUID, actor_user_id: UUID) -> None:
        """软删除工作区，仅 Admin 可操作。"""
        await self.authz.require(workspace_id, actor_user_id, Permission.WORKSPACE_DELETE)
        workspace = await self.get_workspace(workspace_id)
        await self.repo.delete(workspace)

    async def get_membership(
        self,
        workspace_id: UUID,
        user_id: UUID,
    ) -> WorkspaceMemberRecord | None:
        return await self.member_repo.get_by_workspace_and_user(workspace_id, user_id)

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
            raise AgentException.message("当前工作区已被停用", status_code=403)
        member = await self.member_repo.get_by_workspace_and_user(workspace_id, user_id)
        if member is None or member.joined_at is None:
            raise AgentException.message("当前用户不是该工作区的有效成员", status_code=403)
        return member

    async def require_active_member(
        self,
        workspace_id: UUID,
        user_id: UUID,
    ) -> WorkspaceRecord:
        """兼容认证域的既有契约，校验后返回工作区。"""
        await self.require_active_membership(workspace_id, user_id)
        return await self.get_workspace(workspace_id)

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

    async def ensure_user_removable(self, user_id: UUID) -> None:
        memberships = await self.member_repo.list_by_user(user_id)
        for member in sorted(memberships, key=lambda row: row.workspace_id):
            if member.workspace is None:
                continue
            await self.repo.lock(member.workspace_id)
            await self.authz.ensure_other_admin(member.workspace_id, member.id)

    async def is_member(self, workspace_id: UUID, user_id: UUID) -> bool:
        """只看成员记录是否已正式加入，不检查工作区是否已停用。"""
        member = await self.member_repo.get_by_workspace_and_user(workspace_id, user_id)
        return member is not None and member.joined_at is not None

    async def is_active_member(self, workspace_id: UUID, user_id: UUID) -> bool:
        """require_active_membership 的布尔版本，同时检查工作区状态。"""
        try:
            await self.require_active_membership(workspace_id, user_id)
        except AgentException:
            return False
        return True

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
            )
        return members

    async def invite_member(
        self,
        workspace_id: UUID,
        inviter_user_id: UUID,
        email: str,
    ) -> WorkspaceMemberRecord:
        """邀请只建立待接受的成员关系，不授予业务权限。"""
        await self.lock_for_authorization(workspace_id)
        await self.authz.require(workspace_id, inviter_user_id, Permission.MEMBER_INVITE)
        invited_user = await self.user_service.get_user_by_email(email)
        if invited_user is None:
            raise AgentException.message("被邀请的用户不存在")
        # 已加入或已有待接受的邀请都算已存在，不重复邀请。
        existing = await self.member_repo.get_by_workspace_and_user(
            workspace_id,
            invited_user.id,
        )
        if existing is not None:
            raise _member_exists(email)
        # 并发邀请同一用户时两边都查不到对方，后到者插入撞 MEMBER_INDEX，由写入操作 invite_member 转成 409。
        member = await self.member_repo.create(
            workspace_id=workspace_id,
            user_id=invited_user.id,
            invited_by=inviter_user_id,
            invited_at=datetime.now(UTC),
        )
        await self.authz.clear_member_roles(workspace_id, member.id, inviter_user_id)
        return member

    async def accept_invite(
        self,
        workspace_id: UUID,
        user_id: UUID,
    ) -> WorkspaceMemberRecord:
        """被邀请人接受邀请，写入 joined_at 后才成为有效成员。"""
        await self.lock_for_authorization(workspace_id)
        member = await self.member_repo.get_by_workspace_and_user(workspace_id, user_id)
        if member is None or member.invited_at is None:
            raise AgentException.message("邀请记录不存在")
        if member.joined_at is not None:
            raise AgentException.message("已经加入工作区")
        member.joined_at = datetime.now(UTC)
        return await self.member_repo.update(member)

    async def list_members(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
    ) -> list[tuple[WorkspaceMemberRecord, dict[str, object]]]:
        await self.authz.require(workspace_id, actor_user_id, Permission.MEMBER_READ)
        members = await self.member_repo.list_by_workspace(workspace_id)
        return await self._attach_users(members)

    async def list_members_by_department_ids(
        self,
        workspace_id: UUID,
        department_ids: list[UUID],
    ) -> list[tuple[WorkspaceMemberRecord, dict[str, object]]]:
        """供 DepartmentService 在完成权限校验后读取部门成员。"""
        members = await self.member_repo.list_by_department_ids(workspace_id, department_ids)
        return await self._attach_users(members)

    async def list_active_member_user_ids(
        self,
        workspace_id: UUID,
        *,
        department_id: UUID | None,
        candidate_user_ids: list[UUID] | None,
    ) -> list[UUID]:
        """供已完成鉴权的调用方组合组织筛选，只返回工作区正式成员的用户 ID。"""
        return await self.member_repo.list_active_user_ids(
            workspace_id, department_id=department_id, candidate_user_ids=candidate_user_ids
        )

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

    async def remove_member(
        self,
        workspace_id: UUID,
        user_id: UUID,
        operator_user_id: UUID,
    ) -> None:
        await self.lock_for_authorization(workspace_id)
        await self.authz.require(workspace_id, operator_user_id, Permission.MEMBER_REMOVE)
        member = await self.get_member(workspace_id, user_id)
        if await self.authz.is_admin_member(workspace_id, member.id):
            await self.authz.require(workspace_id, operator_user_id, Permission.ROLE_MANAGE)
            await self.authz.ensure_other_admin(workspace_id, member.id)
        await self.authz.clear_member_roles(workspace_id, member.id, operator_user_id)
        # 群组成员关系属于 group 域，由该域负责同步软删除。
        # 局部导入：真实双向 Service 依赖，改顶层仍成环 group.service -> workspace.service，待依赖倒置任务处理。
        from group.service import GroupService

        await GroupService(self.db).remove_user_from_workspace_groups(workspace_id, user_id)
        await self.member_repo.delete(member)

    async def get_member(self, workspace_id: UUID, user_id: UUID) -> WorkspaceMemberRecord:
        member = await self.member_repo.get_by_workspace_and_user(workspace_id, user_id)
        if member is None:
            raise AgentException.message("成员不存在")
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
            raise AgentException.message("待接受邀请的用户不能分配部门")
        member.department_id = department_id
        member.job_title = job_title
        return await self.member_repo.update(member)

    async def has_members_in_department_ids(
        self,
        workspace_id: UUID,
        department_ids: list[UUID],
    ) -> bool:
        members = await self.member_repo.list_by_department_ids(workspace_id, department_ids)
        return bool(members)

    async def set_member_roles(
        self, workspace_id: UUID, user_id: UUID, operator_user_id: UUID, role_ids: list[UUID]
    ) -> list[RoleSummary]:
        await self.lock_for_authorization(workspace_id)
        await self.authz.require(workspace_id, operator_user_id, Permission.ROLE_MANAGE)
        member = await self.require_active_membership(workspace_id, user_id)
        target = await self.user_service.get_user(user_id)
        if target.suspended and role_ids:
            raise AgentException.message("不能为已停用的账号分配角色", status_code=409)
        return await self.authz.replace_member_roles(
            workspace_id, member.id, operator_user_id, role_ids
        )


# ---------- 数据库操作：HTTP 接口与鉴权依赖经 AsyncSession 直接执行，交回值对象 ----------


async def check_active_member(db: AsyncSession, workspace_id: UUID, user_id: UUID) -> None:
    """鉴权读取操作：工作区可用，用户已正式加入。"""
    await WorkspaceService(db).require_active_member(workspace_id, user_id)


async def create_workspace(
    db: AsyncSession,
    creator_user_id: UUID,
    payload: WorkspaceCreateRequest,
) -> WorkspaceResponse:
    """建工作区并把创建者登记为 Admin；名称或标识已被占用（含已删除的工作区、并发建同名）返回 409。"""
    conflicts = {
        WORKSPACE_NAME_INDEX: AgentException.message(
            "工作区名称已被占用，请换一个名称", {"name": payload.name}, status_code=409
        ),
        WORKSPACE_SLUG_INDEX: AgentException.message(
            "工作区标识已被占用，请换一个标识", {"slug": payload.slug}, status_code=409
        ),
    }
    with unique_conflicts(conflicts):
        workspace = await WorkspaceService(db).create_workspace(
            creator_user_id=creator_user_id,
            name=payload.name,
            slug=payload.slug,
            display_name=payload.display_name,
            workspace_type=payload.workspace_type,
            logo_url=payload.logo_url,
            industry=payload.industry,
            company_size=payload.company_size,
            billing_email=payload.billing_email,
        )
    return WorkspaceResponse.model_validate(workspace)


async def list_my_workspaces(db: AsyncSession, user_id: UUID) -> list[WorkspaceResponse]:
    """用户已正式加入且仍可用的工作区，带上用户在其中的角色。"""
    memberships = await WorkspaceService(db).list_user_workspace_memberships(user_id)
    authz = AuthorizationService(db)
    roles = await authz.member_roles([member.id for member in memberships])
    codes = await authz.permissions_by_role(roles)
    result: list[WorkspaceResponse] = []
    for member in memberships:
        assigned = roles.get(member.id, [])
        permissions: set[str] = set()
        for role in assigned:
            permissions.update(codes.get(role.id, []))
        item = WorkspaceResponse.model_validate(member.workspace)
        item.roles = assigned
        item.permission_codes = sorted(permissions)
        if Permission.WORKSPACE_READ not in permissions:
            item.settings = {}
            item.quotas = {}
            item.billing_email = None
        result.append(item)
    return result


async def read_workspace(db: AsyncSession, workspace_id: UUID, user_id: UUID) -> WorkspaceResponse:
    """有效成员查看工作区详情。"""
    service = WorkspaceService(db)
    await service.authz.require(workspace_id, user_id, Permission.WORKSPACE_READ)
    return WorkspaceResponse.model_validate(await service.get_workspace(workspace_id))


async def update_workspace(
    db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    changes: dict[str, Any],
) -> WorkspaceResponse:
    """部分更新工作区；changes 只含客户端显式提交的字段。"""
    workspace = await WorkspaceService(db).update_workspace(
        workspace_id=workspace_id,
        actor_user_id=actor_user_id,
        **changes,
    )
    return WorkspaceResponse.model_validate(workspace)


async def delete_workspace(db: AsyncSession, workspace_id: UUID, actor_user_id: UUID) -> None:
    await WorkspaceService(db).delete_workspace(workspace_id, actor_user_id)


async def list_workspace_members(
    db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
) -> list[WorkspaceMemberDetailResponse]:
    """有效成员查看成员列表，带用户摘要；用户已被软删除的成员不出现。"""
    members = await WorkspaceService(db).list_members(workspace_id, actor_user_id)
    roles = await AuthorizationService(db).member_roles([member.id for member, _ in members])
    return [
        WorkspaceMemberDetailResponse(
            id=member.id,
            workspace_id=member.workspace_id,
            user_id=member.user_id,
            username=str(user_info["username"]),
            email=str(user_info["email"]),
            full_name=user_info["full_name"],
            avatar_url=user_info["avatar_url"],
            roles=roles.get(member.id, []),
            department_id=member.department_id,
            job_title=member.job_title,
            invited_by=member.invited_by,
            invited_at=member.invited_at,
            joined_at=member.joined_at,
            created_at=member.created_at,
        )
        for member, user_info in members
    ]


async def invite_member(
    db: AsyncSession,
    workspace_id: UUID,
    inviter_user_id: UUID,
    email: str,
) -> WorkspaceMemberResponse:
    """邀请成员；对方已是成员或已被邀请（含并发邀请同一用户）返回 409。"""
    with unique_conflicts({MEMBER_INDEX: _member_exists(email)}):
        member = await WorkspaceService(db).invite_member(
            workspace_id=workspace_id,
            inviter_user_id=inviter_user_id,
            email=email,
        )
    return WorkspaceMemberResponse.model_validate(member)


def _member_exists(email: str) -> AgentException:
    return AgentException.message(
        "用户已经有工作区成员或邀请记录", {"email": email}, status_code=409
    )


async def accept_invite(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
) -> WorkspaceMemberResponse:
    member = await WorkspaceService(db).accept_invite(workspace_id, user_id)
    return WorkspaceMemberResponse.model_validate(member)


async def remove_member(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    operator_user_id: UUID,
) -> None:
    """移除成员，同一事务里经 group 域清理其群组关系。"""
    await WorkspaceService(db).remove_member(workspace_id, user_id, operator_user_id)
