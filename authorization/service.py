"""业务权限判定及角色管理，成员和工作区状态由工作区域提供。"""

from collections.abc import Collection
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import ADMIN_ROLE_CODE, Permission
from authorization.models import RoleRecord
from authorization.policy import allows
from authorization.repository import AuthorizationRepository
from authorization.schemas import (
    PermissionResponse,
    RoleCreateRequest,
    RoleMemberPreview,
    RoleMemberResponse,
    RoleResponse,
    RoleSummary,
    RoleUpdateRequest,
)
from core.errors import AgentException
from core.responses import PageResponse
from database.integrity import unique_conflicts
from user.directory_service import UserDirectoryService
from workspace.membership_service import MembershipService

_ROLE_NAME_INDEX = "uq_roles_workspace_active_name"


def _role_response(
    role: RoleRecord,
    codes: Collection[str],
    *,
    member_count: int = 0,
    member_preview: list[RoleMemberPreview] | None = None,
) -> RoleResponse:
    summary = RoleSummary.model_validate(role)
    return RoleResponse(
        **summary.model_dump(),
        workspace_id=role.workspace_id,
        description=role.description,
        permission_codes=tuple(sorted(codes)),
        member_count=member_count,
        member_preview=member_preview or [],
        created_at=role.created_at,
        updated_at=role.updated_at,
    )


class AuthorizationService:
    def __init__(self, db: AsyncSession) -> None:
        self.db = db
        self.repo = AuthorizationRepository(db)

    async def allows_member(
        self, workspace_id: UUID, member_id: UUID, permission: Permission
    ) -> bool:
        """在调用方已验证有效成员身份时，直接按该成员的角色判定。"""
        # 模型、邮件和长期记忆的工作区策略仅由当前工作区的内置管理员管理。
        if permission in {
            Permission.MODEL_MANAGE,
            Permission.MAIL_MANAGE,
            Permission.MEMORY_MANAGE,
        }:
            return await self.is_admin_member(workspace_id, member_id)
        grants = await self.repo.grants(workspace_id, member_id)
        return allows(workspace_id, member_id, permission, grants)

    async def allowed(self, workspace_id: UUID, user_id: UUID, permission: Permission) -> bool:
        """成员状态由所属域校验，合法成员没有匹配的权限时返回 False。"""
        member = await MembershipService(self.db).require_active_membership(workspace_id, user_id)
        return await self.allows_member(workspace_id, member.id, permission)

    async def require(self, workspace_id: UUID, user_id: UUID, permission: Permission) -> None:
        if not await self.allowed(workspace_id, user_id, permission):
            raise AgentException.message(
                "缺少工作区业务权限", {"permission": permission.value}, status_code=403
            )

    async def permissions_by_role(
        self, assignments: dict[UUID, list[RoleSummary]]
    ) -> dict[UUID, list[str]]:
        role_ids: set[UUID] = set()
        for roles in assignments.values():
            role_ids.update(role.id for role in roles)
        codes = await self.repo.role_codes(role_ids)
        return {key: [code for code in values if code in Permission] for key, values in codes.items()}

    async def member_roles(self, member_ids: Collection[UUID]) -> dict[UUID, list[RoleSummary]]:
        """供工作区域在校验成员范围后批量拼接角色摘要。"""
        roles = await self.repo.member_roles(member_ids)
        return {
            member_id: [RoleSummary.model_validate(role) for role in assigned]
            for member_id, assigned in roles.items()
        }

    async def initialize_admin(self, workspace_id: UUID, member_id: UUID, user_id: UUID) -> None:
        """仅供新建工作区，同事务内为创建者分配系统 Admin。"""
        permissions = await self.repo.permissions()
        permission_ids = {row.id for row in permissions if row.code in Permission}
        if len(permission_ids) != len(Permission):
            raise AgentException.message(
                "工作区权限目录不完整，请先执行数据库迁移",
                status_code=500,
                error_code="PERMISSION_CATALOG_INCOMPLETE",
            )
        role = RoleRecord(
            workspace_id=workspace_id,
            code=ADMIN_ROLE_CODE,
            name="Admin",
            description="系统内置的工作区管理员",
            is_system=True,
            created_by_user_id=user_id,
        )
        await self.repo.create_role(role)
        await self.repo.replace_role_permissions(role.id, permission_ids)
        await self.repo.replace_member_roles(workspace_id, member_id, {role.id}, user_id)

    async def list_permissions(
        self,
        workspace_id: UUID,
        actor_id: UUID,
    ) -> list[PermissionResponse]:
        await self.require(workspace_id, actor_id, Permission.ROLE_MANAGE)
        rows = await self.repo.permissions()
        return [
            PermissionResponse.model_validate(row) for row in rows if row.code in Permission
        ]

    async def list_roles(
        self,
        workspace_id: UUID,
        actor_id: UUID,
        *,
        limit: int,
        offset: int,
    ) -> PageResponse[RoleResponse]:
        await self.require(workspace_id, actor_id, Permission.ROLE_MANAGE)
        total = await self.repo.count_roles(workspace_id)
        roles = await self.repo.roles(workspace_id, limit=limit, offset=offset)
        role_ids = {role.id for role in roles}
        by_role = await self.repo.role_codes(role_ids)
        counts = await self.repo.role_member_counts(role_ids)
        previews = await self._role_member_previews(workspace_id, role_ids)
        responses: list[RoleResponse] = []
        for role in roles:
            responses.append(
                _role_response(
                    role,
                    by_role.get(role.id, ()),
                    member_count=counts.get(role.id, 0),
                    member_preview=previews.get(role.id),
                )
            )
        return PageResponse[RoleResponse](items=responses, total=total, limit=limit, offset=offset)

    async def _role_member_previews(
        self, workspace_id: UUID, role_ids: set[UUID]
    ) -> dict[UUID, list[RoleMemberPreview]]:
        by_role = await self.repo.role_member_previews(workspace_id, role_ids, limit=3)
        user_ids: set[UUID] = set()
        for ids in by_role.values():
            user_ids.update(ids)
        users = await UserDirectoryService(self.db).list_user_briefs_by_ids(list(user_ids))
        previews = {
            user.id: RoleMemberPreview(id=user.id, name=user.name, avatar_url=user.avatar_url)
            for user in users
        }
        result: dict[UUID, list[RoleMemberPreview]] = {}
        for role_id, ids in by_role.items():
            result[role_id] = [previews[uid] for uid in ids if uid in previews]
        return result

    async def list_role_members(
        self,
        workspace_id: UUID,
        actor_id: UUID,
        role_id: UUID,
    ) -> list[RoleMemberResponse]:
        await self.require(workspace_id, actor_id, Permission.ROLE_MANAGE)
        role = await self.repo.role(workspace_id, role_id)
        if role is None:
            raise AgentException.message("角色不存在", status_code=404)
        user_ids = await self.repo.role_member_user_ids(workspace_id, role_id)
        users = await UserDirectoryService(self.db).list_users_by_ids(user_ids)
        user_map = {user.id: user for user in users}
        result: list[RoleMemberResponse] = []
        for user_id in user_ids:
            user = user_map.get(user_id)
            if user is None:
                continue
            result.append(
                RoleMemberResponse(
                    id=user.id,
                    name=user.full_name or user.username,
                    email=user.email,
                    avatar_url=user.avatar_url,
                )
            )
        return result

    async def replace_role_members(
        self,
        workspace_id: UUID,
        actor_id: UUID,
        role_id: UUID,
        user_ids: Collection[UUID],
    ) -> list[RoleMemberResponse]:
        await self._lock_role_management(workspace_id, actor_id)
        role = await self.repo.role(workspace_id, role_id)
        if role is None:
            raise AgentException.message("角色不存在", status_code=404)
        member_ids = await self._role_member_ids(workspace_id, user_ids)
        if role.is_system and not member_ids:
            raise AgentException.message("工作区必须保留至少一位管理员", status_code=409)
        await self.repo.replace_role_members(workspace_id, role.id, member_ids, actor_id)
        return await self.list_role_members(workspace_id, actor_id, role_id)

    async def _role_member_ids(
        self, workspace_id: UUID, user_ids: Collection[UUID]
    ) -> set[UUID]:
        """持有工作区锁时，将用户 ID 校验并转换为本工作区的成员 ID。"""
        if not user_ids:
            return set()
        members = await MembershipService(self.db).require_active_user_ids(
            workspace_id, list(user_ids)
        )
        return {member.id for member in members}

    async def create_role(
        self, workspace_id: UUID, actor_id: UUID, payload: RoleCreateRequest
    ) -> RoleResponse:
        await self._lock_role_management(workspace_id, actor_id)
        if payload.name.casefold() == ADMIN_ROLE_CODE:
            raise AgentException.message(
                "Admin 为系统保留角色名",
                {"field": "name"},
                status_code=409,
                error_code="ROLE_NAME_RESERVED",
            )
        permission_ids = await self._delegable_ids(payload.permission_codes)
        member_ids = await self._role_member_ids(workspace_id, payload.user_ids)
        role = RoleRecord(
            workspace_id=workspace_id,
            code=f"custom_{uuid4().hex}",
            name=payload.name,
            description=payload.description,
            is_system=False,
            created_by_user_id=actor_id,
        )
        conflicts = {
            _ROLE_NAME_INDEX: AgentException.message(
                "工作区已存在同名角色",
                {"field": "name"},
                status_code=409,
                error_code="ROLE_NAME_CONFLICT",
            )
        }
        with unique_conflicts(conflicts):
            await self.repo.create_role(role)
            await self.repo.replace_role_permissions(role.id, permission_ids)
        if not member_ids:
            return _role_response(role, set(payload.permission_codes))

        await self.repo.replace_role_members(workspace_id, role.id, member_ids, actor_id)
        previews = await self._role_member_previews(workspace_id, {role.id})
        return _role_response(
            role,
            set(payload.permission_codes),
            member_count=len(member_ids),
            member_preview=previews.get(role.id),
        )

    async def update_role(
        self, workspace_id: UUID, actor_id: UUID, role_id: UUID, payload: RoleUpdateRequest
    ) -> RoleResponse:
        await self._lock_role_management(workspace_id, actor_id)
        role = await self._editable_role(workspace_id, role_id)
        if payload.name.casefold() == ADMIN_ROLE_CODE:
            raise AgentException.message(
                "Admin 为系统保留角色名",
                {"field": "name"},
                status_code=409,
                error_code="ROLE_NAME_RESERVED",
            )
        permission_ids = await self._delegable_ids(payload.permission_codes)
        conflicts = {
            _ROLE_NAME_INDEX: AgentException.message(
                "工作区已存在同名角色",
                {"field": "name"},
                status_code=409,
                error_code="ROLE_NAME_CONFLICT",
            )
        }
        with unique_conflicts(conflicts):
            role.name = payload.name
            role.description = payload.description
            await self.repo.replace_role_permissions(role.id, permission_ids)
        return _role_response(role, set(payload.permission_codes))

    async def delete_role(self, workspace_id: UUID, actor_id: UUID, role_id: UUID) -> None:
        await self._lock_role_management(workspace_id, actor_id)
        role = await self._editable_role(workspace_id, role_id)
        await self.repo.delete_role(role)

    async def replace_member_roles(
        self, workspace_id: UUID, member_id: UUID, actor_id: UUID, role_ids: Collection[UUID]
    ) -> list[RoleSummary]:
        """调用方持有工作区锁，并已在锁内校验操作者和目标成员。"""
        roles = [role for role in await self.repo.roles(workspace_id) if role.id in role_ids]
        if len(roles) != len(set(role_ids)):
            raise AgentException.message("角色不存在或不属于当前工作区", status_code=404)
        keep_admin = any(role.is_system for role in roles)
        if not keep_admin:
            await self.ensure_other_admin(workspace_id, member_id)
        await self.repo.replace_member_roles(workspace_id, member_id, set(role_ids), actor_id)
        return [RoleSummary.model_validate(role) for role in roles]

    async def is_admin_member(self, workspace_id: UUID, member_id: UUID) -> bool:
        return member_id in await self.repo.admin_member_ids(workspace_id)

    async def ensure_other_admin(self, workspace_id: UUID, member_id: UUID) -> None:
        """调用方持有工作区锁。撤销 Admin 时须有另一位已加入且账号有效的管理员。"""
        ids = await self.repo.admin_member_ids(workspace_id)
        if member_id not in ids:
            return
        other_ids = [row_id for row_id in ids if row_id != member_id]
        if not await MembershipService(self.db).has_active_members(workspace_id, other_ids):
            raise AgentException.message("工作区必须保留至少一位有效管理员", status_code=409)

    async def clear_member_roles(self, workspace_id: UUID, member_id: UUID, actor_id: UUID) -> None:
        """移除成员时同步清理分配，旧成员记录被重新邀请时不会继承原授权。"""
        await self.repo.replace_member_roles(workspace_id, member_id, set(), actor_id)

    async def _lock_role_management(self, workspace_id: UUID, actor_id: UUID) -> None:
        # 先验证同租户权限，再取锁并重新判定，避免角色并发撤销后继续写入。
        await self.require(workspace_id, actor_id, Permission.ROLE_MANAGE)
        await MembershipService(self.db).lock_for_authorization(workspace_id)
        await self.require(workspace_id, actor_id, Permission.ROLE_MANAGE)

    async def _editable_role(self, workspace_id: UUID, role_id: UUID) -> RoleRecord:
        role = await self.repo.role(workspace_id, role_id)
        if role is None:
            raise AgentException.message("角色不存在", status_code=404)
        if role.is_system:
            raise AgentException.message("系统 Admin 角色不可编辑或删除", status_code=403)
        return role

    async def _delegable_ids(self, codes: list[str]) -> set[UUID]:
        requested = set(codes)
        rows = await self.repo.permissions()
        by_code = {row.code: row for row in rows if row.code in Permission}
        if requested - by_code.keys():
            raise AgentException.message("存在未登记的业务权限", status_code=422)
        if any(not by_code[code].delegable for code in requested):
            raise AgentException.message("所选权限只能由系统 Admin 持有", status_code=403)
        return {by_code[code].id for code in requested}
