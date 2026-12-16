"""继续使用请求事务读写授权，不在进程间缓存角色或权限。"""

from collections.abc import Collection
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import ADMIN_ROLE_CODE
from authorization.models import (
    PermissionRecord,
    RolePermissionRecord,
    RoleRecord,
    WorkspaceMemberRoleRecord,
)


class AuthorizationRepository:
    def __init__(self, db: AsyncSession) -> None:
        self.db = db

    async def permissions(self) -> list[PermissionRecord]:
        stmt = select(PermissionRecord).order_by(PermissionRecord.category, PermissionRecord.code)
        return list(await self.db.scalars(stmt))

    async def roles(self, workspace_id: UUID) -> list[RoleRecord]:
        stmt = (
            select(RoleRecord)
            .where(RoleRecord.workspace_id == workspace_id)
            .order_by(RoleRecord.is_system.desc(), RoleRecord.name, RoleRecord.id)
        )
        return list(await self.db.scalars(stmt))

    async def role(self, workspace_id: UUID, role_id: UUID) -> RoleRecord | None:
        stmt = select(RoleRecord).where(
            RoleRecord.workspace_id == workspace_id, RoleRecord.id == role_id
        )
        return await self.db.scalar(stmt)

    async def create_role(self, role: RoleRecord) -> RoleRecord:
        self.db.add(role)
        await self.db.flush()
        return role

    async def role_codes(self, role_ids: Collection[UUID]) -> dict[UUID, list[str]]:
        if not role_ids:
            return {}
        stmt = (
            select(RolePermissionRecord.role_id, PermissionRecord.code)
            .join(PermissionRecord, PermissionRecord.id == RolePermissionRecord.permission_id)
            .where(RolePermissionRecord.role_id.in_(role_ids))
            .order_by(PermissionRecord.code)
        )
        codes: dict[UUID, list[str]] = {}
        for role_id, code in await self.db.execute(stmt):
            codes.setdefault(role_id, []).append(code)
        return codes

    async def member_roles(self, member_ids: Collection[UUID]) -> dict[UUID, list[RoleRecord]]:
        if not member_ids:
            return {}
        stmt = (
            select(WorkspaceMemberRoleRecord.workspace_member_id, RoleRecord)
            .join(RoleRecord, RoleRecord.id == WorkspaceMemberRoleRecord.role_id)
            .where(WorkspaceMemberRoleRecord.workspace_member_id.in_(member_ids))
            .order_by(RoleRecord.is_system.desc(), RoleRecord.name, RoleRecord.id)
        )
        roles: dict[UUID, list[RoleRecord]] = {}
        for member_id, role in await self.db.execute(stmt):
            roles.setdefault(member_id, []).append(role)
        return roles

    async def grants(self, workspace_id: UUID, member_id: UUID) -> list[tuple[UUID, str]]:
        stmt = (
            select(RoleRecord.id, PermissionRecord.code)
            .select_from(WorkspaceMemberRoleRecord)
            .join(RoleRecord, RoleRecord.id == WorkspaceMemberRoleRecord.role_id)
            .join(RolePermissionRecord, RolePermissionRecord.role_id == RoleRecord.id)
            .join(PermissionRecord, PermissionRecord.id == RolePermissionRecord.permission_id)
            .where(
                WorkspaceMemberRoleRecord.workspace_id == workspace_id,
                WorkspaceMemberRoleRecord.workspace_member_id == member_id,
                RoleRecord.workspace_id == workspace_id,
            )
        )
        return [(role_id, code) for role_id, code in await self.db.execute(stmt)]

    async def replace_role_permissions(self, role_id: UUID, permission_ids: set[UUID]) -> None:
        stmt = (
            select(RolePermissionRecord)
            .where(RolePermissionRecord.role_id == role_id)
            .execution_options(include_deleted=True)
        )
        existing = {row.permission_id: row for row in await self.db.scalars(stmt)}
        now = datetime.now(UTC)
        for permission_id, row in existing.items():
            if permission_id in permission_ids:
                row.is_deleted = False
                row.deleted_at = None
            elif not row.is_deleted:
                row.is_deleted = True
                row.deleted_at = now
        for permission_id in permission_ids - existing.keys():
            self.db.add(RolePermissionRecord(role_id=role_id, permission_id=permission_id))
        await self.db.flush()

    async def replace_member_roles(
        self, workspace_id: UUID, member_id: UUID, role_ids: set[UUID], actor_id: UUID
    ) -> None:
        stmt = (
            select(WorkspaceMemberRoleRecord)
            .where(
                WorkspaceMemberRoleRecord.workspace_id == workspace_id,
                WorkspaceMemberRoleRecord.workspace_member_id == member_id,
            )
            .execution_options(include_deleted=True)
        )
        existing = {row.role_id: row for row in await self.db.scalars(stmt)}
        now = datetime.now(UTC)
        for role_id, row in existing.items():
            if role_id in role_ids and row.is_deleted:
                row.is_deleted = False
                row.deleted_at = None
                row.assigned_by_user_id = actor_id
            elif role_id not in role_ids and not row.is_deleted:
                row.is_deleted = True
                row.deleted_at = now
        for role_id in role_ids - existing.keys():
            row = WorkspaceMemberRoleRecord(
                workspace_id=workspace_id,
                workspace_member_id=member_id,
                role_id=role_id,
                assigned_by_user_id=actor_id,
            )
            self.db.add(row)
        await self.db.flush()

    async def admin_member_ids(self, workspace_id: UUID) -> list[UUID]:
        stmt = (
            select(WorkspaceMemberRoleRecord.workspace_member_id)
            .join(RoleRecord, RoleRecord.id == WorkspaceMemberRoleRecord.role_id)
            .where(
                WorkspaceMemberRoleRecord.workspace_id == workspace_id,
                RoleRecord.workspace_id == workspace_id,
                RoleRecord.code == ADMIN_ROLE_CODE,
                RoleRecord.is_system.is_(True),
            )
        )
        return list(await self.db.scalars(stmt))

    async def delete_role(self, role: RoleRecord) -> None:
        now = datetime.now(UTC)
        role.is_deleted = True
        role.deleted_at = now
        for model in (RolePermissionRecord, WorkspaceMemberRoleRecord):
            stmt = (
                update(model)
                .where(model.role_id == role.id, model.is_deleted.is_(False))
                .values(is_deleted=True, deleted_at=now)
            )
            await self.db.execute(stmt)
        await self.db.flush()
