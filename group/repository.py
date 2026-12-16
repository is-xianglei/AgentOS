from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import Select, and_, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from group.models import GroupMemberRecord, GroupRecord


def _visible_groups(
    workspace_id: UUID,
    user_id: UUID,
    *,
    include_private: bool,
) -> Select[tuple[GroupRecord]]:
    """群组列表与成员筛选共用可见范围。"""
    stmt = select(GroupRecord).where(
        GroupRecord.workspace_id == workspace_id,
        GroupRecord.is_active.is_(True),
    )
    if include_private:
        return stmt

    return stmt.outerjoin(
        GroupMemberRecord,
        and_(
            GroupMemberRecord.group_id == GroupRecord.id,
            GroupMemberRecord.user_id == user_id,
            GroupMemberRecord.joined_at.is_not(None),
            GroupMemberRecord.is_deleted.is_(False),
        ),
    ).where(
        or_(
            GroupRecord.visibility.in_(("workspace", "public")),
            GroupMemberRecord.id.is_not(None),
        )
    )


class GroupRepository:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def create(self, **values: object) -> GroupRecord:
        group = GroupRecord(**values)
        self.db.add(group)
        await self.db.flush()
        await self.db.refresh(group)
        return group

    async def get(self, workspace_id: UUID, group_id: UUID) -> GroupRecord | None:
        stmt = select(GroupRecord).where(
            GroupRecord.id == group_id,
            GroupRecord.workspace_id == workspace_id,
        )
        return (await self.db.scalars(stmt)).first()

    async def get_for_update(self, workspace_id: UUID, group_id: UUID) -> GroupRecord | None:
        """锁定群组并刷新状态，串行化负责人转让。"""
        stmt = (
            select(GroupRecord)
            .where(
                GroupRecord.id == group_id,
                GroupRecord.workspace_id == workspace_id,
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return (await self.db.scalars(stmt)).first()

    async def list_visible(
        self,
        workspace_id: UUID,
        user_id: UUID,
        *,
        include_private: bool,
        group_type: str | None = None,
        search: str | None = None,
    ) -> list[GroupRecord]:
        """列出启用的群组；不含私有群组时，只保留非私有群组和用户已加入的私有群组。"""
        stmt = _visible_groups(workspace_id, user_id, include_private=include_private)
        if group_type is not None:
            stmt = stmt.where(GroupRecord.group_type == group_type)
        if search:
            stmt = stmt.where(GroupRecord.name.ilike(f"%{search}%"))
        stmt = stmt.distinct().order_by(GroupRecord.name, GroupRecord.id)
        return list(await self.db.scalars(stmt))

    async def update(self, group: GroupRecord) -> GroupRecord:
        await self.db.flush()
        await self.db.refresh(group)
        return group

    async def soft_delete(self, group: GroupRecord) -> None:
        """软删除群组，并在同一事务内批量软删除其全部有效成员记录。"""
        now = datetime.now(UTC)
        group.is_deleted = True
        group.deleted_at = now
        await self.db.execute(
            update(GroupMemberRecord)
            .where(
                GroupMemberRecord.group_id == group.id,
                GroupMemberRecord.is_deleted.is_(False),
            )
            .values(is_deleted=True, deleted_at=now)
        )
        await self.db.flush()


class GroupMemberRepository:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def create_or_restore(
        self,
        *,
        group_id: UUID,
        user_id: UUID,
        role: str,
        invited_by: UUID | None,
        joined_at: datetime | None,
    ) -> GroupMemberRecord:
        """新建成员记录；该用户已有记录（含软删除的旧记录）时复用该行并覆盖字段。

        调用方负责先确认不存在有效记录，这里不再区分。
        """
        existing = await self.get(group_id, user_id, include_deleted=True)
        if existing is not None:
            existing.role = role
            existing.invited_by = invited_by
            existing.joined_at = joined_at
            existing.is_deleted = False
            existing.deleted_at = None
            await self.db.flush()
            await self.db.refresh(existing)
            return existing
        member = GroupMemberRecord(
            group_id=group_id,
            user_id=user_id,
            role=role,
            invited_by=invited_by,
            joined_at=joined_at,
        )
        self.db.add(member)
        await self.db.flush()
        await self.db.refresh(member)
        return member

    async def get(
        self,
        group_id: UUID,
        user_id: UUID,
        *,
        include_deleted: bool = False,
    ) -> GroupMemberRecord | None:
        stmt = select(GroupMemberRecord).where(
            GroupMemberRecord.group_id == group_id,
            GroupMemberRecord.user_id == user_id,
        )
        if include_deleted:
            stmt = stmt.execution_options(include_deleted=True)
        return (await self.db.scalars(stmt)).first()

    async def list_by_group(
        self,
        group_id: UUID,
        *,
        include_pending: bool,
    ) -> list[GroupMemberRecord]:
        stmt = select(GroupMemberRecord).where(GroupMemberRecord.group_id == group_id)
        if not include_pending:
            stmt = stmt.where(GroupMemberRecord.joined_at.is_not(None))
        return list(await self.db.scalars(stmt.order_by(GroupMemberRecord.id)))

    async def list_visible_member_user_ids(
        self,
        workspace_id: UUID,
        group_id: UUID,
        actor_user_id: UUID,
        *,
        include_private: bool,
    ) -> list[UUID]:
        visible_group = _visible_groups(workspace_id, actor_user_id, include_private=include_private)
        visible_group_id = visible_group.with_only_columns(GroupRecord.id).where(
            GroupRecord.id == group_id
        )
        stmt = select(GroupMemberRecord.user_id).where(
            GroupMemberRecord.group_id.in_(visible_group_id),
            GroupMemberRecord.joined_at.is_not(None),
        )
        return list(await self.db.scalars(stmt))

    async def list_groups_for_user(
        self,
        workspace_id: UUID,
        user_id: UUID,
    ) -> list[GroupRecord]:
        stmt = (
            select(GroupRecord)
            .join(GroupMemberRecord, GroupMemberRecord.group_id == GroupRecord.id)
            .where(
                GroupRecord.workspace_id == workspace_id,
                GroupRecord.is_active.is_(True),
                GroupMemberRecord.user_id == user_id,
                GroupMemberRecord.joined_at.is_not(None),
            )
            .order_by(GroupMemberRecord.joined_at.desc(), GroupRecord.id)
        )
        return list(await self.db.scalars(stmt))

    async def is_user_in_groups(
        self,
        workspace_id: UUID,
        user_id: UUID,
        group_ids: list[UUID],
    ) -> bool:
        if not group_ids:
            return False
        stmt = (
            select(GroupMemberRecord.id)
            .join(GroupRecord, GroupRecord.id == GroupMemberRecord.group_id)
            .where(
                GroupMemberRecord.group_id.in_(group_ids),
                GroupMemberRecord.user_id == user_id,
                GroupMemberRecord.joined_at.is_not(None),
                GroupRecord.workspace_id == workspace_id,
                GroupRecord.is_active.is_(True),
            )
            .limit(1)
        )
        return await self.db.scalar(stmt) is not None

    async def update(self, member: GroupMemberRecord) -> GroupMemberRecord:
        await self.db.flush()
        await self.db.refresh(member)
        return member

    async def soft_delete(self, member: GroupMemberRecord) -> None:
        member.is_deleted = True
        member.deleted_at = datetime.now(UTC)
        await self.db.flush()

    async def soft_delete_by_workspace_user(
        self,
        workspace_id: UUID,
        user_id: UUID,
    ) -> None:
        group_ids = select(GroupRecord.id).where(GroupRecord.workspace_id == workspace_id)
        await self.db.execute(
            update(GroupMemberRecord)
            .where(
                GroupMemberRecord.group_id.in_(group_ids),
                GroupMemberRecord.user_id == user_id,
                GroupMemberRecord.is_deleted.is_(False),
            )
            .values(is_deleted=True, deleted_at=datetime.now(UTC))
        )
        await self.db.flush()

    async def list_user_groups_for_update(
        self,
        workspace_id: UUID,
        user_id: UUID,
    ) -> list[GroupRecord]:
        """锁定用户参与的群组，串行化工作区移除与负责人转让。"""
        stmt = (
            select(GroupRecord)
            .outerjoin(
                GroupMemberRecord,
                and_(
                    GroupMemberRecord.group_id == GroupRecord.id,
                    GroupMemberRecord.user_id == user_id,
                ),
            )
            .where(
                GroupRecord.workspace_id == workspace_id,
                or_(
                    GroupRecord.owner_id == user_id,
                    GroupMemberRecord.id.is_not(None),
                ),
            )
            .order_by(GroupRecord.id)
            .with_for_update(of=GroupRecord)
        )
        return list(await self.db.scalars(stmt))
