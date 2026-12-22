from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import Select, and_, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from group.models import GroupMemberRecord, GroupRecord


def _visible_groups(
    workspace_id: UUID,
    user_id: UUID,
    *,
    include_private: bool,
    include_inactive: bool,
) -> Select[tuple[GroupRecord]]:
    """群组列表与成员筛选共用可见范围。"""
    stmt = select(GroupRecord).where(
        GroupRecord.workspace_id == workspace_id,
        GroupRecord.is_deleted.is_(False),
    )
    if not include_inactive:
        stmt = stmt.where(GroupRecord.is_active.is_(True))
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
        include_inactive: bool = False,
        group_type: str | None = None,
        search: str | None = None,
        created_from: datetime | None = None,
        created_to: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[GroupRecord], int]:
        """按相同的可见范围和条件统计总数并分页。"""
        stmt = _visible_groups(
            workspace_id,
            user_id,
            include_private=include_private,
            include_inactive=include_inactive,
        )
        if group_type is not None:
            stmt = stmt.where(GroupRecord.group_type == group_type)
        if search:
            stmt = stmt.where(GroupRecord.name.ilike(f"%{search}%"))
        if created_from is not None:
            stmt = stmt.where(GroupRecord.created_at >= created_from)
        if created_to is not None:
            stmt = stmt.where(GroupRecord.created_at < created_to)
        count_stmt = stmt.with_only_columns(func.count(func.distinct(GroupRecord.id)))
        total = await self.db.scalar(count_stmt) or 0
        page_stmt = stmt.distinct().order_by(GroupRecord.name, GroupRecord.id)
        rows = await self.db.scalars(page_stmt.limit(limit).offset(offset))
        return list(rows), total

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
    ) -> GroupMemberRecord | None:
        """新建成员或恢复软删除记录。现有成员或申请保留原状。"""
        stmt = (
            select(GroupMemberRecord)
            .where(GroupMemberRecord.group_id == group_id, GroupMemberRecord.user_id == user_id)
            .order_by(GroupMemberRecord.is_deleted, GroupMemberRecord.id.desc())
            .limit(1)
            .with_for_update()
            .execution_options(include_deleted=True, populate_existing=True)
        )
        # 并发恢复同一行时，后到的邀请看到已恢复的状态，不能再覆盖角色和邀请人。
        existing = (await self.db.scalars(stmt)).first()
        if existing is not None:
            if not existing.is_deleted:
                return None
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
        visible_group = _visible_groups(
            workspace_id,
            actor_user_id,
            include_private=include_private,
            include_inactive=False,
        )
        visible_group_id = visible_group.with_only_columns(GroupRecord.id).where(
            GroupRecord.id == group_id
        )
        stmt = select(GroupMemberRecord.user_id).where(
            GroupMemberRecord.group_id.in_(visible_group_id),
            GroupMemberRecord.joined_at.is_not(None),
            GroupMemberRecord.user.has(is_deleted=False),
        )
        return list(await self.db.scalars(stmt))

    async def joined_member_counts(self, group_ids: list[UUID]) -> dict[UUID, int]:
        """批量统计已加入成员数，不包含待审批申请。"""
        if not group_ids:
            return {}
        stmt = (
            select(GroupMemberRecord.group_id, func.count(GroupMemberRecord.id))
            .where(
                GroupMemberRecord.group_id.in_(group_ids),
                GroupMemberRecord.joined_at.is_not(None),
                GroupMemberRecord.user.has(is_deleted=False),
            )
            .group_by(GroupMemberRecord.group_id)
        )
        rows = await self.db.execute(stmt)
        return {group_id: int(count) for group_id, count in rows}

    async def list_joined_members_for_groups(
        self,
        group_ids: list[UUID],
    ) -> list[GroupMemberRecord]:
        """批量读取群组已加入成员，调用方按群组截取预览数量。"""
        if not group_ids:
            return []
        stmt = (
            select(GroupMemberRecord)
            .where(
                GroupMemberRecord.group_id.in_(group_ids),
                GroupMemberRecord.joined_at.is_not(None),
                GroupMemberRecord.user.has(is_deleted=False),
            )
            .order_by(GroupMemberRecord.group_id, GroupMemberRecord.id)
        )
        return list(await self.db.scalars(stmt))

    async def list_members_for_user_groups(
        self,
        group_ids: list[UUID],
        user_id: UUID,
    ) -> list[GroupMemberRecord]:
        """批量读取当前用户在各群组中的成员关系，包含待审批申请。"""
        if not group_ids:
            return []
        stmt = select(GroupMemberRecord).where(
            GroupMemberRecord.group_id.in_(group_ids),
            GroupMemberRecord.user_id == user_id,
            GroupMemberRecord.is_deleted.is_(False),
            GroupMemberRecord.user.has(is_deleted=False),
        )
        return list(await self.db.scalars(stmt))

    async def list_member_user_ids(
        self,
        workspace_id: UUID,
        group_id: UUID,
    ) -> list[UUID]:
        """返回工作区指定群组中已经加入的用户 ID。"""
        stmt = (
            select(GroupMemberRecord.user_id)
            .join(GroupRecord, GroupRecord.id == GroupMemberRecord.group_id)
            .where(
                GroupRecord.workspace_id == workspace_id,
                GroupRecord.id == group_id,
                GroupRecord.is_active.is_(True),
                GroupRecord.is_deleted.is_(False),
                GroupMemberRecord.is_deleted.is_(False),
                GroupMemberRecord.joined_at.is_not(None),
                GroupMemberRecord.user.has(is_deleted=False),
            )
        )
        return list(await self.db.scalars(stmt))

    async def list_group_summaries_for_users(
        self,
        workspace_id: UUID,
        user_ids: list[UUID],
    ) -> list[tuple[UUID, UUID, str]]:
        """批量读取成员所属的启用群组摘要，避免按成员逐个查询。"""
        if not user_ids:
            return []
        stmt = (
            select(GroupMemberRecord.user_id, GroupRecord.id, GroupRecord.name)
            .join(GroupRecord, GroupRecord.id == GroupMemberRecord.group_id)
            .where(
                GroupRecord.workspace_id == workspace_id,
                GroupRecord.is_active.is_(True),
                GroupRecord.is_deleted.is_(False),
                GroupMemberRecord.user_id.in_(user_ids),
                GroupMemberRecord.is_deleted.is_(False),
                GroupMemberRecord.joined_at.is_not(None),
            )
            .order_by(GroupMemberRecord.user_id, GroupRecord.name, GroupRecord.id)
        )
        rows = await self.db.execute(stmt)
        return [(user_id, group_id, name) for user_id, group_id, name in rows]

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
