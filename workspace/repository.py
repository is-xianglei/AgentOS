from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from sqlalchemy import any_, func, literal, select
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import joinedload

from workspace.models import (
    WorkspaceInvitationLinkRecord,
    WorkspaceJoinRequestRecord,
    WorkspaceMemberRecord,
    WorkspaceRecord,
)


class WorkspaceRepository:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def create(
        self,
        name: str,
        slug: str,
        display_name: str,
        workspace_type: str = "team",
        logo_url: str | None = None,
        industry: str | None = None,
        company_size: str | None = None,
        billing_email: str | None = None,
        plan: str = "free",
        quotas: dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
    ) -> WorkspaceRecord:
        workspace = WorkspaceRecord(
            name=name,
            slug=slug,
            display_name=display_name,
            workspace_type=workspace_type,
            logo_url=logo_url,
            industry=industry,
            company_size=company_size,
            billing_email=billing_email,
            plan=plan,
            quotas=quotas or {},
            settings=settings or {},
            suspended=False,
        )
        self.db.add(workspace)
        await self.db.flush()
        await self.db.refresh(workspace)
        return workspace

    async def get_by_id(self, workspace_id: UUID) -> WorkspaceRecord | None:
        return await self.db.get(WorkspaceRecord, workspace_id)

    async def list_by_ids(self, workspace_ids: list[UUID]) -> list[WorkspaceRecord]:
        """按 ID 批量查询未软删除的工作区。"""
        if not workspace_ids:
            return []
        stmt = select(WorkspaceRecord).where(WorkspaceRecord.id.in_(workspace_ids))
        return list(await self.db.scalars(stmt))

    async def list_existing_ids(self, workspace_ids: list[UUID]) -> list[UUID]:
        """返回其中未软删除的工作区 ID；只查 ID 列，不加载整行。"""
        if not workspace_ids:
            return []
        stmt = select(WorkspaceRecord.id).where(
            WorkspaceRecord.id.in_(workspace_ids),
            WorkspaceRecord.is_deleted.is_(False),
        )
        return list(await self.db.scalars(stmt))

    async def list_all(self, limit: int = 100, offset: int = 0) -> list[WorkspaceRecord]:
        stmt = (
            select(WorkspaceRecord)
            .where(WorkspaceRecord.is_deleted.is_(False))
            .order_by(WorkspaceRecord.id.desc())
            .limit(limit)
            .offset(offset)
        )
        return list(await self.db.scalars(stmt))

    async def read_active_settings(
        self, workspace_ids: set[UUID], *, lock: bool = False,
    ) -> dict[UUID, dict[str, Any]]:
        """直接读取当前设置，避免命中当前会话在鉴权时加载的旧工作区实例。"""
        if not workspace_ids:
            return {}
        stmt = select(WorkspaceRecord.id, WorkspaceRecord.settings).where(
            WorkspaceRecord.id.in_(workspace_ids),
            WorkspaceRecord.is_deleted.is_(False),
            WorkspaceRecord.suspended.is_(False),
        )
        if lock:
            # 清理和记忆写入核对策略后，阻止并发改动直到事务提交。
            stmt = stmt.order_by(WorkspaceRecord.id).with_for_update(read=True)
        return {key: value for key, value in await self.db.execute(stmt)}

    async def lock(self, workspace_id: UUID, *, refresh: bool = False) -> WorkspaceRecord | None:
        """FOR NO KEY UPDATE 锁工作区行：串行化同一工作区的配额核对，不挡外键检查。"""
        stmt = (
            select(WorkspaceRecord)
            .where(WorkspaceRecord.id == workspace_id)
            .with_for_update(key_share=True)
        )
        if refresh:
            stmt = stmt.execution_options(populate_existing=True)
        return (await self.db.scalars(stmt)).first()

    async def update(self, workspace: WorkspaceRecord) -> WorkspaceRecord:
        await self.db.flush()
        await self.db.refresh(workspace)
        return workspace

    async def delete(self, workspace: WorkspaceRecord) -> None:
        """软删除工作区"""
        workspace.is_deleted = True
        workspace.deleted_at = datetime.now(UTC)
        await self.db.flush()


class WorkspaceMemberRepository:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def create(
        self,
        workspace_id: UUID,
        user_id: UUID,
        invited_by: UUID | None = None,
        invited_at: datetime | None = None,
        joined_at: datetime | None = None,
        department_id: UUID | None = None,
        job_title: str | None = None,
    ) -> WorkspaceMemberRecord:
        """新建成员记录；已有记录（含软删除）时复用该行并覆盖全部字段。

        唯一索引 (workspace_id, user_id) 不区分软删除，重新邀请必须复用旧行。
        """
        existing = await self.get_by_workspace_and_user(
            workspace_id,
            user_id,
            include_deleted=True,
        )
        if existing is not None:
            existing.invited_by = invited_by
            existing.invited_at = invited_at
            existing.joined_at = joined_at
            existing.department_id = department_id
            existing.job_title = job_title
            existing.is_deleted = False
            existing.deleted_at = None
            await self.db.flush()
            await self.db.refresh(existing)
            return existing

        member = WorkspaceMemberRecord(
            workspace_id=workspace_id,
            user_id=user_id,
            invited_by=invited_by,
            invited_at=invited_at,
            joined_at=joined_at,
            department_id=department_id,
            job_title=job_title,
        )
        self.db.add(member)
        await self.db.flush()
        await self.db.refresh(member)
        return member

    async def get_by_id(self, member_id: UUID) -> WorkspaceMemberRecord | None:
        return await self.db.get(WorkspaceMemberRecord, member_id)

    async def get_by_workspace_and_user(
        self,
        workspace_id: UUID,
        user_id: UUID,
        *,
        include_deleted: bool = False,
    ) -> WorkspaceMemberRecord | None:
        stmt = select(WorkspaceMemberRecord).where(
            WorkspaceMemberRecord.workspace_id == workspace_id,
            WorkspaceMemberRecord.user_id == user_id,
        )
        if include_deleted:
            stmt = stmt.execution_options(include_deleted=True)
        return (await self.db.scalars(stmt)).first()

    async def list_by_workspace(self, workspace_id: UUID) -> list[WorkspaceMemberRecord]:
        stmt = (
            select(WorkspaceMemberRecord)
            .where(
                WorkspaceMemberRecord.workspace_id == workspace_id,
                WorkspaceMemberRecord.is_deleted.is_(False),
            )
            .order_by(WorkspaceMemberRecord.id)
        )
        return list(await self.db.scalars(stmt))

    async def list_filtered(
        self,
        workspace_id: UUID,
        *,
        department_id: UUID | None = None,
        department_ids: list[UUID] | None = None,
        joined: bool | None = None,
        user_ids: list[UUID] | None = None,
        limit: int | None = None,
        offset: int = 0,
    ) -> list[WorkspaceMemberRecord]:
        """按组织关系筛选可展示成员；资料和群组筛选由上层 Service 批量编排。"""
        stmt = select(WorkspaceMemberRecord).where(
            WorkspaceMemberRecord.workspace_id == workspace_id,
            WorkspaceMemberRecord.is_deleted.is_(False),
            WorkspaceMemberRecord.user.has(is_deleted=False),
        )
        if department_id is not None:
            stmt = stmt.where(WorkspaceMemberRecord.department_id == department_id)
        elif department_ids is not None:
            if not department_ids:
                return []
            stmt = stmt.where(WorkspaceMemberRecord.department_id.in_(department_ids))
        if joined is True:
            stmt = stmt.where(WorkspaceMemberRecord.joined_at.is_not(None))
        elif joined is False:
            stmt = stmt.where(WorkspaceMemberRecord.joined_at.is_(None))
        if user_ids is not None:
            if not user_ids:
                return []
            stmt = stmt.where(WorkspaceMemberRecord.user_id.in_(user_ids))
        stmt = stmt.order_by(WorkspaceMemberRecord.created_at.desc(), WorkspaceMemberRecord.id)
        if limit is not None:
            stmt = stmt.limit(limit).offset(offset)
        return list(await self.db.scalars(stmt))

    async def count_filtered(
        self,
        workspace_id: UUID,
        *,
        department_id: UUID | None = None,
        department_ids: list[UUID] | None = None,
        joined: bool | None = None,
        user_ids: list[UUID] | None = None,
    ) -> int:
        """统计组织关系筛选后的成员数量。"""
        stmt = select(func.count(WorkspaceMemberRecord.id)).where(
            WorkspaceMemberRecord.workspace_id == workspace_id,
            WorkspaceMemberRecord.is_deleted.is_(False),
            WorkspaceMemberRecord.user.has(is_deleted=False),
        )
        if department_id is not None:
            stmt = stmt.where(WorkspaceMemberRecord.department_id == department_id)
        elif department_ids is not None:
            if not department_ids:
                return 0
            stmt = stmt.where(WorkspaceMemberRecord.department_id.in_(department_ids))
        if joined is True:
            stmt = stmt.where(WorkspaceMemberRecord.joined_at.is_not(None))
        elif joined is False:
            stmt = stmt.where(WorkspaceMemberRecord.joined_at.is_(None))
        if user_ids is not None:
            if not user_ids:
                return 0
            stmt = stmt.where(WorkspaceMemberRecord.user_id.in_(user_ids))
        return int(await self.db.scalar(stmt) or 0)

    async def list_by_department_ids(
        self,
        workspace_id: UUID,
        department_ids: list[UUID],
    ) -> list[WorkspaceMemberRecord]:
        """查询指定工作区内属于目标部门的有效成员。"""
        if not department_ids:
            return []
        stmt = (
            select(WorkspaceMemberRecord)
            .where(
                WorkspaceMemberRecord.workspace_id == workspace_id,
                WorkspaceMemberRecord.department_id.in_(department_ids),
                WorkspaceMemberRecord.joined_at.is_not(None),
            )
            .order_by(WorkspaceMemberRecord.id)
        )
        return list(await self.db.scalars(stmt))

    async def list_by_user_ids(
        self,
        workspace_id: UUID,
        user_ids: list[UUID],
    ) -> list[WorkspaceMemberRecord]:
        """批量查询工作区内已经正式加入的成员。"""
        if not user_ids:
            return []
        stmt = select(WorkspaceMemberRecord).where(
            WorkspaceMemberRecord.workspace_id == workspace_id,
            WorkspaceMemberRecord.user_id.in_(user_ids),
            WorkspaceMemberRecord.joined_at.is_not(None),
        )
        return list(await self.db.scalars(stmt))

    async def list_active_user_ids(
        self,
        workspace_id: UUID,
        *,
        department_id: UUID | None,
        candidate_user_ids: list[UUID] | None,
    ) -> list[UUID]:
        stmt = select(WorkspaceMemberRecord.user_id).where(
            WorkspaceMemberRecord.workspace_id == workspace_id,
            WorkspaceMemberRecord.joined_at.is_not(None),
        )
        if department_id is not None:
            stmt = stmt.where(WorkspaceMemberRecord.department_id == department_id)
        if candidate_user_ids is not None:
            candidate_ids = literal(candidate_user_ids, type_=ARRAY(PGUUID(as_uuid=True)))
            stmt = stmt.where(WorkspaceMemberRecord.user_id == any_(candidate_ids))
        return list(await self.db.scalars(stmt))

    async def list_by_user(self, user_id: UUID) -> list[WorkspaceMemberRecord]:
        """查询用户已正式加入的成员关系，并一次性加载所属工作区。"""
        stmt = (
            select(WorkspaceMemberRecord)
            .options(joinedload(WorkspaceMemberRecord.workspace))
            .where(
                WorkspaceMemberRecord.user_id == user_id,
                WorkspaceMemberRecord.joined_at.is_not(None),
            )
            .order_by(WorkspaceMemberRecord.id)
        )
        return list(await self.db.scalars(stmt))

    async def update(self, member: WorkspaceMemberRecord) -> WorkspaceMemberRecord:
        await self.db.flush()
        await self.db.refresh(member)
        return member

    async def delete(self, member: WorkspaceMemberRecord) -> None:
        """软删除成员"""
        member.is_deleted = True
        member.deleted_at = datetime.now(UTC)
        await self.db.flush()


class WorkspaceInvitationRepository:
    """工作区邀请链接与加入申请的数据访问。"""

    def __init__(self, db: AsyncSession):
        self.db = db

    async def create_link(
        self,
        workspace_id: UUID,
        created_by_user_id: UUID,
        token_hash: str,
        token: str,
        expires_at: datetime,
    ) -> WorkspaceInvitationLinkRecord:
        link = WorkspaceInvitationLinkRecord(
            workspace_id=workspace_id,
            created_by_user_id=created_by_user_id,
            token_hash=token_hash,
            token=token,
            expires_at=expires_at,
        )
        self.db.add(link)
        await self.db.flush()
        await self.db.refresh(link)
        return link

    async def link_by_token_hash(
        self,
        token_hash: str,
        *,
        for_update: bool = False,
    ) -> WorkspaceInvitationLinkRecord | None:
        stmt = select(WorkspaceInvitationLinkRecord).where(
            WorkspaceInvitationLinkRecord.token_hash == token_hash
        )
        if for_update:
            stmt = stmt.with_for_update()
        return (await self.db.scalars(stmt)).first()

    async def delete_link(self, link: WorkspaceInvitationLinkRecord) -> None:
        """软删除邀请链接，保留加入申请对来源链接的历史引用。"""
        link.is_deleted = True
        link.deleted_at = datetime.now(UTC)
        await self.db.flush()

    async def link_by_id(
        self,
        workspace_id: UUID,
        link_id: UUID,
        *,
        for_update: bool = False,
    ) -> WorkspaceInvitationLinkRecord | None:
        stmt = select(WorkspaceInvitationLinkRecord).where(
            WorkspaceInvitationLinkRecord.workspace_id == workspace_id,
            WorkspaceInvitationLinkRecord.id == link_id,
        )
        if for_update:
            stmt = stmt.with_for_update()
        return (await self.db.scalars(stmt)).first()

    async def list_links(
        self,
        workspace_id: UUID,
        *,
        limit: int,
        offset: int,
    ) -> list[WorkspaceInvitationLinkRecord]:
        stmt = (
            select(WorkspaceInvitationLinkRecord)
            .where(WorkspaceInvitationLinkRecord.workspace_id == workspace_id)
            .order_by(
                WorkspaceInvitationLinkRecord.created_at.desc(),
                WorkspaceInvitationLinkRecord.id,
            )
            .limit(limit)
            .offset(offset)
        )
        return list(await self.db.scalars(stmt))

    async def count_links(self, workspace_id: UUID) -> int:
        stmt = select(func.count(WorkspaceInvitationLinkRecord.id)).where(
            WorkspaceInvitationLinkRecord.workspace_id == workspace_id
        )
        return int(await self.db.scalar(stmt) or 0)

    async def applicant_counts(self, link_ids: list[UUID]) -> dict[UUID, int]:
        if not link_ids:
            return {}
        stmt = (
            select(
                WorkspaceJoinRequestRecord.invitation_link_id,
                func.count(func.distinct(WorkspaceJoinRequestRecord.user_id)),
            )
            .where(WorkspaceJoinRequestRecord.invitation_link_id.in_(link_ids))
            .group_by(WorkspaceJoinRequestRecord.invitation_link_id)
        )
        return {link_id: int(count) for link_id, count in await self.db.execute(stmt)}

    async def pending_request(
        self,
        workspace_id: UUID,
        user_id: UUID,
        *,
        for_update: bool = False,
    ) -> WorkspaceJoinRequestRecord | None:
        stmt = select(WorkspaceJoinRequestRecord).where(
            WorkspaceJoinRequestRecord.workspace_id == workspace_id,
            WorkspaceJoinRequestRecord.user_id == user_id,
            WorkspaceJoinRequestRecord.status == "pending",
        )
        if for_update:
            stmt = stmt.with_for_update()
        return (await self.db.scalars(stmt)).first()

    async def create_join_request(
        self,
        workspace_id: UUID,
        user_id: UUID,
        invitation_link_id: UUID,
    ) -> WorkspaceJoinRequestRecord:
        request = WorkspaceJoinRequestRecord(
            workspace_id=workspace_id,
            user_id=user_id,
            invitation_link_id=invitation_link_id,
            status="pending",
        )
        self.db.add(request)
        await self.db.flush()
        await self.db.refresh(request)
        return request

    async def join_request(
        self,
        workspace_id: UUID,
        request_id: UUID,
        *,
        for_update: bool = False,
    ) -> WorkspaceJoinRequestRecord | None:
        stmt = select(WorkspaceJoinRequestRecord).where(
            WorkspaceJoinRequestRecord.workspace_id == workspace_id,
            WorkspaceJoinRequestRecord.id == request_id,
        )
        if for_update:
            stmt = stmt.with_for_update()
        return (await self.db.scalars(stmt)).first()

    async def list_join_requests(
        self,
        workspace_id: UUID,
        *,
        status: str | None,
        limit: int,
        offset: int,
    ) -> list[WorkspaceJoinRequestRecord]:
        stmt = select(WorkspaceJoinRequestRecord).where(
            WorkspaceJoinRequestRecord.workspace_id == workspace_id
        )
        if status is not None:
            stmt = stmt.where(WorkspaceJoinRequestRecord.status == status)
        stmt = stmt.order_by(
            WorkspaceJoinRequestRecord.created_at.desc(),
            WorkspaceJoinRequestRecord.id,
        ).limit(limit).offset(offset)
        return list(await self.db.scalars(stmt))

    async def count_join_requests(self, workspace_id: UUID, *, status: str | None) -> int:
        stmt = select(func.count(WorkspaceJoinRequestRecord.id)).where(
            WorkspaceJoinRequestRecord.workspace_id == workspace_id
        )
        if status is not None:
            stmt = stmt.where(WorkspaceJoinRequestRecord.status == status)
        return int(await self.db.scalar(stmt) or 0)

    async def list_user_join_requests(self, user_id: UUID) -> list[WorkspaceJoinRequestRecord]:
        stmt = (
            select(WorkspaceJoinRequestRecord)
            .where(WorkspaceJoinRequestRecord.user_id == user_id)
            .order_by(
                WorkspaceJoinRequestRecord.created_at.desc(),
                WorkspaceJoinRequestRecord.id,
            )
        )
        return list(await self.db.scalars(stmt))

    async def update_join_request(
        self,
        request: WorkspaceJoinRequestRecord,
    ) -> WorkspaceJoinRequestRecord:
        await self.db.flush()
        await self.db.refresh(request)
        return request
