from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import Select, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from team_definition.models import TeamDefinitionMemberRecord, TeamDefinitionRecord


@dataclass(frozen=True)
class MemberRow:
    """一条待写入的成员行。"""

    agent_id: UUID
    name: str
    role: str
    sort_order: int


class TeamDefinitionRepository:
    """Team 定义域持久化，仅操作 team_definitions 与 team_definition_members 两张表。"""

    def __init__(self, db: AsyncSession):
        self.db = db

    @staticmethod
    def _with_members(
        stmt: Select[tuple[TeamDefinitionRecord]],
    ) -> Select[tuple[TeamDefinitionRecord]]:
        # 成员连同其 Agent 一次预载，响应侧需要 Agent 名称，避免逐个懒加载。
        return stmt.options(
            selectinload(TeamDefinitionRecord.members).selectinload(
                TeamDefinitionMemberRecord.agent
            ),
        )

    async def create(
        self,
        *,
        workspace_id: UUID,
        name: str,
        description: str | None,
        is_enabled: bool,
        created_by_user_id: UUID,
    ) -> TeamDefinitionRecord:
        record = TeamDefinitionRecord(
            workspace_id=workspace_id,
            name=name,
            description=description,
            is_enabled=is_enabled,
            created_by_user_id=created_by_user_id,
        )
        self.db.add(record)
        await self.db.flush()
        await self.db.refresh(record)
        return record

    async def get(self, workspace_id: UUID, definition_id: UUID) -> TeamDefinitionRecord | None:
        # populate_existing 让同一会话里刚替换过的成员重新加载，不复用身份映射里的旧集合。
        stmt = self._with_members(
            select(TeamDefinitionRecord).where(
                TeamDefinitionRecord.id == definition_id,
                TeamDefinitionRecord.workspace_id == workspace_id,
            )
        ).execution_options(populate_existing=True)
        return (await self.db.scalars(stmt)).first()

    async def get_for_update(
        self,
        workspace_id: UUID,
        definition_id: UUID,
    ) -> TeamDefinitionRecord | None:
        stmt = self._with_members(
            select(TeamDefinitionRecord)
            .where(
                TeamDefinitionRecord.id == definition_id,
                TeamDefinitionRecord.workspace_id == workspace_id,
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return (await self.db.scalars(stmt)).first()

    async def get_by_name(
        self,
        workspace_id: UUID,
        name: str,
        *,
        exclude_definition_id: UUID | None = None,
    ) -> TeamDefinitionRecord | None:
        stmt = select(TeamDefinitionRecord).where(
            TeamDefinitionRecord.workspace_id == workspace_id,
            TeamDefinitionRecord.name == name,
        )
        if exclude_definition_id is not None:
            stmt = stmt.where(TeamDefinitionRecord.id != exclude_definition_id)
        return (await self.db.scalars(stmt)).first()

    async def list_and_count(
        self,
        workspace_id: UUID,
        *,
        keyword: str | None = None,
        is_enabled: bool | None = None,
        limit: int,
        offset: int,
    ) -> tuple[list[TeamDefinitionRecord], int]:
        filters = [TeamDefinitionRecord.workspace_id == workspace_id]
        if keyword:
            pattern = f"%{keyword.strip()}%"
            filters.append(
                or_(
                    TeamDefinitionRecord.name.ilike(pattern),
                    TeamDefinitionRecord.description.ilike(pattern),
                )
            )
        if is_enabled is not None:
            filters.append(TeamDefinitionRecord.is_enabled.is_(is_enabled))
        total = await self.db.scalar(select(func.count(TeamDefinitionRecord.id)).where(*filters))
        stmt = self._with_members(
            select(TeamDefinitionRecord)
            .where(*filters)
            .order_by(TeamDefinitionRecord.updated_at.desc(), TeamDefinitionRecord.id.desc())
            .limit(limit)
            .offset(offset)
        )
        return list(await self.db.scalars(stmt)), int(total or 0)

    async def update(self, record: TeamDefinitionRecord) -> TeamDefinitionRecord:
        await self.db.flush()
        await self.db.refresh(record)
        return record

    async def soft_delete(self, record: TeamDefinitionRecord) -> None:
        """软删除 Team 定义，并用批量 UPDATE 同时软删除它的成员。"""
        now = datetime.now(UTC)
        record.is_deleted = True
        record.deleted_at = now
        await self._soft_delete_members(record.id, now)
        await self.db.flush()

    async def replace_members(self, definition_id: UUID, members: Sequence[MemberRow]) -> None:
        """整体替换成员名单：软删全部现有成员，再按给定顺序插入新行。

        成员名唯一索引只覆盖未删除的行，先软删再插入，同名成员换 Agent 或角色也不会冲突。
        """
        await self._soft_delete_members(definition_id, datetime.now(UTC))
        self.db.add_all(
            [
                TeamDefinitionMemberRecord(
                    definition_id=definition_id,
                    agent_id=member.agent_id,
                    name=member.name,
                    role=member.role,
                    sort_order=member.sort_order,
                )
                for member in members
            ]
        )
        await self.db.flush()

    async def _soft_delete_members(self, definition_id: UUID, now: datetime) -> None:
        await self.db.execute(
            update(TeamDefinitionMemberRecord)
            .where(
                TeamDefinitionMemberRecord.definition_id == definition_id,
                TeamDefinitionMemberRecord.is_deleted.is_(False),
            )
            .values(is_deleted=True, deleted_at=now)
        )
