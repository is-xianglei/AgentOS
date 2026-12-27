"""数据源数据库访问。"""

import builtins
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from datasource.models import DataSourceGrantRecord, DataSourceRecord


class DataSourceRepository:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def list(self, workspace_id: UUID) -> builtins.list[DataSourceRecord]:
        stmt = (
            select(DataSourceRecord)
            .where(
                DataSourceRecord.workspace_id == workspace_id,
                DataSourceRecord.is_deleted.is_(False),
            )
            .order_by(DataSourceRecord.created_at.desc())
        )
        return list(await self.db.scalars(stmt))

    async def list_for_member(
        self, workspace_id: UUID, member_id: UUID
    ) -> builtins.list[DataSourceRecord]:
        stmt = (
            select(DataSourceRecord)
            .join(
                DataSourceGrantRecord,
                DataSourceGrantRecord.data_source_id == DataSourceRecord.id,
            )
            .where(
                DataSourceRecord.workspace_id == workspace_id,
                DataSourceRecord.is_deleted.is_(False),
                DataSourceRecord.status == "active",
                DataSourceGrantRecord.member_id == member_id,
                DataSourceGrantRecord.can_query.is_(True),
                DataSourceGrantRecord.is_deleted.is_(False),
            )
            .order_by(DataSourceRecord.created_at.desc())
        )
        return list(await self.db.scalars(stmt))

    async def get(
        self,
        workspace_id: UUID,
        source_id: UUID,
        *,
        for_update: bool = False,
        for_share: bool = False,
    ) -> DataSourceRecord | None:
        stmt = select(DataSourceRecord).where(
            DataSourceRecord.workspace_id == workspace_id,
            DataSourceRecord.id == source_id,
            DataSourceRecord.is_deleted.is_(False),
        )
        if for_update:
            stmt = stmt.with_for_update()
        elif for_share:
            stmt = stmt.with_for_update(read=True)
        # 复核授权时需要看到最新连接版本及启停状态。
        stmt = stmt.execution_options(populate_existing=True)
        return (await self.db.scalars(stmt)).first()

    async def name_taken(
        self, workspace_id: UUID, name: str, *, exclude_id: UUID | None = None
    ) -> bool:
        stmt = select(DataSourceRecord.id).where(
            DataSourceRecord.workspace_id == workspace_id,
            DataSourceRecord.name == name,
            DataSourceRecord.is_deleted.is_(False),
        )
        if exclude_id:
            stmt = stmt.where(DataSourceRecord.id != exclude_id)
        return (await self.db.scalars(stmt)).first() is not None

    async def add(self, record: DataSourceRecord) -> DataSourceRecord:
        self.db.add(record)
        await self.db.flush()
        return record

    async def grants(self, source_id: UUID) -> builtins.list[DataSourceGrantRecord]:
        stmt = select(DataSourceGrantRecord).where(
            DataSourceGrantRecord.data_source_id == source_id,
            DataSourceGrantRecord.is_deleted.is_(False),
        )
        return list(await self.db.scalars(stmt))

    async def all_grants(self, source_id: UUID) -> builtins.list[DataSourceGrantRecord]:
        stmt = select(DataSourceGrantRecord).where(
            DataSourceGrantRecord.data_source_id == source_id
        )
        return list(await self.db.scalars(stmt))
