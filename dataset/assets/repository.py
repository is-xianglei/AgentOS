"""流水线文件资产的持久化。"""

from collections.abc import Sequence
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dataset.models import PipelineFileAssetRecord


class FileAssetRepository:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def add(self, record: Any) -> Any:
        self.db.add(record)
        await self.db.flush()
        return record

    async def get(self, asset_id: UUID, *, for_update: bool = False) -> PipelineFileAssetRecord | None:
        stmt = select(PipelineFileAssetRecord).where(PipelineFileAssetRecord.id == asset_id)
        if for_update:
            stmt = stmt.with_for_update()
        return (await self.db.scalars(stmt)).first()

    async def by_ids(self, ids: Sequence[UUID]) -> list[PipelineFileAssetRecord]:
        if not ids:
            return []
        stmt = select(PipelineFileAssetRecord).where(PipelineFileAssetRecord.id.in_(set(ids)))
        return list(await self.db.scalars(stmt.with_for_update()))

    async def by_key(
        self, pipeline_id: UUID, invocation_id: str, idempotency_key: str
    ) -> PipelineFileAssetRecord | None:
        stmt = select(PipelineFileAssetRecord).where(
            PipelineFileAssetRecord.pipeline_id == pipeline_id,
            PipelineFileAssetRecord.invocation_id == invocation_id,
            PipelineFileAssetRecord.idempotency_key == idempotency_key,
        )
        return (await self.db.scalars(stmt)).first()

    async def by_share(self, token_hash: str) -> PipelineFileAssetRecord | None:
        stmt = select(PipelineFileAssetRecord).where(
            PipelineFileAssetRecord.share_token_hash == token_hash
        )
        return (await self.db.scalars(stmt)).first()

    async def ready_in_invocation(
        self, pipeline_id: UUID, invocation_id: str
    ) -> list[PipelineFileAssetRecord]:
        stmt = select(PipelineFileAssetRecord).where(
            PipelineFileAssetRecord.pipeline_id == pipeline_id,
            PipelineFileAssetRecord.invocation_id == invocation_id,
            PipelineFileAssetRecord.status == "ready",
        )
        return list(await self.db.scalars(stmt.with_for_update()))

    async def expired(self, now: datetime, limit: int) -> list[PipelineFileAssetRecord]:
        stmt = (
            select(PipelineFileAssetRecord)
            .where(
                PipelineFileAssetRecord.status == "ready",
                PipelineFileAssetRecord.expires_at.is_not(None),
                PipelineFileAssetRecord.expires_at <= now,
            )
            .order_by(PipelineFileAssetRecord.expires_at)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return list(await self.db.scalars(stmt))
