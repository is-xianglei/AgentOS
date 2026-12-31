"""数据流水线的持久化：流水线、发布快照、运行记录、脚本版本。"""

from collections.abc import Sequence
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import String, cast, func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import load_only

from dataset.models import (
    PipelineRecord,
    PipelineRunRecord,
    PipelineScriptVersionRecord,
    PipelineVersionRecord,
)


def _escape_like(text: str) -> str:
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


class PipelineRepository:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def add(self, record: Any) -> Any:
        self.db.add(record)
        await self.db.flush()
        return record

    async def get(
        self, workspace_id: UUID, pipeline_id: UUID, *, for_update: bool = False
    ) -> PipelineRecord | None:
        stmt = select(PipelineRecord).where(
            PipelineRecord.id == pipeline_id, PipelineRecord.workspace_id == workspace_id
        )
        if for_update:
            # 长时间校验后可能仍持有旧 ORM 实例，拿到行锁时必须以数据库中的草稿为准。
            stmt = stmt.with_for_update(key_share=True).execution_options(populate_existing=True)
        return (await self.db.scalars(stmt)).first()

    async def name_taken(
        self, workspace_id: UUID, name: str, *, exclude_id: UUID | None = None
    ) -> bool:
        stmt = select(PipelineRecord.id).where(
            PipelineRecord.workspace_id == workspace_id, PipelineRecord.name == name
        )
        if exclude_id is not None:
            stmt = stmt.where(PipelineRecord.id != exclude_id)
        return (await self.db.scalars(stmt)).first() is not None

    async def page(
        self,
        workspace_id: UUID,
        *,
        search: str,
        engine: str,
        status: str,
        enabled: bool | None,
        offset: int,
        limit: int,
        summary_only: bool = False,
    ) -> tuple[list[PipelineRecord], int]:
        stmt = select(PipelineRecord).where(PipelineRecord.workspace_id == workspace_id)
        if search:
            pattern = f"%{_escape_like(search)}%"
            stmt = stmt.where(
                PipelineRecord.name.ilike(pattern, escape="\\")
                | cast(PipelineRecord.id, String).ilike(pattern, escape="\\")
            )
        if engine in {"n8n", "python", "sql"}:
            stmt = stmt.where(PipelineRecord.engine == engine)
        stmt = (
            stmt.where(PipelineRecord.status == status)
            if status
            else stmt.where(PipelineRecord.status != "archived")
        )
        if enabled is not None:
            stmt = stmt.where(PipelineRecord.enabled.is_(enabled))
        total = int(await self.db.scalar(select(func.count()).select_from(stmt.subquery())) or 0)
        if summary_only:
            stmt = stmt.options(load_only(PipelineRecord.id, PipelineRecord.name, PipelineRecord.status))
        stmt = stmt.order_by(PipelineRecord.created_at.desc(), PipelineRecord.id.desc())
        return list(await self.db.scalars(stmt.offset(offset).limit(limit))), total

    async def active(self, workspace_id: UUID) -> list[PipelineRecord]:
        stmt = select(PipelineRecord).where(
            PipelineRecord.workspace_id == workspace_id, PipelineRecord.status != "archived"
        )
        return list(await self.db.scalars(stmt))

    async def run_days(
        self, pipeline_ids: Sequence[UUID], since: datetime
    ) -> list[tuple[datetime, str]]:
        if not pipeline_ids:
            return []
        stmt = select(PipelineRunRecord.created_at, PipelineRunRecord.status).where(
            PipelineRunRecord.pipeline_id.in_(set(pipeline_ids)),
            PipelineRunRecord.created_at >= since,
        )
        return [(row[0], str(row[1])) for row in await self.db.execute(stmt)]

    async def has_published_version(self, pipeline_id: UUID) -> bool:
        stmt = select(PipelineVersionRecord.id).where(
            PipelineVersionRecord.pipeline_id == pipeline_id
        )
        return (await self.db.scalars(stmt)).first() is not None

    # -------------------------------------------------------------- 运行记录

    async def latest_runs(self, pipeline_ids: Sequence[UUID]) -> dict[UUID, PipelineRunRecord]:
        """每条流水线只读最新的一条运行摘要；不加载产物样本等大字段。"""
        if not pipeline_ids:
            return {}
        stmt = (
            select(PipelineRunRecord)
            .options(
                load_only(
                    PipelineRunRecord.id,
                    PipelineRunRecord.pipeline_id,
                    PipelineRunRecord.status,
                    PipelineRunRecord.started_at,
                    PipelineRunRecord.created_at,
                    PipelineRunRecord.error_log,
                )
            )
            .where(PipelineRunRecord.pipeline_id.in_(set(pipeline_ids)))
            .distinct(PipelineRunRecord.pipeline_id)
            .order_by(
                PipelineRunRecord.pipeline_id,
                PipelineRunRecord.created_at.desc(),
                PipelineRunRecord.id.desc(),
            )
        )
        runs = await self.db.scalars(stmt)
        return {run.pipeline_id: run for run in runs}

    async def runs(self, pipeline_id: UUID, limit: int) -> list[PipelineRunRecord]:
        stmt = (
            select(PipelineRunRecord)
            .where(PipelineRunRecord.pipeline_id == pipeline_id)
            .order_by(PipelineRunRecord.created_at.desc(), PipelineRunRecord.id.desc())
            .limit(limit)
        )
        return list(await self.db.scalars(stmt))

    async def run(self, workspace_id: UUID, run_id: UUID) -> PipelineRunRecord | None:
        stmt = (
            select(PipelineRunRecord)
            .join(PipelineRecord, PipelineRecord.id == PipelineRunRecord.pipeline_id)
            .where(PipelineRunRecord.id == run_id, PipelineRecord.workspace_id == workspace_id)
        )
        return (await self.db.scalars(stmt)).first()

    # -------------------------------------------------------------- 脚本版本

    async def script_versions(self, pipeline_id: UUID) -> list[PipelineScriptVersionRecord]:
        stmt = (
            select(PipelineScriptVersionRecord)
            .where(PipelineScriptVersionRecord.pipeline_id == pipeline_id)
            .order_by(PipelineScriptVersionRecord.version_no.desc())
        )
        return list(await self.db.scalars(stmt))

    async def max_script_version_no(self, pipeline_id: UUID) -> int:
        """含已软删的旧版本：版本号只增不复用，避免撞上唯一索引。"""
        stmt = (
            select(func.max(PipelineScriptVersionRecord.version_no))
            .where(PipelineScriptVersionRecord.pipeline_id == pipeline_id)
            .execution_options(include_deleted=True)
        )
        return int(await self.db.scalar(stmt) or 0)
