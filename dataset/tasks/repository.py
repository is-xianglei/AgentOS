"""数据任务池的持久化：任务、任务触发的运行记录（docs/data-integration-design.html D4）。"""

from collections.abc import Sequence
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import Select, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from dataset.models import (
    PipelineRecord,
    PipelineRunRecord,
    PipelineTaskRecord,
    PipelineVersionRecord,
)


def escape_like(text: str) -> str:
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


class TaskRepository:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def add(self, record: Any) -> Any:
        self.db.add(record)
        await self.db.flush()
        return record

    # -------------------------------------------------------------- 任务

    async def get(
        self, workspace_id: UUID | None, task_id: UUID, *, for_update: bool = False
    ) -> PipelineTaskRecord | None:
        stmt = select(PipelineTaskRecord).where(PipelineTaskRecord.id == task_id)
        if workspace_id is not None:
            stmt = stmt.where(PipelineTaskRecord.workspace_id == workspace_id)
        if for_update:
            stmt = stmt.with_for_update().execution_options(populate_existing=True)
        return (await self.db.scalars(stmt)).first()

    async def claimable(
        self, workspace_id: UUID, task_id: UUID, now: datetime
    ) -> PipelineTaskRecord | None:
        """收尾可能仍在写入大量数据，先由 SQL 排除有效租约，避免等待它的行锁。"""
        task = PipelineTaskRecord
        stmt = (
            select(task)
            .where(
                task.workspace_id == workspace_id,
                task.id == task_id,
                or_(
                    task.execution_token.is_(None),
                    task.lease_expires_at.is_(None),
                    task.lease_expires_at <= now,
                ),
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return (await self.db.scalars(stmt)).first()

    async def page(
        self,
        workspace_id: UUID,
        *,
        search: str,
        status: str,
        enabled: bool | None,
        pipeline_id: UUID | None,
        offset: int,
        limit: int,
    ) -> tuple[list[PipelineTaskRecord], int]:
        stmt = select(PipelineTaskRecord).where(PipelineTaskRecord.workspace_id == workspace_id)
        if search:
            pattern = f"%{escape_like(search)}%"
            stmt = stmt.outerjoin(
                PipelineRecord, PipelineRecord.id == PipelineTaskRecord.pipeline_id
            ).where(
                or_(
                    PipelineTaskRecord.name.ilike(pattern, escape="\\"),
                    PipelineRecord.name.ilike(pattern, escape="\\"),
                )
            )
        if status:
            stmt = stmt.where(PipelineTaskRecord.status == status)
        if enabled is not None:
            stmt = stmt.where(PipelineTaskRecord.enabled.is_(enabled))
        if pipeline_id is not None:
            stmt = stmt.where(PipelineTaskRecord.pipeline_id == pipeline_id)
        total = int(await self.db.scalar(select(func.count()).select_from(stmt.subquery())) or 0)
        stmt = stmt.order_by(PipelineTaskRecord.created_at.desc(), PipelineTaskRecord.id.desc())
        return list(await self.db.scalars(stmt.offset(offset).limit(limit))), total

    async def all_in_workspace(self, workspace_id: UUID) -> list[PipelineTaskRecord]:
        stmt = select(PipelineTaskRecord).where(PipelineTaskRecord.workspace_id == workspace_id)
        return list(await self.db.scalars(stmt))

    async def by_pipeline(self, pipeline_id: UUID) -> list[PipelineTaskRecord]:
        stmt = (
            select(PipelineTaskRecord)
            .where(PipelineTaskRecord.pipeline_id == pipeline_id)
            .order_by(PipelineTaskRecord.created_at.desc(), PipelineTaskRecord.id.desc())
        )
        return list(await self.db.scalars(stmt))

    async def counts_by_pipeline(self, pipeline_ids: Sequence[UUID]) -> dict[UUID, int]:
        if not pipeline_ids:
            return {}
        stmt = (
            select(PipelineTaskRecord.pipeline_id, func.count())
            .where(PipelineTaskRecord.pipeline_id.in_(set(pipeline_ids)))
            .group_by(PipelineTaskRecord.pipeline_id)
        )
        return {row[0]: int(row[1]) for row in await self.db.execute(stmt)}

    async def schedulable(self) -> list[PipelineTaskRecord]:
        stmt = select(PipelineTaskRecord).where(
            PipelineTaskRecord.enabled.is_(True),
            PipelineTaskRecord.schedule_type.in_(("CRON", "INTERVAL")),
        )
        return list(await self.db.scalars(stmt))

    async def expired_running(self, now: datetime) -> list[PipelineTaskRecord]:
        stmt = (
            select(PipelineTaskRecord)
            .where(
                PipelineTaskRecord.status == "running",
                or_(
                    PipelineTaskRecord.execution_token.is_(None),
                    PipelineTaskRecord.lease_expires_at.is_(None),
                    PipelineTaskRecord.lease_expires_at <= now,
                ),
            )
            .with_for_update(skip_locked=True)
        )
        return list(await self.db.scalars(stmt))

    async def detach_runs(self, task_id: UUID) -> None:
        await self.db.execute(
            update(PipelineRunRecord)
            .where(PipelineRunRecord.task_id == task_id)
            .values(task_id=None)
            .execution_options(synchronize_session=False)
        )

    # -------------------------------------------------------------- 流水线

    async def pipeline(
        self,
        workspace_id: UUID,
        pipeline_id: UUID,
        *,
        for_update: bool = False,
        skip_locked: bool = False,
    ) -> PipelineRecord | None:
        stmt = select(PipelineRecord).where(
            PipelineRecord.id == pipeline_id, PipelineRecord.workspace_id == workspace_id
        )
        if for_update:
            stmt = stmt.with_for_update(key_share=True, skip_locked=skip_locked)
            stmt = stmt.execution_options(populate_existing=True)
        return (await self.db.scalars(stmt)).first()

    async def pipelines(self, ids: Sequence[UUID]) -> dict[UUID, PipelineRecord]:
        if not ids:
            return {}
        stmt = select(PipelineRecord).where(PipelineRecord.id.in_(set(ids)))
        return {item.id: item for item in await self.db.scalars(stmt)}

    async def selectable_pipelines(self, workspace_id: UUID) -> list[PipelineRecord]:
        stmt = select(PipelineRecord).where(
            PipelineRecord.workspace_id == workspace_id,
            PipelineRecord.status == "published",
            PipelineRecord.enabled.is_not(False),
        )
        return list(await self.db.scalars(stmt))

    async def snapshot(self, pipeline_id: UUID, version: int) -> PipelineVersionRecord | None:
        stmt = select(PipelineVersionRecord).where(
            PipelineVersionRecord.pipeline_id == pipeline_id,
            PipelineVersionRecord.version == version,
        )
        return (await self.db.scalars(stmt)).first()

    # -------------------------------------------------------------- 运行记录

    async def run(self, run_id: UUID, *, for_update: bool = False) -> PipelineRunRecord | None:
        stmt = select(PipelineRunRecord).where(PipelineRunRecord.id == run_id)
        if for_update:
            stmt = stmt.with_for_update().execution_options(populate_existing=True)
        return (await self.db.scalars(stmt)).first()

    async def run_for_trigger(self, task_id: UUID, trigger_id: str) -> PipelineRunRecord | None:
        stmt = select(PipelineRunRecord).where(
            PipelineRunRecord.task_id == task_id,
            PipelineRunRecord.trigger_id == trigger_id,
        )
        return (await self.db.scalars(stmt)).first()

    async def unfinished_runs(self, task_id: UUID) -> list[PipelineRunRecord]:
        """接管或删除前按收尾的顺序锁定旧运行，再锁任务。"""
        stmt = (
            select(PipelineRunRecord)
            .where(
                PipelineRunRecord.task_id == task_id,
                PipelineRunRecord.status.in_(("pending", "running")),
            )
            .order_by(PipelineRunRecord.id)
            .with_for_update()
        )
        return list(await self.db.scalars(stmt))

    async def last_watermark_stats(self, task_id: UUID, pipeline_id: UUID) -> dict[str, Any] | None:
        """失败和空批次都不能替代上次实际推进水位的运行。"""
        stmt = (
            select(PipelineRunRecord.stats)
            .where(
                PipelineRunRecord.task_id == task_id,
                PipelineRunRecord.pipeline_id == pipeline_id,
                PipelineRunRecord.status == "success",
                PipelineRunRecord.stats["watermark_after"].as_string().is_not(None),
            )
            .order_by(PipelineRunRecord.created_at.desc(), PipelineRunRecord.id.desc())
            .limit(1)
        )
        return await self.db.scalar(stmt)

    async def latest_runs(self, task_ids: Sequence[UUID]) -> dict[UUID, PipelineRunRecord]:
        """每个任务最近一次运行（created_at 最大）。"""
        if not task_ids:
            return {}
        ranked = (
            select(
                PipelineRunRecord.id,
                func.row_number()
                .over(
                    partition_by=PipelineRunRecord.task_id,
                    order_by=(PipelineRunRecord.created_at.desc(), PipelineRunRecord.id.desc()),
                )
                .label("rank"),
            )
            .where(PipelineRunRecord.task_id.in_(set(task_ids)))
            .subquery()
        )
        stmt = (
            select(PipelineRunRecord)
            .join(ranked, ranked.c.id == PipelineRunRecord.id)
            .where(ranked.c.rank == 1)
        )
        return {item.task_id: item for item in await self.db.scalars(stmt) if item.task_id}

    async def producer_runs_by_version(
        self, workspace_id: UUID, version_ids: Sequence[UUID]
    ) -> dict[UUID, tuple[UUID | None, UUID]]:
        """返回工作区内成功产出版本的最近运行，历史版本无可关联运行时留空。"""
        if not version_ids:
            return {}
        ranked = (
            select(
                PipelineRunRecord.dataset_version_id.label("dataset_version_id"),
                PipelineRunRecord.task_id.label("task_id"),
                PipelineRunRecord.id.label("run_id"),
                func.row_number()
                .over(
                    partition_by=PipelineRunRecord.dataset_version_id,
                    order_by=(
                        PipelineRunRecord.created_at.desc(),
                        PipelineRunRecord.id.desc(),
                    ),
                )
                .label("rank"),
            )
            .join(PipelineRecord, PipelineRecord.id == PipelineRunRecord.pipeline_id)
            .where(
                PipelineRecord.workspace_id == workspace_id,
                PipelineRunRecord.dataset_version_id.in_(set(version_ids)),
                PipelineRunRecord.status == "success",
            )
            .subquery()
        )
        stmt = select(ranked).where(ranked.c.rank == 1)
        return {
            row.dataset_version_id: (row.task_id, row.run_id)
            for row in await self.db.execute(stmt)
        }

    def task_runs(
        self, workspace_id: UUID
    ) -> Select[tuple[PipelineRunRecord, PipelineTaskRecord, PipelineRecord]]:
        """任务触发的运行（连同任务与流水线）；调用方继续加筛选条件。"""
        return (
            select(PipelineRunRecord, PipelineTaskRecord, PipelineRecord)
            .join(PipelineTaskRecord, PipelineTaskRecord.id == PipelineRunRecord.task_id)
            .outerjoin(PipelineRecord, PipelineRecord.id == PipelineRunRecord.pipeline_id)
            .where(PipelineTaskRecord.workspace_id == workspace_id)
        )

    async def run_page(
        self, stmt: Any, offset: int, limit: int
    ) -> tuple[list[tuple[PipelineRunRecord, PipelineTaskRecord, PipelineRecord | None]], int]:
        total = int(await self.db.scalar(select(func.count()).select_from(stmt.subquery())) or 0)
        rows = (await self.db.execute(
            stmt.order_by(PipelineRunRecord.created_at.desc(), PipelineRunRecord.id.desc())
            .offset(offset)
            .limit(limit)
        )).all()
        return [(row[0], row[1], row[2]) for row in rows], total

    async def run_counts(self, workspace_id: UUID, since: datetime | None) -> tuple[int, int]:
        stmt = (
            select(
                func.count(),
                func.count().filter(PipelineRunRecord.status == "failed"),
            )
            .select_from(PipelineRunRecord)
            .join(PipelineTaskRecord, PipelineTaskRecord.id == PipelineRunRecord.task_id)
            .where(PipelineTaskRecord.workspace_id == workspace_id)
        )
        if since is not None:
            stmt = stmt.where(PipelineRunRecord.created_at >= since)
        row = (await self.db.execute(stmt)).one()
        return int(row[0] or 0), int(row[1] or 0)

    async def run_days(self, workspace_id: UUID, since: datetime) -> list[tuple[datetime, str]]:
        stmt = (
            select(PipelineRunRecord.created_at, PipelineRunRecord.status)
            .join(PipelineTaskRecord, PipelineTaskRecord.id == PipelineRunRecord.task_id)
            .where(
                PipelineTaskRecord.workspace_id == workspace_id,
                PipelineRunRecord.created_at >= since,
            )
        )
        return [(row[0], str(row[1])) for row in await self.db.execute(stmt)]

    async def orphan_runs(self, now: datetime) -> list[PipelineRunRecord]:
        """挂着的 pending / running 运行：任务不存在、没有租约或租约已过期。"""
        stmt = (
            select(PipelineRunRecord)
            .outerjoin(
                PipelineTaskRecord,
                PipelineTaskRecord.id == PipelineRunRecord.task_id,
            )
            .where(
                PipelineRunRecord.status.in_(("pending", "running")),
                PipelineRunRecord.task_id.is_not(None),
                or_(
                    PipelineTaskRecord.id.is_(None),
                    PipelineTaskRecord.execution_token.is_(None),
                    PipelineTaskRecord.lease_expires_at.is_(None),
                    PipelineTaskRecord.lease_expires_at <= now,
                ),
            )
            .with_for_update(of=PipelineRunRecord, skip_locked=True)
        )
        return list(await self.db.scalars(stmt))
