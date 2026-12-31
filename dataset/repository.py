"""数据资产域的持久化：数据集、版本、变更集、写锁、版本事件、流水线。"""

import builtins
from collections.abc import Sequence
from typing import Any, cast
from uuid import UUID

from sqlalchemy import Table, delete, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import undefer

from dataset.models import (
    DatasetChangesetRecord,
    DatasetChangesetRowRecord,
    DatasetImportJobRecord,
    DatasetMigrationJobRecord,
    DatasetRecord,
    DatasetReviewEditRecord,
    DatasetShareChangeRecord,
    DatasetShareRecord,
    DatasetVersionRecord,
    DatasetWriteLockRecord,
    PipelineRecord,
)


def _escape_like(text: str) -> str:
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


class DatasetRepository:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def get(
        self, workspace_id: UUID | None, dataset_id: UUID, *, for_update: bool = False
    ) -> DatasetRecord | None:
        stmt = select(DatasetRecord).where(DatasetRecord.id == dataset_id)
        if workspace_id is not None:
            stmt = stmt.where(DatasetRecord.workspace_id == workspace_id)
        if for_update:
            stmt = stmt.with_for_update(key_share=True)
        return (await self.db.scalars(stmt)).first()

    async def by_ids(
        self, workspace_id: UUID | None, ids: Sequence[UUID], *, for_share: bool = False
    ) -> dict[UUID, DatasetRecord]:
        if not ids:
            return {}
        stmt = select(DatasetRecord).where(DatasetRecord.id.in_(set(ids)))
        if workspace_id is not None:
            stmt = stmt.where(DatasetRecord.workspace_id == workspace_id)
        if for_share:
            # 导入本体时，校验过的映射源在关联写入前不能被删除或改列。
            stmt = (
                stmt.order_by(DatasetRecord.id)
                .with_for_update(read=True)
                .execution_options(populate_existing=True)
            )
        return {record.id: record for record in await self.db.scalars(stmt)}

    async def name_taken(self, workspace_id: UUID, name: str) -> bool:
        stmt = select(DatasetRecord.id).where(
            DatasetRecord.workspace_id == workspace_id, DatasetRecord.name == name
        )
        return (await self.db.scalars(stmt)).first() is not None

    async def list(
        self,
        workspace_id: UUID,
        *,
        kind: str | None = None,
        sources: Sequence[str] | None = None,
        search: str = "",
        sort_by: str = "updated_at",
        offset: int = 0,
        limit: int | None = None,
    ) -> tuple[builtins.list[DatasetRecord], int]:
        stmt = select(DatasetRecord).where(DatasetRecord.workspace_id == workspace_id)
        if kind is not None:
            stmt = stmt.where(DatasetRecord.kind == kind)
        if sources is not None:
            stmt = stmt.where(DatasetRecord.source.in_(tuple(sources)))
        if search:
            stmt = stmt.where(DatasetRecord.name.ilike(f"%{_escape_like(search)}%", escape="\\"))
        total = int(await self.db.scalar(select(func.count()).select_from(stmt.subquery())) or 0)
        order = DatasetRecord.created_at if sort_by == "created_at" else DatasetRecord.updated_at
        stmt = stmt.order_by(order.desc(), DatasetRecord.id.desc()).offset(offset)
        if limit is not None:
            stmt = stmt.limit(limit)
        return list(await self.db.scalars(stmt)), total

    async def add(self, record: Any) -> Any:
        self.db.add(record)
        await self.db.flush()
        return record

    # -------------------------------------------------------------- 版本

    async def versions(self, dataset_id: UUID) -> builtins.list[DatasetVersionRecord]:
        stmt = (
            select(DatasetVersionRecord)
            .where(DatasetVersionRecord.dataset_id == dataset_id)
            .order_by(DatasetVersionRecord.version_no.desc())
        )
        return list(await self.db.scalars(stmt))

    async def version(
        self, dataset_id: UUID, version_id: UUID, *, with_blob: bool = False, for_update: bool = False
    ) -> DatasetVersionRecord | None:
        stmt = select(DatasetVersionRecord).where(
            DatasetVersionRecord.id == version_id, DatasetVersionRecord.dataset_id == dataset_id
        )
        if with_blob:
            stmt = stmt.options(undefer(DatasetVersionRecord.data_blob))
        if for_update:
            stmt = stmt.with_for_update(key_share=True)
        return (await self.db.scalars(stmt)).first()

    async def version_stats(self, dataset_ids: Sequence[UUID]) -> dict[UUID, tuple[int, int]]:
        """每个数据集的版本数与最新版本号。"""
        if not dataset_ids:
            return {}
        stmt = (
            select(
                DatasetVersionRecord.dataset_id,
                func.count(),
                func.max(DatasetVersionRecord.version_no),
            )
            .where(DatasetVersionRecord.dataset_id.in_(set(dataset_ids)))
            .group_by(DatasetVersionRecord.dataset_id)
        )
        return {row[0]: (int(row[1]), int(row[2] or 0)) for row in await self.db.execute(stmt)}

    async def versions_by_ids(self, version_ids: Sequence[UUID]) -> dict[UUID, DatasetVersionRecord]:
        if not version_ids:
            return {}
        stmt = select(DatasetVersionRecord).where(DatasetVersionRecord.id.in_(set(version_ids)))
        return {record.id: record for record in await self.db.scalars(stmt)}

    async def mapping_versions(
        self, datasets: Sequence[DatasetRecord]
    ) -> dict[UUID, DatasetVersionRecord]:
        """一次读取当前版本和试跑会采用的最近已批准版本，避免对每个输出单独查询。"""
        if not datasets:
            return {}
        ids = [item.id for item in datasets]
        latest = [item.latest_version_id for item in datasets if item.latest_version_id]
        approved = (
            select(DatasetVersionRecord.id)
            .where(
                DatasetVersionRecord.dataset_id.in_(ids),
                DatasetVersionRecord.review_status.in_(("approved", "not_required")),
            )
            .distinct(DatasetVersionRecord.dataset_id)
            .order_by(DatasetVersionRecord.dataset_id, DatasetVersionRecord.version_no.desc())
        )
        stmt = (
            select(DatasetVersionRecord)
            .where(
                DatasetVersionRecord.dataset_id.in_(ids),
                or_(DatasetVersionRecord.id.in_(latest), DatasetVersionRecord.id.in_(approved)),
            )
            .execution_options(populate_existing=True)
        )
        return {record.id: record for record in await self.db.scalars(stmt)}

    async def latest_approved(self, dataset_id: UUID) -> DatasetVersionRecord | None:
        stmt = (
            select(DatasetVersionRecord)
            .where(
                DatasetVersionRecord.dataset_id == dataset_id,
                DatasetVersionRecord.review_status.in_(("approved", "not_required")),
            )
            .order_by(DatasetVersionRecord.version_no.desc())
        )
        return (await self.db.scalars(stmt)).first()

    async def has_review_evidence(self, dataset_ids: Sequence[UUID]) -> set[UUID]:
        if not dataset_ids:
            return set()
        stmt = select(DatasetVersionRecord.dataset_id).where(
            DatasetVersionRecord.dataset_id.in_(set(dataset_ids)),
            DatasetVersionRecord.reviewed_at.is_not(None),
        )
        return set(await self.db.scalars(stmt))

    # -------------------------------------------------------------- 变更集

    async def changesets_after(
        self, dataset_id: UUID, version_no: int
    ) -> builtins.list[DatasetChangesetRecord]:
        """比 version_no 更新的版本的变更集，从新到旧。"""
        stmt = (
            select(DatasetChangesetRecord)
            .join(
                DatasetVersionRecord,
                DatasetVersionRecord.id == DatasetChangesetRecord.dataset_version_id,
            )
            .where(
                DatasetChangesetRecord.dataset_id == dataset_id,
                DatasetVersionRecord.version_no > version_no,
            )
            .order_by(DatasetVersionRecord.version_no.desc())
        )
        return list(await self.db.scalars(stmt))

    async def changeset_rows(self, changeset_id: UUID) -> builtins.list[DatasetChangesetRowRecord]:
        stmt = (
            select(DatasetChangesetRowRecord)
            .where(DatasetChangesetRowRecord.changeset_id == changeset_id)
            .order_by(DatasetChangesetRowRecord.id)
        )
        return list(await self.db.scalars(stmt))

    async def add_changeset_rows(self, rows: Sequence[dict[str, Any]]) -> None:
        if rows:
            table = cast(Table, DatasetChangesetRowRecord.__table__)
            await self.db.execute(table.insert(), list(rows))

    # -------------------------------------------------------------- 写锁

    async def lock(self, lock_key: str) -> DatasetWriteLockRecord | None:
        stmt = select(DatasetWriteLockRecord).where(DatasetWriteLockRecord.lock_key == lock_key)
        return (await self.db.scalars(stmt.with_for_update())).first()

    async def release_lock(self, lock_key: str, owner: str) -> None:
        await self.db.execute(
            delete(DatasetWriteLockRecord).where(
                DatasetWriteLockRecord.lock_key == lock_key, DatasetWriteLockRecord.owner == owner
            )
        )

    # -------------------------------------------------------------- 流水线

    async def pipelines(self, workspace_id: UUID) -> builtins.list[PipelineRecord]:
        stmt = (
            select(PipelineRecord)
            .where(PipelineRecord.workspace_id == workspace_id)
            .order_by(PipelineRecord.updated_at.desc(), PipelineRecord.id.desc())
        )
        return list(await self.db.scalars(stmt))

    async def pipelines_consuming(
        self, dataset_ids: Sequence[UUID]
    ) -> builtins.list[PipelineRecord]:
        if not dataset_ids:
            return []
        stmt = select(PipelineRecord).where(PipelineRecord.source_dataset_id.in_(set(dataset_ids)))
        return list(await self.db.scalars(stmt))

    async def curated_by_producer(
        self,
        workspace_id: UUID,
        pipeline_id: UUID,
        *,
        output_key: str | None = None,
        for_update: bool = False,
    ) -> builtins.list[DatasetRecord]:
        stmt = (
            select(DatasetRecord)
            .where(
                DatasetRecord.workspace_id == workspace_id,
                DatasetRecord.kind == "curated",
                DatasetRecord.producer_pipeline_id == pipeline_id,
            )
            .order_by(DatasetRecord.id)
        )
        if output_key is not None:
            stmt = stmt.where(
                or_(DatasetRecord.output_key.is_(None), DatasetRecord.output_key == output_key)
            )
        if for_update:
            # 等待并发写入结束后必须读取锁定版本，不能沿用认领阶段的会话缓存。
            stmt = stmt.with_for_update(key_share=True).execution_options(populate_existing=True)
        return list(await self.db.scalars(stmt))

    async def max_version_no(self, dataset_id: UUID) -> int:
        stmt = select(func.max(DatasetVersionRecord.version_no)).where(
            DatasetVersionRecord.dataset_id == dataset_id
        )
        return int(await self.db.scalar(stmt) or 0)

    async def curated_by_pipeline(
        self, pipeline_ids: Sequence[UUID]
    ) -> dict[UUID, builtins.list[UUID]]:
        if not pipeline_ids:
            return {}
        stmt = select(DatasetRecord.producer_pipeline_id, DatasetRecord.id).where(
            DatasetRecord.producer_pipeline_id.in_(set(pipeline_ids))
        )
        result: dict[UUID, list[UUID]] = {}
        for pipeline_id, dataset_id in await self.db.execute(stmt):
            result.setdefault(pipeline_id, []).append(dataset_id)
        return result

    async def mapping_outputs(
        self, workspace_id: UUID, pipeline_ids: Sequence[UUID]
    ) -> builtins.list[DatasetRecord]:
        if not pipeline_ids:
            return []
        stmt = (
            select(DatasetRecord)
            .where(
                DatasetRecord.workspace_id == workspace_id,
                DatasetRecord.kind == "curated",
                DatasetRecord.producer_pipeline_id.in_(pipeline_ids),
            )
            .order_by(DatasetRecord.name, DatasetRecord.id)
        )
        return list(await self.db.scalars(stmt))

    # -------------------------------------------------------------- 导入任务

    async def import_job(self, job_id: UUID, *, for_update: bool = False) -> DatasetImportJobRecord | None:
        stmt = select(DatasetImportJobRecord).where(DatasetImportJobRecord.id == job_id)
        if for_update:
            stmt = stmt.with_for_update()
        return (await self.db.scalars(stmt)).first()

    # -------------------------------------------------------------- 分享

    async def share(self, share_id: UUID, *, for_update: bool = False) -> DatasetShareRecord | None:
        stmt = select(DatasetShareRecord).where(DatasetShareRecord.id == share_id)
        if for_update:
            stmt = stmt.with_for_update(key_share=True)
        return (await self.db.scalars(stmt)).first()

    async def share_by_hash(self, token_hash: str) -> DatasetShareRecord | None:
        stmt = select(DatasetShareRecord).where(DatasetShareRecord.token_hash == token_hash)
        return (await self.db.scalars(stmt)).first()

    async def shares(
        self, dataset_id: UUID, created_by: UUID | None
    ) -> builtins.list[DatasetShareRecord]:
        stmt = select(DatasetShareRecord).where(DatasetShareRecord.dataset_id == dataset_id)
        if created_by is not None:
            stmt = stmt.where(DatasetShareRecord.created_by_user_id == created_by)
        stmt = stmt.order_by(DatasetShareRecord.created_at.desc(), DatasetShareRecord.id.desc())
        return list(await self.db.scalars(stmt))

    async def change(
        self, change_id: UUID, *, for_update: bool = False
    ) -> DatasetShareChangeRecord | None:
        stmt = select(DatasetShareChangeRecord).where(DatasetShareChangeRecord.id == change_id)
        if for_update:
            stmt = stmt.with_for_update(key_share=True)
        return (await self.db.scalars(stmt)).first()

    async def pending_change(self, share_id: UUID) -> DatasetShareChangeRecord | None:
        stmt = select(DatasetShareChangeRecord).where(
            DatasetShareChangeRecord.share_id == share_id,
            DatasetShareChangeRecord.status == "pending",
        )
        return (await self.db.scalars(stmt)).first()

    async def share_changes(
        self, share_id: UUID, limit: int
    ) -> builtins.list[DatasetShareChangeRecord]:
        stmt = (
            select(DatasetShareChangeRecord)
            .where(DatasetShareChangeRecord.share_id == share_id)
            .order_by(
                DatasetShareChangeRecord.created_at.desc(), DatasetShareChangeRecord.id.desc()
            )
            .limit(limit)
        )
        return list(await self.db.scalars(stmt))

    async def changes_page(
        self,
        workspace_id: UUID,
        *,
        dataset_id: UUID | None,
        status: str | None,
        search: str,
        offset: int,
        limit: int,
    ) -> tuple[
        builtins.list[tuple[DatasetShareChangeRecord, DatasetRecord, DatasetShareRecord]], int
    ]:
        change = DatasetShareChangeRecord
        stmt = (
            select(change, DatasetRecord, DatasetShareRecord)
            .join(DatasetRecord, DatasetRecord.id == change.dataset_id)
            .join(DatasetShareRecord, DatasetShareRecord.id == change.share_id)
            .where(DatasetRecord.workspace_id == workspace_id)
        )
        if dataset_id is not None:
            stmt = stmt.where(change.dataset_id == dataset_id)
        if status is not None:
            stmt = stmt.where(change.status == status)
        if search:
            pattern = f"%{_escape_like(search)}%"
            stmt = stmt.where(
                DatasetRecord.name.ilike(pattern, escape="\\")
                | DatasetShareRecord.label.ilike(pattern, escape="\\")
            )
        total = int(await self.db.scalar(select(func.count()).select_from(stmt.subquery())) or 0)
        stmt = stmt.order_by(change.created_at.desc(), change.id.desc()).offset(offset).limit(limit)
        return [(row[0], row[1], row[2]) for row in await self.db.execute(stmt)], total

    # -------------------------------------------------------------- 成品数据集审核

    async def version_by_id(self, version_id: UUID, *, for_update: bool = False) -> DatasetVersionRecord | None:
        stmt = select(DatasetVersionRecord).where(DatasetVersionRecord.id == version_id)
        if for_update:
            stmt = stmt.with_for_update(key_share=True)
        return (await self.db.scalars(stmt)).first()

    async def approved_before(self, dataset_id: UUID, version_no: int) -> DatasetVersionRecord | None:
        stmt = (
            select(DatasetVersionRecord)
            .where(
                DatasetVersionRecord.dataset_id == dataset_id,
                DatasetVersionRecord.version_no < version_no,
                DatasetVersionRecord.review_status == "approved",
            )
            .order_by(DatasetVersionRecord.version_no.desc())
        )
        return (await self.db.scalars(stmt)).first()

    async def review_edits(self, version_id: UUID) -> builtins.list[DatasetReviewEditRecord]:
        stmt = (
            select(DatasetReviewEditRecord)
            .where(DatasetReviewEditRecord.dataset_version_id == version_id)
            .order_by(DatasetReviewEditRecord.sequence)
        )
        return list(await self.db.scalars(stmt))

    async def add_review_edits(self, rows: Sequence[dict[str, Any]]) -> None:
        if rows:
            self.db.add_all(DatasetReviewEditRecord(**row) for row in rows)
            await self.db.flush()

    async def changeset_for_version(self, version_id: UUID) -> DatasetChangesetRecord | None:
        stmt = select(DatasetChangesetRecord).where(
            DatasetChangesetRecord.dataset_version_id == version_id
        )
        return (await self.db.scalars(stmt)).first()

    async def changeset_sample(
        self, changeset_id: UUID, change_type: str, limit: int
    ) -> builtins.list[DatasetChangesetRowRecord]:
        stmt = (
            select(DatasetChangesetRowRecord)
            .where(
                DatasetChangesetRowRecord.changeset_id == changeset_id,
                DatasetChangesetRowRecord.change_type == change_type,
            )
            .order_by(DatasetChangesetRowRecord.row_pk)
            .limit(limit)
        )
        return list(await self.db.scalars(stmt))

    async def changeset_rows_by_pk(
        self, changeset_id: UUID, row_pks: Sequence[str]
    ) -> dict[str, DatasetChangesetRowRecord]:
        """审核只编辑新版本的行。换主键时同一文本键还可能对应旧版本的删除明细。"""
        if not row_pks:
            return {}
        stmt = select(DatasetChangesetRowRecord).where(
            DatasetChangesetRowRecord.changeset_id == changeset_id,
            DatasetChangesetRowRecord.row_pk.in_(set(row_pks)),
            DatasetChangesetRowRecord.change_type != "deleted",
        )
        return {record.row_pk: record for record in await self.db.scalars(stmt)}

    # -------------------------------------------------------------- 迁移任务

    async def migration_job(
        self, job_id: UUID, *, for_update: bool = False
    ) -> DatasetMigrationJobRecord | None:
        stmt = select(DatasetMigrationJobRecord).where(DatasetMigrationJobRecord.id == job_id)
        if for_update:
            stmt = stmt.with_for_update()
        return (await self.db.scalars(stmt)).first()

    async def migration_jobs(
        self, workspace_id: UUID, owner_user_id: UUID, limit: int
    ) -> builtins.list[DatasetMigrationJobRecord]:
        stmt = (
            select(DatasetMigrationJobRecord)
            .where(
                DatasetMigrationJobRecord.workspace_id == workspace_id,
                DatasetMigrationJobRecord.owner_user_id == owner_user_id,
            )
            .order_by(DatasetMigrationJobRecord.created_at.desc(), DatasetMigrationJobRecord.id)
            .limit(limit)
        )
        return list(await self.db.scalars(stmt))
