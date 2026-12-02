"""数据资产域的持久化：数据集、版本、变更集、写锁、版本事件、流水线。"""

from collections.abc import Sequence
from datetime import datetime
from typing import Any

from sqlalchemy import delete, func, select
from sqlalchemy.orm import Session, undefer

from dataset.models import (
    DatasetChangesetRecord,
    DatasetChangesetRowRecord,
    DatasetRecord,
    DatasetVersionEventRecord,
    DatasetVersionRecord,
    DatasetWriteLockRecord,
    PipelineRecord,
)


class DatasetRepository:
    def __init__(self, db: Session):
        self.db = db

    def get(
        self, workspace_id: int | None, dataset_id: int, *, for_update: bool = False
    ) -> DatasetRecord | None:
        stmt = select(DatasetRecord).where(DatasetRecord.id == dataset_id)
        if workspace_id is not None:
            stmt = stmt.where(DatasetRecord.workspace_id == workspace_id)
        if for_update:
            stmt = stmt.with_for_update(key_share=True)
        return self.db.scalars(stmt).first()

    def by_ids(self, workspace_id: int | None, ids: Sequence[int]) -> dict[int, DatasetRecord]:
        if not ids:
            return {}
        stmt = select(DatasetRecord).where(DatasetRecord.id.in_(set(ids)))
        if workspace_id is not None:
            stmt = stmt.where(DatasetRecord.workspace_id == workspace_id)
        return {record.id: record for record in self.db.scalars(stmt)}

    def name_taken(self, workspace_id: int, name: str) -> bool:
        stmt = select(DatasetRecord.id).where(
            DatasetRecord.workspace_id == workspace_id, DatasetRecord.name == name
        )
        return self.db.scalars(stmt).first() is not None

    def list(
        self,
        workspace_id: int,
        *,
        kind: str | None = None,
        source: str | None = None,
        offset: int = 0,
        limit: int | None = None,
    ) -> tuple[list[DatasetRecord], int]:
        stmt = select(DatasetRecord).where(DatasetRecord.workspace_id == workspace_id)
        if kind is not None:
            stmt = stmt.where(DatasetRecord.kind == kind)
        if source is not None:
            stmt = stmt.where(DatasetRecord.source == source)
        total = int(self.db.scalar(select(func.count()).select_from(stmt.subquery())) or 0)
        stmt = stmt.order_by(DatasetRecord.updated_at.desc(), DatasetRecord.id.desc()).offset(
            offset
        )
        if limit is not None:
            stmt = stmt.limit(limit)
        return list(self.db.scalars(stmt)), total

    def add(self, record: Any) -> Any:
        self.db.add(record)
        self.db.flush()
        return record

    # -------------------------------------------------------------- 版本

    def versions(self, dataset_id: int) -> list[DatasetVersionRecord]:
        stmt = (
            select(DatasetVersionRecord)
            .where(DatasetVersionRecord.dataset_id == dataset_id)
            .order_by(DatasetVersionRecord.version_no.desc())
        )
        return list(self.db.scalars(stmt))

    def version(
        self, dataset_id: int, version_id: int, *, with_blob: bool = False, for_update: bool = False
    ) -> DatasetVersionRecord | None:
        stmt = select(DatasetVersionRecord).where(
            DatasetVersionRecord.id == version_id, DatasetVersionRecord.dataset_id == dataset_id
        )
        if with_blob:
            stmt = stmt.options(undefer(DatasetVersionRecord.data_blob))
        if for_update:
            stmt = stmt.with_for_update(key_share=True)
        return self.db.scalars(stmt).first()

    def version_stats(self, dataset_ids: Sequence[int]) -> dict[int, tuple[int, int]]:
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
        return {row[0]: (int(row[1]), int(row[2] or 0)) for row in self.db.execute(stmt)}

    def versions_by_ids(self, version_ids: Sequence[int]) -> dict[int, DatasetVersionRecord]:
        if not version_ids:
            return {}
        stmt = select(DatasetVersionRecord).where(DatasetVersionRecord.id.in_(set(version_ids)))
        return {record.id: record for record in self.db.scalars(stmt)}

    def latest_approved(self, dataset_id: int) -> DatasetVersionRecord | None:
        stmt = (
            select(DatasetVersionRecord)
            .where(
                DatasetVersionRecord.dataset_id == dataset_id,
                DatasetVersionRecord.review_status.in_(("approved", "not_required")),
            )
            .order_by(DatasetVersionRecord.version_no.desc())
        )
        return self.db.scalars(stmt).first()

    def has_review_evidence(self, dataset_ids: Sequence[int]) -> set[int]:
        if not dataset_ids:
            return set()
        stmt = select(DatasetVersionRecord.dataset_id).where(
            DatasetVersionRecord.dataset_id.in_(set(dataset_ids)),
            DatasetVersionRecord.reviewed_at.is_not(None),
        )
        return set(self.db.scalars(stmt))

    # -------------------------------------------------------------- 变更集

    def changesets_after(self, dataset_id: int, version_no: int) -> list[DatasetChangesetRecord]:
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
        return list(self.db.scalars(stmt))

    def changeset_rows(self, changeset_id: int) -> list[DatasetChangesetRowRecord]:
        stmt = (
            select(DatasetChangesetRowRecord)
            .where(DatasetChangesetRowRecord.changeset_id == changeset_id)
            .order_by(DatasetChangesetRowRecord.id)
        )
        return list(self.db.scalars(stmt))

    def add_changeset_rows(self, rows: Sequence[dict[str, Any]]) -> None:
        if rows:
            self.db.execute(DatasetChangesetRowRecord.__table__.insert(), list(rows))

    # -------------------------------------------------------------- 写锁

    def lock(self, lock_key: str) -> DatasetWriteLockRecord | None:
        stmt = select(DatasetWriteLockRecord).where(DatasetWriteLockRecord.lock_key == lock_key)
        return self.db.scalars(stmt.with_for_update()).first()

    def release_lock(self, lock_key: str, owner: str) -> None:
        self.db.execute(
            delete(DatasetWriteLockRecord).where(
                DatasetWriteLockRecord.lock_key == lock_key, DatasetWriteLockRecord.owner == owner
            )
        )

    # -------------------------------------------------------------- 事件

    def claim_events(
        self, *, now: datetime, stale_before: datetime, limit: int
    ) -> list[DatasetVersionEventRecord]:
        stmt = (
            select(DatasetVersionEventRecord)
            .where(
                (
                    DatasetVersionEventRecord.status.in_(("pending", "retry"))
                    & (DatasetVersionEventRecord.available_at <= now)
                )
                | (
                    (DatasetVersionEventRecord.status == "processing")
                    & (DatasetVersionEventRecord.claimed_at < stale_before)
                )
            )
            .order_by(DatasetVersionEventRecord.available_at, DatasetVersionEventRecord.id)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return list(self.db.scalars(stmt))

    def event(self, event_id: int, *, for_update: bool = False) -> DatasetVersionEventRecord | None:
        stmt = select(DatasetVersionEventRecord).where(DatasetVersionEventRecord.id == event_id)
        if for_update:
            stmt = stmt.with_for_update()
        return self.db.scalars(stmt).first()

    # -------------------------------------------------------------- 流水线

    def pipelines(self, workspace_id: int) -> list[PipelineRecord]:
        stmt = (
            select(PipelineRecord)
            .where(PipelineRecord.workspace_id == workspace_id)
            .order_by(PipelineRecord.updated_at.desc(), PipelineRecord.id.desc())
        )
        return list(self.db.scalars(stmt))

    def pipelines_consuming(self, dataset_ids: Sequence[int]) -> list[PipelineRecord]:
        if not dataset_ids:
            return []
        stmt = select(PipelineRecord).where(PipelineRecord.source_dataset_id.in_(set(dataset_ids)))
        return list(self.db.scalars(stmt))

    def curated_by_pipeline(self, pipeline_ids: Sequence[int]) -> dict[int, list[int]]:
        if not pipeline_ids:
            return {}
        stmt = select(DatasetRecord.producer_pipeline_id, DatasetRecord.id).where(
            DatasetRecord.producer_pipeline_id.in_(set(pipeline_ids))
        )
        result: dict[int, list[int]] = {}
        for pipeline_id, dataset_id in self.db.execute(stmt):
            result.setdefault(pipeline_id, []).append(dataset_id)
        return result
