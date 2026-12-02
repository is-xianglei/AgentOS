"""数据资产域的数据层：数据集、版本、成品物理表与变更集、写锁、版本事件、流水线；末尾是事务脚本。

Parquet 的编码解码、上传文件的解析都在 dataset/actions.py（数据层不能导入 pyarrow）；这里只收发
已解析的行（{列名: 文本}）或 Parquet 字节。
"""

import dataclasses
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from core.config import settings
from core.errors import AgentException
from dataset import lake
from dataset.models import (
    DatasetChangesetRecord,
    DatasetRecord,
    DatasetVersionEventRecord,
    DatasetVersionRecord,
    DatasetWriteLockRecord,
)
from dataset.repository import DatasetRepository
from dataset.rows import (
    Row,
    changes_checksum,
    diff_rows,
    parse_primary_key,
    row_pk,
)
from dataset.schemas import (
    CuratedDataset,
    DatasetConsumer,
    DatasetOverviewItem,
    DatasetOverviewPage,
    DatasetVersionItem,
    PipelineItem,
    ReviewRequest,
)
from harness.app.uow_port import script_limits

WRITE_LOCK_SECONDS = 1800
EVENT_LEASE_SECONDS = 900


def dataset_error(code: str, message: str, details: dict[str, Any] | None = None) -> AgentException:
    status = {"dataset_not_found": 404, "validation_failed": 422}.get(code, 409)
    return AgentException.message(message, details, status_code=status, code=code)


@dataclass(frozen=True)
class DatasetContent:
    """读出的一版数据：成品数据集直接给行，人工数据集给 Parquet 字节，由动作层解码。"""

    dataset_id: int
    name: str
    kind: str
    source: str
    version_id: int | None
    version_no: int
    checksum: str
    row_count: int
    review_status: str
    columns: tuple[dict[str, Any], ...]
    primary_key: tuple[str, ...]
    rows: tuple[Row, ...] | None = None
    blob: bytes | None = None
    total_rows: int = 0


@dataclass(frozen=True)
class NewDatasetSpec:
    """动作层解析上传文件后交给写脚本的内容。blob 只给人工数据集，rows 只给成品数据集。"""

    name: str
    kind: str
    primary_key: tuple[str, ...]
    columns: tuple[dict[str, Any], ...]
    checksum: str
    row_count: int
    rows: tuple[Row, ...] = ()
    blob: bytes | None = None
    write_mode: str = "upsert"
    source: str = "upload"


@dataclass(frozen=True)
class WriteLockGrant:
    dataset_id: int
    owner: str
    kind: str
    primary_key: tuple[str, ...]
    columns: tuple[dict[str, Any], ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class VersionEventTicket:
    """Worker 认领到的一条数据集版本事件。"""

    event_id: int
    claim_token: str
    dataset_id: int
    dataset_version_id: int
    event_type: str
    workspace_id: int


def utc_now() -> datetime:
    return datetime.now(UTC)


def public_review_status(status: str) -> str:
    return "approved" if status == "not_required" else status


class DatasetService:
    def __init__(self, db: Session):
        self.db = db
        self.repo = DatasetRepository(db)

    # -------------------------------------------------------------- 查找与审核

    def get(
        self, workspace_id: int | None, dataset_id: int, *, for_update: bool = False
    ) -> DatasetRecord:
        record = self.repo.get(workspace_id, dataset_id, for_update=for_update)
        if record is None:
            raise dataset_error("dataset_not_found", "数据集不存在", {"dataset_id": dataset_id})
        return record

    def by_ids(self, workspace_id: int | None, ids: Sequence[int]) -> dict[int, DatasetRecord]:
        return self.repo.by_ids(workspace_id, ids)

    def latest_version(self, dataset: DatasetRecord) -> DatasetVersionRecord | None:
        if dataset.latest_version_id is None:
            return None
        return self.repo.version(dataset.id, dataset.latest_version_id)

    def review_status(self, dataset: DatasetRecord) -> str:
        latest = self.latest_version(dataset)
        return latest.review_status if latest is not None else "not_required"

    def require_reviewed(self, dataset: DatasetRecord) -> None:
        if dataset.kind != "curated":
            return
        status = self.review_status(dataset)
        if status == "rejected":
            raise dataset_error(
                "dataset_rejected", f"数据集「{dataset.name}」最新版本已驳回，不可预览或灌入"
            )
        if status == "pending_review":
            raise dataset_error(
                "dataset_review_pending",
                f"数据集「{dataset.name}」最新版本待审核，审核通过前不可预览或灌入",
            )

    # -------------------------------------------------------------- 读数据

    def read_content(
        self,
        dataset: DatasetRecord,
        *,
        version_id: int | None = None,
        approved_only: bool = False,
        offset: int = 0,
        limit: int | None = None,
    ) -> DatasetContent:
        """读一版数据。成品数据集的历史版本从物理表出发、按变更集倒推回去。"""
        latest = self.latest_version(dataset)
        if version_id is not None:
            target = self.repo.version(dataset.id, version_id)
            if target is None:
                raise dataset_error(
                    "dataset_not_found", "数据集版本不存在", {"version_id": version_id}
                )
        elif approved_only and dataset.kind == "curated":
            target = self.repo.latest_approved(dataset.id)
        else:
            target = latest
        primary_key = tuple(parse_primary_key(dataset.primary_key))
        if target is None:
            return DatasetContent(
                dataset_id=dataset.id,
                name=dataset.name,
                kind=dataset.kind,
                source=dataset.source,
                version_id=None,
                version_no=0,
                checksum="",
                row_count=0,
                review_status="not_required",
                columns=tuple(dataset.columns or []),
                primary_key=primary_key,
                rows=(),
            )
        base = DatasetContent(
            dataset_id=dataset.id,
            name=dataset.name,
            kind=dataset.kind,
            source=dataset.source,
            version_id=target.id,
            version_no=target.version_no,
            checksum=target.checksum,
            row_count=target.rowcount,
            review_status=target.review_status,
            columns=tuple(target.columns or dataset.columns or []),
            primary_key=primary_key,
            total_rows=target.rowcount,
        )
        if dataset.kind != "curated":
            loaded = self.repo.version(dataset.id, target.id, with_blob=True)
            blob = loaded.data_blob if loaded is not None else None
            return dataclasses.replace(base, blob=blob)
        lake_columns = dict(dataset.lake_columns or {})
        is_latest = latest is not None and target.id == latest.id
        if is_latest:
            rows = lake.read_rows(
                self.db, dataset.id, lake_columns, primary_key, offset=offset, limit=limit
            )
            total = lake.count_rows(self.db, dataset.id, lake_columns, primary_key)
        else:
            all_rows = self._rows_at(dataset, target, lake_columns, primary_key)
            total = len(all_rows)
            rows = all_rows[offset : offset + limit if limit is not None else None]
        return dataclasses.replace(base, rows=tuple(rows), total_rows=total)

    def _rows_at(
        self,
        dataset: DatasetRecord,
        target: DatasetVersionRecord,
        lake_columns: Mapping[str, str],
        primary_key: Sequence[str],
    ) -> list[Row]:
        current = {
            row_pk(row, primary_key): row
            for row in lake.read_rows(self.db, dataset.id, lake_columns, primary_key)
        }
        for changeset in self.repo.changesets_after(dataset.id, target.version_no):
            for change in self.repo.changeset_rows(changeset.id):
                if change.change_type == "added":
                    current.pop(change.row_pk, None)
                elif change.old_row is not None:
                    current[change.row_pk] = dict(change.old_row)
        return [current[key] for key in sorted(current)]

    def pin(self, dataset: DatasetRecord, *, approved_only: bool) -> DatasetVersionRecord | None:
        """试跑钉住的数据版本：成品数据集取最近一次已批准的版本。"""
        if dataset.kind == "curated" and approved_only:
            return self.repo.latest_approved(dataset.id)
        return self.latest_version(dataset)

    # -------------------------------------------------------------- 写入

    def _version_event(self, dataset_id: int, version_id: int, event_type: str) -> None:
        self.repo.add(
            DatasetVersionEventRecord(
                dataset_id=dataset_id,
                dataset_version_id=version_id,
                event_type=event_type,
                status="pending",
            )
        )

    def create(self, workspace_id: int, actor_user_id: int, spec: NewDatasetSpec) -> DatasetRecord:
        if self.repo.name_taken(workspace_id, spec.name):
            raise dataset_error("validation_failed", f"数据集名称「{spec.name}」已存在")
        if spec.kind == "curated" and not spec.primary_key:
            raise dataset_error("validation_failed", "成品数据集必须声明主键")
        record = DatasetRecord(
            workspace_id=workspace_id,
            name=spec.name,
            kind=spec.kind,
            source=spec.source,
            primary_key=",".join(spec.primary_key),
            columns=[dict(item) for item in spec.columns],
            write_mode=spec.write_mode if spec.kind == "curated" else None,
            created_by_user_id=actor_user_id,
        )
        try:
            with self.db.begin_nested():
                self.repo.add(record)
        except IntegrityError as exc:
            raise dataset_error("validation_failed", f"数据集名称「{spec.name}」已存在") from exc
        version = DatasetVersionRecord(
            dataset_id=record.id,
            version_no=1,
            rowcount=spec.row_count,
            checksum=spec.checksum,
            columns=[dict(item) for item in spec.columns],
            review_status="pending_review" if spec.kind == "curated" else "not_required",
            processed_at=utc_now(),
        )
        if spec.kind == "curated":
            names = [str(item["name"]) for item in spec.columns]
            lake_columns = lake.physical_columns(names)
            record.lake_columns = lake_columns
            record.lake_table = lake.create_table(
                self.db, record.id, lake_columns, spec.primary_key
            )
            lake.upsert_rows(self.db, record.id, lake_columns, spec.primary_key, list(spec.rows))
            self.repo.add(version)
            self.repo.add(
                DatasetChangesetRecord(
                    dataset_id=record.id,
                    dataset_version_id=version.id,
                    change_type="baseline",
                    added_count=spec.row_count,
                    checksum=spec.checksum,
                )
            )
        else:
            version.data_blob = spec.blob
            version.data_size = len(spec.blob or b"")
            self.repo.add(version)
        record.latest_version_id = version.id
        self._version_event(record.id, version.id, "version_published")
        self.db.flush()
        return record

    def acquire_write_lock(self, workspace_id: int, dataset_id: int, owner: str) -> WriteLockGrant:
        dataset = self.get(workspace_id, dataset_id, for_update=True)
        key = f"dataset:{dataset.id}"
        now = utc_now()
        existing = self.repo.lock(key)
        if existing is not None:
            if existing.acquired_at > now - timedelta(seconds=WRITE_LOCK_SECONDS):
                raise dataset_error("conflict", "数据集正在写入新版本，请稍后重试")
            existing.owner = owner
            existing.acquired_at = now
        else:
            self.repo.add(DatasetWriteLockRecord(lock_key=key, owner=owner, acquired_at=now))
        return WriteLockGrant(
            dataset_id=dataset.id,
            owner=owner,
            kind=dataset.kind,
            primary_key=tuple(parse_primary_key(dataset.primary_key)),
            columns=tuple(dataset.columns or []),
        )

    def release_write_lock(self, dataset_id: int, owner: str) -> None:
        self.repo.release_lock(f"dataset:{dataset_id}", owner)

    def add_version(
        self,
        workspace_id: int,
        dataset_id: int,
        spec: NewDatasetSpec,
        owner: str,
    ) -> DatasetVersionRecord:
        dataset = self.get(workspace_id, dataset_id, for_update=True)
        lock = self.repo.lock(f"dataset:{dataset.id}")
        if lock is None or lock.owner != owner:
            raise dataset_error("conflict", "数据集写锁已失效，请重新上传")
        latest = self.latest_version(dataset)
        version_no = (latest.version_no if latest is not None else 0) + 1
        version = DatasetVersionRecord(
            dataset_id=dataset.id,
            version_no=version_no,
            rowcount=spec.row_count,
            checksum=spec.checksum,
            columns=[dict(item) for item in spec.columns],
            review_status="pending_review" if dataset.kind == "curated" else "not_required",
            processed_at=utc_now(),
        )
        if dataset.kind == "curated":
            primary_key = parse_primary_key(dataset.primary_key)
            lake_columns = dict(dataset.lake_columns or {})
            names = [str(item["name"]) for item in spec.columns]
            if sorted(names) != sorted(lake_columns):
                raise dataset_error(
                    "validation_failed",
                    "成品数据集的新版本必须与原有列一致",
                    {"expected": sorted(lake_columns), "actual": sorted(names)},
                )
            old_rows = lake.read_rows(self.db, dataset.id, lake_columns, primary_key)
            changes = diff_rows(
                old_rows, list(spec.rows), primary_key, dataset.write_mode or "upsert"
            )
            upserts = [change.new_row for change in changes if change.new_row is not None]
            deletes = [
                change.old_row
                for change in changes
                if change.change_type == "deleted" and change.old_row
            ]
            lake.upsert_rows(self.db, dataset.id, lake_columns, primary_key, upserts)
            lake.delete_rows(self.db, dataset.id, lake_columns, primary_key, deletes)
            version.rowcount = lake.count_rows(self.db, dataset.id, lake_columns, primary_key)
            self.repo.add(version)
            changeset = self.repo.add(
                DatasetChangesetRecord(
                    dataset_id=dataset.id,
                    dataset_version_id=version.id,
                    change_type="run",
                    added_count=sum(1 for item in changes if item.change_type == "added"),
                    updated_count=sum(1 for item in changes if item.change_type == "updated"),
                    deleted_count=sum(1 for item in changes if item.change_type == "deleted"),
                    checksum=changes_checksum(changes),
                )
            )
            self.repo.add_changeset_rows(
                [
                    {
                        "changeset_id": changeset.id,
                        "row_pk": change.row_pk,
                        "change_type": change.change_type,
                        "old_row": change.old_row,
                        "new_row": change.new_row,
                    }
                    for change in changes
                ]
            )
        else:
            version.data_blob = spec.blob
            version.data_size = len(spec.blob or b"")
            self.repo.add(version)
        dataset.columns = [dict(item) for item in spec.columns]
        dataset.latest_version_id = version.id
        self._version_event(dataset.id, version.id, "version_published")
        self.repo.release_lock(f"dataset:{dataset.id}", owner)
        self.db.flush()
        return version

    def review(
        self,
        workspace_id: int,
        actor_user_id: int,
        dataset_id: int,
        version_id: int,
        payload: ReviewRequest,
    ) -> DatasetVersionRecord:
        dataset = self.get(workspace_id, dataset_id, for_update=True)
        if dataset.kind != "curated":
            raise dataset_error("validation_failed", "只有成品数据集需要审核")
        version = self.repo.version(dataset.id, version_id, for_update=True)
        if version is None:
            raise dataset_error("dataset_not_found", "数据集版本不存在", {"version_id": version_id})
        if version.review_status != "pending_review":
            raise dataset_error("conflict", "该版本已经审核过")
        version.review_status = payload.decision
        version.reviewed_by_user_id = actor_user_id
        version.reviewed_at = utc_now()
        version.review_note = payload.note or None
        if payload.decision == "approved":
            self._version_event(dataset.id, version.id, "review_approved")
        self.db.flush()
        return version

    # -------------------------------------------------------------- 版本事件（Worker）

    def claim_events(self, limit: int) -> list[VersionEventTicket]:
        now = utc_now()
        records = self.repo.claim_events(
            now=now, stale_before=now - timedelta(seconds=EVENT_LEASE_SECONDS), limit=limit
        )
        tickets: list[VersionEventTicket] = []
        datasets = self.repo.by_ids(None, [item.dataset_id for item in records])
        for record in records:
            token = str(uuid.uuid4())
            record.status = "processing"
            record.claim_token = token
            record.claimed_at = now
            record.attempts += 1
            dataset = datasets.get(record.dataset_id)
            if dataset is None:
                record.status = "completed"
                record.processed_at = now
                continue
            tickets.append(
                VersionEventTicket(
                    event_id=record.id,
                    claim_token=token,
                    dataset_id=record.dataset_id,
                    dataset_version_id=record.dataset_version_id,
                    event_type=record.event_type,
                    workspace_id=dataset.workspace_id,
                )
            )
        self.db.flush()
        return tickets

    def finish_event(
        self, event_id: int, claim_token: str, *, result: dict[str, Any] | None, error: str | None
    ) -> None:
        record = self.repo.event(event_id, for_update=True)
        if record is None or record.claim_token != claim_token or record.status != "processing":
            return
        now = utc_now()
        if error is None:
            record.status = "completed"
            record.result = result
            record.processed_at = now
            record.last_error = None
        else:
            # 指数退避重试，没有 dead 状态（docs/ontology-design.html dataset_version_events）。
            record.status = "retry"
            record.last_error = error[:2000]
            record.available_at = now + timedelta(
                seconds=min(3600, 30 * 2 ** min(record.attempts, 7))
            )
        record.claim_token = None

    # -------------------------------------------------------------- 列表

    def overview(
        self, workspace_id: int, *, page: int, page_size: int, source: str | None
    ) -> DatasetOverviewPage:
        records, total = self.repo.list(
            workspace_id, kind="raw", source=source, offset=(page - 1) * page_size, limit=page_size
        )
        ids = [item.id for item in records]
        stats = self.repo.version_stats(ids)
        latest = self.repo.versions_by_ids(
            [item.latest_version_id for item in records if item.latest_version_id]
        )
        consumers: dict[int, list[DatasetConsumer]] = {key: [] for key in ids}
        for pipeline in self.repo.pipelines_consuming(ids):
            if pipeline.source_dataset_id in consumers:
                consumers[pipeline.source_dataset_id].append(
                    DatasetConsumer(
                        id=pipeline.id,
                        name=pipeline.name,
                        status=pipeline.status,
                        domain=pipeline.domain,
                        kind="pipeline",
                    )
                )
        # 本体映射是数据集的另一类使用方（ontology_mapping_sources 反查）。ontology_runtime 依赖本域，
        # 这里在调用时导入，避免加载期循环。
        from ontology_runtime.service import OntologyRuntimeService

        for dataset_id, ontologies in OntologyRuntimeService(self.db).dataset_consumers(ids).items():
            consumers.setdefault(dataset_id, []).extend(DatasetConsumer(**item) for item in ontologies)
        items = []
        for record in records:
            count, latest_no = stats.get(record.id, (0, 0))
            version = latest.get(record.latest_version_id or 0)
            items.append(
                DatasetOverviewItem(
                    id=record.id,
                    name=record.name,
                    raw_name=record.output_key or record.name,
                    kind="manual" if record.source == "manual" else "raw",
                    primary_key=record.primary_key,
                    source=record.source,
                    connection_name=record.connection_name,
                    version_count=count,
                    latest_version_no=latest_no,
                    rowcount=version.rowcount if version is not None else None,
                    consumers=consumers.get(record.id, []),
                    created_at=record.created_at,
                    updated_at=record.updated_at,
                )
            )
        return DatasetOverviewPage(items=items, total=total, page=page, page_size=page_size)

    def curated(self, workspace_id: int) -> list[CuratedDataset]:
        records, _ = self.repo.list(workspace_id, kind="curated")
        latest = self.repo.versions_by_ids(
            [item.latest_version_id for item in records if item.latest_version_id]
        )
        evidence = self.repo.has_review_evidence([item.id for item in records])
        result = []
        for record in records:
            version = latest.get(record.latest_version_id or 0)
            status = (
                public_review_status(version.review_status) if version is not None else "approved"
            )
            result.append(
                CuratedDataset(
                    id=record.id,
                    name=record.name,
                    status=status,  # type: ignore[arg-type]
                    row_count=version.rowcount if version is not None else None,
                    quality_score=float(record.quality_score)
                    if record.quality_score is not None
                    else None,
                    primary_key=record.primary_key,
                    producer_pipeline_id=record.producer_pipeline_id,
                    output_key=record.output_key,
                    has_review_evidence=record.id in evidence,
                    created_at=record.created_at,
                    updated_at=record.updated_at,
                )
            )
        return result

    def version_items(self, workspace_id: int, dataset_id: int) -> list[DatasetVersionItem]:
        dataset = self.get(workspace_id, dataset_id)
        return [version_item(item) for item in self.repo.versions(dataset.id)]

    def pipelines(self, workspace_id: int) -> list[PipelineItem]:
        records = self.repo.pipelines(workspace_id)
        targets = self.repo.curated_by_pipeline([item.id for item in records])
        return [
            PipelineItem(
                id=item.id,
                name=item.name,
                domain=item.domain,
                description=item.description,
                source_dataset_id=item.source_dataset_id,
                status=item.status,
                engine=item.engine,
                enabled=item.enabled,
                version=item.version,
                target_curated_ids=sorted(targets.get(item.id, [])),
                task_count=0,
                created_at=item.created_at,
                updated_at=item.updated_at,
                last_run_status=item.last_run_status,
                last_run_at=item.last_run_at,
                last_run_error=item.last_run_error,
            )
            for item in records
        ]

    def purge(self, dataset: DatasetRecord) -> None:
        """删除数据集：软删除记录，物理表一并 DROP。"""
        if dataset.kind == "curated":
            lake.drop_table(self.db, dataset.id)
        dataset.is_deleted = True
        dataset.deleted_at = utc_now()


def version_item(version: DatasetVersionRecord) -> DatasetVersionItem:
    return DatasetVersionItem(
        id=version.id,
        version_no=version.version_no,
        rowcount=version.rowcount,
        storage_uri=version.storage_uri,
        processed_at=version.processed_at,
        review_status=version.review_status,
        checksum=version.checksum,
        created_at=version.created_at,
    )


def overview_item(service: DatasetService, record: DatasetRecord) -> DatasetOverviewItem:
    latest = service.latest_version(record)
    return DatasetOverviewItem(
        id=record.id,
        name=record.name,
        raw_name=record.output_key or record.name,
        kind=record.kind,
        primary_key=record.primary_key,
        source=record.source,
        connection_name=record.connection_name,
        version_count=1 if latest is not None else 0,
        latest_version_no=latest.version_no if latest is not None else 0,
        rowcount=latest.rowcount if latest is not None else None,
        consumers=[],
        created_at=record.created_at,
        updated_at=record.updated_at,
    )


# ====================================================================== 脚本


def list_overview(
    db: Session, workspace_id: int, page: int, page_size: int, source: str | None
) -> DatasetOverviewPage:
    return DatasetService(db).overview(workspace_id, page=page, page_size=page_size, source=source)


def list_curated(db: Session, workspace_id: int) -> list[CuratedDataset]:
    return DatasetService(db).curated(workspace_id)


def list_versions(db: Session, workspace_id: int, dataset_id: int) -> list[DatasetVersionItem]:
    return DatasetService(db).version_items(workspace_id, dataset_id)


def list_pipelines(db: Session, workspace_id: int) -> list[PipelineItem]:
    return DatasetService(db).pipelines(workspace_id)


def read_dataset_content(
    db: Session,
    workspace_id: int,
    dataset_id: int,
    require_reviewed: bool,
    offset: int,
    limit: int | None,
) -> DatasetContent:
    service = DatasetService(db)
    dataset = service.get(workspace_id, dataset_id)
    if require_reviewed:
        service.require_reviewed(dataset)
    if limit is None:
        limit = settings.ontology_max_rows_per_dataset
    return service.read_content(dataset, offset=offset, limit=limit)


@script_limits(statement_seconds=120, transaction_seconds=300)
def create_dataset(
    db: Session, workspace_id: int, actor_user_id: int, spec: NewDatasetSpec
) -> DatasetOverviewItem:
    service = DatasetService(db)
    return overview_item(service, service.create(workspace_id, actor_user_id, spec))


def acquire_write_lock(
    db: Session, workspace_id: int, dataset_id: int, owner: str
) -> WriteLockGrant:
    return DatasetService(db).acquire_write_lock(workspace_id, dataset_id, owner)


def release_write_lock(db: Session, dataset_id: int, owner: str) -> None:
    DatasetService(db).release_write_lock(dataset_id, owner)


@script_limits(statement_seconds=120, transaction_seconds=300)
def add_dataset_version(
    db: Session, workspace_id: int, dataset_id: int, spec: NewDatasetSpec, owner: str
) -> DatasetVersionItem:
    return version_item(DatasetService(db).add_version(workspace_id, dataset_id, spec, owner))


def review_dataset_version(
    db: Session,
    workspace_id: int,
    actor_user_id: int,
    dataset_id: int,
    version_id: int,
    payload: ReviewRequest,
) -> DatasetVersionItem:
    return version_item(
        DatasetService(db).review(workspace_id, actor_user_id, dataset_id, version_id, payload)
    )


def claim_version_events(db: Session, limit: int) -> list[VersionEventTicket]:
    return DatasetService(db).claim_events(limit)


def finish_version_event(
    db: Session,
    event_id: int,
    claim_token: str,
    result: dict[str, Any] | None,
    error: str | None,
) -> None:
    DatasetService(db).finish_event(event_id, claim_token, result=result, error=error)
