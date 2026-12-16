"""数据资产域的数据层：数据集、版本、成品物理表与变更集、写锁、版本事件、流水线；末尾是数据库操作。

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
from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.service import AuthorizationService

from core.config import settings
from core.errors import AgentException
from dataset import lake
from dataset.contract import ContractError
from dataset.models import (
    DatasetRecord,
    DatasetVersionEventRecord,
    DatasetVersionRecord,
    DatasetWriteLockRecord,
)
from dataset.repository import DatasetRepository
from dataset.rows import (
    Row,
    parse_primary_key,
    row_pk,
)
from dataset.schemas import (
    ContractResult,
    CuratedDataset,
    DatasetConsumer,
    DatasetDeleteResult,
    DatasetOverviewItem,
    DatasetOverviewPage,
    DatasetVersionItem,
    RowEditResult,
    UploadVersionResult,
)
from workspace.service import WorkspaceService

WRITE_LOCK_SECONDS = 1800
EVENT_LEASE_SECONDS = 900


_ERROR_STATUS = {
    "dataset_not_found": 404,
    "import_job_not_found": 404,
    "share_not_found": 404,
    "change_not_found": 404,
    "review_not_found": 404,
    "migration_job_not_found": 404,
    "pipeline_not_found": 404,
    "file_asset_not_found": 404,
    "file_upload_unauthorized": 401,
    "run_not_found": 404,
    "task_not_found": 404,
    "dry_run_not_found": 404,
    "pipeline_retired": 410,
    "pipeline_engine_unavailable": 502,
    "validation_failed": 422,
    "invalid_composite_row_pk": 422,
    "review_unknown_field": 422,
    "review_null_forbidden": 422,
    "review_type_mismatch": 422,
    "dataset_permission_denied": 403,
    "task_queue_unavailable": 503,
    "object_storage_unavailable": 503,
}
MANUAL_SOURCES = ("upload", "manual")


def dataset_error(code: str, message: str, details: dict[str, Any] | None = None) -> AgentException:
    status = _ERROR_STATUS.get(code, 409)
    return AgentException.message(message, details, status_code=status, error_code=code)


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
    """动作层解析上传文件后交给写入操作的人工数据集内容：版本内容是 Parquet 字节。"""

    name: str
    kind: str
    primary_key: tuple[str, ...]
    columns: tuple[dict[str, Any], ...]
    checksum: str
    row_count: int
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


@dataclass(frozen=True)
class ManualSnapshot:
    """人工数据集最新版本与字段契约：动作层据此解码 Parquet、校验并应用修改。"""

    dataset_id: int
    workspace_id: int
    name: str
    version_id: int | None
    version_no: int
    columns: tuple[dict[str, Any], ...]
    primary_key: tuple[str, ...]
    blob: bytes | None
    mapped_object_count: int = 0
    binding_count: int = 0


def utc_now() -> datetime:
    return datetime.now(UTC)


def public_review_status(status: str) -> str:
    return "approved" if status == "not_required" else status


class DatasetService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = DatasetRepository(db)

    # -------------------------------------------------------------- 查找与审核

    async def get(
        self, workspace_id: int | None, dataset_id: int, *, for_update: bool = False
    ) -> DatasetRecord:
        record = await self.repo.get(workspace_id, dataset_id, for_update=for_update)
        if record is None:
            raise dataset_error("dataset_not_found", "数据集不存在", {"dataset_id": dataset_id})
        return record

    async def find(self, workspace_id: int | None, dataset_id: int) -> DatasetRecord | None:
        return await self.repo.get(workspace_id, dataset_id)

    async def by_ids(self, workspace_id: int | None, ids: Sequence[int]) -> dict[int, DatasetRecord]:
        return await self.repo.by_ids(workspace_id, ids)

    async def latest_version(self, dataset: DatasetRecord) -> DatasetVersionRecord | None:
        if dataset.latest_version_id is None:
            return None
        return await self.repo.version(dataset.id, dataset.latest_version_id)

    async def has_approved_version(self, dataset_id: int) -> bool:
        return await self.repo.latest_approved(dataset_id) is not None

    async def version_labels(
        self, workspace_id: int, version_ids: Sequence[int]
    ) -> dict[int, str]:
        versions = await self.repo.versions_by_ids(version_ids)
        datasets = await self.repo.by_ids(
            workspace_id, sorted({item.dataset_id for item in versions.values()})
        )
        return {
            version_id: f"{datasets[version.dataset_id].name} v{version.version_no}"
            for version_id, version in versions.items()
            if version.dataset_id in datasets
        }

    async def review_status(self, dataset: DatasetRecord) -> str:
        latest = await self.latest_version(dataset)
        return latest.review_status if latest is not None else "not_required"

    async def require_reviewed(self, dataset: DatasetRecord) -> None:
        if dataset.kind != "curated":
            return
        status = await self.review_status(dataset)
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

    async def read_content(
        self,
        dataset: DatasetRecord,
        *,
        version_id: int | None = None,
        approved_only: bool = False,
        offset: int = 0,
        limit: int | None = None,
    ) -> DatasetContent:
        """读一版数据。成品数据集的历史版本从物理表出发、按变更集倒推回去。"""
        latest = await self.latest_version(dataset)
        if version_id is not None:
            target = await self.repo.version(dataset.id, version_id)
            if target is None:
                raise dataset_error(
                    "dataset_not_found", "数据集版本不存在", {"version_id": version_id}
                )
        elif approved_only and dataset.kind == "curated":
            target = await self.repo.latest_approved(dataset.id)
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
            loaded = await self.repo.version(dataset.id, target.id, with_blob=True)
            blob = loaded.data_blob if loaded is not None else None
            return dataclasses.replace(base, blob=blob)
        lake_columns = dict(dataset.lake_columns or {})
        is_latest = latest is not None and target.id == latest.id
        if is_latest:
            rows = await lake.read_rows(
                self.db, dataset.id, lake_columns, primary_key, offset=offset, limit=limit
            )
            total = await lake.count_rows(self.db, dataset.id, lake_columns, primary_key)
        else:
            all_rows = await self._rows_at(dataset, target, lake_columns, primary_key)
            total = len(all_rows)
            rows = all_rows[offset : offset + limit if limit is not None else None]
        return dataclasses.replace(base, rows=tuple(rows), total_rows=total)

    async def _rows_at(
        self,
        dataset: DatasetRecord,
        target: DatasetVersionRecord,
        lake_columns: Mapping[str, str],
        primary_key: Sequence[str],
    ) -> list[Row]:
        current = {
            row_pk(row, primary_key): row
            for row in await lake.read_rows(self.db, dataset.id, lake_columns, primary_key)
        }
        for changeset in await self.repo.changesets_after(dataset.id, target.version_no):
            for change in await self.repo.changeset_rows(changeset.id):
                if change.change_type == "added":
                    current.pop(change.row_pk, None)
                elif change.old_row is not None:
                    current[change.row_pk] = dict(change.old_row)
        return [current[key] for key in sorted(current)]

    async def pin(self, dataset: DatasetRecord, *, approved_only: bool) -> DatasetVersionRecord | None:
        """试跑钉住的数据版本：成品数据集取最近一次已批准的版本。"""
        if dataset.kind == "curated" and approved_only:
            return await self.repo.latest_approved(dataset.id)
        return await self.latest_version(dataset)

    # -------------------------------------------------------------- 写入

    async def _version_event(
        self, dataset_id: int, version_id: int, event_type: str
    ) -> DatasetVersionEventRecord:
        return await self.repo.add(
            DatasetVersionEventRecord(
                dataset_id=dataset_id,
                dataset_version_id=version_id,
                event_type=event_type,
                status="pending",
            )
        )

    async def create(self, workspace_id: int, actor_user_id: int, spec: NewDatasetSpec) -> DatasetRecord:
        """建人工数据集与第 1 版；成品数据集只由数据任务入湖产生（docs/data-integration-design.html T4）。"""
        if spec.kind == "curated":
            raise dataset_error("validation_failed", "成品数据集只能由数据任务池执行流水线入湖产生")
        if await self.repo.name_taken(workspace_id, spec.name):
            raise dataset_error("validation_failed", f"数据集名称「{spec.name}」已存在")
        record = DatasetRecord(
            workspace_id=workspace_id,
            name=spec.name,
            kind=spec.kind,
            source=spec.source,
            primary_key=",".join(spec.primary_key),
            columns=[dict(item) for item in spec.columns],
            write_mode=None,
            created_by_user_id=actor_user_id,
        )
        try:
            async with self.db.begin_nested():
                await self.repo.add(record)
        except IntegrityError as exc:
            raise dataset_error("validation_failed", f"数据集名称「{spec.name}」已存在") from exc
        version = DatasetVersionRecord(
            dataset_id=record.id,
            version_no=1,
            rowcount=spec.row_count,
            checksum=spec.checksum,
            columns=[dict(item) for item in spec.columns],
            review_status="not_required",
            processed_at=utc_now(),
            data_blob=spec.blob,
            data_size=len(spec.blob or b""),
        )
        await self.repo.add(version)
        record.latest_version_id = version.id
        await self._version_event(record.id, version.id, "version_published")
        await self.db.flush()
        return record

    async def acquire_write_lock(self, workspace_id: int, dataset_id: int, owner: str) -> WriteLockGrant:
        dataset = await self.get(workspace_id, dataset_id, for_update=True)
        key = f"dataset:{dataset.id}"
        now = utc_now()
        existing = await self.repo.lock(key)
        if existing is not None:
            if existing.acquired_at > now - timedelta(seconds=WRITE_LOCK_SECONDS):
                raise dataset_error("conflict", "数据集正在写入新版本，请稍后重试")
            existing.owner = owner
            existing.acquired_at = now
        else:
            await self.repo.add(DatasetWriteLockRecord(lock_key=key, owner=owner, acquired_at=now))
        return WriteLockGrant(
            dataset_id=dataset.id,
            owner=owner,
            kind=dataset.kind,
            primary_key=tuple(parse_primary_key(dataset.primary_key)),
            columns=tuple(dataset.columns or []),
        )

    async def release_write_lock(self, dataset_id: int, owner: str) -> None:
        await self.repo.release_lock(f"dataset:{dataset_id}", owner)

    async def add_version(
        self,
        workspace_id: int,
        dataset_id: int,
        spec: NewDatasetSpec,
        owner: str,
    ) -> DatasetVersionRecord:
        """人工数据集持写锁出新版本（上传、在线编辑、分享审批）；成品数据集的新版本只由入湖产生。"""
        dataset = await self.get(workspace_id, dataset_id, for_update=True)
        lock = await self.repo.lock(f"dataset:{dataset.id}")
        if lock is None or lock.owner != owner:
            raise dataset_error("conflict", "数据集写锁已失效，请重新上传")
        if dataset.kind == "curated":
            raise dataset_error("validation_failed", "成品数据集只能由数据任务池执行流水线入湖产生")
        latest = await self.latest_version(dataset)
        version = DatasetVersionRecord(
            dataset_id=dataset.id,
            version_no=(latest.version_no if latest is not None else 0) + 1,
            rowcount=spec.row_count,
            checksum=spec.checksum,
            columns=[dict(item) for item in spec.columns],
            review_status="not_required",
            processed_at=utc_now(),
            data_blob=spec.blob,
            data_size=len(spec.blob or b""),
        )
        await self.repo.add(version)
        dataset.columns = [dict(item) for item in spec.columns]
        dataset.latest_version_id = version.id
        await self._version_event(dataset.id, version.id, "version_published")
        await self.repo.release_lock(f"dataset:{dataset.id}", owner)
        await self.db.flush()
        return version

    # -------------------------------------------------------------- 版本事件（Worker）

    async def claim_events(self, limit: int) -> list[VersionEventTicket]:
        now = utc_now()
        records = await self.repo.claim_events(
            now=now, stale_before=now - timedelta(seconds=EVENT_LEASE_SECONDS), limit=limit
        )
        tickets: list[VersionEventTicket] = []
        datasets = await self.repo.by_ids(None, [item.dataset_id for item in records])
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
        await self.db.flush()
        return tickets

    async def finish_event(
        self, event_id: int, claim_token: str, *, result: dict[str, Any] | None, error: str | None
    ) -> None:
        record = await self.repo.event(event_id, for_update=True)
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

    async def overview(
        self,
        workspace_id: int,
        *,
        page: int,
        page_size: int,
        source: str | None,
        search: str = "",
        sort_by: str = "updated_at",
    ) -> DatasetOverviewPage:
        # 同参考：source=manual 指人工数据集（文件上传与在线建表），其余取值按来源精确过滤。
        sources = MANUAL_SOURCES if source == "manual" else ((source,) if source else None)
        records, total = await self.repo.list(
            workspace_id,
            kind="raw",
            sources=sources,
            search=search.strip(),
            sort_by=sort_by,
            offset=(page - 1) * page_size,
            limit=page_size,
        )
        ids = [item.id for item in records]
        stats = await self.repo.version_stats(ids)
        latest = await self.repo.versions_by_ids(
            [item.latest_version_id for item in records if item.latest_version_id]
        )
        consumers: dict[int, list[DatasetConsumer]] = {key: [] for key in ids}
        for pipeline in await self.repo.pipelines_consuming(ids):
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

        consumers_by_dataset = await OntologyRuntimeService(self.db).dataset_consumers(ids)
        for dataset_id, ontologies in consumers_by_dataset.items():
            consumers.setdefault(dataset_id, []).extend(
                DatasetConsumer(**item) for item in ontologies
            )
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

    async def curated(self, workspace_id: int) -> list[CuratedDataset]:
        records, _ = await self.repo.list(workspace_id, kind="curated")
        latest = await self.repo.versions_by_ids(
            [item.latest_version_id for item in records if item.latest_version_id]
        )
        evidence = await self.repo.has_review_evidence([item.id for item in records])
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

    async def version_items(self, workspace_id: int, dataset_id: int) -> list[DatasetVersionItem]:
        dataset = await self.get(workspace_id, dataset_id)
        return [version_item(item) for item in await self.repo.versions(dataset.id)]

    # -------------------------------------------------------------- 人工数据集（D1）

    def require_manual(self, dataset: DatasetRecord, action: str) -> None:
        """照参考 require_manual_dataset：成品与同步数据集不支持人工维护。"""
        if dataset.kind == "curated":
            if action == "手动上传":
                raise dataset_error(
                    "validation_failed", "成品数据集由流水线生成，不支持手动上传数据"
                )
            raise dataset_error(
                "validation_failed",
                f"成品数据集不支持{action}：主键契约由入湖闸门维护，行级修正请走审核编辑",
            )
        if dataset.source not in MANUAL_SOURCES:
            raise dataset_error(
                "validation_failed",
                f"该数据集由同步任务维护，不支持{action}——人工改动会在下次同步时被覆盖",
            )

    async def is_manager(self, workspace_id: int, user_id: int) -> bool:
        member = await WorkspaceService(self.db).require_active_membership(workspace_id, user_id)
        return await AuthorizationService(self.db).allows_member(
            workspace_id, member.id, Permission.DATASET_MANAGE
        )

    async def bindings(self, workspace_id: int, dataset_id: int) -> list[dict[str, Any]]:
        # 本体依赖本域，调用时导入，避免加载期循环。
        from ontology.service import OntologyService

        return await OntologyService(self.db).dataset_bindings(workspace_id, dataset_id)

    async def manual_snapshot(
        self,
        workspace_id: int | None,
        dataset_id: int,
        action: str,
        *,
        with_bindings: bool,
        with_blob: bool = True,
    ) -> ManualSnapshot:
        dataset = await self.get(workspace_id, dataset_id)
        self.require_manual(dataset, action)
        latest = await self.latest_version(dataset)
        blob = None
        if latest is not None and with_blob:
            loaded = await self.repo.version(dataset.id, latest.id, with_blob=True)
            blob = loaded.data_blob if loaded is not None else None
        bindings = await self.bindings(dataset.workspace_id, dataset.id) if with_bindings else []
        return ManualSnapshot(
            dataset_id=dataset.id,
            workspace_id=dataset.workspace_id,
            name=dataset.name,
            version_id=latest.id if latest is not None else None,
            version_no=latest.version_no if latest is not None else 0,
            columns=tuple(dict(item) for item in dataset.columns or []),
            primary_key=tuple(parse_primary_key(dataset.primary_key)),
            blob=blob,
            mapped_object_count=sum(1 for item in bindings if item["kind"] == "object"),
            binding_count=len(bindings),
        )

    async def acquire_manual_lock(
        self, workspace_id: int, dataset_id: int, owner: str, action: str
    ) -> WriteLockGrant:
        self.require_manual(await self.get(workspace_id, dataset_id), action)
        return await self.acquire_write_lock(workspace_id, dataset_id, owner)

    async def add_manual_version(
        self,
        workspace_id: int | None,
        dataset_id: int,
        spec: NewDatasetSpec,
        owner: str,
        expected_version_no: int,
    ) -> DatasetVersionRecord:
        """持锁出新版本前复核基线：拿锁之后若已有别的版本落地（锁过期被接管）即拒绝。"""
        dataset = await self.get(workspace_id, dataset_id, for_update=True)
        latest = await self.latest_version(dataset)
        current = latest.version_no if latest is not None else 0
        if current != expected_version_no:
            # 抛错会回滚本事务，写锁由动作层的失败分支释放。
            raise dataset_error(
                "conflict",
                f"数据已更新到 v{current}（你正在编辑的是 v{expected_version_no}），请刷新后重新修改",
                {"current_version_no": current},
            )
        return await self.add_version(dataset.workspace_id, dataset_id, spec, owner)

    async def manual_version_result(
        self, dataset_id: int, version: DatasetVersionRecord
    ) -> UploadVersionResult:
        dataset = await self.get(None, dataset_id)
        consumers = [
            DatasetConsumer(
                id=item.id, name=item.name, status=item.status, domain=item.domain, kind="pipeline"
            )
            for item in await self.repo.pipelines_consuming([dataset.id])
        ]
        return UploadVersionResult(
            dataset_id=dataset.id,
            dataset_name=dataset.name,
            version_no=version.version_no,
            rowcount=version.rowcount,
            columns_added=[],
            columns_removed=[],
            consumers=consumers,
        )

    async def set_primary_key(
        self,
        workspace_id: int,
        dataset_id: int,
        primary_key: tuple[str, ...],
        expected_version_id: int | None,
        rows_validated: int,
        columns: list[dict[str, Any]],
    ) -> ContractResult:
        """声明主键：已有主键且被映射绑定时锁定；只改契约，不出新版本（同参考）。"""
        dataset = await self.get(workspace_id, dataset_id, for_update=True)
        self.require_manual(dataset, "主键契约声明")
        if dataset.latest_version_id != expected_version_id:
            raise dataset_error("conflict", "数据集已出新版本，请刷新后重新声明主键")
        current = tuple(parse_primary_key(dataset.primary_key))
        if current and current != primary_key:
            bindings = await self.bindings(workspace_id, dataset.id)
            if bindings:
                objects = sum(1 for item in bindings if item["kind"] == "object")
                raise dataset_error(
                    "conflict",
                    f"该数据集已被 {len(bindings)} 个本体映射绑定（对象映射 {objects} 个、关系映射 "
                    f"{len(bindings) - objects} 个），主键已锁定（改主键会让对象、关系端点或关系实例"
                    "身份作废）。如确需变更，请先删除相关映射",
                )
        dataset.primary_key = ",".join(primary_key)
        dataset.columns = columns
        await self.db.flush()
        return ContractResult(
            dataset_id=dataset.id, primary_key=dataset.primary_key, rows_validated=rows_validated
        )

    async def delete_manual(
        self, workspace_id: int, user_id: int, dataset_id: int
    ) -> DatasetDeleteResult:
        if not await self.is_manager(workspace_id, user_id):
            raise dataset_error("dataset_permission_denied", "删除数据集需要管理员权限")
        dataset = await self.get(workspace_id, dataset_id, for_update=True)
        if dataset.kind == "curated":
            raise dataset_error("validation_failed", "成品数据集请在资产湖「成品数据集」中删除")
        consumers = [
            {"id": item.id, "name": item.name, "status": item.status}
            for item in await self.repo.pipelines_consuming([dataset.id])
        ]
        mappings = await self.bindings(workspace_id, dataset.id)
        if consumers or mappings:
            raise dataset_error(
                "conflict",
                f"数据集被 {len(consumers)} 条流水线、{len(mappings)} 个本体映射引用，"
                "删除后这些流水线将无法运行、本体投影将断源",
                {"consumers": consumers, "mappings": mappings},
            )
        await self.purge(dataset)
        await self.db.flush()
        return DatasetDeleteResult(status="deleted", id=dataset.id)

    async def purge(self, dataset: DatasetRecord) -> None:
        """删除数据集：软删除记录，物理表一并 DROP。"""
        if dataset.kind == "curated":
            await lake.drop_table(self.db, dataset.id)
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


async def overview_item(service: DatasetService, record: DatasetRecord) -> DatasetOverviewItem:
    latest = await service.latest_version(record)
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


async def list_overview(
    db: AsyncSession,
    workspace_id: int,
    page: int,
    page_size: int,
    source: str | None,
    search: str = "",
    sort_by: str = "updated_at",
) -> DatasetOverviewPage:
    return await DatasetService(db).overview(
        workspace_id, page=page, page_size=page_size, source=source, search=search, sort_by=sort_by
    )


async def list_versions(db: AsyncSession, workspace_id: int, dataset_id: int) -> list[DatasetVersionItem]:
    return await DatasetService(db).version_items(workspace_id, dataset_id)


async def read_dataset_content(
    db: AsyncSession,
    workspace_id: int,
    dataset_id: int,
    require_reviewed: bool,
    offset: int,
    limit: int | None,
) -> DatasetContent:
    service = DatasetService(db)
    dataset = await service.get(workspace_id, dataset_id)
    if require_reviewed:
        await service.require_reviewed(dataset)
    if limit is None:
        limit = settings.ontology_max_rows_per_dataset
    return await service.read_content(dataset, offset=offset, limit=limit)


async def create_dataset(
    db: AsyncSession, workspace_id: int, actor_user_id: int, spec: NewDatasetSpec
) -> DatasetOverviewItem:
    service = DatasetService(db)
    record = await service.create(workspace_id, actor_user_id, spec)
    return await overview_item(service, record)


async def acquire_write_lock(
    db: AsyncSession, workspace_id: int, dataset_id: int, owner: str
) -> WriteLockGrant:
    return await DatasetService(db).acquire_write_lock(workspace_id, dataset_id, owner)


async def release_write_lock(db: AsyncSession, dataset_id: int, owner: str) -> None:
    await DatasetService(db).release_write_lock(dataset_id, owner)


async def claim_version_events(db: AsyncSession, limit: int) -> list[VersionEventTicket]:
    return await DatasetService(db).claim_events(limit)


async def finish_version_event(
    db: AsyncSession,
    event_id: int,
    claim_token: str,
    result: dict[str, Any] | None,
    error: str | None,
) -> None:
    await DatasetService(db).finish_event(event_id, claim_token, result=result, error=error)


# ---------------------------------------------------------------------- 人工数据集（D1）


async def read_manual_snapshot(
    db: AsyncSession,
    workspace_id: int,
    dataset_id: int,
    action: str,
    with_bindings: bool,
    with_blob: bool = True,
) -> ManualSnapshot:
    return await DatasetService(db).manual_snapshot(
        workspace_id, dataset_id, action, with_bindings=with_bindings, with_blob=with_blob
    )


async def acquire_manual_write_lock(
    db: AsyncSession, workspace_id: int, dataset_id: int, owner: str, action: str
) -> WriteLockGrant:
    return await DatasetService(db).acquire_manual_lock(workspace_id, dataset_id, owner, action)


async def add_manual_upload_version(
    db: AsyncSession,
    workspace_id: int,
    dataset_id: int,
    spec: NewDatasetSpec,
    owner: str,
    expected_version_no: int,
) -> UploadVersionResult:
    service = DatasetService(db)
    version = await service.add_manual_version(workspace_id, dataset_id, spec, owner, expected_version_no)
    return await service.manual_version_result(dataset_id, version)


async def add_edited_version(
    db: AsyncSession,
    workspace_id: int,
    dataset_id: int,
    spec: NewDatasetSpec,
    owner: str,
    expected_version_no: int,
    counts: tuple[int, int, int],
) -> RowEditResult:
    version = await DatasetService(db).add_manual_version(
        workspace_id, dataset_id, spec, owner, expected_version_no
    )
    updated, inserted, deleted = counts
    return RowEditResult(
        dataset_id=dataset_id,
        version_no=version.version_no,
        rowcount=version.rowcount,
        updated=updated,
        inserted=inserted,
        deleted=deleted,
    )


async def declare_primary_key(
    db: AsyncSession,
    workspace_id: int,
    dataset_id: int,
    primary_key: tuple[str, ...],
    expected_version_id: int | None,
    rows_validated: int,
    columns: list[dict[str, Any]],
) -> ContractResult:
    return await DatasetService(db).set_primary_key(
        workspace_id, dataset_id, primary_key, expected_version_id, rows_validated, columns
    )


async def delete_dataset(
    db: AsyncSession, workspace_id: int, user_id: int, dataset_id: int
) -> DatasetDeleteResult:
    return await DatasetService(db).delete_manual(workspace_id, user_id, dataset_id)


def contract_error(exc: ContractError) -> AgentException:
    """契约与数据校验的中文原文统一转成 422。"""
    return dataset_error("validation_failed", str(exc))
