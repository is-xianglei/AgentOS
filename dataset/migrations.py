"""成品数据集迁移到人工数据集的数据层（docs/data-integration-design.html R4）。

只拷最新已批准版本；任务状态在 dataset_migration_jobs，经 NATS 主题 dataset.migrate 异步执行，读数据、
编码与派发在 dataset/actions.py。副本名「{源名}（人工副本）」，重名时依次加「 2」「 3」。
"""

import dataclasses
import uuid
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from dataset.models import DatasetMigrationJobRecord
from dataset.repository import DatasetRepository
from dataset.rows import Row, parse_primary_key
from dataset.schemas import DatasetMigrationJob
from dataset.service import DatasetService, NewDatasetSpec, dataset_error, utc_now

_STALE_RUN = timedelta(minutes=15)


@dataclass(frozen=True)
class MigrationTicket:
    job_id: str
    workspace_id: int
    source_dataset_id: int | None


@dataclass(frozen=True)
class MigrationSource:
    """源成品数据集最新已批准版本的内容与字段契约。"""

    name: str
    version_no: int
    columns: tuple[dict[str, Any], ...]
    primary_key: tuple[str, ...]
    rows: tuple[Row, ...]


def job_view(record: DatasetMigrationJobRecord) -> DatasetMigrationJob:
    return DatasetMigrationJob(
        job_id=record.id,
        status=record.status,
        progress=record.progress,
        phase=record.phase,
        error=record.error,
        source_dataset_id=record.source_dataset_id,
        source_dataset_name=record.source_dataset_name,
        target_name=record.target_name,
        result=dict(record.result) if record.result is not None else None,
        created_at=record.created_at,
        updated_at=record.updated_at,
    )


def manual_columns(
    columns: tuple[dict[str, Any], ...], primary_key: tuple[str, ...]
) -> list[dict[str, Any]]:
    """副本的字段契约：类型、中文名、主键照搬，原始表头等于字段标识，主键列不可为空。"""
    keys = set(primary_key)
    return [
        {
            "name": str(item["name"]),
            "display_name": str(item.get("display_name") or item["name"]),
            "source_key": str(item["name"]),
            "type": str(item.get("type") or "string"),
            "nullable": False if item["name"] in keys else bool(item.get("nullable", True)),
            "is_primary_key": item["name"] in keys,
        }
        for item in columns
    ]


class DatasetMigrationService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = DatasetRepository(db)
        self.datasets = DatasetService(db)

    async def _target_name(self, workspace_id: int, source_name: str) -> str:
        base = f"{source_name}（人工副本）"
        if not await self.repo.name_taken(workspace_id, base):
            return base
        number = 2
        while await self.repo.name_taken(workspace_id, f"{source_name}（人工副本 {number}）"):
            number += 1
        return f"{source_name}（人工副本 {number}）"

    async def submit(self, workspace_id: int, user_id: int, dataset_id: int) -> DatasetMigrationJobRecord:
        dataset = await self.repo.get(workspace_id, dataset_id)
        if dataset is None or dataset.kind != "curated":
            raise dataset_error("dataset_not_found", "成品数据集不存在或已被删除")
        if await self.repo.latest_approved(dataset.id) is None:
            raise dataset_error("conflict", "该成品数据集尚无已审核通过的版本，不能迁移")
        return await self.repo.add(
            DatasetMigrationJobRecord(
                id=str(uuid.uuid4()),
                workspace_id=workspace_id,
                owner_user_id=user_id,
                source_dataset_id=dataset.id,
                source_dataset_name=dataset.name,
                target_name=await self._target_name(workspace_id, dataset.name),
                status="queued",
                progress=0,
                phase="等待后台执行迁移",
            )
        )

    async def dispatched(self, job_id: str) -> DatasetMigrationJobRecord | None:
        record = await self.repo.migration_job(job_id, for_update=True)
        if record is not None and record.status == "queued":
            record.progress = 5
        return record

    async def dispatch_failed(self, job_id: str) -> None:
        record = await self.repo.migration_job(job_id, for_update=True)
        if record is None:
            return
        record.status = "failed"
        record.progress = 5
        record.phase = "后台任务投递失败"
        record.error = "后台任务通道不可用"

    async def claim(self, job_id: str) -> MigrationTicket | None:
        """认领：只处理排队中的任务；运行中超过 15 分钟没有进展视为进程失联，允许重新认领。"""
        record = await self.repo.migration_job(job_id, for_update=True)
        if record is None:
            return None
        stale = record.status == "running" and record.updated_at < utc_now() - _STALE_RUN
        if record.status != "queued" and not stale:
            return None
        record.status = "running"
        record.progress = 10
        record.phase = "正在读取成品数据集最新已批准版本"
        record.error = None
        return MigrationTicket(
            job_id=record.id,
            workspace_id=record.workspace_id,
            source_dataset_id=record.source_dataset_id,
        )

    async def source(self, ticket: MigrationTicket) -> MigrationSource:
        dataset = (
            await self.repo.get(ticket.workspace_id, ticket.source_dataset_id)
            if ticket.source_dataset_id is not None
            else None
        )
        approved = await self.repo.latest_approved(dataset.id) if dataset is not None else None
        if dataset is None or approved is None:
            raise dataset_error("dataset_not_found", "源成品数据集不存在或已被删除")
        content = await self.datasets.read_content(dataset, version_id=approved.id)
        return MigrationSource(
            name=dataset.name,
            version_no=approved.version_no,
            columns=tuple(dict(item) for item in dataset.columns or []),
            primary_key=tuple(parse_primary_key(dataset.primary_key)),
            rows=tuple(content.rows or ()),
        )

    async def advance(self, job_id: str, progress: int, phase: str) -> None:
        record = await self.repo.migration_job(job_id, for_update=True)
        if record is not None and record.status == "running":
            record.progress = progress
            record.phase = phase

    async def fail(self, job_id: str, error: str) -> None:
        record = await self.repo.migration_job(job_id, for_update=True)
        if record is None or record.status != "running":
            return
        record.status = "failed"
        record.phase = "迁移执行失败"
        record.error = error[:2000]

    async def complete(self, job_id: str, spec: NewDatasetSpec) -> DatasetMigrationJob:
        record = await self.repo.migration_job(job_id, for_update=True)
        if record is None or record.status != "running":
            raise dataset_error("conflict", "迁移任务状态已变化，未创建副本")
        name = record.target_name
        if await self.repo.name_taken(record.workspace_id, name):
            name = await self._target_name(record.workspace_id, record.source_dataset_name)
        dataset = await self.datasets.create(
            record.workspace_id, record.owner_user_id, dataclasses.replace(spec, name=name)
        )
        record.status = "completed"
        record.progress = 100
        record.phase = "迁移完成"
        record.target_name = name
        record.dataset_id = dataset.id
        record.result = {
            "id": dataset.id,
            "name": dataset.name,
            "kind": dataset.kind,
            "columns": [str(item["name"]) for item in spec.columns],
            "primary_key": dataset.primary_key,
            "version_no": 1,
            "rowcount": spec.row_count,
            "source_dataset_id": record.source_dataset_id,
            "source": "upload",
        }
        await self.db.flush()
        return job_view(record)

    async def owned(self, workspace_id: int, user_id: int, job_id: str) -> DatasetMigrationJobRecord:
        try:
            uuid.UUID(job_id)
        except ValueError as exc:
            raise dataset_error("validation_failed", "无效的迁移任务 ID") from exc
        record = await self.repo.migration_job(job_id)
        if record is None or record.workspace_id != workspace_id:
            raise dataset_error("migration_job_not_found", "迁移任务不存在或已被清理")
        if record.owner_user_id != user_id:
            raise dataset_error("dataset_permission_denied", "无权访问该迁移任务")
        return record


# ====================================================================== 脚本


async def submit_migration(
    db: AsyncSession, workspace_id: int, user_id: int, dataset_id: int
) -> DatasetMigrationJob:
    return job_view(await DatasetMigrationService(db).submit(workspace_id, user_id, dataset_id))


async def mark_migration_dispatched(db: AsyncSession, job_id: str) -> DatasetMigrationJob | None:
    record = await DatasetMigrationService(db).dispatched(job_id)
    return job_view(record) if record is not None else None


async def mark_migration_dispatch_failed(db: AsyncSession, job_id: str) -> None:
    await DatasetMigrationService(db).dispatch_failed(job_id)


async def claim_migration(db: AsyncSession, job_id: str) -> MigrationTicket | None:
    return await DatasetMigrationService(db).claim(job_id)


async def read_migration_source(db: AsyncSession, ticket: MigrationTicket) -> MigrationSource:
    return await DatasetMigrationService(db).source(ticket)


async def advance_migration(db: AsyncSession, job_id: str, progress: int, phase: str) -> None:
    await DatasetMigrationService(db).advance(job_id, progress, phase)


async def fail_migration(db: AsyncSession, job_id: str, error: str) -> None:
    await DatasetMigrationService(db).fail(job_id, error)


async def complete_migration(db: AsyncSession, job_id: str, spec: NewDatasetSpec) -> DatasetMigrationJob:
    return await DatasetMigrationService(db).complete(job_id, spec)


async def list_migrations(
    db: AsyncSession, workspace_id: int, user_id: int, limit: int
) -> list[DatasetMigrationJob]:
    return [
        job_view(item)
        for item in DatasetMigrationService(db).repo.migration_jobs(workspace_id, user_id, limit)
    ]


async def read_migration(
    db: AsyncSession, workspace_id: int, user_id: int, job_id: str
) -> DatasetMigrationJob:
    return job_view(await DatasetMigrationService(db).owned(workspace_id, user_id, job_id))
