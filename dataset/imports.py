"""数据集导入任务的数据层（docs/data-integration-design.html「导入文件建数据集」）。

任务状态在 dataset_import_jobs，原始文件在 MinIO；下载、解析与派发在 dataset/actions.py。每个阶段是一个
短写入操作：认领阶段时锁住任务行并核对状态，消息重投时不会重复处理。
"""

import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from dataset.contract import ContractError, build_columns
from dataset.models import DatasetImportJobRecord
from dataset.repository import DatasetRepository
from dataset.schemas import CreateTableRequest, DatasetImportJob
from dataset.service import DatasetService, NewDatasetSpec, dataset_error, utc_now

IMPORT_EXTENSIONS = ("csv", "xlsx", "xls")
PREVIEW_ROWS = 200
# 处理中的进程失联（重启、数据库抖动导致消息被重投）后，超过这段时间没有进展就允许重新认领。
_STALE_STAGE = timedelta(minutes=15)
_STAGES = {
    "inspect": ("queued", "parsing", "正在读取上传文件"),
    "commit": ("import_queued", "importing", "正在读取字段设置与源文件"),
}


@dataclass(frozen=True)
class ImportTicket:
    """消费者认领到的一个阶段：动作层据此下载原始文件并解析。"""

    job_id: str
    workspace_id: int
    owner_user_id: int
    object_key: str
    extension: str
    filename: str
    request: dict[str, Any] | None


@dataclass(frozen=True)
class ImportCompletion:
    job: DatasetImportJob
    object_key: str | None


def job_view(record: DatasetImportJobRecord) -> DatasetImportJob:
    return DatasetImportJob(
        job_id=record.id,
        status=record.status,
        progress=record.progress,
        phase=record.phase,
        error=record.error,
        filename=record.filename,
        file_size=record.file_size,
        sheet_name=record.sheet_name,
        rowcount=record.rowcount,
        columns=[dict(item) for item in record.columns or []],
        preview_rows=[dict(item) for item in record.preview_rows or []],
        result=dict(record.result) if record.result is not None else None,
        created_at=record.created_at,
        updated_at=record.updated_at,
    )


class DatasetImportService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = DatasetRepository(db)

    async def owned(
        self, workspace_id: int, user_id: int, job_id: str, *, for_update: bool = False
    ) -> DatasetImportJobRecord:
        try:
            uuid.UUID(job_id)
        except ValueError as exc:
            raise dataset_error("validation_failed", "无效的导入任务 ID") from exc
        record = await self.repo.import_job(job_id, for_update=for_update)
        if record is None or record.workspace_id != workspace_id:
            raise dataset_error("import_job_not_found", "导入任务不存在或已被清理")
        if record.owner_user_id != user_id:
            raise dataset_error("dataset_permission_denied", "无权访问该导入任务")
        return record

    async def create(
        self,
        workspace_id: int,
        user_id: int,
        *,
        job_id: str,
        filename: str,
        extension: str,
        file_size: int,
        object_key: str,
    ) -> DatasetImportJobRecord:
        return await self.repo.add(
            DatasetImportJobRecord(
                id=job_id,
                workspace_id=workspace_id,
                owner_user_id=user_id,
                filename=filename[:255],
                extension=extension,
                file_size=file_size,
                object_key=object_key,
                status="queued",
                progress=5,
                phase="文件上传完成，等待后台解析",
                columns=[],
                preview_rows=[],
            )
        )

    async def dispatch_failed(self, job_id: str) -> None:
        record = await self.repo.import_job(job_id, for_update=True)
        if record is None:
            return
        record.status = "failed"
        record.progress = 5
        record.phase = "后台任务投递失败"
        record.error = "后台任务通道不可用"

    async def queue_commit(
        self, workspace_id: int, user_id: int, job_id: str, request: CreateTableRequest
    ) -> DatasetImportJobRecord:
        record = await self.owned(workspace_id, user_id, job_id, for_update=True)
        retry = record.status == "failed" and bool(record.columns)
        if record.status != "ready" and not retry:
            raise dataset_error(
                "conflict", f"导入任务当前状态为 {record.status or 'unknown'}，不能提交"
            )
        try:
            build_columns(
                request.name,
                [item.model_dump() for item in request.columns],
                request.primary_key,
                origin="upload",
            )
        except ContractError as exc:
            raise dataset_error("validation_failed", str(exc)) from exc
        record.request = request.model_dump()
        record.status = "import_queued"
        record.progress = 5
        record.phase = "字段设置已确认，等待后台导入"
        record.error = None
        return record

    async def claim_stage(self, job_id: str, stage: str) -> ImportTicket | None:
        """认领阶段：状态不对（已处理过或被重投）就返回 None，消费者直接确认消息。"""
        expected, status, phase = _STAGES[stage]
        record = await self.repo.import_job(job_id, for_update=True)
        if record is None or not record.object_key:
            return None
        stale = record.status == status and record.updated_at < utc_now() - _STALE_STAGE
        if record.status != expected and not stale:
            return None
        record.status = status
        record.progress = 15
        record.phase = phase
        record.error = None
        return ImportTicket(
            job_id=record.id,
            workspace_id=record.workspace_id,
            owner_user_id=record.owner_user_id,
            object_key=record.object_key,
            extension=record.extension,
            filename=record.filename,
            request=dict(record.request) if record.request is not None else None,
        )

    async def advance(self, job_id: str, status: str, progress: int, phase: str) -> None:
        record = await self.repo.import_job(job_id, for_update=True)
        if record is not None and record.status == status:
            record.progress = progress
            record.phase = phase

    async def finish_inspect(
        self,
        job_id: str,
        *,
        sheet_name: str,
        rowcount: int,
        columns: Sequence[Mapping[str, Any]],
        preview_rows: Sequence[Mapping[str, Any]],
    ) -> None:
        record = await self.repo.import_job(job_id, for_update=True)
        if record is None or record.status != "parsing":
            return
        record.status = "ready"
        record.progress = 100
        record.phase = "表格解析完成"
        record.sheet_name = sheet_name[:100]
        record.rowcount = rowcount
        record.columns = [dict(item) for item in columns]
        record.preview_rows = [dict(item) for item in preview_rows[:PREVIEW_ROWS]]

    async def fail(self, job_id: str, phase: str, error: str) -> None:
        """失败只改状态与原因，保留已解析的列与样例，改字段后可直接重提。"""
        record = await self.repo.import_job(job_id, for_update=True)
        if record is None or record.status not in {"parsing", "importing"}:
            return
        record.status = "failed"
        record.phase = phase
        record.error = error[:2000]

    async def complete(self, job_id: str, spec: NewDatasetSpec) -> ImportCompletion:
        record = await self.repo.import_job(job_id, for_update=True)
        if record is None or record.status != "importing":
            raise dataset_error("conflict", "导入任务状态已变化，未创建数据集")
        dataset = await DatasetService(self.db).create(record.workspace_id, record.owner_user_id, spec)
        object_key = record.object_key
        record.status = "completed"
        record.progress = 100
        record.phase = "数据集创建完成"
        record.dataset_id = dataset.id
        record.object_key = None
        record.result = {
            "id": dataset.id,
            "name": dataset.name,
            "kind": dataset.kind,
            "columns": [str(item["name"]) for item in spec.columns],
            "primary_key": dataset.primary_key,
            "version_no": 1,
            "rowcount": spec.row_count,
            "source": "upload",
        }
        await self.db.flush()
        return ImportCompletion(job=job_view(record), object_key=object_key)


# ====================================================================== 脚本


async def create_import_job(
    db: AsyncSession,
    workspace_id: int,
    user_id: int,
    job_id: str,
    filename: str,
    extension: str,
    file_size: int,
    object_key: str,
) -> DatasetImportJob:
    record = await DatasetImportService(db).create(
        workspace_id,
        user_id,
        job_id=job_id,
        filename=filename,
        extension=extension,
        file_size=file_size,
        object_key=object_key,
    )
    return job_view(record)


async def read_import_job(db: AsyncSession, workspace_id: int, user_id: int, job_id: str) -> DatasetImportJob:
    return job_view(await DatasetImportService(db).owned(workspace_id, user_id, job_id))


async def mark_import_dispatch_failed(db: AsyncSession, job_id: str) -> None:
    await DatasetImportService(db).dispatch_failed(job_id)


async def queue_import_commit(
    db: AsyncSession, workspace_id: int, user_id: int, job_id: str, request: CreateTableRequest
) -> DatasetImportJob:
    return job_view(await DatasetImportService(db).queue_commit(workspace_id, user_id, job_id, request))


async def begin_import_stage(db: AsyncSession, job_id: str, stage: str) -> ImportTicket | None:
    return await DatasetImportService(db).claim_stage(job_id, stage)


async def advance_import(db: AsyncSession, job_id: str, status: str, progress: int, phase: str) -> None:
    await DatasetImportService(db).advance(job_id, status, progress, phase)


async def finish_import_inspect(
    db: AsyncSession,
    job_id: str,
    sheet_name: str,
    rowcount: int,
    columns: list[dict[str, Any]],
    preview_rows: list[dict[str, Any]],
) -> None:
    await DatasetImportService(db).finish_inspect(
        job_id, sheet_name=sheet_name, rowcount=rowcount, columns=columns, preview_rows=preview_rows
    )


async def fail_import(db: AsyncSession, job_id: str, phase: str, error: str) -> None:
    await DatasetImportService(db).fail(job_id, phase, error)


async def complete_import(db: AsyncSession, job_id: str, spec: NewDatasetSpec) -> ImportCompletion:
    return await DatasetImportService(db).complete(job_id, spec)
