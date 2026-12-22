"""数据资产域的动作层：上传文件解析、Parquet 编解码、预览与字段的组装、出新版本的写锁编排，
以及人工数据集的导入派发与消费、在线编辑、声明主键、导出、分享与审批（docs/data-integration-design.html）。

pyarrow、openpyxl、cryptography 只能在动作层用（数据层 R1 只许 sqlalchemy 与 pydantic）。
"""

import asyncio
import base64
import csv
import hashlib
import io
import json
import logging
import os
import re
import secrets
import uuid
from collections.abc import Sequence
from pathlib import PurePath
from typing import Any
from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy.ext.asyncio import AsyncSession

from core import object_storage, task_queue
from core.config import settings
from core.errors import AgentException
from core.object_storage import ObjectStorageUnavailable
from core.storage_names import IMPORT_SOURCE
from core.task_queue import ConsumerSpec, TaskQueueUnavailable
from database.engine import AsyncSessionLocal
from dataset import curated as curated_scripts
from dataset import imports as import_scripts
from dataset import migrations as migration_scripts
from dataset import service as dataset_scripts
from dataset import sharing as share_scripts
from dataset.contract import (
    ContractError,
    RekeyForbidden,
    apply_edits,
    build_columns,
    check_primary_key,
    column_names,
    edit_count,
    infer_import_columns,
    normalize_upload,
    with_primary_key,
)
from dataset.files.actions import (
    TableParseError,
    export_csv,
    export_xlsx,
    read_table,
    require_header,
)
from dataset.imports import IMPORT_EXTENSIONS, PREVIEW_ROWS, ImportTicket
from dataset.migrations import MigrationTicket, manual_columns
from dataset.rows import (
    Row,
    checksum,
    infer_columns,
    parse_primary_key,
    to_text,
    typed_row,
    validate_primary_key,
)
from dataset.schemas import (
    ContractResult,
    CreatedTable,
    CreateShareRequest,
    CreateTableRequest,
    DatasetImportJob,
    DatasetMigrationJob,
    DatasetOverviewItem,
    DatasetPreview,
    DatasetSchema,
    DatasetSchemaColumn,
    PublicDataset,
    PublicShareView,
    ReviewChangeRequest,
    RowEditResult,
    RowEditsRequest,
    ShareChange,
    ShareCreated,
    ShareItem,
    UploadVersionResult,
)
from dataset.service import (
    DatasetContent,
    ManualSnapshot,
    NewDatasetSpec,
    contract_error,
    dataset_error,
)
from dataset.sharing import ShareSecretRow

logger = logging.getLogger(__name__)

_SUPPORTED = (".csv", ".xlsx", ".json")


# ------------------------------------------------------------------ 文件解析


def _from_csv(data: bytes) -> tuple[list[str], list[Row]]:
    text = data.decode("utf-8-sig")
    reader = csv.reader(io.StringIO(text))
    header = next(reader, None)
    if not header:
        return [], []
    names = [item.strip() for item in header]
    rows = [
        {
            name: to_text(values[index]) if index < len(values) else None
            for index, name in enumerate(names)
        }
        for values in reader
        if any(cell.strip() for cell in values)
    ]
    return names, rows


def _from_xlsx(data: bytes) -> tuple[list[str], list[Row]]:
    from openpyxl import load_workbook

    workbook = load_workbook(io.BytesIO(data), read_only=True, data_only=True)
    try:
        sheet = workbook.worksheets[0]
        iterator = sheet.iter_rows(values_only=True)
        header = next(iterator, None)
        if not header:
            return [], []
        names = [
            str(item).strip() if item is not None else f"column_{index + 1}"
            for index, item in enumerate(header)
        ]
        rows = []
        for values in iterator:
            if values is None or all(cell is None for cell in values):
                continue
            rows.append(
                {
                    name: to_text(values[index]) if index < len(values) else None
                    for index, name in enumerate(names)
                }
            )
        return names, rows
    finally:
        workbook.close()


def _from_json(data: bytes) -> tuple[list[str], list[Row]]:
    payload = json.loads(data.decode("utf-8-sig"))
    if isinstance(payload, dict):
        payload = payload.get("rows") or payload.get("data") or []
    if not isinstance(payload, list) or not all(isinstance(item, dict) for item in payload):
        raise dataset_error("validation_failed", "JSON 文件必须是对象数组，或带 rows 数组的对象")
    names: list[str] = []
    for item in payload:
        for key in item:
            if key not in names:
                names.append(str(key))
    rows = [{name: to_text(item.get(name)) for name in names} for item in payload]
    return names, rows


def parse_upload(filename: str, data: bytes) -> tuple[list[str], list[Row]]:
    suffix = os.path.splitext(filename.lower())[1]
    if suffix not in _SUPPORTED:
        raise dataset_error("validation_failed", "只支持 csv、xlsx、json 文件")
    if len(data) > settings.dataset_upload_max_bytes:
        raise dataset_error(
            "validation_failed",
            f"文件不能超过 {settings.dataset_upload_max_bytes // 1024 // 1024} MB",
        )
    try:
        names, rows = {".csv": _from_csv, ".xlsx": _from_xlsx, ".json": _from_json}[suffix](data)
    except UnicodeDecodeError as exc:
        raise dataset_error("validation_failed", "文件编码必须是 UTF-8") from exc
    except (ValueError, KeyError) as exc:
        raise dataset_error("validation_failed", f"文件解析失败：{type(exc).__name__}") from exc
    if not names:
        raise dataset_error("validation_failed", "文件没有表头")
    if len(set(names)) != len(names) or any(not name for name in names):
        raise dataset_error("validation_failed", "列名不能为空或重复")
    if len(rows) > settings.ontology_max_rows_per_dataset:
        raise dataset_error(
            "validation_failed", f"行数不能超过 {settings.ontology_max_rows_per_dataset}"
        )
    return names, rows


# ------------------------------------------------------------------ Parquet


def encode_parquet(names: Sequence[str], rows: Sequence[Row]) -> bytes:
    """全部列按可空字符串存：类型在列定义里，读取时再转换，往返不丢精度。"""
    table = pa.table(
        {name: pa.array([row.get(name) for row in rows], type=pa.string()) for name in names}
    )
    sink = io.BytesIO()
    pq.write_table(table, sink, compression="zstd")
    return sink.getvalue()


def decode_parquet(blob: bytes | None) -> list[Row]:
    if not blob:
        return []
    table = pq.read_table(io.BytesIO(blob))
    columns = table.column_names
    data = {name: table.column(name).to_pylist() for name in columns}
    return [
        {name: (None if data[name][index] is None else str(data[name][index])) for name in columns}
        for index in range(table.num_rows)
    ]


def content_rows(
    content: DatasetContent, *, offset: int = 0, limit: int | None = None
) -> list[Row]:
    """取一版数据的行：成品数据集脚本已分好页，人工数据集在这里解码再切片。"""
    if content.rows is not None:
        return list(content.rows)
    rows = decode_parquet(content.blob)
    end = offset + limit if limit is not None else None
    return rows[offset:end]


def content_total(content: DatasetContent) -> int:
    return content.total_rows if content.rows is not None else content.row_count


# ------------------------------------------------------------------ 编排


def _spec(
    *,
    name: str,
    kind: str,
    primary_key: Sequence[str],
    names: Sequence[str],
    rows: Sequence[Row],
    write_mode: str = "upsert",
) -> NewDatasetSpec:
    errors = validate_primary_key(rows, primary_key, names) if primary_key else []
    if errors:
        raise dataset_error("validation_failed", "主键校验失败", {"errors": errors})
    columns = infer_columns(names, rows, primary_key)
    return NewDatasetSpec(
        name=name,
        kind=kind,
        primary_key=tuple(primary_key),
        columns=tuple(columns),
        checksum=checksum(names, rows),
        row_count=len(rows),
        blob=encode_parquet(names, rows),
        write_mode=write_mode,
    )


async def upload_dataset(db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    *,
    filename: str,
    data: bytes,
    name: str,
    kind: str,
    primary_key: str,
    write_mode: str,
) -> DatasetOverviewItem:
    names, rows = parse_upload(filename, data)
    spec = _spec(
        name=name.strip() or os.path.splitext(filename)[0],
        kind=kind,
        primary_key=parse_primary_key(primary_key),
        names=names,
        rows=rows,
        write_mode=write_mode,
    )
    return await dataset_scripts.create_dataset(db, workspace_id, actor_user_id, spec)


async def preview_dataset(db: AsyncSession,
    workspace_id: UUID, dataset_id: UUID, offset: int, limit: int
) -> DatasetPreview:
    content = await dataset_scripts.read_dataset_content(
        db, workspace_id, dataset_id, True, offset, limit
    )
    rows = content_rows(content, offset=offset, limit=limit)
    return DatasetPreview(
        dataset_id=content.dataset_id,
        dataset_name=content.name,
        version_no=content.version_no,
        total_rows=content_total(content),
        columns=[str(item["name"]) for item in content.columns],
        rows=[typed_row(row, content.columns) for row in rows],
        offset=offset,
        limit=limit,
    )


async def dataset_schema(db: AsyncSession,
    workspace_id: UUID, dataset_id: UUID
) -> DatasetSchema:
    content = await dataset_scripts.read_dataset_content(
        db, workspace_id, dataset_id, False, 0, 5
    )
    rows = [typed_row(row, content.columns) for row in content_rows(content, offset=0, limit=5)]
    keys = set(content.primary_key)
    columns: list[DatasetSchemaColumn] = []
    for column in content.columns:
        name = str(column["name"])
        samples: list[Any] = []
        for row in rows:
            value = row.get(name)
            if value is not None and value not in samples:
                samples.append(value)
        display = str(column.get("display_name") or name)
        columns.append(
            DatasetSchemaColumn(
                name=name,
                display_name=display,
                display_name_configured=display != name,
                type=str(column.get("type") or "string"),
                nullable=bool(column.get("nullable", True)),
                is_primary_key=name in keys,
                sample_values=samples,
            )
        )
    return DatasetSchema(dataset_id=content.dataset_id, columns=columns)


# ====================================================================== 人工数据集（D1）

_IMPORT_TOPIC = "dataset.import"
_MIGRATE_TOPIC = "dataset.migrate"
_UPLOAD_EXTENSIONS = ("csv", "xlsx", "xls", "json")
_PUBLIC_EDIT_LIMIT = 1000
_UNSAFE_FILENAME = re.compile(r'[\\/:*?"<>|]')


def _owner() -> str:
    return f"{os.getpid()}:{uuid.uuid4().hex[:16]}"


def _extension(filename: str) -> str:
    name = PurePath(filename or "").name
    return name.rsplit(".", 1)[-1].lower() if "." in name else ""


def _manual_spec(snapshot: ManualSnapshot, rows: Sequence[Row]) -> NewDatasetSpec:
    names = column_names(snapshot.columns)
    return NewDatasetSpec(
        name=snapshot.name,
        kind="raw",
        primary_key=snapshot.primary_key,
        columns=snapshot.columns,
        checksum=checksum(names, rows),
        row_count=len(rows),
        blob=encode_parquet(names, rows),
    )


async def _release(db: AsyncSession, dataset_id: UUID, owner: str) -> None:
    await dataset_scripts.release_write_lock(db, dataset_id, owner)


# ------------------------------------------------------------------ 导入


async def _dispatch_import(
    db: AsyncSession, job_id: UUID, kind: str, *, attempt: str = "initial"
) -> None:
    """提交之后派发；派发失败把任务置为失败并返回 503（同参考）。"""
    await db.commit()
    try:
        await task_queue.publish(
            _IMPORT_TOPIC,
            {"job_id": str(job_id), "kind": kind},
            f"{_IMPORT_TOPIC}:{job_id}:{kind}:{attempt}",
        )
    except TaskQueueUnavailable as exc:
        await import_scripts.mark_import_dispatch_failed(db, job_id)
        await db.commit()
        raise dataset_error(
            "task_queue_unavailable", "后台任务通道不可用，数据集导入任务未投递"
        ) from exc


async def start_import(db: AsyncSession,
    workspace_id: UUID, user_id: UUID, *, filename: str, data: bytes
) -> DatasetImportJob:
    extension = _extension(filename)
    if extension not in IMPORT_EXTENSIONS:
        raise dataset_error("validation_failed", "在线新建表格仅支持 CSV、XLSX 或 XLS 文件")
    job_id = uuid.uuid7()
    key = IMPORT_SOURCE.pattern.format(job_id=job_id, extension=extension)
    try:
        await object_storage.put_object(key, data)
    except ObjectStorageUnavailable as exc:
        raise dataset_error(
            "object_storage_unavailable", "对象存储不可用，数据集导入任务未创建"
        ) from exc
    job = await import_scripts.create_import_job(
        db,
        workspace_id,
        user_id,
        job_id,
        PurePath(filename).name or f"upload.{extension}",
        extension,
        len(data),
        key,
    )
    await _dispatch_import(db, job_id, "inspect")
    return job


async def commit_import(db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    job_id: UUID,
    request: CreateTableRequest,
) -> DatasetImportJob:
    job = await import_scripts.queue_import_commit(
        db, workspace_id, user_id, job_id, request
    )
    # 允许用户修改字段后重新提交，每次合法提交都有独立的去重键。
    await _dispatch_import(db, job_id, "commit", attempt=str(uuid.uuid7()))
    return job


async def _inspect(db: AsyncSession, ticket: ImportTicket) -> None:
    job_id = ticket.job_id
    try:
        data = await object_storage.get_object(ticket.object_key)
        await import_scripts.advance_import(db, job_id, "parsing", 35, "正在解析全部数据行")
        table = await asyncio.to_thread(read_table, data)
        require_header(table)
        await import_scripts.advance_import(
            db, job_id, "parsing", 85, "正在识别字段与生成预览"
        )
        columns = infer_import_columns(table.header, table.rows)
        preview = [
            {name: row.get(name) for name in table.header} for row in table.rows[:PREVIEW_ROWS]
        ]
    except TableParseError as exc:
        await import_scripts.fail_import(db, job_id, "表格解析失败", str(exc))
        return
    except ObjectStorageUnavailable:
        await import_scripts.fail_import(
            db, job_id, "表格解析失败", "对象存储不可用，请稍后重新上传"
        )
        return
    await import_scripts.finish_import_inspect(
        db,
        job_id,
        table.sheet_name,
        len(table.rows),
        columns,
        preview,
    )


async def _commit(db: AsyncSession, ticket: ImportTicket) -> None:
    job_id = ticket.job_id
    try:
        request = CreateTableRequest.model_validate(ticket.request or {})
        name, columns, primary_key = build_columns(
            request.name,
            [item.model_dump() for item in request.columns],
            request.primary_key,
            origin="upload",
        )
        data = await object_storage.get_object(ticket.object_key)
        await import_scripts.advance_import(
            db, job_id, "importing", 40, "正在解析并校验全部数据"
        )
        table = await asyncio.to_thread(read_table, data)
        require_header(table)
        rows = normalize_upload(
            name,
            columns,
            primary_key,
            table.header,
            table.rows,
            scope="上传数据",
            allow_field_keys=False,
        )
        await import_scripts.advance_import(
            db, job_id, "importing", 75, "数据校验通过，正在创建数据集"
        )
        names = column_names(columns)
        blob = await asyncio.to_thread(encode_parquet, names, rows)
        spec = NewDatasetSpec(
            name=name,
            kind="raw",
            primary_key=primary_key,
            columns=tuple(columns),
            checksum=checksum(names, rows),
            row_count=len(rows),
            blob=blob,
            source="upload",
        )
        await import_scripts.advance_import(
            db, job_id, "importing", 90, "正在保存数据集首个版本"
        )
        completion = await import_scripts.complete_import(db, job_id, spec)
    except (ContractError, TableParseError) as exc:
        await import_scripts.fail_import(db, job_id, "数据集创建失败", str(exc))
        return
    except AgentException as exc:
        await import_scripts.fail_import(db, job_id, "数据集创建失败", exc.message)
        return
    except ObjectStorageUnavailable:
        await import_scripts.fail_import(
            db, job_id, "数据集创建失败", "对象存储不可用，请稍后重试"
        )
        return
    if completion.object_key:
        try:
            await object_storage.remove_object(completion.object_key)
        except ObjectStorageUnavailable:
            logger.warning("导入完成后清理原始文件失败，任务 ID=%s", job_id)


async def handle_import_message(db: AsyncSession, payload: dict[str, Any]) -> None:
    """消费 dataset.import：先认领阶段（状态不对说明已处理或被重投，直接确认），再解析或建数据集。"""
    try:
        job_id = UUID(payload["job_id"])
    except (KeyError, ValueError, AttributeError, TypeError):
        logger.error("数据集任务消息中的 job_id 无效，已丢弃")
        return
    kind = str(payload.get("kind") or "")
    if kind not in {"inspect", "commit"}:
        logger.error("未知的数据集导入任务类型，已丢弃：%r", kind)
        return
    ticket = await import_scripts.begin_import_stage(db, job_id, kind)
    if ticket is None:
        return
    try:
        if kind == "inspect":
            await _inspect(db, ticket)
        else:
            await _commit(db, ticket)
    except Exception as exc:
        logger.exception("数据集导入任务处理失败，任务 ID=%s，阶段=%s", job_id, kind)
        phase = "表格解析失败" if kind == "inspect" else "数据集创建失败"
        await import_scripts.fail_import(
            db, job_id, phase, f"后台处理异常：{type(exc).__name__}"
        )


def dataset_consumers() -> list[ConsumerSpec]:
    """组装导入与迁移消费者，提交完成才允许确认消息。"""

    async def on_import(payload: dict[str, Any]) -> None:
        async with AsyncSessionLocal() as db:
            try:
                await handle_import_message(db, payload)
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    async def on_migrate(payload: dict[str, Any]) -> None:
        async with AsyncSessionLocal() as db:
            try:
                await handle_migration_message(db, payload)
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    return [
        ConsumerSpec(name=_IMPORT_TOPIC, durable="agentos-dataset-import", handler=on_import),
        ConsumerSpec(name=_MIGRATE_TOPIC, durable="agentos-dataset-migrate", handler=on_migrate),
    ]


# ------------------------------------------------------------------ 维护


async def create_table(db: AsyncSession,
    workspace_id: UUID, user_id: UUID, request: CreateTableRequest
) -> CreatedTable:
    try:
        name, columns, primary_key = build_columns(
            request.name,
            [item.model_dump() for item in request.columns],
            request.primary_key,
            origin="manual",
        )
    except ContractError as exc:
        raise contract_error(exc) from exc
    names = column_names(columns)
    spec = NewDatasetSpec(
        name=name,
        kind="raw",
        primary_key=primary_key,
        columns=tuple(columns),
        checksum=checksum(names, []),
        row_count=0,
        blob=encode_parquet(names, []),
        source="manual",
    )
    item = await dataset_scripts.create_dataset(db, workspace_id, user_id, spec)
    return CreatedTable(
        id=item.id,
        name=item.name,
        kind=item.kind,
        columns=names,
        primary_key=item.primary_key,
        version_no=1,
        rowcount=0,
        source="manual",
    )


async def upload_manual_version(db: AsyncSession,
    workspace_id: UUID, dataset_id: UUID, *, filename: str, data: bytes
) -> UploadVersionResult:
    """持写锁出新版本：表头须与原始表头或字段标识一致，按字段契约校验后写 Parquet。"""
    owner = _owner()
    await dataset_scripts.acquire_manual_write_lock(
        db, workspace_id, dataset_id, owner, "手动上传"
    )
    try:
        if _extension(filename) not in _UPLOAD_EXTENSIONS:
            raise dataset_error(
                "validation_failed",
                "已定义字段契约的数据集只支持上传 CSV、XLSX、XLS 或 JSON 数据文件",
            )
        snapshot = await dataset_scripts.read_manual_snapshot(
            db, workspace_id, dataset_id, "手动上传", False, False
        )
        try:
            table = await asyncio.to_thread(read_table, data)
            require_header(table)
        except TableParseError as exc:
            raise dataset_error(
                "validation_failed", f"文件解析失败，无法校验数据契约：{exc}"
            ) from exc
        rows = normalize_upload(
            snapshot.name,
            snapshot.columns,
            snapshot.primary_key,
            table.header,
            table.rows,
            scope="上传的新版本",
            allow_field_keys=True,
        )
        spec = await asyncio.to_thread(_manual_spec, snapshot, rows)
        return await dataset_scripts.add_manual_upload_version(
            db,
            workspace_id,
            dataset_id,
            spec,
            owner,
            snapshot.version_no,
        )
    except ContractError as exc:
        await _release(db, dataset_id, owner)
        raise contract_error(exc) from exc
    except BaseException:
        await _release(db, dataset_id, owner)
        raise


async def _edited_version(
    snapshot: ManualSnapshot, edits: dict[str, Any]
) -> tuple[NewDatasetSpec, tuple[int, int, int]]:
    rows = await asyncio.to_thread(decode_parquet, snapshot.blob)
    try:
        result = apply_edits(
            snapshot.name,
            snapshot.columns,
            snapshot.primary_key,
            rows,
            edits,
            mapped_object_count=snapshot.mapped_object_count,
        )
    except RekeyForbidden as exc:
        raise dataset_error("mapped_primary_key_rekey_forbidden", str(exc)) from exc
    except ContractError as exc:
        raise contract_error(exc) from exc
    spec = await asyncio.to_thread(_manual_spec, snapshot, result.rows)
    return spec, (result.updated, result.inserted, result.deleted)


async def edit_rows(db: AsyncSession,
    workspace_id: UUID, dataset_id: UUID, request: RowEditsRequest
) -> RowEditResult:
    edits = request.model_dump()
    if edit_count(edits) == 0:
        raise dataset_error("validation_failed", "没有任何修改")
    owner = _owner()
    await dataset_scripts.acquire_manual_write_lock(
        db, workspace_id, dataset_id, owner, "在线编辑"
    )
    try:
        snapshot = await dataset_scripts.read_manual_snapshot(
            db, workspace_id, dataset_id, "在线编辑", True
        )
        if request.base_version_no != snapshot.version_no:
            raise dataset_error(
                "conflict",
                f"数据已更新到 v{snapshot.version_no}（你正在编辑的是 v{request.base_version_no}），"
                "请刷新后重新修改",
                {"current_version_no": snapshot.version_no},
            )
        spec, counts = await _edited_version(snapshot, edits)
        return await dataset_scripts.add_edited_version(
            db,
            workspace_id,
            dataset_id,
            spec,
            owner,
            snapshot.version_no,
            counts,
        )
    except BaseException:
        await _release(db, dataset_id, owner)
        raise


async def declare_primary_key(db: AsyncSession,
    workspace_id: UUID, dataset_id: UUID, primary_key: str
) -> ContractResult:
    keys = tuple(parse_primary_key(primary_key))
    if not keys:
        raise dataset_error("validation_failed", "主键不能为空（支持逗号分隔的复合主键）")
    snapshot = await dataset_scripts.read_manual_snapshot(
        db, workspace_id, dataset_id, "主键契约声明", False
    )
    rows = await asyncio.to_thread(decode_parquet, snapshot.blob)
    names = column_names(snapshot.columns)
    if rows:
        try:
            check_primary_key(snapshot.name, rows, keys, names, "现有数据")
        except ContractError as exc:
            raise contract_error(exc) from exc
    else:
        missing = [key for key in keys if key not in names]
        if missing:
            raise dataset_error(
                "validation_failed",
                f"空数据集也必须先声明包含主键的列结构；当前缺少主键列 {missing}",
            )
    return await dataset_scripts.declare_primary_key(
        db,
        workspace_id,
        dataset_id,
        keys,
        snapshot.version_id,
        len(rows),
        with_primary_key(snapshot.columns, keys),
    )


async def export_dataset(db: AsyncSession,
    workspace_id: UUID, dataset_id: UUID, fmt: str
) -> tuple[bytes, str, str]:
    """导出最新版本：返回 (内容, 文件名, media type)。"""
    snapshot = await dataset_scripts.read_manual_snapshot(
        db, workspace_id, dataset_id, "导出", False
    )
    names = column_names(snapshot.columns)
    rows = await asyncio.to_thread(decode_parquet, snapshot.blob)
    safe = _UNSAFE_FILENAME.sub("", snapshot.name).strip() or "人工数据集"
    if fmt == "xlsx":
        content = await asyncio.to_thread(export_xlsx, names, rows)
        return (
            content,
            f"{safe}.xlsx",
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        )
    return export_csv(names, rows), f"{safe}.csv", "text/csv; charset=utf-8"


# ------------------------------------------------------------------ 分享


def share_cipher() -> Any:
    """Fernet 密钥由 JWT 密钥派生（docs/data-integration-design.html I6）。"""
    from cryptography.fernet import Fernet

    digest = hashlib.sha256(f"dataset-share:{settings.jwt_secret_key}".encode()).digest()
    return Fernet(base64.urlsafe_b64encode(digest))


def token_hash(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _reveal(cipher: Any, row: ShareSecretRow) -> str | None:
    """解密回显令牌；密钥轮换或密文损坏时返回 None，前端提示停用重建。"""
    if not row.token_encrypted:
        return None
    try:
        token = cipher.decrypt(row.token_encrypted.encode("ascii")).decode("utf-8")
    except Exception:  # noqa: BLE001  InvalidToken 与编码错误同样处理
        return None
    return token if secrets.compare_digest(token_hash(token), row.token_hash) else None


async def create_share(db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    dataset_id: UUID,
    request: CreateShareRequest,
) -> ShareCreated:
    token = secrets.token_urlsafe(32)
    encrypted = share_cipher().encrypt(token.encode("utf-8")).decode("ascii")
    created = await share_scripts.create_share(
        db,
        workspace_id,
        user_id,
        dataset_id,
        request,
        token_hash(token),
        encrypted,
    )
    return ShareCreated(
        id=created.id,
        token=token,
        permission=created.permission,
        dataset_name=created.dataset_name,
        expires_at=created.expires_at,
    )


async def list_shares(db: AsyncSession,
    workspace_id: UUID, user_id: UUID, dataset_id: UUID
) -> list[ShareItem]:
    rows = await share_scripts.read_share_secrets(db, workspace_id, user_id, dataset_id)
    cipher = share_cipher()
    return [
        ShareItem(
            id=row.id,
            token=_reveal(cipher, row),
            permission=row.permission,
            label=row.label,
            expires_at=row.expires_at,
            revoked_at=row.revoked_at,
            created_at=row.created_at,
        )
        for row in rows
    ]


async def review_change(db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    change_id: UUID,
    request: ReviewChangeRequest,
) -> ShareChange:
    decision = request.decision.strip().lower()
    if decision not in {"approve", "reject"}:
        raise dataset_error("validation_failed", "decision 仅支持 approve 或 reject")
    if decision == "reject":
        if not request.comment.strip():
            raise dataset_error("validation_failed", "驳回时必须填写具体原因")
        return await share_scripts.reject_share_change(
            db, workspace_id, user_id, change_id, request.comment
        )
    ticket = await share_scripts.read_review_ticket(db, workspace_id, change_id)
    owner = _owner()
    await dataset_scripts.acquire_manual_write_lock(
        db,
        workspace_id,
        ticket.dataset_id,
        owner,
        "分享维护",
    )
    try:
        snapshot = await dataset_scripts.read_manual_snapshot(
            db,
            workspace_id,
            ticket.dataset_id,
            "分享维护",
            True,
        )
        if snapshot.version_no != ticket.base_version_no:
            raise dataset_error(
                "manual_share_base_version_conflict",
                f"该数据集已更新到 v{snapshot.version_no}，外部修改基于 v{ticket.base_version_no}。"
                "为避免覆盖新数据，请驳回并让维护者刷新后重新提交。",
                {"current_version_no": snapshot.version_no},
            )
        spec, _ = await _edited_version(snapshot, ticket.edits)
        return await share_scripts.approve_share_change(
            db,
            workspace_id,
            user_id,
            change_id,
            request.comment,
            spec,
            owner,
        )
    except BaseException:
        await _release(db, ticket.dataset_id, owner)
        raise


# ------------------------------------------------------------------ 公开端


async def public_view(db: AsyncSession,
    token: str, offset: int, limit: int
) -> PublicShareView:
    context = await share_scripts.read_public_context(db, token_hash(token))
    snapshot = context.snapshot
    rows = await asyncio.to_thread(decode_parquet, snapshot.blob)
    keys = set(snapshot.primary_key)
    return PublicShareView(
        dataset=PublicDataset(
            id=snapshot.dataset_id,
            name=snapshot.name,
            version_no=snapshot.version_no,
            total_rows=len(rows),
            columns=column_names(snapshot.columns),
            column_types={
                str(item["name"]): str(item.get("type") or "string") for item in snapshot.columns
            },
            column_meta={
                str(item["name"]): {
                    "display_name": str(item.get("display_name") or item["name"]),
                    "nullable": False if item["name"] in keys else bool(item.get("nullable", True)),
                }
                for item in snapshot.columns
            },
            primary_key=",".join(snapshot.primary_key),
            rows=[dict(row) for row in rows[offset : offset + limit]],
        ),
        share=context.share,
        changes=list(context.changes),
    )


async def public_submit(db: AsyncSession,
    token: str, request: RowEditsRequest
) -> ShareChange:
    hashed = token_hash(token)
    context = await share_scripts.read_public_context(db, hashed)
    if context.share.permission != "edit":
        raise dataset_error("dataset_permission_denied", "该分享链接仅支持查看，不能提交修改")
    edits = request.model_dump()
    count = edit_count(edits)
    if count == 0:
        raise dataset_error("validation_failed", "没有任何修改")
    if count > _PUBLIC_EDIT_LIMIT:
        raise dataset_error("validation_failed", "单次最多提交 1000 行修改，请分批维护")
    snapshot = context.snapshot
    if request.base_version_no != snapshot.version_no:
        raise dataset_error(
            "conflict",
            f"数据已更新到 v{snapshot.version_no}，请刷新页面后重新修改",
            {"current_version_no": snapshot.version_no},
        )
    if context.has_pending:
        raise dataset_error("conflict", "已有一份修改正在审批，请等待审批完成后再提交")
    rows = await asyncio.to_thread(decode_parquet, snapshot.blob)
    try:
        result = apply_edits(
            snapshot.name,
            snapshot.columns,
            snapshot.primary_key,
            rows,
            edits,
            mapped_object_count=snapshot.mapped_object_count,
        )
    except RekeyForbidden as exc:
        raise dataset_error("mapped_primary_key_rekey_forbidden", str(exc)) from exc
    except ContractError as exc:
        raise contract_error(exc) from exc
    summary = {
        "updated": result.updated,
        "inserted": result.inserted,
        "deleted": result.deleted,
        "result_rows": len(result.rows),
    }
    return await share_scripts.submit_share_change(db, hashed, edits, summary)



# ====================================================================== 成品数据集（D2）


async def export_curated(db: AsyncSession,
    workspace_id: UUID, dataset_id: UUID, fmt: str
) -> tuple[bytes, str, str]:
    """导出最新已批准版本：返回 (内容, 文件名, media type)。"""
    name, columns, rows = await curated_scripts.read_curated_export(db, workspace_id, dataset_id)
    safe = _UNSAFE_FILENAME.sub("", name).strip() or "成品数据集"
    if fmt == "xlsx":
        content = await asyncio.to_thread(export_xlsx, columns, rows)
        return (
            content,
            f"{safe}.xlsx",
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        )
    return export_csv(columns, rows), f"{safe}.csv", "text/csv; charset=utf-8"


async def submit_migration(db: AsyncSession,
    workspace_id: UUID, user_id: UUID, dataset_id: UUID
) -> DatasetMigrationJob:
    """提交之后派发；派发失败把任务置为失败并返回 503（同参考）。"""
    job = await migration_scripts.submit_migration(db, workspace_id, user_id, dataset_id)
    await db.commit()
    try:
        await task_queue.publish(
            _MIGRATE_TOPIC,
            {"job_id": str(job.job_id)},
            f"{_MIGRATE_TOPIC}:{job.job_id}",
        )
    except TaskQueueUnavailable as exc:
        await migration_scripts.mark_migration_dispatch_failed(db, job.job_id)
        await db.commit()
        raise dataset_error(
            "task_queue_unavailable", "后台任务通道不可用，迁移任务未投递"
        ) from exc
    dispatched = await migration_scripts.mark_migration_dispatched(db, job.job_id)
    return dispatched or job


async def _migrate(db: AsyncSession, ticket: MigrationTicket) -> None:
    job_id = ticket.job_id
    source = await migration_scripts.read_migration_source(db, ticket)
    await migration_scripts.advance_migration(db, job_id, 70, "正在转换字段结构")
    columns = manual_columns(source.columns, source.primary_key)
    names = column_names(columns)
    rows = [{name: row.get(name) for name in names} for row in source.rows]
    await migration_scripts.advance_migration(db, job_id, 80, "正在序列化副本数据")
    blob = await asyncio.to_thread(encode_parquet, names, rows)
    spec = NewDatasetSpec(
        name="",
        kind="raw",
        primary_key=source.primary_key,
        columns=tuple(columns),
        checksum=checksum(names, rows),
        row_count=len(rows),
        blob=blob,
        source="upload",
    )
    await migration_scripts.advance_migration(db, job_id, 90, "正在创建人工数据集首个版本")
    await migration_scripts.complete_migration(db, job_id, spec)


async def handle_migration_message(db: AsyncSession, payload: dict[str, Any]) -> None:
    """消费 dataset.migrate：认领后读最新已批准版本、建副本；失败写进任务，不重投。"""
    try:
        job_id = UUID(payload["job_id"])
    except (KeyError, ValueError, AttributeError, TypeError):
        logger.error("数据集任务消息中的 job_id 无效，已丢弃")
        return
    ticket = await migration_scripts.claim_migration(db, job_id)
    if ticket is None:
        return
    try:
        await _migrate(db, ticket)
    except AgentException as exc:
        await migration_scripts.fail_migration(db, job_id, exc.message)
    except Exception as exc:
        logger.exception("迁移任务处理失败，任务 ID=%s", job_id)
        await migration_scripts.fail_migration(
            db, job_id, str(exc) or type(exc).__name__
        )
