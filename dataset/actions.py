"""数据资产域的动作层：上传文件解析、Parquet 编解码、预览与字段的组装、出新版本的写锁编排。

pyarrow 与 openpyxl 只能在这里用（数据层 R1 只许 sqlalchemy 与 pydantic）。
"""

import csv
import io
import json
import logging
import os
import uuid
from collections.abc import Sequence
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from core.config import settings
from dataset import service as dataset_scripts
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
    DatasetOverviewItem,
    DatasetPreview,
    DatasetSchema,
    DatasetSchemaColumn,
    DatasetVersionItem,
)
from dataset.service import DatasetContent, NewDatasetSpec, dataset_error
from harness.app.uow_port import DetachedUnitOfWork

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
        rows=tuple(rows) if kind == "curated" else (),
        blob=encode_parquet(names, rows) if kind != "curated" else None,
        write_mode=write_mode,
    )


async def upload_dataset(
    uow: DetachedUnitOfWork,
    workspace_id: int,
    actor_user_id: int,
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
    return await uow.write(dataset_scripts.create_dataset, workspace_id, actor_user_id, spec)


async def upload_version(
    uow: DetachedUnitOfWork,
    workspace_id: int,
    dataset_id: int,
    *,
    filename: str,
    data: bytes,
) -> DatasetVersionItem:
    """持写锁出新版本：拿锁 → 事务外解析 → 写版本（同一事务释放锁）；失败时释放锁。"""
    owner = f"{os.getpid()}:{uuid.uuid4().hex[:16]}"
    grant = await uow.write(dataset_scripts.acquire_write_lock, workspace_id, dataset_id, owner)
    try:
        names, rows = parse_upload(filename, data)
        spec = _spec(
            name="",
            kind=grant.kind,
            primary_key=grant.primary_key,
            names=names,
            rows=rows,
        )
        return await uow.write(
            dataset_scripts.add_dataset_version, workspace_id, dataset_id, spec, owner
        )
    except BaseException:
        await uow.write(dataset_scripts.release_write_lock, dataset_id, owner)
        raise


async def preview_dataset(
    uow: DetachedUnitOfWork, workspace_id: int, dataset_id: int, offset: int, limit: int
) -> DatasetPreview:
    content = await uow.read(
        dataset_scripts.read_dataset_content, workspace_id, dataset_id, True, offset, limit
    )
    rows = content_rows(content, offset=offset, limit=limit)
    return DatasetPreview(
        dataset_id=content.dataset_id,
        dataset_name=content.name,
        version_no=content.version_no,
        total_rows=content_total(content),
        columns=[str(item["name"]) for item in content.columns],
        rows=[typed_row(row, content.columns) for row in rows],
    )


async def dataset_schema(
    uow: DetachedUnitOfWork, workspace_id: int, dataset_id: int
) -> DatasetSchema:
    content = await uow.read(
        dataset_scripts.read_dataset_content, workspace_id, dataset_id, False, 0, 5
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
