"""数据集行的纯逻辑：列类型推断、取值转换、主键身份、内容校验和、两版之间的行差异。

行在各处统一表示为 {列名: 文本或 None}：Parquet 和成品物理表都按文本存，读取时按列定义转换类型。
"""

import hashlib
import json
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

FIELD_TYPES = ("string", "integer", "float", "boolean", "timestamp", "json")
_TRUE = {"true", "1", "yes", "y", "是"}
_FALSE = {"false", "0", "no", "n", "否"}

type Row = dict[str, str | None]


def to_text(value: Any) -> str | None:
    """上传文件里的单元格转成文本；空串与 None 都视为缺失。"""
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    text = str(value)
    return text if text != "" else None


def _is_int(text: str) -> bool:
    try:
        int(text)
    except ValueError:
        return False
    return True


def _is_float(text: str) -> bool:
    try:
        float(text)
    except ValueError:
        return False
    return True


def _is_timestamp(text: str) -> bool:
    if len(text) < 8 or not text[:4].isdigit():
        return False
    try:
        datetime.fromisoformat(text)
    except ValueError:
        return False
    return True


def _is_json(text: str) -> bool:
    if not text or text[0] not in "[{":
        return False
    try:
        json.loads(text)
    except ValueError:
        return False
    return True


def infer_type(values: Iterable[str | None]) -> str:
    present = [value for value in values if value is not None]
    if not present:
        return "string"
    for name, check in (
        ("integer", _is_int),
        ("float", _is_float),
        ("boolean", lambda text: text.lower() in _TRUE | _FALSE),
        ("timestamp", _is_timestamp),
        ("json", _is_json),
    ):
        if all(check(value) for value in present):
            return name
    return "string"


def infer_columns(
    names: Sequence[str], rows: Sequence[Row], primary_key: Sequence[str]
) -> list[dict[str, Any]]:
    sample = rows[:2000]
    keys = set(primary_key)
    return [
        {
            "name": name,
            "display_name": name,
            "type": infer_type(row.get(name) for row in sample),
            "nullable": any(row.get(name) is None for row in rows),
            "is_primary_key": name in keys,
        }
        for name in names
    ]


def coerce(value: str | None, field_type: str) -> Any:
    """按列类型把文本还原成 JSON 值；转换失败时保留原文本，不丢数据。"""
    if value is None or value == "":
        return None
    try:
        if field_type == "integer":
            return int(value)
        if field_type == "float":
            return float(value)
        if field_type == "boolean":
            lowered = value.lower()
            if lowered in _TRUE:
                return True
            if lowered in _FALSE:
                return False
            return value
        if field_type == "json":
            return json.loads(value)
    except ValueError:
        return value
    return value


def typed_row(
    row: Mapping[str, str | None], columns: Sequence[Mapping[str, Any]]
) -> dict[str, Any]:
    types = {str(column["name"]): str(column.get("type") or "string") for column in columns}
    return {name: coerce(value, types.get(name, "string")) for name, value in row.items()}


def parse_primary_key(value: str | None) -> list[str]:
    return [item.strip() for item in (value or "").split(",") if item.strip()]


def version_primary_key(
    columns: Sequence[Mapping[str, Any]] | None, fallback: Sequence[str]
) -> tuple[str, ...]:
    """按版本列顺序还原联合主键。旧版缺少标记时，只沿用该版本仍包含的完整主键。"""
    if not columns:
        return tuple(fallback)
    if any("is_primary_key" in column for column in columns):
        return tuple(str(column["name"]) for column in columns if column.get("is_primary_key"))
    names = {column["name"] for column in columns}
    return tuple(fallback) if names.issuperset(fallback) else ()


def row_pk(row: Mapping[str, str | None], primary_key: Sequence[str]) -> str:
    """主键值：单主键是值本身，复合主键为紧凑 JSON 数组；没有主键时用整行内容（同参考 lake_store）。"""
    if not primary_key:
        return json.dumps(dict(row), ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    if len(primary_key) == 1:
        return row.get(primary_key[0]) or ""
    return json.dumps(
        [row.get(name) or "" for name in primary_key], ensure_ascii=False, separators=(",", ":")
    )


def checksum(columns: Sequence[str], rows: Sequence[Row]) -> str:
    digest = hashlib.sha256()
    digest.update(json.dumps(list(columns), ensure_ascii=False).encode("utf-8"))
    for row in rows:
        digest.update(b"\n")
        digest.update(
            json.dumps([row.get(name) for name in columns], ensure_ascii=False).encode("utf-8")
        )
    return digest.hexdigest()


def validate_primary_key(
    rows: Sequence[Row], primary_key: Sequence[str], columns: Sequence[str]
) -> list[str]:
    errors: list[str] = []
    missing = [name for name in primary_key if name not in columns]
    if missing:
        return [f"主键列不存在：{'、'.join(missing)}"]
    seen: set[str] = set()
    for index, row in enumerate(rows):
        if any(row.get(name) is None for name in primary_key):
            errors.append(f"第 {index + 1} 行主键为空")
        else:
            key = row_pk(row, primary_key)
            if key in seen:
                errors.append(f"第 {index + 1} 行主键 {key} 重复")
            seen.add(key)
        if len(errors) >= 20:
            break
    return errors


@dataclass(frozen=True)
class RowChange:
    row_pk: str
    change_type: str
    old_row: Row | None
    new_row: Row | None


def diff_rows(
    old_rows: Sequence[Row],
    new_rows: Sequence[Row],
    primary_key: Sequence[str],
    write_mode: str,
    *,
    previous_primary_key: Sequence[str] | None = None,
) -> list[RowChange]:
    """按写入方式算出相对旧版本的行差异：overwrite 会删除新数据里没有的行，其余方式不删。"""
    changes: list[RowChange] = []
    if (
        write_mode == "overwrite"
        and previous_primary_key is not None
        and tuple(previous_primary_key) != tuple(primary_key)
    ):
        # 换主键后即使值相同也无法判定为同一个对象，分别保留两版的行身份。
        for row in old_rows:
            changes.append(RowChange(row_pk(row, previous_primary_key), "deleted", dict(row), None))
        for row in new_rows:
            changes.append(RowChange(row_pk(row, primary_key), "added", None, dict(row)))
        return changes
    if write_mode == "overwrite" and not primary_key:
        # 无主键允许重复行，按每行出现次数逐一抵消。
        remaining: dict[str, list[Row]] = defaultdict(list)
        for row in old_rows:
            remaining[row_pk(row, ())].append(row)
        for row in new_rows:
            key = row_pk(row, ())
            if remaining.get(key):
                remaining[key].pop()
            else:
                changes.append(RowChange(key, "added", None, dict(row)))
        for key, rows in remaining.items():
            for row in rows:
                changes.append(RowChange(key, "deleted", dict(row), None))
        return changes

    old_by_pk = {row_pk(row, primary_key): row for row in old_rows}
    seen: set[str] = set()
    for row in new_rows:
        key = row_pk(row, primary_key)
        seen.add(key)
        old = old_by_pk.get(key)
        if old is None:
            changes.append(RowChange(key, "added", None, dict(row)))
        elif write_mode in {"append", "append_dedup"}:
            continue
        elif dict(old) != dict(row):
            changes.append(RowChange(key, "updated", dict(old), dict(row)))
    if write_mode == "overwrite":
        for key, old in old_by_pk.items():
            if key not in seen:
                changes.append(RowChange(key, "deleted", dict(old), None))
    return changes


def change_bytes(change: RowChange) -> bytes:
    """流式入湖与审核写回共用同一种变更摘要编码。"""
    return json.dumps(
        [change.row_pk, change.change_type, change.new_row],
        ensure_ascii=False,
        sort_keys=True,
    ).encode("utf-8")


def changes_checksum(changes: Sequence[RowChange]) -> str:
    digest = hashlib.sha256()
    for change in sorted(changes, key=lambda item: (item.row_pk, item.change_type)):
        digest.update(change_bytes(change))
    return digest.hexdigest()
