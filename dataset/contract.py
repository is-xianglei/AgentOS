"""人工数据集字段契约的纯逻辑(docs/data-integration-design.html「字段契约」)。

照参考 manual_contract.py、lake_gate.py、edit_service.py 的规则与报错原文:建表时的字段契约校验、
取值类型校验、表头匹配、非空与主键校验、在线编辑的应用、导入时的类型推断。
行统一为 {列名: 文本或 None}(dataset/rows.py);报错里的列表与字典照参考用 Python repr。
"""

import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from dataset.rows import FIELD_TYPES, Row, parse_primary_key, to_text

FIELD_KEY_RE = re.compile(r"^[a-z][a-z0-9_]*$")
TYPE_LABELS = {
    "string": "文本",
    "integer": "整数",
    "float": "小数",
    "boolean": "布尔",
    "timestamp": "时间",
    "json": "JSON",
}
_BOOLEAN_TEXT = {"true", "false", "yes", "no", "1", "0"}
_DATE_PATTERNS = (
    re.compile(r"\d{4}[-/]\d{1,2}[-/]\d{1,2}"),
    re.compile(r"\d{1,2}[-/]\d{1,2}[-/]\d{4}"),
    re.compile(r"\d{8}$"),
    re.compile(r"\d{4}[-/]\d{2}[-/]\d{2}[T ]\d{2}:\d{2}"),
)
_INFER_SAMPLE = 50
_TYPE_PROBLEMS_SHOWN = 5


class ContractError(ValueError):
    """字段契约或数据校验未通过,消息是给用户看的中文原文。"""


class RekeyForbidden(ContractError):
    """被本体映射绑定的数据集修改了主键值。"""

    def __init__(self, mapped_count: int, changed: Sequence[str]):
        super().__init__(
            f"该数据集已被 {mapped_count} 条本体映射绑定，不能直接修改主键列 "
            f"{list(changed)}。请先解除映射，或使用可迁移下游实例与关系的显式 re-key 流程。"
        )


@dataclass(frozen=True)
class EditResult:
    rows: list[Row]
    updated: int
    inserted: int
    deleted: int


def _blank(value: Any) -> bool:
    return value is None or (isinstance(value, str) and value.strip() == "")


def column_names(columns: Sequence[Mapping[str, Any]]) -> list[str]:
    return [str(item["name"]) for item in columns]


def source_keys(columns: Sequence[Mapping[str, Any]]) -> list[str]:
    """原始表头;旧数据没有 source_key 时按字段标识处理。"""
    return [str(item.get("source_key") or item["name"]) for item in columns]


# ------------------------------------------------------------------ 建表


def build_columns(
    name: str,
    columns: Sequence[Mapping[str, Any]],
    primary_key: str,
    *,
    origin: str,
) -> tuple[str, list[dict[str, Any]], tuple[str, ...]]:
    """校验建表请求的字段契约,返回规范化后的(名称, 列定义, 主键)。origin 为 upload 或 manual。"""
    title = (name or "").strip()
    if not title:
        raise ContractError("表格名称不能为空")
    if len(title) > 200:
        raise ContractError("表格名称过长（最多 200 字）")
    present = [item for item in columns if str(item.get("name") or "").strip()]
    provided = [bool(str(item.get("source_key") or "").strip()) for item in present]
    if any(provided) and not all(provided):
        raise ContractError("字段契约中的原始表头必须为每一列完整提供")
    keys = {item.strip() for item in parse_primary_key(primary_key)}
    result: list[dict[str, Any]] = []
    seen_keys: set[str] = set()
    seen_sources: set[str] = set()
    for item in present:
        key = str(item["name"]).strip()
        if not FIELD_KEY_RE.match(key):
            raise ContractError(
                f"字段标识「{key}」不合法：必须以小写字母开头，且只能包含小写字母、数字和下划线"
            )
        if key in seen_keys:
            raise ContractError(f"字段标识「{key}」重复，请修改后重试")
        seen_keys.add(key)
        source = str(item.get("source_key") or "").strip() or key
        if origin != "upload" and source != key:
            raise ContractError("空表字段的原始表头必须与字段标识一致")
        if source in seen_sources:
            raise ContractError(f"原始表头「{source}」重复，请修改源文件后重试")
        seen_sources.add(source)
        raw_type = str(item.get("type") or "string")
        field_type = raw_type.strip().lower()
        if field_type not in FIELD_TYPES:
            raise ContractError(
                f"列「{key}」的数据类型「{raw_type}」不受支持；可选类型：{', '.join(FIELD_TYPES)}"
            )
        display = str(item.get("display_name") or "").strip()
        if not display:
            display = source if origin == "upload" else key
        is_key = key in keys
        result.append(
            {
                "name": key,
                "display_name": display,
                "source_key": source,
                "type": field_type,
                "nullable": False if is_key else bool(item.get("nullable", True)),
                "is_primary_key": is_key,
            }
        )
    if not result:
        raise ContractError("至少需要定义一列（空白列名会被忽略）")
    ordered_keys = tuple(parse_primary_key(primary_key))
    unknown = [key for key in ordered_keys if key not in seen_keys]
    if unknown:
        raise ContractError(f"主键列 {unknown} 不在列定义中")
    return title, result, ordered_keys


def with_primary_key(
    columns: Sequence[Mapping[str, Any]], primary_key: Sequence[str]
) -> list[dict[str, Any]]:
    """声明主键后的列定义:主键列不可为空;旧主键列的非空约束不恢复(同参考)。"""
    keys = set(primary_key)
    result = []
    for item in columns:
        column = dict(item)
        column["is_primary_key"] = column["name"] in keys
        if column["name"] in keys:
            column["nullable"] = False
        result.append(column)
    return result


# ------------------------------------------------------------------ 取值校验


def _is_timestamp(text: str) -> bool:
    return any(pattern.match(text) for pattern in _DATE_PATTERNS)


def _is_int(text: str) -> bool:
    try:
        int(text.replace(",", ""))
    except ValueError:
        return False
    return True


def _is_float(text: str) -> bool:
    try:
        float(text.replace(",", ""))
    except ValueError:
        return False
    return True


def cell_type_ok(value: str | None, field_type: str) -> bool:
    """照参考 _cell_type_ok:空值放行;只校验不转换。"""
    if _blank(value):
        return True
    text = str(value).strip()
    if field_type == "integer":
        return _is_int(text)
    if field_type == "float":
        return _is_float(text)
    if field_type == "boolean":
        return text.lower() in _BOOLEAN_TEXT
    if field_type == "timestamp":
        return _is_timestamp(text)
    if field_type == "json":
        try:
            json.loads(text)
        except ValueError:
            return False
        return True
    return True


def check_types(
    dataset_name: str, columns: Sequence[Mapping[str, Any]], rows: Sequence[Row]
) -> None:
    problems: list[str] = []
    typed = [(str(item["name"]), str(item.get("type") or "string")) for item in columns]
    for row in rows:
        for name, field_type in typed:
            value = row.get(name)
            if not cell_type_ok(value, field_type):
                problems.append(
                    f"列「{name}」的值「{value}」不符合声明类型 {field_type}"
                    f"（{TYPE_LABELS.get(field_type, field_type)}）"
                )
                if len(problems) >= _TYPE_PROBLEMS_SHOWN:
                    break
        if len(problems) >= _TYPE_PROBLEMS_SHOWN:
            break
    if problems:
        raise ContractError(
            f"数据集「{dataset_name}」类型校验未通过：{'；'.join(problems)}。请修正后再保存"
        )


def required_columns(columns: Sequence[Mapping[str, Any]], primary_key: Sequence[str]) -> list[str]:
    keys = set(primary_key)
    return [
        str(item["name"])
        for item in columns
        if item["name"] in keys or item.get("nullable", True) is False
    ]


def check_primary_key(
    dataset_name: str,
    rows: Sequence[Row],
    primary_key: Sequence[str],
    present: Sequence[str],
    scope: str,
) -> None:
    missing = [key for key in primary_key if key not in present]
    if missing:
        raise ContractError(
            f"数据集「{dataset_name}」{scope}中不存在主键列 {missing}（现有列：{sorted(present)[:20]}）。"
            "请核对任务的主键配置，或调整流水线让输出携带该列。"
        )
    seen: dict[tuple[str, ...], int] = {}
    for index, row in enumerate(rows, start=1):
        for key in primary_key:
            if _blank(row.get(key)):
                raise ContractError(
                    f"数据集「{dataset_name}」{scope}第 {index} 行的主键列「{key}」为空。"
                    "主键值必须非空，否则该行无法获得稳定身份。请在流水线中过滤或补全该列。"
                )
        identity = tuple(str(row.get(key)).strip() for key in primary_key)
        if identity in seen:
            values = dict(zip(primary_key, identity, strict=True))
            raise ContractError(
                f"数据集「{dataset_name}」{scope}第 {seen[identity]} 行与第 {index} 行主键重复"
                f"（{values}）。同一主键值代表同一业务对象，{scope}内不允许重复；"
                "若源端确有重复，请在流水线中先去重（保留最新）。"
            )
        seen[identity] = index


def check_rows(
    dataset_name: str,
    columns: Sequence[Mapping[str, Any]],
    primary_key: Sequence[str],
    rows: Sequence[Row],
    scope: str,
) -> None:
    """照参考 validate_manual_rows:主键三校验 → 非空 → 声明类型。"""
    if primary_key:
        check_primary_key(dataset_name, rows, primary_key, column_names(columns), scope)
    required = required_columns(columns, primary_key)
    for index, row in enumerate(rows, start=1):
        for name in required:
            if _blank(row.get(name)):
                raise ContractError(
                    f"数据集「{dataset_name}」{scope}第 {index} 行的非空列「{name}」不能为空"
                )
    check_types(dataset_name, columns, rows)


# ------------------------------------------------------------------ 表头匹配


def normalize_upload(
    dataset_name: str,
    columns: Sequence[Mapping[str, Any]],
    primary_key: Sequence[str],
    header: Sequence[str],
    rows: Sequence[Row],
    *,
    scope: str,
    allow_field_keys: bool,
) -> list[Row]:
    """文件表头须与原始表头(上传新版本时也可以是字段标识)完全一致,通过后改写为字段标识并校验。"""
    names = column_names(columns)
    sources = source_keys(columns)
    physical = list(header)
    if physical == sources:
        mapping = dict(zip(names, sources, strict=True))
    elif allow_field_keys and physical == names:
        mapping = {name: name for name in names}
    else:
        allowed = f"原始表头 {sources}"
        if allow_field_keys and names != sources:
            allowed += f" 或字段标识 {names}"
        raise ContractError(
            f"{scope}列结构与字段契约不一致（文件：{physical}；允许：{allowed}）。"
            "不允许混用、新增、缺失或调整字段顺序"
        )
    normalized = [{name: row.get(source) for name, source in mapping.items()} for row in rows]
    check_rows(dataset_name, columns, primary_key, normalized, scope)
    return normalized


# ------------------------------------------------------------------ 在线编辑


def _identity(values: Mapping[str, Any], primary_key: Sequence[str]) -> tuple[str, ...]:
    return tuple(
        "" if values.get(key) is None else str(values.get(key)).strip() for key in primary_key
    )


def _texts(values: Mapping[str, Any]) -> dict[str, str | None]:
    return {str(key): to_text(value) for key, value in values.items()}


def apply_edits(
    dataset_name: str,
    columns: Sequence[Mapping[str, Any]],
    primary_key: Sequence[str],
    rows: Sequence[Row],
    edits: Mapping[str, Any],
    *,
    mapped_object_count: int,
) -> EditResult:
    """照参考 edit_service:按主键定位修改与删除,新增追加到末尾,再做主键不可改、非空、类型、主键唯一校验。"""
    updates = list(edits.get("updates") or [])
    inserts = list(edits.get("inserts") or [])
    deletes = list(edits.get("deletes") or [])
    if (updates or deletes) and not primary_key:
        raise ContractError(
            "修改/删除行需要先声明主键契约（用于定位行并保证身份稳定）；未声明主键时仅支持新增行"
        )
    names = column_names(columns)
    if not names:
        names = list(dict.fromkeys(key for op in inserts for key in (op.get("values") or {})))
    if not names:
        raise ContractError("无法确定列结构：数据集为空且插入行未携带任何列")
    if mapped_object_count > 0:
        for op in updates:
            key = op.get("key") or {}
            values = op.get("values") or {}
            changed = tuple(
                name
                for name in primary_key
                if name in values and _identity(values, [name]) != _identity(key, [name])
            )
            if changed:
                raise RekeyForbidden(mapped_object_count, changed)
    known = set(names)
    current = [dict(row) for row in rows]
    index = {_identity(row, primary_key): position for position, row in enumerate(current)}
    changed_keys: list[str] = []
    for op in updates:
        values = _texts(op.get("values") or {})
        unknown = [key for key in values if key not in known]
        if unknown:
            raise ContractError(
                f"修改的行包含不存在的列 {unknown}（在线编辑不支持加列，请通过上传新版本调整列结构）"
            )
        position = _locate("修改", op.get("key") or {}, primary_key, index)
        row = current[position]
        for name in primary_key:
            if name in values and (values[name] or "").strip() != (row.get(name) or "").strip():
                changed_keys.append(name)
        row.update(values)
    removed: set[int] = set()
    for op in deletes:
        removed.add(_locate("删除", op.get("key") or {}, primary_key, index))
    result = [row for position, row in enumerate(current) if position not in removed]
    for op in inserts:
        values = _texts(op.get("values") or {})
        unknown = [key for key in values if key not in known]
        if unknown:
            raise ContractError(
                f"新增的行包含不存在的列 {unknown}（在线编辑不支持加列，请通过上传新版本调整列结构）"
            )
        result.append({name: values.get(name) for name in names})
    if changed_keys:
        raise ContractError(
            f"主键列 {list(dict.fromkeys(changed_keys))} 不允许修改；"
            "如业务身份发生变化，请新增一行并删除原行"
        )
    required = required_columns(columns, primary_key)
    for position, row in enumerate(result, start=1):
        for name in required:
            if _blank(row.get(name)):
                raise ContractError(f"第 {position} 行的非空列「{name}」不能为空，请补全后再保存")
    check_types(dataset_name, columns, result)
    if primary_key:
        check_primary_key(dataset_name, result, primary_key, names, "编辑后的数据")
    return EditResult(
        rows=result, updated=len(updates), inserted=len(inserts), deleted=len(deletes)
    )


def _locate(
    verb: str,
    key: Mapping[str, Any],
    primary_key: Sequence[str],
    index: Mapping[tuple[str, ...], int],
) -> int:
    missing = [name for name in primary_key if _blank(key.get(name))]
    if missing:
        raise ContractError(f"{verb}缺少主键列 {missing} 的定位值")
    position = index.get(_identity(key, primary_key))
    if position is None:
        located = {name: key.get(name) for name in primary_key}
        raise ContractError(f"{verb}未找到主键为 {located} 的行（可能已被删除，请刷新）")
    return position


def edit_count(edits: Mapping[str, Any]) -> int:
    return sum(len(edits.get(name) or []) for name in ("updates", "inserts", "deletes"))


# ------------------------------------------------------------------ 导入时的类型推断


def _candidate(text: str) -> str:
    lowered = text.lower()
    if lowered in {"none", "null", "nan"}:
        return "string"
    if _is_timestamp(text):
        return "timestamp"
    if lowered in _BOOLEAN_TEXT:
        return "boolean"
    if _is_int(text):
        return "integer"
    if _is_float(text):
        return "float"
    return "string"


_DOWNGRADE = {
    "boolean": ("boolean", "integer", "float", "string"),
    "integer": ("integer", "float", "string"),
    "float": ("float", "string"),
    "timestamp": ("timestamp", "string"),
    "json": ("json", "string"),
    "string": ("string",),
}


def infer_import_columns(header: Sequence[str], rows: Sequence[Row]) -> list[dict[str, str]]:
    """照参考 infer_columns_typed:前 50 行首个非空值定候选类型,再用全部非空样本验证,不满足就降级。"""
    sample = rows[:_INFER_SAMPLE]
    result = []
    for name in header:
        values = [str(row.get(name)).strip() for row in sample if not _blank(row.get(name))]
        field_type = "string"
        if values:
            for option in _DOWNGRADE[_candidate(values[0])]:
                if all(cell_type_ok(value, option) for value in values):
                    field_type = option
                    break
        result.append({"name": name, "type": field_type})
    return result
