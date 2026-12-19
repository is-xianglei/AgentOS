"""映射建议的纯规则。

本模块只处理名称、类型和主键候选，不读取数据库，不调用模型，也不修改快照。
"""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Mapping, Sequence
from typing import Any

_CAMEL_BOUNDARY = re.compile(r"(?<=[a-z0-9])(?=[A-Z])")
_SEPARATOR = re.compile(r"[^\w]+", re.UNICODE)
_MULTIPLE_UNDERSCORES = re.compile(r"_+")

_TYPE_ALIASES = {
    "str": "string",
    "text": "string",
    "varchar": "string",
    "char": "string",
    "uuid": "string",
    "int": "integer",
    "int2": "integer",
    "int4": "integer",
    "int8": "integer",
    "bigint": "integer",
    "smallint": "integer",
    "float": "decimal",
    "float32": "decimal",
    "float64": "decimal",
    "double": "decimal",
    "number": "decimal",
    "numeric": "decimal",
    "real": "decimal",
    "bool": "boolean",
    "timestamp": "datetime",
    "timestampz": "datetime",
    "timestamptz": "datetime",
    "json": "string",
    "jsonb": "string",
}


def normalize_token(value: Any) -> str:
    """把技术名、显示名和中文名归一化为可比较的 token 字符串。"""
    if value is None:
        return ""
    text = unicodedata.normalize("NFKC", str(value)).strip()
    text = _CAMEL_BOUNDARY.sub("_", text)
    text = text.casefold()
    text = _SEPARATOR.sub("_", text)
    return _MULTIPLE_UNDERSCORES.sub("_", text).strip("_")


def _tokens(value: Any) -> set[str]:
    normalized = normalize_token(value)
    return {token for token in normalized.split("_") if token}


def _normal_type(value: Any) -> str:
    normalized = normalize_token(value)
    return _TYPE_ALIASES.get(normalized, normalized)


def types_compatible(source_type: Any, target_type: Any) -> bool:
    """判断数据列类型能否写入对象属性类型。

    空类型或未知类型只能在双方相同或一方为空时通过。整数可写入数值属性，枚举按字符串处理。
    """
    source = _normal_type(source_type)
    target = _normal_type(target_type)
    if not source or not target:
        return not source or not target or source == target
    if source == target:
        return True
    if {source, target} <= {"integer", "decimal"}:
        return True
    if source == "enum" and target == "string":
        return True
    if source == "string" and target == "enum":
        return True
    return False


def _name_score(left: Any, right: Any) -> float:
    left_normalized = normalize_token(left)
    right_normalized = normalize_token(right)
    if not left_normalized or not right_normalized:
        return 0.0
    if left_normalized == right_normalized:
        return 1.0
    if left_normalized in right_normalized or right_normalized in left_normalized:
        return 0.6
    left_tokens = _tokens(left)
    right_tokens = _tokens(right)
    if not left_tokens or not right_tokens:
        return 0.0
    overlap = len(left_tokens & right_tokens) / len(left_tokens | right_tokens)
    return 0.5 + 0.3 * overlap if overlap > 0 else 0.0


def score_dataset_to_object(
    dataset_name: str,
    object_type: Mapping[str, Any],
    *,
    raw_dataset_name: str | None = None,
) -> float:
    """按数据集名、对象技术名和显示名计算对象配对分数。"""
    names = [object_type.get("name"), object_type.get("display_name")]
    candidates = [dataset_name]
    if raw_dataset_name and raw_dataset_name not in candidates:
        candidates.append(raw_dataset_name)
    scores = [_name_score(dataset, candidate) for dataset in candidates for candidate in names]
    return max(scores, default=0.0)


def score_column_to_property(
    column: Mapping[str, Any],
    property_: Mapping[str, Any],
) -> float:
    """按字段名、显示名和类型计算字段到属性的规则分数。"""
    if not types_compatible(column.get("type"), property_.get("type")):
        return 0.0
    column_name = column.get("name")
    column_display = column.get("display_name")
    property_name = property_.get("name")
    property_display = property_.get("display_name")
    if normalize_token(column_name) == normalize_token(property_name) and normalize_token(
        column_name
    ):
        return 1.0
    if normalize_token(column_display) == normalize_token(property_display) and normalize_token(
        column_display
    ):
        return 0.95
    if normalize_token(column_name) == normalize_token(property_display) or normalize_token(
        column_display
    ) == normalize_token(property_name):
        return 0.85
    return max(
        _name_score(column_name, property_name),
        _name_score(column_display, property_display),
        _name_score(column_name, property_display),
        _name_score(column_display, property_name),
    )


def choose_primary_key_column(
    columns: Sequence[Mapping[str, Any]],
    *,
    primary_key: str | Sequence[str] | None = None,
) -> str | None:
    """按数据集契约、主键标志和命名启发式选择一个主键列。"""
    available = {str(column.get("name")): column for column in columns if column.get("name")}
    if primary_key:
        names = [primary_key] if isinstance(primary_key, str) else list(primary_key)
        for name in names:
            if str(name) in available:
                return str(name)
    marked = [str(column["name"]) for column in columns if column.get("is_primary_key")]
    if marked:
        return marked[0]
    for column in columns:
        name = str(column.get("name") or "")
        if normalize_token(name) == "id" or normalize_token(name).endswith("_id"):
            return name
    return None
