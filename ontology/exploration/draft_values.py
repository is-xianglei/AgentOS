"""草稿动作和哨兵共用的取值类型校验。"""

import math
from collections.abc import Mapping
from datetime import date, datetime
from typing import Any


def draft_constant(value: str, field: Mapping[str, Any]) -> str | int | float | bool:
    """模型用文本表达常量，按目标字段还原为运行时的 JSON 标量。"""
    name = field.get("name") or "目标字段"
    kind = field.get("type", "string")
    text = value.strip()
    if not text and field.get("required"):
        raise ValueError(f"「{name}」的常量不能为空")
    choices = field.get("allowed_values")
    if choices and value not in choices:
        raise ValueError(f"「{name}」的常量不在枚举范围内")
    try:
        if kind == "integer":
            return int(text)
        if kind in ("decimal", "number"):
            number = float(text)
            if not math.isfinite(number):
                raise ValueError("数值必须有限")
            return number
        if kind == "boolean":
            if text.lower() not in ("true", "false"):
                raise ValueError("布尔值只能是 true 或 false")
            return text.lower() == "true"
        if kind == "date":
            return date.fromisoformat(text).isoformat()
        if kind == "datetime":
            if "T" not in text and " " not in text:
                raise ValueError("缺少时间")
            return datetime.fromisoformat(text).isoformat()
    except ValueError as exc:
        raise ValueError(f"「{name}」的常量不符合 {kind} 类型") from exc
    if kind not in ("string", "enum", "reference"):
        raise ValueError(f"「{name}」不支持 {kind} 常量")
    return value


def check_field_type(source: Mapping[str, Any], target: Mapping[str, Any]) -> None:
    """引用取值不会做隐式转换，枚举源的所有可能值都需在目标范围内。"""
    source_type = source.get("type", "string")
    target_type = target.get("type", "string")
    name = target.get("name") or "目标字段"
    choices = target.get("allowed_values")
    if choices:
        source_choices = source.get("allowed_values")
        if not source_choices or not set(source_choices).issubset(choices):
            raise ValueError(f"「{name}」的来源取值超出枚举范围")
    if source_type == target_type:
        return
    if target_type in ("decimal", "number") and source_type in ("integer", "decimal", "number"):
        return
    text_types = ("enum", "string", "reference")
    if source_type in text_types and target_type in text_types:
        return
    raise ValueError(f"「{name}」需要 {target_type} 类型，来源为 {source_type}")
