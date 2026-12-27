"""嵌套 JSON 的读取边界。"""

from collections.abc import Mapping
from typing import Any, TypeGuard


def is_json_object(value: object) -> TypeGuard[Mapping[str, Any]]:
    """JSON 对象的键为字符串，字段值按具体业务契约继续校验。"""
    return isinstance(value, Mapping) and all(isinstance(key, str) for key in value)
