"""解析画布明确声明的反向关系，相同端点可以承载多个互不相关的业务事实。"""

from typing import Any


def resolve_inverse(
    source: str,
    relation: dict[str, Any],
    objects: dict[str, dict[str, Any]],
) -> dict[str, Any] | None:
    """反向名称只在目标对象内查找，要求端点互换且基数相反。"""
    name = relation.get("inverse_of")
    if not name:
        return None
    target = objects.get(relation["target"])
    choices = [
        edge for edge in (target or {}).get("relations", [])
        if edge.get("name") == name and edge["target"] == source
    ]
    if len(choices) != 1:
        raise ValueError(f"请在对象「{relation['target']}」上指定唯一指向「{source}」的关系「{name}」")
    original = choices[0]
    if original.get("inverse_of"):
        raise ValueError("反向关系必须指向原关系，不能相互引用或连续转向")
    cardinality = relation.get("cardinality")
    forward = original.get("cardinality")
    if not forward or not cardinality or cardinality != "-to-".join(reversed(forward.split("-to-"))):
        raise ValueError(f"请明确反向关系与「{name}」相反的基数")
    return original
