"""草稿审阅和部分应用共用直接依赖，避免把业务常量当成结构引用。"""

from collections.abc import Iterator, Mapping
from typing import Any

from ontology import snapshot as snap


def _references(element: Mapping[str, Any]) -> Iterator[tuple[str, str, Any]]:
    """依次给出相对字段路径、目标集合和引用值。"""
    for path, node in snap.definition_nodes(element, ""):
        prefix = f"{path.removeprefix('.')}." if path else ""
        for key, collection in snap.reference_fields(node):
            if node[key] is not None:
                yield prefix + key, collection, node[key]
        actions = node.get("action_ids")
        if isinstance(actions, list):
            for index, action_id in enumerate(actions):
                yield f"{prefix}action_ids[{index}]", "actions", action_id
        binding = node.get("data_binding")
        if isinstance(binding, Mapping):
            for key in ("mapping_id", "link_mapping_id"):
                if binding.get(key) is not None:
                    collection = snap.REFERENCE_COLLECTIONS[key]
                    yield f"{prefix}data_binding.{key}", collection, binding[key]


def dependency_ids(element: Mapping[str, Any]) -> list[str]:
    """按出现顺序去重，只投影当前元素直接使用的其他定义。"""
    ids: dict[str, None] = {}
    for _, _, target in _references(element):
        if isinstance(target, str) and target and target != element.get("id"):
            ids[target] = None
    return list(ids)


def missing_calculations(
    canvas: Mapping[str, Any], snapshot: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """失败的公式不会留下引用，必须从声明反查对象、函数和结果属性的完整绑定。"""
    objects = {
        obj["source"]["canvas_id"]: obj for obj in snapshot["object_types"]
        if obj.get("source", {}).get("canvas_kind") == "objects"
    }
    owners = {obj["name"]: objects.get(obj["id"]) for obj in canvas["objects"]}
    functions = {
        fn["source"]["canvas_id"]: fn for fn in snapshot["functions"]
        if fn.get("source", {}).get("canvas_kind") == "rules"
    }
    errors = []
    for rule in canvas["rules"]:
        if rule["kind"] != "derivation":
            continue
        owner = rule["applies_to"].strip()
        obj = owners.get(owner)
        fn = functions.get(rule["id"])
        target = rule.get("computed_property")
        if (
            obj and fn and fn.get("enabled") and fn.get("target_object_type_id") == obj["id"]
            and any(
                prop.get("source") == "computed" and prop.get("function_id") == fn["id"]
                and (not target or prop["name"] == target) for prop in obj["properties"]
            )
        ):
            continue
        errors.append({
            "code": "missing_calculation",
            "id": obj["id"] if obj else None,
            "field": f"properties.{target}" if target else "properties",
            "message": f"「{owner}」未落实派生规则「{rule['name']}」，请先修复计算属性绑定",
        })
    return errors


def missing_dependencies(
    merged: Mapping[str, Any],
    applied_ids: set[str],
) -> list[dict[str, Any]]:
    """可复用目标版本中已有的定义，未选中元素的历史问题不阻塞本次应用。"""
    available: dict[str, set[str]] = {name: set() for name in snap.COLLECTIONS}
    for name, element in snap.iter_elements(merged):
        available[name].add(element["id"])

    errors: list[dict[str, Any]] = []
    for _, element in snap.iter_elements(merged):
        if element["id"] not in applied_ids:
            continue
        for field, collection, target in _references(element):
            if isinstance(target, str) and target in available[collection]:
                continue
            issue = {
                "code": "dangling_reference",
                "id": element["id"],
                "field": field,
                "target_id": target if isinstance(target, str) else None,
                "message": f"「{snap.display_name(element)}」的 {field} 引用的定义不存在",
            }
            errors.append(issue)
    return errors
