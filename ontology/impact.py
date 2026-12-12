"""影响分析的纯逻辑：草稿相对基线发布的结构差异与破坏性变更（docs/ontology-design.html「快照与键」）。

impact_hash 只覆盖结构差异（resources、total、breaking），不含 readiness 这类实时附加项。
"""

from collections.abc import Mapping
from typing import Any

from ontology.snapshot import (
    canonical_json,
    display_name,
    element_fingerprint,
    normalize_snapshot,
    sha256_text,
)

_DIFF_COLLECTIONS = (
    "object_types",
    "link_types",
    "actions",
    "functions",
    "sentinels",
    "mappings",
    "link_mappings",
)
_KIND = {
    "object_types": "objectType",
    "link_types": "linkType",
    "actions": "action",
    "functions": "function",
    "sentinels": "sentinel",
    "mappings": "mapping",
    "link_mappings": "linkMapping",
}


def _properties(element: Mapping[str, Any]) -> dict[str, Mapping[str, Any]]:
    return {
        str(prop.get("name")): prop
        for prop in element.get("properties") or []
        if isinstance(prop, Mapping)
    }


def diff_snapshots(base: Mapping[str, Any] | None, candidate: Mapping[str, Any]) -> dict[str, Any]:
    old = normalize_snapshot(base)
    new = normalize_snapshot(candidate)
    resources: list[dict[str, Any]] = []
    total = {"added": 0, "modified": 0, "deleted": 0}
    breaking: list[dict[str, Any]] = []
    for collection in _DIFF_COLLECTIONS:
        before = {str(item.get("id")): item for item in old[collection]}
        after = {str(item.get("id")): item for item in new[collection]}
        for element_id in sorted(after.keys() - before.keys()):
            total["added"] += 1
            resources.append(
                {
                    "kind": _KIND[collection],
                    "id": element_id,
                    "name": display_name(after[element_id]),
                    "change": "added",
                }
            )
        for element_id in sorted(before.keys() - after.keys()):
            total["deleted"] += 1
            element = before[element_id]
            resources.append(
                {
                    "kind": _KIND[collection],
                    "id": element_id,
                    "name": display_name(element),
                    "change": "deleted",
                }
            )
            if collection in {"object_types", "link_types", "actions"}:
                breaking.append(
                    {
                        "kind": _KIND[collection],
                        "id": element_id,
                        "message": f"删除{ {'object_types': '对象实体', 'link_types': '关系', 'actions': '动作'}[collection] }「{display_name(element)}」，已有实例或调用将失效",
                    }
                )
        for element_id in sorted(before.keys() & after.keys()):
            if element_fingerprint(before[element_id]) == element_fingerprint(after[element_id]):
                continue
            total["modified"] += 1
            resources.append(
                {
                    "kind": _KIND[collection],
                    "id": element_id,
                    "name": display_name(after[element_id]),
                    "change": "modified",
                }
            )
            if collection in {"object_types", "link_types"}:
                breaking.extend(
                    _breaking_properties(collection, before[element_id], after[element_id])
                )
    return {"resources": resources, "total": total, "breaking": breaking}


def _breaking_properties(
    collection: str, before: Mapping[str, Any], after: Mapping[str, Any]
) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    name = display_name(after)
    kind = _KIND[collection]
    if collection == "object_types" and before.get("primary_key") != after.get("primary_key"):
        items.append(
            {
                "kind": kind,
                "id": str(after.get("id")),
                "message": f"「{name}」的主键由 {before.get('primary_key')} 改为 {after.get('primary_key')}，实例 ID 会全部重算",
            }
        )
    if collection == "link_types" and (
        before.get("source_object_type_id") != after.get("source_object_type_id")
        or before.get("target_object_type_id") != after.get("target_object_type_id")
    ):
        items.append(
            {"kind": kind, "id": str(after.get("id")), "message": f"关系「{name}」的端点类型变了"}
        )
    old_props = _properties(before)
    new_props = _properties(after)
    for prop_name in sorted(old_props.keys() - new_props.keys()):
        items.append(
            {
                "kind": kind,
                "id": str(after.get("id")),
                "message": f"「{name}」删除了属性 {prop_name}",
            }
        )
    for prop_name in sorted(old_props.keys() & new_props.keys()):
        if old_props[prop_name].get("type") != new_props[prop_name].get("type"):
            items.append(
                {
                    "kind": kind,
                    "id": str(after.get("id")),
                    "message": f"「{name}」的属性 {prop_name} 类型由 {old_props[prop_name].get('type')} 改为 {new_props[prop_name].get('type')}",
                }
            )
    return items


def impact_hash(diff: Mapping[str, Any]) -> str:
    return sha256_text(
        canonical_json({key: diff[key] for key in ("resources", "total", "breaking")})
    )
