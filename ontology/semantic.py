"""版本业务语义层的纯逻辑：语义概览与一致性问题（docs/ontology-design.html「快照与键」semantic）。

semantic 形如 {document_title, document_md, document_fingerprint, canvas, canvas_fingerprint,
semantic_revision, source_session_id, structure_hash, updated_at}；structure_hash 是业务文档最近一次
同步时的快照哈希，与当前快照哈希不同即「文档已过期」。
"""

from collections.abc import Mapping
from typing import Any

from ontology.snapshot import display_name, normalize_snapshot

CANVAS_KINDS = ("objects", "actors", "behaviors", "events", "rules", "scenarios", "processes")


def _canvas(semantic: Mapping[str, Any] | None) -> Mapping[str, Any] | None:
    if not semantic:
        return None
    canvas = semantic.get("canvas")
    return canvas if isinstance(canvas, Mapping) else None


def document_stale(semantic: Mapping[str, Any] | None, snapshot_hash: str) -> bool:
    if not semantic:
        return False
    synced = semantic.get("structure_hash")
    return bool(synced) and synced != snapshot_hash


def semantic_issues(
    semantic: Mapping[str, Any] | None,
    snapshot: Mapping[str, Any],
    snapshot_hash: str,
    base_snapshot: Mapping[str, Any] | None,
) -> list[dict[str, Any]]:
    """业务文档过期、结构元素在业务模型里找不到对应项；基线发布里已有的元素不再追问。"""
    if not semantic:
        return []
    issues: list[dict[str, Any]] = []
    if document_stale(semantic, snapshot_hash):
        issues.append(
            {
                "code": "semantic_document_stale",
                "kind": "document",
                "id": "document",
                "name": str(semantic.get("document_title") or "业务文档"),
                "message": "结构已变更，业务文档尚未同步更新",
            }
        )
    canvas = _canvas(semantic)
    if canvas is None:
        return issues
    current = normalize_snapshot(snapshot)
    base = normalize_snapshot(base_snapshot)
    base_objects = {str(item.get("id")) for item in base["object_types"]}
    base_actions = {str(item.get("id")) for item in base["actions"]}
    object_names = {
        str(item.get("display_name") or item.get("name"))
        for item in canvas.get("objects") or []
        if isinstance(item, Mapping)
    }
    behavior_names = {
        str(item.get("display_name") or item.get("name"))
        for item in canvas.get("behaviors") or []
        if isinstance(item, Mapping)
    }
    for item in current["object_types"]:
        name = display_name(item)
        if (
            str(item.get("id")) in base_objects
            or name in object_names
            or item.get("name") in object_names
        ):
            continue
        issues.append(
            {
                "code": "semantic_business_missing",
                "kind": "objectType",
                "id": str(item.get("id")),
                "name": name,
                "message": f"对象实体「{name}」在业务模型中没有对应的对象模型",
            }
        )
    for item in current["actions"]:
        name = display_name(item)
        if (
            str(item.get("id")) in base_actions
            or name in behavior_names
            or item.get("name") in behavior_names
        ):
            continue
        issues.append(
            {
                "code": "semantic_business_missing",
                "kind": "action",
                "id": str(item.get("id")),
                "name": name,
                "message": f"动作「{name}」在业务模型中没有对应的行为模型",
            }
        )
    return issues


def semantic_overview(
    semantic: Mapping[str, Any] | None,
    snapshot: Mapping[str, Any],
    snapshot_hash: str,
    issues: list[dict[str, Any]],
) -> dict[str, Any]:
    canvas = _canvas(semantic) or {}
    current = normalize_snapshot(snapshot)
    by_code: dict[str, int] = {}
    for issue in issues:
        by_code[issue["code"]] = by_code.get(issue["code"], 0) + 1
    return {
        "has_semantic_layer": bool(semantic),
        "document_title": (semantic or {}).get("document_title"),
        "document_stale": document_stale(semantic, snapshot_hash),
        "canvas_counts": {kind: len(canvas.get(kind) or []) for kind in CANVAS_KINDS},
        "structure_counts": {
            key: len(current[key])
            for key in ("object_types", "link_types", "actions", "functions", "sentinels")
        },
        "consistency": {"issue_count": len(issues), "by_code": by_code},
    }
