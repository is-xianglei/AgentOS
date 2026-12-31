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


def _actor_entity_names(canvas: Mapping[str, Any]) -> dict[int, str]:
    """按转换顺序还原独立主体的技术名，避免把复用对象的主体算成第二个实体。"""
    # 转换器所用的画布定义依赖本模块的 CANVAS_KINDS，检查时再引入命名规则。
    from ontology.exploration.converter import tech_name

    used: dict[str, str] = {}
    objects: set[str] = set()
    for obj in canvas.get("objects") or []:
        if isinstance(obj, Mapping):
            objects.add(str(obj.get("name") or ""))
            tech_name(obj, "object", used)
    names: dict[int, str] = {}
    for actor in canvas.get("actors") or []:
        if not isinstance(actor, Mapping) or actor.get("kind") not in ("person", "org"):
            continue
        # 同名主体只能复用或被身份检查拦截，两种情况都不会生成独立实体。
        if actor.get("object_ref") or str(actor.get("name") or "") in objects:
            continue
        actor_id = actor.get("id")
        if type(actor_id) is int:
            names[actor_id] = tech_name(actor, "actor", used)
    return names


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
    actor_names = _actor_entity_names(canvas)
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
        if str(item.get("id")) in base_objects:
            continue
        source = item.get("source")
        if isinstance(source, Mapping) and source.get("canvas_kind") == "actors":
            actor_id = source.get("canvas_id")
            if (
                type(actor_id) is int
                and actor_id in actor_names
                and actor_names[actor_id] == item.get("name")
            ):
                continue
        elif name in object_names or item.get("name") in object_names:
            continue
        issues.append(
            {
                "code": "semantic_business_missing",
                "kind": "objectType",
                "id": str(item.get("id")),
                "name": name,
                "message": f"对象实体「{name}」在业务模型中没有对应的对象或独立主体",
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
