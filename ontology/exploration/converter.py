"""画布到本体草稿的确定性转换：纯函数，不调 LLM，不读数据库，不做网络请求。

首次转换分配 UUID，回放同一画布并传入已生成的 id_map 可复用原有标识。
输出四类结果：created / skipped / warnings / conflicts，每条都带来源说明。
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Mapping
from copy import deepcopy
from typing import Any
from uuid import UUID

from ontology.exploration import canvas as canvas_ops
from ontology.exploration.bindings import resolve_actor_object
from ontology.exploration.relations import resolve_inverse

_SNAKE_PATTERN = re.compile(r"[^A-Za-z0-9]+")


def _to_snake(text: str) -> str:
    return _SNAKE_PATTERN.sub("_", text.strip()).strip("_").lower()


def stable_id(seed: str, used_ids: dict[str, str]) -> str:
    if seed in used_ids:
        return used_ids[seed]
    new_id = str(uuid.uuid4())
    used_ids[seed] = new_id
    return new_id


def _snapshot_fields(
    fields: list[dict[str, Any]], seed: str, id_map: dict[str, str]
) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    for field in fields:
        item = {
            "id": stable_id(f"{seed}:{field['name']}", id_map),
            "name": field["name"],
            "display_name": field["display_name"],
            "type": field["type_hint"],
            "required": field["required"],
        }
        if field["enum"]:
            item["allowed_values"] = list(field["enum"])
        if field["notes"]:
            item["description"] = field["notes"]
        result.append(item)
    return result


def tech_name(item: Mapping[str, Any], kind: str, used_names: dict[str, str]) -> str:
    name = str(item.get("name") or "").strip()
    if name and re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", name) and len(name) <= 128:
        base = name
    else:
        base = _to_snake(str(item.get("display_name") or item.get("name") or "unnamed"))
    if not base:
        base = f"{kind}_element"
    candidate = base
    counter = 1
    key = candidate.lower()
    while key in used_names:
        counter += 1
        candidate = f"{base}_{counter}"
        key = candidate.lower()
    used_names[key] = candidate
    return candidate


def _display(item: Mapping[str, Any]) -> str:
    return str(item.get("display_name") or item.get("name") or "").strip()


def result_item(
    kind: str,
    source_kind: str,
    canvas_id: int | None,
    name: str,
    target_id: str,
    reason: str,
) -> dict[str, Any]:
    return {
        "kind": kind,
        "source_kind": source_kind,
        "canvas_id": canvas_id,
        "name": name,
        "target_id": target_id,
        "reason": reason,
    }


# ---------------------------------------------------------------------- 转换主体


def convert(
    canvas: Mapping[str, Any],
    *,
    used_ids: dict[str, str] | None = None,
    document_id: UUID | None = None,
    session_id: UUID | None = None,
) -> dict[str, Any]:
    """把画布转换成基础结构，规则、函数与哨兵由 draft_logic 结合需求编译。

    返回::

        {
            "snapshot": {object_types, link_types, actions, functions, sentinels, ...},
            "created": [...],
            "skipped": [...],
            "warnings": [str, ...],
            "conflicts": [...],
            "id_map": {<canvas_seed>: <uuid>},
        }

    ``used_ids`` 供重复运行时传入上次的映射，以保持 UUID 稳定。
    """
    data = canvas_ops.normalize_canvas(canvas)
    id_map: dict[str, str] = dict(used_ids or {})

    created: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    warnings: list[str] = []
    conflicts: list[dict[str, Any]] = []

    object_types: list[dict[str, Any]] = []
    link_types: list[dict[str, Any]] = []
    actions: list[dict[str, Any]] = []

    used_obj_names: dict[str, str] = {}
    used_act_names: dict[str, str] = {}

    # canvas object name → snapshot object_type UUID
    obj_name_to_id: dict[str, str] = {}

    source_meta: dict[str, Any] = {}
    if document_id:
        source_meta["document_id"] = str(document_id)
    if session_id:
        source_meta["session_id"] = str(session_id)

    # ---- 1. objects → object_types
    for obj in data["objects"]:
        canvas_id = int(obj["id"])
        seed = f"object:{canvas_id}"
        type_id = stable_id(seed, id_map)
        tech = tech_name(obj, "object", used_obj_names)
        display = _display(obj) or tech
        props = _snapshot_fields(obj["attributes"], f"prop:{canvas_id}", id_map)
        primary = str(obj.get("key_attribute") or "").strip()
        entry: dict[str, Any] = {
            "id": type_id,
            "name": tech,
            "display_name": display,
            "description": str(obj.get("description") or ""),
            "properties": props,
            "source": {**source_meta, "canvas_kind": "objects", "canvas_id": canvas_id},
        }
        if primary:
            entry["primary_key"] = primary
        object_types.append(entry)
        obj_name_to_id[str(obj.get("name"))] = type_id
        created.append(
            result_item("object_type", "objects", canvas_id, display or tech, type_id, "从业务对象转换")
        )

    # 业务参与方可以是已有实体扮演的角色，复用实体身份，避免复制业务数据。
    objects = {obj["name"]: obj for obj in data["objects"]}
    reused: list[dict[str, Any]] = []
    for actor in data["actors"]:
        actor_kind = str(actor.get("kind") or "person")
        canvas_id = int(actor["id"])
        display = _display(actor)
        bound = resolve_actor_object(actor, objects)
        if bound is not None:
            actor_target = obj_name_to_id[bound["name"]]
            reason = f"主体复用业务对象「{bound['name']}」"
            item = result_item("actor_binding", "actors", canvas_id, display, actor_target, reason)
            reused.append(item)
            continue
        if actor_kind not in {"person", "org"}:
            skipped.append(
                result_item(
                    "actor_skipped",
                    "actors",
                    canvas_id,
                    display,
                    "",
                    f"主体类型 {actor_kind} 保留在需求文档和关联动作来源中，不单独建对象类型",
                )
            )
            continue
        seed = f"actor:{canvas_id}"
        type_id = stable_id(seed, id_map)
        tech = tech_name(actor, "actor", used_obj_names)
        props = _snapshot_fields(actor["attributes"], f"actor_prop:{canvas_id}", id_map)
        primary = str(actor.get("key_attribute") or "").strip()
        entry = {
            "id": type_id,
            "name": tech,
            "display_name": display or tech,
            "description": str(actor.get("description") or ""),
            "properties": props,
            "source": {**source_meta, "canvas_kind": "actors", "canvas_id": canvas_id},
        }
        if primary:
            entry["primary_key"] = primary
        object_types.append(entry)
        created.append(
            result_item(
                "object_type", "actors", canvas_id, display or tech, type_id, "从参与方（person/org）转换"
            )
        )

    # ---- 3. relations → link_types
    for obj in data["objects"]:
        canvas_id = int(obj["id"])
        source_id = obj_name_to_id.get(str(obj.get("name")))
        if source_id is None:
            continue
        for relation in obj.get("relations") or []:
            target_name = str(relation.get("target") or "").strip()
            target_id = obj_name_to_id.get(target_name)
            if target_id is None:
                skipped.append(
                    result_item(
                        "link_type_skipped",
                        "objects",
                        canvas_id,
                        str(relation.get("display_name") or relation.get("name") or target_name),
                        "",
                        f"关系目标「{target_name}」解析不到对象，跳过",
                    )
                )
                continue
            inverse = resolve_inverse(obj["name"], relation, objects)
            if inverse:
                original = f"link:{objects[target_name]['id']}:{inverse['name']}"
                original_id = stable_id(original, id_map)
                binding = result_item(
                    "inverse_relation", "objects", canvas_id, relation.get("name") or target_name,
                    original_id, f"反向读取「{target_name}.{inverse['name']}」",
                )
                reused.append(binding)
                continue
            rel_name = str(relation.get("name") or target_name or "").strip()
            seed = f"link:{canvas_id}:{rel_name}"
            link_id = stable_id(seed, id_map)
            tech = tech_name(
                {"name": rel_name, "display_name": relation.get("display_name")},
                "link",
                used_obj_names,
            )
            cardinality = str(relation.get("cardinality") or "one-to-many")
            entry = {
                "id": link_id,
                "name": tech,
                "display_name": str(relation.get("display_name") or rel_name or tech),
                "source_object_type_id": source_id,
                "target_object_type_id": target_id,
                "cardinality": cardinality,
                "properties": [],
                "source": {
                    **source_meta,
                    "canvas_kind": "objects",
                    "canvas_id": canvas_id,
                },
            }
            link_types.append(entry)
            created.append(
                result_item(
                    "link_type",
                    "objects",
                    canvas_id,
                    str(relation.get("display_name") or rel_name),
                    link_id,
                    f"从对象「{obj.get('name')}」的关系「{rel_name}」转换",
                )
            )

    # ---- 4. behaviors → actions
    actors_by_name = {actor["name"]: actor for actor in data["actors"]}
    for behavior in data["behaviors"]:
        canvas_id = int(behavior["id"])
        display = _display(behavior)
        obj_name = str(behavior.get("object") or "").strip()
        obj_type_id = obj_name_to_id.get(obj_name)
        if obj_type_id is None:
            skipped.append(
                result_item(
                    "action_skipped",
                    "behaviors",
                    canvas_id,
                    display,
                    "",
                    f"行为作用对象「{obj_name}」解析不到对象类型，跳过",
                )
            )
            continue
        seed = f"action:{canvas_id}"
        action_id = stable_id(seed, id_map)
        tech = tech_name(behavior, "action", used_act_names)
        params = _snapshot_fields(behavior["inputs"], f"param:{canvas_id}", id_map)
        requires_approval = bool(behavior.get("needs_approval"))
        source = {**source_meta, "canvas_kind": "behaviors", "canvas_id": canvas_id}
        actor = actors_by_name.get(behavior["actor"].strip())
        if actor:
            # 业务主体可回溯到原画布，不能将角色或人员名称直接当成系统授权。
            source["actor_canvas_id"] = actor["id"]
            source["actor_name"] = actor["name"]
            source["actor_kind"] = actor["kind"]
        action_entry: dict[str, Any] = {
            "id": action_id,
            "name": tech,
            "display_name": display or tech,
            "description": str(behavior.get("description") or behavior.get("outcome") or ""),
            "object_type_id": obj_type_id,
            "parameters": params,
            "rules": [],
            "requires_approval": requires_approval,
            "source": source,
        }
        if behavior.get("trigger"):
            action_entry["trigger_description"] = str(behavior["trigger"])
        actions.append(action_entry)
        created.append(
            result_item("action", "behaviors", canvas_id, display or tech, action_id, "从业务行为转换")
        )

    # 流程与场景用于审阅和核对编译覆盖，不直接生成运行时工作流。
    for scenario in data["scenarios"]:
        skipped.append(
            result_item(
                "scenario_skipped",
                "scenarios",
                int(scenario["id"]),
                _display(scenario),
                "",
                "业务场景用于需求文档和编译覆盖检查，不单独生成工作流",
            )
        )
    for process in data["processes"]:
        skipped.append(
            result_item(
                "process_skipped",
                "processes",
                int(process["id"]),
                _display(process),
                "",
                "业务流程用于需求文档和编译覆盖检查，不单独生成工作流",
            )
        )

    snapshot: dict[str, Any] = {
        "object_types": object_types,
        "link_types": link_types,
        "actions": actions,
        "functions": [],
        "sentinels": [],
        "mappings": [],
        "link_mappings": [],
    }
    return {
        "snapshot": snapshot,
        "created": created,
        "reused": reused,
        "skipped": skipped,
        "warnings": warnings,
        "conflicts": conflicts,
        "id_map": id_map,
    }


def merge_into(
    base: Mapping[str, Any],
    candidate: Mapping[str, Any],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """把转换结果合并进草稿快照：同名跳过，新 ID 新增，返回最终快照与冲突列表。

    保守策略：只新增，同 name 视为冲突记录但不覆盖；ID 由转换器固定，不会碰已有 ID。
    """
    from ontology import snapshot as snap

    base_snap = snap.normalize_snapshot(base)
    result = deepcopy(base_snap)
    conflicts: list[dict[str, Any]] = []

    for collection in ("object_types", "link_types", "actions", "functions", "sentinels"):
        existing_names = {
            str(item.get("name", "")).lower() for item in result[collection]
        }
        existing_ids = {str(item.get("id")) for item in result[collection]}
        for item in candidate.get(collection) or []:
            item_id = str(item.get("id", ""))
            item_name = str(item.get("name", "")).lower()
            if item_id in existing_ids:
                # 同一 ID：如果名称也同则视为相同元素，重复应用跳过
                conflicts.append(
                    {
                        "collection": collection,
                        "id": item_id,
                        "name": item.get("name"),
                        "reason": "ID 已存在，跳过（重复应用）",
                    }
                )
                continue
            if item_name in existing_names:
                conflicts.append(
                    {
                        "collection": collection,
                        "id": item_id,
                        "name": item.get("name"),
                        "reason": f"同名元素「{item.get('name')}」已存在于草稿，跳过",
                    }
                )
                continue
            result[collection].append(deepcopy(item))
            existing_ids.add(item_id)
            existing_names.add(item_name)

    return result, conflicts
