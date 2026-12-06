"""画布到本体草稿的确定性转换：纯函数，不调 LLM，不读数据库，不做网络请求。

同一输入（canvas + id_seed）永远得到同一输出，便于单测、回放与审阅。
输出四类结果：created / skipped / warnings / conflicts，每条都带来源说明。
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Mapping, Sequence
from copy import deepcopy
from typing import Any

from ontology.exploration import canvas as canvas_ops

# ---------------------------------------------------------------------- 类型提示映射

_TYPE_MAP: dict[str, str] = {
    "string": "string",
    "text": "string",
    "str": "string",
    "名称": "string",
    "编号": "string",
    "code": "string",
    "int": "integer",
    "integer": "integer",
    "数量": "integer",
    "count": "integer",
    "decimal": "decimal",
    "number": "decimal",
    "float": "decimal",
    "金额": "decimal",
    "amount": "decimal",
    "bool": "boolean",
    "boolean": "boolean",
    "date": "datetime",
    "datetime": "datetime",
    "时间": "datetime",
    "timestamp": "datetime",
    "enum": "enum",
}

_SNAKE_PATTERN = re.compile(r"[^A-Za-z0-9]+")


def _type_hint(hint: str, warnings: list[str], where: str) -> str:
    key = hint.strip().lower()
    mapped = _TYPE_MAP.get(key)
    if mapped:
        return mapped
    for token, result in _TYPE_MAP.items():
        if token in key:
            return result
    warnings.append(f"{where}: 类型提示「{hint}」无法识别，退回 string")
    return "string"


def _to_snake(text: str) -> str:
    return _SNAKE_PATTERN.sub("_", text.strip()).strip("_").lower()


def _stable_id(seed: str, used_ids: dict[str, str]) -> str:
    if seed in used_ids:
        return used_ids[seed]
    new_id = str(uuid.uuid4())
    used_ids[seed] = new_id
    return new_id


def _tech_name(item: Mapping[str, Any], kind: str, used_names: dict[str, str]) -> str:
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


def _result(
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
    document_id: int | None = None,
    session_id: int | None = None,
) -> dict[str, Any]:
    """把画布确定性转换成快照元素。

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
    functions: list[dict[str, Any]] = []
    sentinels: list[dict[str, Any]] = []

    used_obj_names: dict[str, str] = {}
    used_act_names: dict[str, str] = {}
    used_fn_names: dict[str, str] = {}
    used_sent_names: dict[str, str] = {}

    # canvas object name → snapshot object_type UUID
    obj_name_to_id: dict[str, str] = {}
    # canvas actor name → snapshot object_type UUID (only person/org get structural types)
    actor_name_to_id: dict[str, str] = {}
    # canvas behavior name → snapshot action UUID
    behavior_name_to_id: dict[str, str] = {}

    source_meta: dict[str, Any] = {}
    if document_id:
        source_meta["document_id"] = document_id
    if session_id:
        source_meta["session_id"] = session_id

    # ---- 1. objects → object_types
    for obj in data["objects"]:
        canvas_id = int(obj["id"])
        seed = f"object:{canvas_id}"
        type_id = _stable_id(seed, id_map)
        tech = _tech_name(obj, "object", used_obj_names)
        display = _display(obj) or tech
        props: list[dict[str, Any]] = []
        for attribute in obj.get("attributes") or []:
            attr_name = str(attribute.get("name") or "").strip()
            if not attr_name or not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", attr_name):
                warnings.append(f"object {tech}: 属性「{attr_name}」名不合法，已跳过")
                continue
            attr_type = str(attribute.get("type_hint") or "string")
            mapped_type = _type_hint(attr_type, warnings, f"object {tech}.{attr_name}")
            prop: dict[str, Any] = {
                "id": _stable_id(f"prop:{canvas_id}:{attr_name}", id_map),
                "name": attr_name,
                "type": mapped_type,
                "required": bool(attribute.get("required")),
                "display_name": attr_name,
            }
            if mapped_type == "enum":
                values = [str(v) for v in attribute.get("enum") or [] if str(v).strip()]
                if len(values) < 2:
                    warnings.append(
                        f"object {tech}: 属性「{attr_name}」枚举值不足 2 个，退回 string"
                    )
                    prop["type"] = "string"
                else:
                    prop["allowed_values"] = values
            if attribute.get("notes"):
                prop["description"] = str(attribute["notes"])
            props.append(prop)
        primary = str(obj.get("key_attribute") or "").strip()
        if not primary and props:
            primary = props[0]["name"]
            warnings.append(f"object {tech}: 未填业务主键，自动取第一个属性「{primary}」")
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
            _result("object_type", "objects", canvas_id, display or tech, type_id, "从业务对象转换")
        )

    # ---- 2. actors (person/org only) → object_types
    for actor in data["actors"]:
        actor_kind = str(actor.get("kind") or "person")
        canvas_id = int(actor["id"])
        actor_name = str(actor.get("name") or "")
        display = _display(actor) or actor_name
        if actor_kind not in {"person", "org"}:
            skipped.append(
                _result(
                    "actor_skipped",
                    "actors",
                    canvas_id,
                    display,
                    "",
                    f"主体类型 {actor_kind} 不产生结构类型，只进文档",
                )
            )
            continue
        seed = f"actor:{canvas_id}"
        type_id = _stable_id(seed, id_map)
        tech = _tech_name(actor, "actor", used_obj_names)
        props = []
        for attribute in actor.get("attributes") or []:
            attr_name = str(attribute.get("name") or "").strip()
            if not attr_name or not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", attr_name):
                continue
            attr_type = str(attribute.get("type_hint") or "string")
            mapped_type = _type_hint(attr_type, warnings, f"actor {tech}.{attr_name}")
            prop = {
                "id": _stable_id(f"actor_prop:{canvas_id}:{attr_name}", id_map),
                "name": attr_name,
                "type": mapped_type,
                "required": bool(attribute.get("required")),
                "display_name": attr_name,
            }
            props.append(prop)
        primary = str(actor.get("key_attribute") or "").strip()
        if not primary and props:
            primary = props[0]["name"]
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
        actor_name_to_id[actor_name] = type_id
        created.append(
            _result(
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
                    _result(
                        "link_type_skipped",
                        "objects",
                        canvas_id,
                        str(relation.get("display_name") or relation.get("name") or target_name),
                        "",
                        f"关系目标「{target_name}」解析不到对象，跳过",
                    )
                )
                continue
            rel_name = str(relation.get("name") or target_name or "").strip()
            seed = f"link:{canvas_id}:{rel_name}"
            link_id = _stable_id(seed, id_map)
            tech = _tech_name(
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
                _result(
                    "link_type",
                    "objects",
                    canvas_id,
                    str(relation.get("display_name") or rel_name),
                    link_id,
                    f"从对象「{obj.get('name')}」的关系「{rel_name}」转换",
                )
            )

    # ---- 4. behaviors → actions
    for behavior in data["behaviors"]:
        canvas_id = int(behavior["id"])
        display = _display(behavior)
        actor_name = str(behavior.get("actor") or "").strip()
        obj_name = str(behavior.get("object") or "").strip()
        obj_type_id = obj_name_to_id.get(obj_name)
        if obj_type_id is None:
            skipped.append(
                _result(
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
        action_id = _stable_id(seed, id_map)
        tech = _tech_name(behavior, "action", used_act_names)
        params: list[dict[str, Any]] = []
        for index, inp in enumerate(behavior.get("inputs") or []):
            inp_name = _to_snake(str(inp))
            if not inp_name:
                continue
            params.append(
                {
                    "id": _stable_id(f"param:{canvas_id}:{index}", id_map),
                    "name": inp_name,
                    "type": "string",
                    "required": True,
                    "display_name": str(inp),
                }
            )
        requires_approval = bool(behavior.get("needs_approval"))
        entry: dict[str, Any] = {
            "id": action_id,
            "name": tech,
            "display_name": display or tech,
            "description": str(behavior.get("description") or behavior.get("outcome") or ""),
            "object_type_id": obj_type_id,
            "parameters": params,
            "rules": [],
            "requires_approval": requires_approval,
            "source": {**source_meta, "canvas_kind": "behaviors", "canvas_id": canvas_id},
        }
        if behavior.get("trigger"):
            entry["trigger_description"] = str(behavior["trigger"])
        actions.append(entry)
        behavior_name_to_id[str(behavior.get("name"))] = action_id
        created.append(
            _result("action", "behaviors", canvas_id, display or tech, action_id, "从业务行为转换")
        )

    # ---- 5. rules → functions / action properties
    for rule in data["rules"]:
        canvas_id = int(rule["id"])
        display = _display(rule)
        rule_kind = str(rule.get("kind") or "constraint")
        applies_to = str(rule.get("applies_to") or "").strip()
        statement = str(rule.get("statement") or "").strip()

        if rule_kind in {"constraint", "validation"}:
            # 约束 / 校验规则挂到 function，以休眠态落地
            seed = f"function:{canvas_id}"
            fn_id = _stable_id(seed, id_map)
            tech = _tech_name(rule, "rule", used_fn_names)
            obj_type_id_ref = (
                obj_name_to_id.get(applies_to) or behavior_name_to_id.get(applies_to)
            )
            fn_entry: dict[str, Any] = {
                "id": fn_id,
                "name": tech,
                "display_name": display or tech,
                "description": statement,
                "kind": rule_kind,
                "enabled": False,
                "expression": "",  # 人工形式化
                "source": {**source_meta, "canvas_kind": "rules", "canvas_id": canvas_id},
            }
            if obj_type_id_ref:
                fn_entry["target_object_type_id"] = obj_type_id_ref
            if rule.get("error_message"):
                fn_entry["error_message"] = str(rule["error_message"])
            functions.append(fn_entry)
            created.append(
                _result(
                    "function",
                    "rules",
                    canvas_id,
                    display or tech,
                    fn_id,
                    "从约束/校验规则转换，以休眠态落地，待人工形式化",
                )
            )
        elif rule_kind == "alert":
            seed = f"sentinel:{canvas_id}"
            sent_id = _stable_id(seed, id_map)
            tech = _tech_name(rule, "sentinel", used_sent_names)
            obj_type_id_ref = obj_name_to_id.get(applies_to)
            sent_entry: dict[str, Any] = {
                "id": sent_id,
                "name": tech,
                "display_name": display or tech,
                "description": statement,
                "kind": "threshold",
                "muted": True,
                "condition": "",  # 人工形式化
                "source": {**source_meta, "canvas_kind": "rules", "canvas_id": canvas_id},
            }
            if obj_type_id_ref:
                sent_entry["target_object_type_id"] = obj_type_id_ref
            sentinels.append(sent_entry)
            created.append(
                _result(
                    "sentinel",
                    "rules",
                    canvas_id,
                    display or tech,
                    sent_id,
                    "从预警规则转换，以静默态落地，待人工配置触发条件",
                )
            )
        else:
            skipped.append(
                _result(
                    "rule_skipped",
                    "rules",
                    canvas_id,
                    display,
                    "",
                    f"规则类型 {rule_kind} 只进需求文档，不产生结构元素",
                )
            )

    # ---- 6. events → sentinels (muted)
    for event in data["events"]:
        canvas_id = int(event["id"])
        display = _display(event)
        source = str(event.get("source") or "").strip()
        seed = f"event_sentinel:{canvas_id}"
        sent_id = _stable_id(seed, id_map)
        tech = _tech_name(event, "event", used_sent_names)
        sent_entry = {
            "id": sent_id,
            "name": tech,
            "display_name": display or tech,
            "description": str(event.get("description") or ""),
            "kind": "event",
            "muted": True,
            "trigger_source": source,
            "payload_fields": [str(p) for p in event.get("payload") or [] if str(p).strip()],
            "condition": "",
            "source": {**source_meta, "canvas_kind": "events", "canvas_id": canvas_id},
        }
        sentinels.append(sent_entry)
        created.append(
            _result(
                "sentinel",
                "events",
                canvas_id,
                display or tech,
                sent_id,
                "从业务事件转换，以静默态落地，待人工配置",
            )
        )

    # ---- 7. scenarios / processes → document only
    for scenario in data["scenarios"]:
        skipped.append(
            _result(
                "scenario_skipped",
                "scenarios",
                int(scenario["id"]),
                _display(scenario),
                "",
                "业务场景只进需求文档，不产生结构元素",
            )
        )
    for process in data["processes"]:
        skipped.append(
            _result(
                "process_skipped",
                "processes",
                int(process["id"]),
                _display(process),
                "",
                "业务流程只进需求文档，不产生结构元素",
            )
        )

    snapshot: dict[str, Any] = {
        "object_types": object_types,
        "link_types": link_types,
        "actions": actions,
        "functions": functions,
        "sentinels": sentinels,
        "mappings": [],
        "link_mappings": [],
    }
    return {
        "snapshot": snapshot,
        "created": created,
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
