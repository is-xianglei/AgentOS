"""业务画布：七类元素的严格 schema、增量合并、投影与快照反向投影。

画布是探索会话的权威工作态：对话只能经工具写它，前端只读。所有写操作带 revision 乐观锁；
子项（属性、关系、流程步骤等）按 id、其次自然键增量合并，显式传空数组才清空，删除单个子项用
``{"id": 1, "_delete": true}``。本模块是纯函数，不读数据库、不调模型，便于单测与回放。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from copy import deepcopy
from types import GenericAlias
from typing import Annotated, Any, Literal, get_args, get_origin

from pydantic import BaseModel, ConfigDict, Field, ValidationError, create_model, field_validator

from core.errors import AgentException
from ontology import snapshot as snap
from ontology.errors import ontology_error
from ontology.semantic import CANVAS_KINDS

type Cardinality = Literal["one-to-one", "one-to-many", "many-to-one", "many-to-many"]
MAX_PROJECT_LIMIT = 200
_MAX_VALIDATION_ERRORS = 20


def _invalid(message: str, details: dict[str, Any] | None = None) -> AgentException:
    return ontology_error("exploration_canvas_invalid", message, details)


def _conflict(expected: int, current: int):
    return ontology_error(
        "exploration_canvas_conflict",
        f"画布版本已变化：期望 {expected}，当前 {current}",
        {"expected_canvas_version": expected, "canvas_version": current},
    )


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)


class Attribute(_Strict):
    id: int | None = Field(default=None, ge=1)
    name: str = Field(min_length=1, max_length=120)
    display_name: str = Field(min_length=1, max_length=200)
    type_hint: Literal["string", "integer", "decimal", "boolean", "date", "datetime", "enum"]
    required: bool = False
    enum: list[str] = Field(default_factory=list)
    notes: str = ""

    @field_validator("name")
    @classmethod
    def _check_name(cls, value: str) -> str:
        if not snap.PROPERTY_NAME_PATTERN.fullmatch(value):
            raise ValueError("字段名必须是英文标识符，例如 customer_id")
        return value

    @field_validator("display_name")
    @classmethod
    def _check_display_name(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("业务显示名不能为空")
        return value.strip()


class Relation(_Strict):
    id: int | None = Field(default=None, ge=1)
    target: str = Field(min_length=1, max_length=120)
    name: str | None = Field(default=None, max_length=120)
    display_name: str | None = Field(default=None, max_length=200)
    cardinality: Cardinality | None = Field(
        default=None, description="关系基数，使用连字符拼写，例如 many-to-many"
    )


class ObjectElement(_Strict):
    id: int | None = Field(default=None, ge=1)
    name: str = Field(min_length=1, max_length=120)
    display_name: str | None = Field(default=None, max_length=200)
    description: str = ""
    key_attribute: str | None = Field(default=None, max_length=120)
    attributes: list[Attribute] = Field(default_factory=list)
    relations: list[Relation] = Field(default_factory=list)


class ActorElement(_Strict):
    id: int | None = Field(default=None, ge=1)
    name: str = Field(min_length=1, max_length=120)
    display_name: str | None = Field(default=None, max_length=200)
    description: str = ""
    kind: Literal["person", "org", "system", "role"] = "person"
    responsibilities: list[str] = Field(default_factory=list)
    key_attribute: str | None = Field(default=None, max_length=120)
    attributes: list[Attribute] = Field(default_factory=list)


class BehaviorElement(_Strict):
    id: int | None = Field(default=None, ge=1)
    name: str = Field(min_length=1, max_length=120)
    display_name: str | None = Field(default=None, max_length=200)
    description: str = ""
    actor: str = ""
    object: str = ""
    trigger: str = ""
    inputs: list[Attribute] = Field(default_factory=list)
    outcome: str = ""
    from_state: str = ""
    to_state: str = ""
    constraints: list[str] = Field(default_factory=list)
    needs_approval: bool = False


class EventElement(_Strict):
    id: int | None = Field(default=None, ge=1)
    name: str = Field(min_length=1, max_length=120)
    display_name: str | None = Field(default=None, max_length=200)
    description: str = ""
    source: str = ""
    payload: list[str] = Field(default_factory=list)
    consequences: list[str] = Field(default_factory=list)


class RuleElement(_Strict):
    id: int | None = Field(default=None, ge=1)
    name: str = Field(min_length=1, max_length=120)
    display_name: str | None = Field(default=None, max_length=200)
    description: str = ""
    kind: Literal["constraint", "validation", "derivation", "approval", "alert"] = "constraint"
    applies_to: str = ""
    statement: str = ""
    error_message: str = ""


class ScenarioElement(_Strict):
    id: int | None = Field(default=None, ge=1)
    name: str = Field(min_length=1, max_length=120)
    display_name: str | None = Field(default=None, max_length=200)
    description: str = ""
    goal: str = ""
    actors: list[str] = Field(default_factory=list)
    steps: list[str] = Field(default_factory=list)
    objects: list[str] = Field(default_factory=list)
    behaviors: list[str] = Field(default_factory=list)
    branches: list[str] = Field(default_factory=list)
    expected_outcome: str = ""
    process_ref: str = ""
    metrics: list[str] = Field(default_factory=list)


class ProcessStep(_Strict):
    """流程步骤。步骤名称放在 name，流程的显示名和描述仍属于流程。"""

    id: int | None = Field(default=None, ge=1)
    seq: int | None = Field(default=None, ge=1)
    name: str = Field(min_length=1, max_length=120)
    actor: str = ""
    behavior: str = ""
    inputs: list[str] = Field(default_factory=list)
    outputs: list[str] = Field(default_factory=list)


class ProcessBranch(_Strict):
    id: int | None = Field(default=None, ge=1)
    from_step: str | int | None = None
    to_step: str | int | None = None
    condition: str = ""
    kind: str = ""


class Metric(_Strict):
    id: int | None = Field(default=None, ge=1)
    name: str = Field(min_length=1, max_length=120)
    formula: str = ""
    source_objects: list[str] = Field(default_factory=list)


class ProcessElement(_Strict):
    id: int | None = Field(default=None, ge=1)
    name: str = Field(min_length=1, max_length=120)
    display_name: str | None = Field(default=None, max_length=200)
    description: str = ""
    steps: list[ProcessStep] = Field(default_factory=list)
    branches: list[ProcessBranch] = Field(default_factory=list)
    objects: list[str] = Field(default_factory=list)
    metrics: list[Metric] = Field(default_factory=list)


_MODELS: dict[str, type[_Strict]] = {
    "objects": ObjectElement,
    "actors": ActorElement,
    "behaviors": BehaviorElement,
    "events": EventElement,
    "rules": RuleElement,
    "scenarios": ScenarioElement,
    "processes": ProcessElement,
}

# 需要按子项增量合并的字段；其余数组字段整体替换。
_SUBITEMS: dict[str, tuple[str, ...]] = {
    "objects": ("attributes", "relations"),
    "actors": ("attributes",),
    "behaviors": ("inputs",),
    "processes": ("steps", "branches", "metrics"),
}

_FIELD_LISTS = {"objects": "attributes", "actors": "attributes", "behaviors": "inputs"}


def _patch_model(
    model: type[_Strict],
    subitems: tuple[str, ...] = (),
    *,
    deletable: bool = False,
) -> type[_Strict]:
    """沿用画布字段和校验，只使字段可省略。完整性在合并后检查。"""
    fields: dict[str, Any] = {}
    for name, field in model.model_fields.items():
        attributes = field.asdict()["attributes"]
        attributes.pop("default")
        attributes.pop("default_factory")
        annotation: object = field.annotation
        if name in subitems:
            (subitem_model,) = get_args(annotation)
            annotation = GenericAlias(list, _patch_model(subitem_model, deletable=True))
        # 只给未提供的字段默认值，显式 null 仍按原字段的类型校验。
        fields[name] = (
            Annotated[annotation, *field.metadata, Field(**attributes)],
            Field(default_factory=lambda: None),
        )
    if deletable:
        fields["delete_subitem"] = (
            bool,
            Field(
                default=False,
                alias="_delete",
                strict=True,
                description="按子项 ID 或自然键匹配并删除",
            ),
        )
    return create_model(f"{model.__name__}Patch", __base__=model, **fields)


_PATCH_MODELS = {
    kind: _patch_model(model, _SUBITEMS.get(kind, ())) for kind, model in _MODELS.items()
}


def element_patch_schema() -> dict[str, Any]:
    """生成 upsert 的 kind 分支。根级仍使用普通对象，便于多个模型供应商接收。"""
    definitions: dict[str, Any] = {}
    branches: list[dict[str, Any]] = []
    for kind, model in _PATCH_MODELS.items():
        schema = model.model_json_schema(by_alias=True)
        definitions.update(schema.pop("$defs", {}))
        definitions[model.__name__] = schema
        properties = {
            "kind": {"const": kind},
            "elements": {"items": {"$ref": f"#/$defs/{model.__name__}"}},
        }
        branches.append({"properties": properties})
    return {"$defs": definitions, "oneOf": branches}


def _patch_errors(
    model: type[_Strict],
    index: int,
    exc: ValidationError,
    limit: int,
) -> list[dict[str, Any]]:
    """提供输入路径和修复提示，避免把原始输入或依赖库上下文回传。"""
    result: list[dict[str, Any]] = []
    errors = exc.errors(include_input=False, include_url=False, include_context=False)
    for error in errors[:limit]:
        location = error["loc"]
        path = f"elements[{index}]"
        for part in location:
            path += f"[{part}]" if isinstance(part, int) else f".{part[:80]}"
        feedback: dict[str, Any] = {
            "path": path,
            "message": error["msg"],
            "code": error["type"],
        }
        if error["type"] == "extra_forbidden":
            field_model = model
            field = model.model_fields.get(str(location[0]))
            if len(location) > 1 and field is not None and get_origin(field.annotation) is list:
                (field_model,) = get_args(field.annotation)
            feedback["message"] = "不支持此字段"
            feedback["allowed_fields"] = [
                field.alias or name for name, field in field_model.model_fields.items()
            ]
        result.append(feedback)
    return result


def validate_element_patches(
    kind: str,
    elements: Sequence[Mapping[str, Any]],
) -> None:
    """写入前汇总补丁的结构问题，保留原始补丁供合并匹配 ID 和自然键。"""
    model = _PATCH_MODELS[kind]
    errors: list[dict[str, Any]] = []
    error_count = 0
    first_error: ValidationError | None = None
    for index, element in enumerate(elements):
        try:
            model.model_validate(element)
        except ValidationError as exc:
            if first_error is None:
                first_error = exc
            error_count += exc.error_count()
            remaining = _MAX_VALIDATION_ERRORS - len(errors)
            if remaining:
                errors.extend(_patch_errors(model, index, exc, remaining))
    if first_error is not None:
        details = {
            "kind": kind,
            "errors": errors,
            "error_count": error_count,
        }
        raise _invalid("画布写入参数不合法，请按字段修正后重试", details) from first_error


def empty_canvas() -> dict[str, Any]:
    return {"revision": 0, **{kind: [] for kind in CANVAS_KINDS}}


def _subitem_key(kind: str, field: str, item: Mapping[str, Any]) -> tuple[Any, ...] | None:
    if _FIELD_LISTS.get(kind) == field or (kind, field) in {
        ("objects", "relations"), ("processes", "metrics")
    }:
        name = item.get("name")
        return (name,) if name else None
    if (kind, field) == ("processes", "steps"):
        if item.get("name"):
            return (item.get("seq"), item.get("name"))
        return None
    if (kind, field) == ("processes", "branches"):
        return (item.get("from_step"), item.get("to_step"), item.get("condition"))
    return None


def _assign_ids(kind: str, items: list[dict[str, Any]]) -> None:
    used: set[int] = set()
    for item in items:
        item_id = item.get("id")
        if item_id is not None:
            if item_id in used:
                raise _invalid(f"{kind} 元素 ID {item_id} 重复")
            used.add(item_id)
    counter = max(used, default=0)
    for item in items:
        if item.get("id") is None:
            counter += 1
            item["id"] = counter
        for field in _SUBITEMS.get(kind, ()):
            subitems = item.get(field) or []
            sub_used = {sub.get("id") for sub in subitems if sub.get("id") is not None}
            sub_counter = max(sub_used, default=0)
            seen: set[int] = set()
            for sub in subitems:
                sub_id = sub.get("id")
                if sub_id is None:
                    sub_counter += 1
                    sub["id"] = sub_counter
                    seen.add(sub_counter)
                elif sub_id in seen:
                    raise _invalid(f"{kind}.{field} 子项 ID {sub_id} 重复")
                else:
                    seen.add(sub_id)


def _validate_items(kind: str, items: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    model = _MODELS[kind]
    result: list[dict[str, Any]] = []
    for index, item in enumerate(items):
        try:
            result.append(model.model_validate(item).model_dump(mode="json"))
        except ValidationError as exc:
            first = exc.errors()[0]
            location = ".".join(str(part) for part in first.get("loc") or ())
            raise _invalid(
                f"{kind}[{index}] 的 {location} 不合法：{first.get('msg')}",
                {"kind": kind, "index": index, "name": item.get("name"), "field": location},
            ) from exc
        field = _FIELD_LISTS.get(kind)
        if field is not None:
            _check_field_names(result[-1][field], kind, field, result[-1]["name"])
    return result


def _check_field_names(
    fields: Sequence[Mapping[str, Any]], kind: str, field: str, owner: str
) -> None:
    names: set[str] = set()
    for item in fields:
        name = item.get("name")
        if not isinstance(name, str) or not name:
            continue
        if name in names:
            raise _invalid(
                f"{kind}「{owner}」的 {field} 中字段「{name}」重复",
                {"kind": kind, "name": owner, "field": field, "field_name": name},
            )
        names.add(name)


def _check_unique_names(canvas: Mapping[str, Any]) -> None:
    for kind in CANVAS_KINDS:
        seen: dict[str, int] = {}
        for item in canvas[kind]:
            name = str(item.get("name") or "")
            key = name.strip().lower()
            if key in seen:
                raise _invalid(
                    f"{kind} 中存在重名元素「{name}」",
                    {"kind": kind, "name": name, "ids": [seen[key], item.get("id")]},
                )
            seen[key] = int(item.get("id") or 0)


def normalize_canvas(
    raw: Mapping[str, Any] | None, *, revision: int | None = None
) -> dict[str, Any]:
    """校验并补全画布：七类集合齐全、元素 id 生成、名称唯一；未知顶层字段拒绝。"""
    data = dict(raw or {})
    unknown = set(data) - set(CANVAS_KINDS) - {"revision"}
    if unknown:
        raise _invalid("画布有不支持的字段", {"fields": sorted(unknown)})
    current = revision if revision is not None else int(data.get("revision") or 0)
    canvas: dict[str, Any] = {"revision": max(0, int(current))}
    for kind in CANVAS_KINDS:
        items = data.get(kind) or []
        if not isinstance(items, list):
            raise _invalid(f"{kind} 必须是数组", {"kind": kind})
        normalized = _validate_items(kind, [deepcopy(item) for item in items])
        _assign_ids(kind, normalized)
        canvas[kind] = normalized
    _check_unique_names(canvas)
    return canvas


def canvas_counts(canvas: Mapping[str, Any]) -> dict[str, int]:
    data = normalize_canvas(canvas)
    return {kind: len(data[kind]) for kind in CANVAS_KINDS}


def canvas_fingerprint(canvas: Mapping[str, Any]) -> str:
    """画布内容指纹；revision 不进指纹，内容没变指纹就不变。"""
    data = normalize_canvas(canvas)
    content = {kind: data[kind] for kind in CANVAS_KINDS}
    return snap.sha256_text(snap.canonical_json(content))


# ------------------------------------------------------------------ 写入


def _match_element(items: Sequence[Mapping[str, Any]], patch: Mapping[str, Any]) -> int | None:
    patch_id = patch.get("id")
    if patch_id is not None:
        for index, item in enumerate(items):
            if item.get("id") == patch_id:
                return index
        return None
    name = str(patch.get("name") or "").strip()
    if name:
        for index, item in enumerate(items):
            if str(item.get("name") or "").strip() == name:
                return index
    return None


def _match_subitem(
    items: Sequence[Mapping[str, Any]], patch: Mapping[str, Any], kind: str, field: str
) -> int | None:
    patch_id = patch.get("id")
    if patch_id is not None:
        for index, item in enumerate(items):
            if item.get("id") == patch_id:
                return index
        return None
    key = _subitem_key(kind, field, patch)
    if key is None:
        return None
    for index, item in enumerate(items):
        if _subitem_key(kind, field, item) == key:
            return index
    return None


def _merge_subitems(
    existing: Sequence[Mapping[str, Any]],
    patches: Sequence[Any],
    kind: str,
    field: str,
    owner: str,
) -> list[dict[str, Any]]:
    # 显式传 [] 是清空整表；没有提供这个字段时调用方不会进来。
    if not patches:
        return []
    if _FIELD_LISTS.get(kind) == field:
        named_patches = [
            patch for patch in patches if isinstance(patch, Mapping) and not patch.get("_delete")
        ]
        _check_field_names(named_patches, kind, field, owner)
    result = [deepcopy(dict(item)) for item in existing]
    for patch in patches:
        if not isinstance(patch, Mapping):
            raise _invalid(f"{kind}.{field} 的子项必须是对象")
        item = deepcopy(dict(patch))
        delete = bool(item.pop("_delete", False))
        index = _match_subitem(result, item, kind, field)
        if delete:
            if index is not None:
                result.pop(index)
            continue
        if index is not None:
            current = result[index]
            if item.get("id") is not None and item["id"] != current.get("id"):
                raise _invalid(f"{kind}.{field} 子项 ID {item['id']} 不存在")
            item.pop("id", None)
            result[index] = {**current, **item}
        else:
            if item.get("id") is not None:
                raise _invalid(f"{kind}.{field} 子项 ID {item['id']} 不存在")
            result.append(item)
    return result


def _merge_element(
    existing: Mapping[str, Any] | None, patch: Mapping[str, Any], kind: str
) -> dict[str, Any]:
    merged = deepcopy(dict(existing or {}))
    for key, value in patch.items():
        if key == "id":
            continue
        if key in _SUBITEMS.get(kind, ()) and isinstance(value, list):
            owner = str(patch.get("name") or merged.get("name") or "")
            merged[key] = _merge_subitems(merged.get(key) or [], value, kind, key, owner)
        else:
            merged[key] = deepcopy(value)
    if not str(merged.get("name") or "").strip():
        raise _invalid(f"{kind} 元素必须提供 name")
    return merged


def merge_elements(
    canvas: Mapping[str, Any],
    kind: str,
    elements: Sequence[Mapping[str, Any]],
    *,
    expected_revision: int | None = None,
) -> dict[str, Any]:
    """按 id / name 增量写入元素；返回新画布（revision 已加 1）。"""
    if kind not in CANVAS_KINDS:
        raise _invalid(f"未知的画布类别: {kind}", {"kind": kind})
    data = normalize_canvas(canvas)
    current = int(data["revision"])
    if expected_revision is not None and expected_revision != current:
        raise _conflict(expected_revision, current)
    items = list(data[kind])
    for patch in elements:
        if not isinstance(patch, Mapping):
            raise _invalid(f"{kind} 的元素必须是对象")
        item = deepcopy(dict(patch))
        index = _match_element(items, item)
        if index is None:
            if item.get("id") is not None:
                raise _invalid(f"{kind} 元素 ID {item['id']} 不存在")
            items.append(_merge_element(None, item, kind))
        else:
            items[index] = _merge_element(items[index], item, kind)
    data[kind] = items
    data["revision"] = current + 1
    return normalize_canvas(data)


def remove_elements(
    canvas: Mapping[str, Any],
    kind: str,
    ids: Sequence[int | str],
    *,
    expected_revision: int | None = None,
) -> tuple[dict[str, Any], list[int]]:
    """按 id 或 name 移除元素；返回新画布与被移除的元素 id。"""
    if kind not in CANVAS_KINDS:
        raise _invalid(f"未知的画布类别: {kind}", {"kind": kind})
    data = normalize_canvas(canvas)
    current = int(data["revision"])
    if expected_revision is not None and expected_revision != current:
        raise _conflict(expected_revision, current)
    keys = {str(item) for item in ids}
    kept: list[dict[str, Any]] = []
    removed: list[int] = []
    for item in data[kind]:
        if str(item.get("id")) in keys or str(item.get("name")) in keys:
            removed.append(int(item["id"]))
        else:
            kept.append(item)
    if not removed:
        return data, []
    data[kind] = kept
    data["revision"] = current + 1
    return normalize_canvas(data), removed


# ------------------------------------------------------------------ 读取


def project_elements(
    canvas: Mapping[str, Any],
    kind: str | None = None,
    fields: Sequence[str] | None = None,
    nested_field: str | None = None,
    offset: int = 0,
    limit: int = 100,
) -> dict[str, Any]:
    """读画布的投影：按类别、字段、子项分页；返回 canvas_version 与总数。"""
    if kind is not None and kind not in CANVAS_KINDS:
        raise _invalid(f"未知的画布类别: {kind}", {"kind": kind})
    if offset < 0:
        raise _invalid("offset 不能为负数")
    if limit < 1 or limit > MAX_PROJECT_LIMIT:
        raise _invalid(f"limit 必须在 1～{MAX_PROJECT_LIMIT} 之间")
    data = normalize_canvas(canvas)
    kinds = (kind,) if kind is not None else CANVAS_KINDS
    if fields is not None:
        if kind is None:
            raise _invalid("按字段投影时必须指定 kind")
        allowed = set(_MODELS[kind].model_fields)
        unknown = set(fields) - allowed
        if unknown:
            raise _invalid("字段不在该类别里", {"fields": sorted(unknown)})
    if nested_field is not None:
        if kind is None:
            raise _invalid("读取子项时必须指定 kind")
        if nested_field not in _SUBITEMS.get(kind, ()):
            raise _invalid(f"{kind} 没有可分页的子项 {nested_field}")
        rows: list[dict[str, Any]] = []
        for item in data[kind]:
            for sub in item.get(nested_field) or []:
                rows.append(
                    {
                        "element_id": item.get("id"),
                        "element_name": item.get("name"),
                        **dict(sub),
                    }
                )
        return {
            "canvas_version": data["revision"],
            "kind": kind,
            "nested_field": nested_field,
            "total": len(rows),
            "items": rows[offset : offset + limit],
        }

    items: list[dict[str, Any]] = []
    for current_kind in kinds:
        for item in data[current_kind]:
            row = dict(item)
            if fields is not None:
                row = {key: row.get(key) for key in fields}
            if kind is None:
                row["canvas_kind"] = current_kind
            items.append(row)
    return {
        "canvas_version": data["revision"],
        "kind": kind,
        "total": len(items),
        "items": items[offset : offset + limit],
    }


# ------------------------------------------------------------------ 快照反向投影


def _fields_from_snapshot(items: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    fields: list[dict[str, Any]] = []
    for item in items:
        name = item.get("name")
        if not name:
            continue
        # 本体快照的 number 允许小数，投影到画布时不能假定为整数。
        type_hint = item.get("type") or "string"
        if type_hint == "number":
            type_hint = "decimal"
        fields.append({
            "name": name,
            "display_name": item.get("display_name") or name,
            "type_hint": type_hint,
            "required": bool(item.get("required", False)),
            "enum": list(item.get("allowed_values") or []),
            "notes": item.get("description") or "",
        })
    return fields


def canvas_from_snapshot(snapshot: Mapping[str, Any] | None) -> dict[str, Any]:
    """把本体快照反向投影成初始画布：对象类型、属性、链接与动作；主体 / 事件 / 规则等留空。"""
    data = snap.normalize_snapshot(snapshot)
    object_names = {
        str(item.get("id")): str(item.get("name") or item.get("display_name") or "")
        for item in data["object_types"]
    }
    object_canvas: list[dict[str, Any]] = []
    for item in data["object_types"]:
        object_id = str(item.get("id"))
        attributes = _fields_from_snapshot(item.get("properties") or [])
        relations: list[dict[str, Any]] = []
        for link in data["link_types"]:
            if str(link.get("source_object_type_id")) != object_id:
                continue
            target_id = str(link.get("target_object_type_id"))
            target = object_names.get(target_id)
            if not target:
                continue
            relations.append(
                {
                    "target": target,
                    "name": str(link.get("name") or ""),
                    "display_name": link.get("display_name"),
                    "cardinality": link.get("cardinality"),
                }
            )
        object_canvas.append(
            {
                "name": str(item.get("name") or ""),
                "display_name": item.get("display_name"),
                "description": str(item.get("description") or ""),
                "key_attribute": item.get("primary_key"),
                "attributes": attributes,
                "relations": relations,
            }
        )
    behaviors: list[dict[str, Any]] = []
    for action in data["actions"]:
        object_type_id = str(action.get("object_type_id") or "")
        behaviors.append(
            {
                "name": str(action.get("name") or ""),
                "display_name": action.get("display_name"),
                "description": str(action.get("description") or ""),
                "object": object_names.get(object_type_id, ""),
                "inputs": _fields_from_snapshot(action.get("parameters") or []),
                "needs_approval": bool(action.get("requires_approval", False)),
            }
        )
    return normalize_canvas({"objects": object_canvas, "behaviors": behaviors})
