"""发布门禁的纯逻辑：结构引用、映射契约、映射告警（docs/ontology-design.html「门禁问题码」）。

问题形如 ReleaseGateIssue：{code, kind, id, name, message, field?, target_id?, target_name?}。
数据集信息由调用方传入 {dataset_id: DatasetInfo}，本模块不碰数据库。
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from ontology.sentinels import action_rule_error
from ontology.snapshot import (
    display_name,
    is_hidden_mapping_key,
    normalize_snapshot,
    parse_snapshot_uuid,
)


@dataclass(frozen=True)
class DatasetInfo:
    id: UUID
    name: str
    kind: str
    columns: tuple[str, ...]
    review_status: str  # not_required / pending_review / approved / rejected
    has_approved_version: bool


def _issue(
    code: str,
    kind: str,
    element: Mapping[str, Any],
    message: str,
    *,
    field: str | None = None,
    target: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    issue: dict[str, Any] = {
        "code": code,
        "kind": kind,
        "id": str(element.get("id", "")),
        "name": display_name(element),
        "message": message,
    }
    if field is not None:
        issue["field"] = field
    if target is not None:
        issue["target_id"] = str(target.get("id", ""))
        issue["target_name"] = display_name(target)
    return issue


def _bound_target(
    mapping: Mapping[str, Any], object_types: Sequence[Mapping[str, Any]]
) -> Mapping[str, Any] | None:
    target_id = mapping.get("target_object_type_id")
    if not target_id:
        return None
    return next((item for item in object_types if str(item.get("id")) == str(target_id)), None)


def resolve_mapping_target(
    mapping: Mapping[str, Any], object_types: Sequence[Mapping[str, Any]]
) -> Mapping[str, Any] | None:
    """映射的目标对象类型（同参考 query_service / formal_projection 的三级顺序）：
    显式绑定 → 绑定的类型已不存在或没绑定时，按 entity_class 匹配对象名，再匹配显示名 → 无（auto_create）。"""
    bound = _bound_target(mapping, object_types)
    if bound is not None:
        return bound
    entity_class = str(mapping.get("entity_class") or "")
    if not entity_class:
        return None
    return next(
        (item for item in object_types if item.get("name") == entity_class),
        None,
    ) or next((item for item in object_types if item.get("display_name") == entity_class), None)


def resolve_link_target(
    mapping: Mapping[str, Any], links: Mapping[str, dict[str, Any]],
) -> dict[str, Any] | None:
    """读取、增量保存和投影按相同次序匹配关系，避免旧 ID 失效后重复建边。"""
    bound = links.get(str(mapping.get("link_type_id")))
    if bound is not None:
        return bound
    name = mapping.get("relation_type")
    return next((link for link in links.values() if link.get("name") == name), None)


def mapping_binding_mode(
    mapping: Mapping[str, Any], object_types: Sequence[Mapping[str, Any]]
) -> str:
    """bound 只认绑定到现存类型的映射（同参考）；其余按名称解析得到的是 name_match。"""
    if _bound_target(mapping, object_types) is not None:
        return "bound"
    return "name_match" if resolve_mapping_target(mapping, object_types) else "auto_create"


def mapping_views(
    mappings: Sequence[Mapping[str, Any]], object_types: Sequence[Mapping[str, Any]]
) -> list[dict[str, Any]]:
    """对象映射叠加后端的解析结果（同参考 list_mappings 的 binding_mode / resolved_object_type），只用于展示，
    保存时 normalize_snapshot 会剥掉。"""
    views: list[dict[str, Any]] = []
    for mapping in mappings:
        target = resolve_mapping_target(mapping, object_types)
        views.append(
            {
                **dict(mapping),
                "binding_mode": mapping_binding_mode(mapping, object_types),
                "resolved_object_type": {
                    "id": str(target.get("id")),
                    "name": target.get("name"),
                    "display_name": target.get("display_name"),
                }
                if target is not None
                else None,
            }
        )
    return views


def mapping_dataset_ids(snapshot: Mapping[str, Any]) -> set[UUID]:
    normalized = normalize_snapshot(snapshot)
    ids: set[UUID] = set()
    for mapping in normalized["mappings"]:
        dataset_id = parse_snapshot_uuid(mapping.get("curated_dataset_id"))
        if dataset_id is not None:
            ids.add(dataset_id)
    for mapping in normalized["link_mappings"]:
        for key in ("src_dataset_id", "tgt_dataset_id", "edge_dataset_id"):
            dataset_id = parse_snapshot_uuid(mapping.get(key))
            if dataset_id is not None:
                ids.add(dataset_id)
    return ids


def action_rule_issues(snapshot: Mapping[str, Any]) -> list[dict[str, Any]]:
    """草稿允许分步建模，在试跑和发布时检查动作是否可执行。"""
    issues: list[dict[str, Any]] = []
    for action in snapshot.get("actions") or []:
        message = action_rule_error(action)
        if message:
            issues.append(_issue("action_rule_missing", "action", action, message, field="rules"))
    return issues


def structure_issues(snapshot: Mapping[str, Any]) -> list[dict[str, Any]]:
    data = normalize_snapshot(snapshot)
    issues: list[dict[str, Any]] = []
    object_ids = {str(item.get("id")) for item in data["object_types"]}
    link_ids = {str(item.get("id")) for item in data["link_types"]}
    action_ids = {str(item.get("id")) for item in data["actions"]}
    function_ids = {str(item.get("id")) for item in data["functions"]}
    for item in data["object_types"]:
        properties = [prop for prop in item.get("properties") or [] if isinstance(prop, Mapping)]
        if not any(prop.get("name") == item.get("primary_key") for prop in properties):
            issues.append(
                _issue(
                    "primary_key_missing",
                    "objectType",
                    item,
                    f"对象实体「{display_name(item)}」的主键 {item.get('primary_key') or '（空）'} 不是它的属性",
                    field="primary_key",
                    target=item,
                )
            )
        for prop in properties:
            if (
                prop.get("source") == "computed"
                and str(prop.get("function_id")) not in function_ids
            ):
                issues.append(
                    _issue(
                        "computed_function_missing",
                        "objectType",
                        item,
                        f"计算属性「{display_name(prop)}」绑定的函数不存在",
                        field=str(prop.get("name")),
                        target=item,
                    )
                )
    for item in data["link_types"]:
        if (
            str(item.get("source_object_type_id")) not in object_ids
            or str(item.get("target_object_type_id")) not in object_ids
        ):
            issues.append(
                _issue(
                    "dangling_reference",
                    "linkType",
                    item,
                    f"关系「{display_name(item)}」的端点对象实体不存在",
                    target=item,
                )
            )
    for item in data["actions"]:
        if str(item.get("object_type_id")) not in object_ids:
            issues.append(
                _issue(
                    "dangling_reference",
                    "action",
                    item,
                    f"动作「{display_name(item)}」作用的对象实体不存在",
                    field="object_type_id",
                )
            )
        if (
            item.get("validation_function_id")
            and str(item["validation_function_id"]) not in function_ids
        ):
            issues.append(
                _issue(
                    "dangling_reference",
                    "action",
                    item,
                    f"动作「{display_name(item)}」的校验函数不存在",
                    field="validation_function_id",
                )
            )
    for item in data["functions"]:
        broken_type = (
            item.get("target_object_type_id")
            and str(item["target_object_type_id"]) not in object_ids
        )
        broken_action = (
            item.get("target_action_id") and str(item["target_action_id"]) not in action_ids
        )
        if broken_type or broken_action:
            issues.append(
                _issue(
                    "dangling_reference",
                    "function",
                    item,
                    f"函数「{display_name(item)}」绑定的对象或动作不存在",
                )
            )
    for item in data["sentinels"]:
        bindings = [b for b in item.get("bindings") or [] if isinstance(b, Mapping)]
        links = [link for link in item.get("links") or [] if isinstance(link, Mapping)]
        source_action_id = item.get("source_action_id")
        broken = (
            any(str(b.get("object_type_id")) not in object_ids for b in bindings)
            or any(str(link.get("link_type_id")) not in link_ids for link in links)
            or (source_action_id is not None and str(source_action_id) not in action_ids)
            or any(str(action_id) not in action_ids for action_id in item.get("action_ids") or [])
        )
        if broken:
            issues.append(
                _issue(
                    "sentinel_reference_missing",
                    "sentinel",
                    item,
                    f"哨兵「{display_name(item)}」引用了不存在的对象、关系或动作",
                )
            )
    return issues


def _string_columns(mapping: Mapping[str, Any]) -> dict[str, str]:
    field_mapping = mapping.get("field_mapping") or {}
    return {
        str(name): column
        for name, column in field_mapping.items()
        if not is_hidden_mapping_key(str(name)) and isinstance(column, str)
    }


def mapping_issues(
    snapshot: Mapping[str, Any], datasets: Mapping[UUID, DatasetInfo]
) -> list[dict[str, Any]]:
    data = normalize_snapshot(snapshot)
    issues: list[dict[str, Any]] = []
    for object_type in data["object_types"]:
        mappings = [
            item
            for item in data["mappings"]
            if (target := resolve_mapping_target(item, data["object_types"])) is not None
            and str(target.get("id")) == str(object_type.get("id"))
        ]
        if not mappings:
            issues.append(
                _issue(
                    "object_type_mapping_required",
                    "objectType",
                    object_type,
                    f"对象实体「{display_name(object_type)}」还没有配置数据映射",
                    target=object_type,
                )
            )
            continue
        for mapping in mappings:
            dataset_id = parse_snapshot_uuid(mapping.get("curated_dataset_id"))
            dataset = datasets.get(dataset_id) if dataset_id is not None else None
            label = {**mapping, "name": dataset.name if dataset else mapping.get("entity_class")}
            if dataset is None:
                issues.append(
                    _issue(
                        "mapping_dataset_missing",
                        "mapping",
                        label,
                        f"映射引用的数据集 {dataset_id if dataset_id is not None else '（空）'} 不存在",
                        field="curated_dataset_id",
                        target=object_type,
                    )
                )
                continue
            columns = _string_columns(mapping)
            for prop in object_type.get("properties") or []:
                if (
                    not isinstance(prop, Mapping)
                    or prop.get("source") == "computed"
                    or not prop.get("required")
                ):
                    continue
                if str(prop.get("name")) not in columns:
                    issues.append(
                        _issue(
                            "mapping_property_missing",
                            "mapping",
                            label,
                            f"必填属性「{display_name(prop)}」尚未映射数据列",
                            field=str(prop.get("name")),
                            target=object_type,
                        )
                    )
            for prop_name, column in columns.items():
                if column not in dataset.columns:
                    issues.append(
                        _issue(
                            "mapping_field_mapping_invalid",
                            "mapping",
                            label,
                            f"属性「{prop_name}」映射的列 {column} 在数据集「{dataset.name}」中不存在",
                            field=prop_name,
                            target=object_type,
                        )
                    )
            primary = mapping.get("field_mapping", {}).get("__primary_key__")
            if isinstance(primary, str) and primary:
                missing = [
                    col
                    for col in primary.split(",")
                    if col.strip() and col.strip() not in dataset.columns
                ]
                if missing:
                    issues.append(
                        _issue(
                            "mapping_field_mapping_invalid",
                            "mapping",
                            label,
                            f"主键列 {'、'.join(missing)} 在数据集「{dataset.name}」中不存在",
                            field="__primary_key__",
                            target=object_type,
                        )
                    )
            elif str(object_type.get("primary_key")) not in columns:
                issues.append(
                    _issue(
                        "primary_key_missing",
                        "mapping",
                        label,
                        f"映射没有给主键属性 {object_type.get('primary_key')} 指定数据列",
                        field="__primary_key__",
                        target=object_type,
                    )
                )
            if dataset.kind == "curated" and not dataset.has_approved_version:
                issues.append(
                    _issue(
                        "dataset_review_pending",
                        "mapping",
                        label,
                        f"成品数据集「{dataset.name}」还没有审核通过的版本",
                        target=object_type,
                    )
                )
    for mapping in data["link_mappings"]:
        for key in ("src_dataset_id", "tgt_dataset_id", "edge_dataset_id"):
            dataset_id = mapping.get(key)
            if dataset_id is not None and parse_snapshot_uuid(dataset_id) not in datasets:
                issues.append(
                    _issue(
                        "mapping_dataset_missing",
                        "linkMapping",
                        {**mapping, "name": mapping.get("relation_type")},
                        f"关系映射引用的数据集 {dataset_id} 不存在",
                        field=key,
                    )
                )
    return issues


def mapping_warnings(
    snapshot: Mapping[str, Any], datasets: Mapping[UUID, DatasetInfo]
) -> list[dict[str, str]]:
    data = normalize_snapshot(snapshot)
    warnings: list[dict[str, str]] = []
    mapped_links = {str(item.get("link_type_id")) for item in data["link_mappings"]}
    for link_type in data["link_types"]:
        if str(link_type.get("id")) not in mapped_links:
            warnings.append(
                {
                    "code": "link_type_mapping_required",
                    "message": f"关系「{display_name(link_type)}」尚未配置映射，试跑不会产生该关系实例",
                }
            )
    optional_gaps = 0
    for mapping in data["mappings"]:
        dataset_id = parse_snapshot_uuid(mapping.get("curated_dataset_id"))
        dataset = datasets.get(dataset_id) if dataset_id is not None else None
        if (
            dataset is not None
            and dataset.kind == "curated"
            and dataset.review_status in {"pending_review", "rejected"}
        ):
            state = "已驳回" if dataset.review_status == "rejected" else "待审核"
            warnings.append(
                {
                    "code": "dataset_review_pending",
                    "message": f"数据集「{dataset.name}」最新版本{state}，试跑使用最近一次已批准版本",
                }
            )
        if mapping_binding_mode(mapping, data["object_types"]) == "auto_create":
            warnings.append(
                {
                    "code": "mapping_auto_create",
                    "message": f"映射「{mapping.get('entity_class')}」未绑定对象实体，灌入时将跳过",
                }
            )
        target = resolve_mapping_target(mapping, data["object_types"])
        if target is not None:
            columns = _string_columns(mapping)
            optional_gaps += sum(
                1
                for prop in target.get("properties") or []
                if isinstance(prop, Mapping)
                and prop.get("source") != "computed"
                and str(prop.get("name")) not in columns
            )
    if optional_gaps:
        warnings.append(
            {
                "code": "mapping_optional_property_missing",
                "message": f"{optional_gaps} 个可选属性没有映射数据列，对应字段将为空",
            }
        )
    return warnings
