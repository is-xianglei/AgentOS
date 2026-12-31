"""把明确的业务属性和端点绑定编译为工作台映射，不使用字段名或列顺序推断关系。"""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid7

from dataset.schemas import MappingDataset
from ontology import snapshot as snap
from ontology.errors import ontology_error
from ontology.exploration.mapping_schemas import LinkConnection, MappingPlan, ObjectConnection
from ontology.gates import resolve_link_target, resolve_mapping_target
from ontology.mapping_suggestions.candidates import types_compatible
from ontology.projection import primary_columns

type Element = dict[str, Any]
type Columns = dict[str, str]
_ORIGINS = "__property_dataset_ids__"
_ENDPOINTS = ("edge_dataset_id", "src_dataset_id", "tgt_dataset_id", "src_key", "tgt_key")


@dataclass(frozen=True)
class MappingResult:
    mappings: list[Element]
    link_mappings: list[Element]
    changes: list[Element]
    warnings: list[str]


def plan_dataset_ids(snapshot: Mapping[str, Any], plan: MappingPlan) -> set[UUID]:
    """只复核本批涉及的表及单表关系依赖的对象身份，避免无关流水线刷新使方案失效。"""
    ids = {item.dataset_id for item in plan.objects}
    touched = {str(item.object_type_id) for item in plan.objects}
    planned = {str(item.link_type_id) for item in plan.links}
    edge_links: set[str] = set()
    for item in plan.links:
        if item.edge_dataset_id:
            ids.add(item.edge_dataset_id)
            edge_links.add(str(item.link_type_id))
        elif item.src_dataset_id and item.tgt_dataset_id:
            ids.update((item.src_dataset_id, item.tgt_dataset_id))

    links = {link["id"]: link for link in snapshot.get("link_types") or []}
    for row in snapshot.get("link_mappings") or []:
        edge_id = snap.parse_snapshot_uuid(row.get("edge_dataset_id"))
        if not edge_id:
            continue
        link = resolve_link_target(row, links)
        if not link or link["id"] in planned:
            continue
        endpoints = {link.get("source_object_type_id"), link.get("target_object_type_id")}
        if not touched.isdisjoint(endpoints):
            ids.add(edge_id)
            edge_links.add(link["id"])

    owners = set()
    for key in edge_links:
        if key in links:
            owners.add(links[key].get("source_object_type_id"))
            owners.add(links[key].get("target_object_type_id"))
    if owners:
        for row in snapshot.get("mappings") or []:
            obj = resolve_mapping_target(row, snapshot.get("object_types") or [])
            dataset_id = snap.parse_snapshot_uuid(row.get("curated_dataset_id"))
            if obj and obj["id"] in owners and dataset_id:
                ids.add(dataset_id)
    return ids


def _set_value(data: Element, name: str, value: Any, overwrite: bool, label: str) -> None:
    old = data.get(name)
    if old is not None and old != value and not overwrite:
        raise ontology_error(
            "conflict", f"「{label}」已配置 {name}，请核实是否改接",
            {"field": name, "existing": old, "proposed": value},
        )
    data[name] = value


def _validate_properties(
    target: Element,
    fields: Element,
    types_by_property: dict[str, str | None],
) -> None:
    properties = {prop["name"]: prop for prop in target.get("properties") or []}
    label = snap.display_name(target)
    for name, column in fields.items():
        if snap.is_hidden_mapping_key(name):
            continue
        prop = properties.get(name)
        if not prop or prop.get("source") == "computed":
            raise ontology_error("validation_failed", f"「{label}.{name}」不存在或为计算属性")
        column_type = types_by_property.get(name)
        if column_type is None:
            raise ontology_error("validation_failed", f"「{label}.{name}」的来源列「{column}」不存在")
        kind = prop.get("type") or prop.get("type_hint") or "string"
        if not types_compatible(column_type, kind):
            raise ontology_error(
                "validation_failed",
                f"列「{column}」类型 {column_type} 无法映射到「{label}.{name}」的 {kind} 属性",
            )
    missing = [
        name for name, prop in properties.items()
        if prop.get("required") and prop.get("source") != "computed" and name not in fields
    ]
    if missing:
        raise ontology_error(
            "validation_failed", f"「{label}」缺少必填属性映射", {"missing": missing},
        )


def _object_mapping(
    item: ObjectConnection, obj: Element, existing: Element | None, columns: Columns,
    overwrite: bool,
) -> Element:
    fields = dict((existing or {}).get("field_mapping") or {})
    primary = obj.get("primary_key")
    previous = fields.get(primary)
    for binding in item.bindings:
        if snap.is_hidden_mapping_key(binding.property):
            raise ontology_error("validation_failed", "不能直接设置映射的保留字段")
        _set_value(fields, binding.property, binding.column, overwrite, snap.display_name(obj))
    types = {name: columns.get(col) for name, col in fields.items() if isinstance(col, str)}
    _validate_properties(obj, fields, types)
    declared = item.primary_key_columns
    if declared:
        if len(set(declared)) != len(declared) or any(
            "," in col or col.strip() != col or col not in columns for col in declared
        ):
            raise ontology_error("validation_failed", "主键列缺失、重复或包含不支持的分隔符")
        _set_value(fields, "__primary_key__", ",".join(declared), overwrite, snap.display_name(obj))
    elif fields.get(primary) and fields.get("__primary_key__") in (None, previous):
        fields["__primary_key__"] = fields[primary]
    identity = fields.get("__primary_key__")
    if not isinstance(identity, str) or any(col.strip() not in columns for col in identity.split(",")):
        raise ontology_error("validation_failed", f"请为「{obj['name']}」指定有效的主键列")
    if "," not in identity and fields.get(primary) and fields[primary] != identity:
        raise ontology_error("validation_failed", f"「{obj['name']}」的身份列与主键属性映射不一致")
    return {
        **(existing or {"id": str(uuid7()), "status": "draft"}),
        "entity_class": obj["name"],
        "target_object_type_id": obj["id"],
        "curated_dataset_id": str(item.dataset_id),
        "field_mapping": fields,
    }


def _validate_endpoints(
    item: LinkConnection, link: Element, objects: dict[str, Element],
    mapped: dict[tuple[str, str], list[Element]], columns: dict[str, Columns],
) -> None:
    joins: list[str] = []
    for side, dataset_id, key in (
        ("source", item.src_dataset_id, item.src_key),
        ("target", item.tgt_dataset_id, item.tgt_key),
    ):
        obj_id = link.get(f"{side}_object_type_id", "")
        owner = objects.get(obj_id)
        if not owner:
            raise ontology_error("validation_failed", f"「{link['name']}」缺少 {side} 端对象定义")
        incoming = columns[str(item.edge_dataset_id or dataset_id)]
        if key not in incoming:
            raise ontology_error("validation_failed", f"「{link['name']}」的 {side} 端列「{key}」不存在")
        joins.append(incoming[key])
        candidates = [
            row for (target, source), rows in mapped.items()
            if target == obj_id and (not dataset_id or source == str(dataset_id)) for row in rows
        ]
        if not candidates:
            raise ontology_error(
                "validation_failed", f"请先为关系「{link['name']}」的 {side} 端对象「{owner['name']}」"
                "配置相应数据集的对象映射，也可与关系在同一方案中提交",
            )
        for row in candidates:
            identity = list(primary_columns(row, owner).values())
            schema = columns.get(row["curated_dataset_id"], {})
            if not identity or any(col not in schema for col in identity):
                raise ontology_error("validation_failed", f"「{owner['name']}」缺少有效的对象主键映射")
            if item.edge_dataset_id:
                if len(identity) != 1:
                    raise ontology_error(
                        "validation_failed", "单表关系不能用一列直接匹配复合主键，请使用双表连接",
                    )
                if not types_compatible(incoming[key], schema[identity[0]]):
                    raise ontology_error(
                        "validation_failed", f"「{key}」与「{owner['name']}」主键列类型不匹配",
                    )
    if not item.edge_dataset_id and not types_compatible(*joins):
        raise ontology_error("validation_failed", "双表关联键类型不兼容，请核实关联列")


def _link_mapping(
    item: LinkConnection, link: Element, existing: Element | None, columns: dict[str, Columns],
    overwrite: bool,
) -> Element:
    label = snap.display_name(link)
    row = dict(existing or {"id": str(uuid7()), "status": "draft"})
    fields = dict(row.get("field_mapping") or {})
    origins = dict(fields.get(_ORIGINS) or {})
    source = str(item.edge_dataset_id or item.src_dataset_id)
    target = str(item.edge_dataset_id or item.tgt_dataset_id)
    endpoints = item.model_dump(mode="json", include=set(_ENDPOINTS))
    for key, value in endpoints.items():
        _set_value(row, key, value, overwrite, label)
    bindings = {b.property: b for b in item.bindings}
    for name, binding in bindings.items():
        if snap.is_hidden_mapping_key(name):
            raise ontology_error("validation_failed", "不能直接设置关系映射的保留字段")
        _set_value(fields, name, binding.column, overwrite, label)
    types: dict[str, str | None] = {}
    for name, column in fields.items():
        if snap.is_hidden_mapping_key(name):
            continue
        if not isinstance(column, str):
            raise ontology_error("validation_failed", f"「{label}.{name}」来源列无效")
        available = {ds for ds in (source, target) if column in columns[ds]}
        if not available:
            raise ontology_error("validation_failed", f"关系属性「{label}.{name}」缺少来源列「{column}」")
        if name in bindings:
            requested = bindings[name].dataset_id
            if len(available) > 1 and requested is None:
                raise ontology_error(
                    "validation_failed", f"两表均有列「{column}」，请指定该属性的来源 dataset_id",
                )
            origin = str(requested) if requested else next(iter(available))
        else:
            origin = origins.get(name) or (source if source in available else target)
        if origin not in available:
            raise ontology_error("validation_failed", f"列「{column}」与指定的关系属性来源不符")
        types[name] = columns[origin][column]
        _set_value(origins, name, origin, overwrite, label)
    _validate_properties(link, fields, types)
    if origins:
        fields[_ORIGINS] = origins
    row.update(link_type_id=link["id"], relation_type=link["name"], field_mapping=fields)
    return row


def _merge(
    collection: list[Element], existing: Element | None, candidate: Element, changes: list[Element],
) -> None:
    if existing == candidate:
        return
    if existing:
        collection[collection.index(existing)] = candidate
    else:
        collection.append(candidate)
    keys = (*_ENDPOINTS, "curated_dataset_id", "field_mapping")
    before = {key: existing[key] for key in keys if existing and key in existing}
    after = {key: candidate[key] for key in keys if key in candidate}
    changes.append({
        "kind": "link" if "link_type_id" in candidate else "object",
        "name": candidate.get("relation_type") or candidate.get("entity_class"),
        "operation": "update" if existing else "create",
        "before": before,
        "after": after,
    })


def compile_mappings(
    snapshot: Mapping[str, Any], plan: MappingPlan, datasets: Mapping[UUID, MappingDataset],
) -> MappingResult:
    """先在副本上合并对象身份，再按真实投影方向校验关系；整批校验完成后才允许落库。"""
    data = snap.normalize_snapshot(snapshot)
    objects = {obj["id"]: obj for obj in data["object_types"]}
    links = {link["id"]: link for link in data["link_types"]}
    columns: dict[str, Columns] = {}
    warnings: list[str] = []
    for ds in datasets.values():
        columns[str(ds.id)] = {col.name: col.type for col in ds.columns}
        if ds.kind == "curated" and not ds.has_approved_version:
            warnings.append(f"「{ds.name}」尚无已批准版本，当前只能配置映射")
        elif ds.approved_columns is not None:
            approved = {col.name: col.type for col in ds.approved_columns}
            # 试跑会读取批准版本。只允许使用两个版本中类型一致的列。
            columns[str(ds.id)] = {
                name: kind for name, kind in columns[str(ds.id)].items() if approved.get(name) == kind
            }
            warnings.append(f"「{ds.name}」试跑将使用最近已批准的版本")
    mapped: dict[tuple[str, str], list[Element]] = {}
    for row in data["mappings"]:
        target = resolve_mapping_target(row, data["object_types"])
        if target:
            mapped.setdefault((target["id"], row.get("curated_dataset_id", "")), []).append(row)
    changes: list[Element] = []
    changed_identities: set[str] = set()
    for obj_item in plan.objects:
        pair = str(obj_item.object_type_id), str(obj_item.dataset_id)
        if pair[0] not in objects:
            raise ontology_error("object_type_not_found", "请先将目标对象应用到当前编辑版本")
        matches = mapped.get(pair, [])
        if len(matches) > 1:
            raise ontology_error("conflict", "同一对象与数据集存在多份映射，请先消除歧义")
        old = matches[0] if matches else None
        if not old and any(target == pair[0] for target, _ in mapped):
            warnings.append(
                f"「{objects[pair[0]]['name']}」将追加数据源，保留原映射。重复主键只采用首条记录"
            )
        obj_row = _object_mapping(obj_item, objects[pair[0]], old, columns[pair[1]], plan.overwrite)
        owner = objects[pair[0]]
        if not old or primary_columns(obj_row, owner) != primary_columns(old, owner):
            changed_identities.add(pair[0])
        _merge(data["mappings"], old, obj_row, changes)
        mapped[pair] = [obj_row]
    for item in plan.links:
        link = links.get(str(item.link_type_id))
        if not link:
            raise ontology_error("link_type_not_found", "请先将目标关系应用到当前编辑版本")
        _validate_endpoints(item, link, objects, mapped, columns)
        matches = [
            row for row in data["link_mappings"] if resolve_link_target(row, links) is link
        ]
        if len(matches) > 1:
            raise ontology_error("conflict", "同一关系存在多份映射，请先消除歧义")
        old = matches[0] if matches else None
        link_row = _link_mapping(item, link, old, columns, plan.overwrite)
        _merge(data["link_mappings"], old, link_row, changes)
    # 单表边直接按对象身份匹配，不能在单独改接对象时使原有连线失效。
    planned = {str(item.link_type_id) for item in plan.links}
    for row in data["link_mappings"]:
        if not changed_identities or not row.get("edge_dataset_id"):
            continue
        previous = resolve_link_target(row, links)
        if not previous or previous["id"] in planned:
            continue
        endpoints = {previous.get("source_object_type_id"), previous.get("target_object_type_id")}
        if changed_identities.isdisjoint(endpoints):
            continue
        if not row.get("src_key") or not row.get("tgt_key"):
            raise ontology_error("validation_failed", f"请同时修正关系「{previous['name']}」的端点列")
        edge = LinkConnection(
            link_type_id=UUID(previous["id"]), edge_dataset_id=UUID(row["edge_dataset_id"]),
            src_key=row["src_key"], tgt_key=row["tgt_key"],
        )
        _validate_endpoints(edge, previous, objects, mapped, columns)
        warnings.append(f"请核实已有关系「{previous['name']}」的两端取值符合调整后的对象身份")
    errors = snap.validate_snapshot(data)
    if errors:
        raise ontology_error("validation_failed", "映射结构校验失败", {"errors": errors[:20]})
    return MappingResult(data["mappings"], data["link_mappings"], changes, warnings)
