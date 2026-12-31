"""映射投影的纯逻辑：把快照里的映射作用到数据集行上，得到对象实例与关系实例（试跑与灌入共用）。

实例 key 由 (本体, 对象类型, 主键身份) 确定性生成，关系 key 由两端 key 与边主键生成（docs/ontology-design.html
「键的格式」）。行已按数据集列定义转成 JSON 值。
"""

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from uuid import UUID

from ontology.expression import ExpressionError, evaluate
from ontology.gates import resolve_link_target, resolve_mapping_target
from ontology.snapshot import (
    display_name,
    instance_key,
    is_hidden_mapping_key,
    link_key,
    normalize_snapshot,
    parse_snapshot_uuid,
    primary_key_identity,
    primary_key_value,
)


@dataclass(frozen=True)
class ProjectionDataset:
    id: UUID
    kind: str
    version_id: UUID | None
    rows: tuple[dict[str, Any], ...]
    primary_key: tuple[str, ...] = ()


@dataclass
class ProjectionResult:
    objects: list[dict[str, Any]] = field(default_factory=list)
    links: list[dict[str, Any]] = field(default_factory=list)
    warnings: list[dict[str, str]] = field(default_factory=list)
    object_type_ids: set[str] = field(default_factory=set)
    link_type_ids: set[str] = field(default_factory=set)


def _string_columns(mapping: Mapping[str, Any]) -> dict[str, str]:
    return {
        str(name): column
        for name, column in (mapping.get("field_mapping") or {}).items()
        if not is_hidden_mapping_key(str(name)) and isinstance(column, str) and column
    }


def primary_columns(mapping: Mapping[str, Any], object_type: Mapping[str, Any]) -> dict[str, str]:
    """主键身份用到的 {身份名: 列名}：__primary_key__ 写了列就按列，否则用主键属性映射到的列。"""
    declared = (mapping.get("field_mapping") or {}).get("__primary_key__")
    if isinstance(declared, str) and declared.strip():
        columns = [item.strip() for item in declared.split(",") if item.strip()]
        primary = str(object_type.get("primary_key") or "")
        columns_by_prop = _string_columns(mapping)
        if len(columns) == 1 and columns_by_prop.get(primary) == columns[0]:
            return {primary: columns[0]}
        if len(columns) == 1:
            return {primary or columns[0]: columns[0]}
        return {column: column for column in columns}
    primary = str(object_type.get("primary_key") or "")
    column = _string_columns(mapping).get(primary)
    return {primary: column} if column else {}


def compute_derived(
    object_type: Mapping[str, Any],
    properties: Mapping[str, Any],
    functions: Mapping[str, Mapping[str, Any]],
    now: datetime | None = None,
) -> dict[str, Any]:
    """计算属性：按属性绑定的 object 函数（表达式）求值，失败记为 None。"""
    computed: dict[str, Any] = {}
    scope = {"": dict(properties), "object": dict(properties), "params": {}}
    for prop in object_type.get("properties") or []:
        if not isinstance(prop, Mapping) or prop.get("source") != "computed":
            continue
        fn = functions.get(str(prop.get("function_id")))
        value: Any = None
        if (
            fn is not None
            and fn.get("language", "expression") == "expression"
            and fn.get("enabled", True)
        ):
            try:
                value = evaluate(str(fn.get("body") or ""), scope, now)
            except ExpressionError:
                value = None
        computed[str(prop.get("name"))] = value
    return computed


def project(
    ontology_id: UUID,
    snapshot: Mapping[str, Any],
    datasets: Mapping[UUID, ProjectionDataset],
    *,
    mapping_ids: Collection[str] | None = None,
    now: datetime | None = None,
) -> ProjectionResult:
    data = normalize_snapshot(snapshot)
    result = ProjectionResult()
    functions = {str(item.get("id")): item for item in data["functions"]}
    object_types = data["object_types"]
    seen: set[str] = set()
    # 对象类型 → {主键原值: instance_key}，关系两端按主键原值找实例。
    index: dict[str, dict[str, str]] = {}
    # (数据集, 对象类型) → 主键列：关系映射用源数据集的行定位源端实例。
    pk_columns: dict[tuple[UUID, str], dict[str, str]] = {}
    for mapping in data["mappings"]:
        if mapping_ids is not None and str(mapping.get("id")) not in mapping_ids:
            continue
        object_type = resolve_mapping_target(mapping, object_types)
        dataset_id = parse_snapshot_uuid(mapping.get("curated_dataset_id"))
        dataset = datasets.get(dataset_id) if dataset_id is not None else None
        if object_type is None or dataset is None:
            continue
        type_id = str(object_type.get("id"))
        result.object_type_ids.add(type_id)
        columns = _string_columns(mapping)
        identity_columns = primary_columns(mapping, object_type)
        if not identity_columns:
            result.warnings.append(
                {
                    "code": "primary_key_missing",
                    "message": f"映射「{display_name(object_type)}」没有主键列，已跳过",
                }
            )
            continue
        pk_columns[(dataset.id, type_id)] = identity_columns
        skipped = 0
        duplicated = 0
        for row in dataset.rows:
            identity_values = {name: row.get(column) for name, column in identity_columns.items()}
            if any(value is None or value == "" for value in identity_values.values()):
                skipped += 1
                continue
            key = instance_key(ontology_id, type_id, primary_key_identity(identity_values))
            if key in seen:
                duplicated += 1
                continue
            seen.add(key)
            properties = {name: row.get(column) for name, column in columns.items()}
            pk_text = primary_key_value(identity_values)
            index.setdefault(type_id, {})[pk_text] = key
            result.objects.append(
                {
                    "object_type_id": type_id,
                    "instance_key": key,
                    "primary_key_value": pk_text,
                    "properties": properties,
                    "computed": compute_derived(object_type, properties, functions, now),
                    "external_id": f"{dataset.id}:{pk_text}"[:255],
                    "source_dataset_id": dataset.id,
                    "source_dataset_version_id": dataset.version_id,
                    "source": "import" if dataset.kind == "raw" else "pipeline",
                }
            )
        if skipped:
            result.warnings.append(
                {
                    "code": "primary_key_empty",
                    "message": f"「{display_name(object_type)}」有 {skipped} 行主键为空，已跳过",
                }
            )
        if duplicated:
            result.warnings.append(
                {
                    "code": "primary_key_duplicated",
                    "message": f"「{display_name(object_type)}」有 {duplicated} 行主键重复，只保留第一行",
                }
            )
    _project_links(ontology_id, data, datasets, index, pk_columns, result, mapping_ids)
    return result


def _project_links(
    ontology_id: UUID,
    data: Mapping[str, list[dict[str, Any]]],
    datasets: Mapping[UUID, ProjectionDataset],
    index: Mapping[str, Mapping[str, str]],
    pk_columns: Mapping[tuple[UUID, str], Mapping[str, str]],
    result: ProjectionResult,
    mapping_ids: Collection[str] | None,
) -> None:
    link_types = {str(item.get("id")): item for item in data["link_types"]}
    seen: set[str] = set()
    for mapping in data["link_mappings"]:
        if mapping_ids is not None and str(mapping.get("id")) not in mapping_ids:
            continue
        link_type = resolve_link_target(mapping, link_types)
        if link_type is None:
            continue
        type_id = str(link_type.get("id"))
        source_type = str(link_type.get("source_object_type_id"))
        target_type = str(link_type.get("target_object_type_id"))
        result.link_type_ids.add(type_id)
        columns = _string_columns(mapping)
        origins = (mapping.get("field_mapping") or {}).get("__property_dataset_ids__")
        if not isinstance(origins, Mapping):
            origins = {}
        src_key_col = str(mapping.get("src_key") or "")
        tgt_key_col = str(mapping.get("tgt_key") or "")
        pairs: list[tuple[str, str, dict[str, Any], str, UUID | None]] = []
        edge_id = parse_snapshot_uuid(mapping.get("edge_dataset_id"))
        edge = datasets.get(edge_id) if edge_id is not None else None
        if edge is not None:
            for row in edge.rows:
                source_value, target_value = row.get(src_key_col), row.get(tgt_key_col)
                if source_value is None or target_value is None:
                    continue
                edge_identity = (
                    primary_key_identity({name: row.get(name) for name in edge.primary_key})
                    if edge.primary_key
                    else ""
                )
                # 端点与对象索引使用相同的布尔值及整数型浮点数表示。
                source_pk = primary_key_value({src_key_col: source_value})
                target_pk = primary_key_value({tgt_key_col: target_value})
                values = {name: row.get(column) for name, column in columns.items()}
                pairs.append((source_pk, target_pk, values, edge_identity, edge.version_id))
        else:
            src_id = parse_snapshot_uuid(mapping.get("src_dataset_id"))
            tgt_id = parse_snapshot_uuid(mapping.get("tgt_dataset_id"))
            src = datasets.get(src_id) if src_id is not None else None
            tgt = datasets.get(tgt_id) if tgt_id is not None else None
            if src is None or tgt is None:
                continue
            src_pk = pk_columns.get((src.id, source_type))
            tgt_pk = pk_columns.get((tgt.id, target_type))
            if not src_pk or not tgt_pk:
                continue
            by_key: dict[str, list[dict[str, Any]]] = {}
            for row in tgt.rows:
                value = row.get(tgt_key_col)
                if value is not None:
                    join_key = primary_key_value({tgt_key_col: value})
                    by_key.setdefault(join_key, []).append(row)
            for row in src.rows:
                value = row.get(src_key_col)
                if value is None:
                    continue
                source_pk = primary_key_value({name: row.get(col) for name, col in src_pk.items()})
                join_key = primary_key_value({src_key_col: value})
                for target_row in by_key.get(join_key, []):
                    target_pk = primary_key_value(
                        {name: target_row.get(col) for name, col in tgt_pk.items()}
                    )
                    # 每个属性单独按来源取值，旧映射未记录来源时仍沿用源列优先。
                    values = {}
                    for name, column in columns.items():
                        origin = origins.get(name)
                        if origin == str(tgt.id):
                            values[name] = target_row.get(column)
                        elif origin == str(src.id):
                            values[name] = row.get(column)
                        elif not origin:
                            values[name] = row.get(column, target_row.get(column))
                        else:
                            values[name] = None
                    pairs.append((source_pk, target_pk, values, "", src.version_id))
        for source_pk, target_pk, values, edge_identity, version_id in pairs:
            source_key = index.get(source_type, {}).get(source_pk)
            target_key = index.get(target_type, {}).get(target_pk)
            if source_key is None or target_key is None:
                continue
            key = link_key(ontology_id, type_id, source_key, target_key, edge_identity)
            if key in seen:
                continue
            seen.add(key)
            result.links.append(
                {
                    "link_type_id": type_id,
                    "link_key": key,
                    "source_instance_key": source_key,
                    "target_instance_key": target_key,
                    "properties": values,
                    "source_dataset_version_id": version_id,
                }
            )


def object_label_fields(object_type: Mapping[str, Any]) -> list[str]:
    """按快照顺序返回候选显示名字段，主键单独兜底。"""
    primary = object_type.get("primary_key")
    fields: list[str] = []
    for prop in object_type.get("properties") or []:
        name = str(prop.get("name") or "") if isinstance(prop, Mapping) else ""
        if name and name != primary and (name.endswith("_name") or name in {"name", "title"}):
            fields.append(name)
    return fields


def object_label(
    object_type: Mapping[str, Any] | None, key: str, properties: Mapping[str, Any]
) -> str:
    """实例的可读标签：优先 xx_name / title / name 属性，否则用主键值或实例 key。"""
    if object_type is None:
        return key
    for name in object_label_fields(object_type):
        value = properties.get(name)
        if isinstance(value, str) and value:
            return value
    primary = object_type.get("primary_key")
    value = properties.get(str(primary)) if primary else None
    return str(value) if value not in (None, "") else key


def link_ids_for_dataset(snapshot: Mapping[str, Any], dataset_id: UUID) -> set[str]:
    return {
        str(item.get("id"))
        for item in normalize_snapshot(snapshot)["link_mappings"]
        if any(
            parse_snapshot_uuid(item.get(key)) == dataset_id
            for key in ("src_dataset_id", "tgt_dataset_id", "edge_dataset_id")
        )
    }


def datasets_for_mappings(snapshot: Mapping[str, Any], mapping_ids: Sequence[str]) -> set[UUID]:
    data = normalize_snapshot(snapshot)
    wanted = set(mapping_ids)
    ids: set[UUID] = set()
    for item in data["mappings"]:
        if str(item.get("id")) in wanted:
            dataset_id = parse_snapshot_uuid(item.get("curated_dataset_id"))
            if dataset_id is not None:
                ids.add(dataset_id)
    for item in data["link_mappings"]:
        if str(item.get("id")) in wanted:
            for key in ("src_dataset_id", "tgt_dataset_id", "edge_dataset_id"):
                dataset_id = parse_snapshot_uuid(item.get(key))
                if dataset_id is not None:
                    ids.add(dataset_id)
    return ids
