"""实例包转换：按业务主键和新类型重建实例键，运行态的数据库主键不跨本体。"""

from collections.abc import Mapping
from typing import Any
from uuid import UUID

from ontology import snapshot as snap
from ontology_runtime.schemas import PortableInstances


def remap_instances(
    ontology_id: UUID,
    snapshot: Mapping[str, Any],
    instances: PortableInstances,
    id_map: Mapping[str, str],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """由已校验的实例和新发布快照还原投影，先生成所有对象键以支持自引用和循环引用。"""
    object_types = {item["id"]: item for item in snapshot["object_types"]}
    link_types = {item["id"]: item for item in snapshot["link_types"]}
    datasets = {item.get("curated_dataset_id") for item in snapshot.get("mappings", [])}
    keys: dict[str, str] = {}
    for obj in instances.objects:
        type_id = id_map[obj.object_type_id]
        primary = object_types[type_id]["primary_key"]
        # 复合主键原值已经是规范化的身份 JSON，单主键则需要补回属性名。
        identity = obj.primary_key_value
        if not obj.composite_key:
            identity = snap.primary_key_identity({primary: obj.primary_key_value})
        keys[obj.instance_key] = snap.instance_key(ontology_id, type_id, identity)

    def values(data: Mapping[str, Any], definition: Mapping[str, Any]) -> dict[str, Any]:
        # 引用也可以保存业务主键。只替换实际存了实例键的引用属性，原样保留普通字符串。
        result = dict(data)
        for prop in definition.get("properties") or []:
            name = prop["name"]
            value = result.get(name)
            if prop.get("type") == "reference" and isinstance(value, str) and value in keys:
                result[name] = keys[value]
        return result

    objects: list[dict[str, Any]] = []
    for obj in instances.objects:
        type_id = id_map[obj.object_type_id]
        definition = object_types[type_id]
        external_id = obj.external_id
        if external_id and obj.source in ("pipeline", "import"):
            dataset_id, separator, suffix = external_id.partition(":")
            target = id_map.get(dataset_id)
            if separator and target and target in datasets:
                external_id = f"{target}:{suffix}"[:255]
        row = {
            "object_type_id": type_id,
            "instance_key": keys[obj.instance_key],
            "primary_key_value": obj.primary_key_value,
            "properties": values(obj.properties, definition),
            "computed": values(obj.computed, definition),
            "external_id": external_id,
            "source": obj.source,
        }
        objects.append(row)

    links: list[dict[str, Any]] = []
    seen: set[str] = set()
    for link in instances.links:
        type_id = id_map[link.link_type_id]
        source = keys[link.source_instance_key]
        target = keys[link.target_instance_key]
        key = snap.link_key(ontology_id, type_id, source, target)
        if key in seen:
            # 原投影没有保留边表的原始主键，用包内唯一关系键区分同型同端点的平行边。
            key = snap.link_key(ontology_id, type_id, source, target, link.link_key)
        seen.add(key)
        row = {
            "link_type_id": type_id,
            "link_key": key,
            "source_instance_key": source,
            "target_instance_key": target,
            "properties": values(link.properties, link_types[type_id]),
            "source": link.source,
        }
        links.append(row)
    return objects, links
