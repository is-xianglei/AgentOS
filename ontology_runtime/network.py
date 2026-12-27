"""本体网络的数据层（P5）：网络总览、跨本体图、实例详情、路径查找、变更影响分析。

直接查 PostgreSQL（D13），逐层 BFS，预算 800 节点、2000 边、深度 6。节点 ID：类型 `<ontology_id>:type:<type_id>`，
实例 `<ontology_id>:instance:<instance_key>`；边 ID：关系 `<ontology_id>:link:<link_key>`。
"""

import json
import unicodedata
from collections.abc import Mapping, Sequence
from typing import Any
from uuid import UUID

from sqlalchemy import Text, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from ontology import snapshot as snap
from ontology.errors import ontology_error
from ontology.models import OntologyRecord, OntologyVersionRecord
from ontology.projection import object_label
from ontology.service import OntologyService
from ontology_runtime.models import OntologyLinkInstanceRecord, OntologyObjectInstanceRecord
from ontology_runtime.repository import OntologyRuntimeRepository
from ontology_runtime.views import iso

NODE_BUDGET = 800
EDGE_BUDGET = 2000
MAX_DEPTH = 6
DEFAULT_LIMIT_PER_TYPE = 20
# 一次建图最多几个本体（同参考），超过直接拒绝，避免多选时响应无界膨胀。
MAX_ONTOLOGIES = 12
BRIDGE_LABEL = "同名类型"
DISCLAIMER = "影响范围按关系可达性推断，不代表业务上一定受影响；请结合业务规则复核。"


def type_node_id(ontology_id: UUID, type_id: str) -> str:
    return f"{ontology_id}:type:{type_id}"


def instance_node_id(ontology_id: UUID, key: str) -> str:
    return f"{ontology_id}:instance:{key}"


def graph_ontology_ids(ontology_ids: Sequence[UUID]) -> list[UUID]:
    """建图的本体 ID：去重保序；为空或超过 MAX_ONTOLOGIES 个时 422（文案同参考）。"""
    unique = list(dict.fromkeys(ontology_ids))
    if not unique:
        raise ontology_error("validation_failed", "请至少选择一个本体")
    if len(unique) > MAX_ONTOLOGIES:
        raise ontology_error("validation_failed", f"一次最多同时查看 {MAX_ONTOLOGIES} 个本体")
    return unique


def name_key(raw: Any) -> str:
    """同名比较键：NFKC 归一化、去首尾空白、casefold，全角半角和大小写都视为同名。"""
    if raw is None:
        return ""
    return unicodedata.normalize("NFKC", str(raw)).strip().casefold()


def bridge_groups(type_nodes: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """跨本体同名对象类型分组（展示层启发式，同参考）。

    技术名与技术名、显示名与显示名归一化后相同即同名，用并查集传递合并；只落在一个本体里的组丢弃。
    组内成员按（本体 ID、名称）排序，组按名称排序，组键取首个成员的节点 ID，同一输入永远得到同一输出。
    """
    parent = list(range(len(type_nodes)))

    def find(index: int) -> int:
        while parent[index] != index:
            parent[index] = parent[parent[index]]
            index = parent[index]
        return index

    first_of: dict[tuple[str, str], int] = {}
    for index, node in enumerate(type_nodes):
        for field in ("technical_name", "label"):
            key = name_key(node.get(field))
            if not key:
                continue
            peer = first_of.setdefault((field, key), index)
            left, right = find(peer), find(index)
            if left != right:
                parent[right] = left
    members: dict[int, list[Mapping[str, Any]]] = {}
    for index, node in enumerate(type_nodes):
        members.setdefault(find(index), []).append(node)
    groups: list[dict[str, Any]] = []
    for nodes in members.values():
        if len({node["ontology_id"] for node in nodes}) < 2:
            continue
        ordered = sorted(nodes, key=lambda node: (node["ontology_id"], str(node["label"])))
        groups.append(
            {
                "key": f"bridge:{ordered[0]['id']}",
                "label": ordered[0]["label"],
                "members": [
                    {
                        "node_id": node["id"],
                        "entity_id": node["entity_id"],
                        "ontology_id": node["ontology_id"],
                        "ontology_name": node["ontology_name"],
                        "label": node["label"],
                    }
                    for node in ordered
                ],
            }
        )
    groups.sort(key=lambda group: (str(group["label"]), group["key"]))
    return groups


def bridge_edges(groups: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """桥接组 → 组内跨本体两两相连的虚线边；同一本体里的两个成员不连。"""
    edges: list[dict[str, Any]] = []
    for group in groups:
        members = group["members"]
        for left_index, left in enumerate(members):
            for right in members[left_index + 1 :]:
                if left["ontology_id"] == right["ontology_id"]:
                    continue
                pair = sorted([left["node_id"], right["node_id"]])
                edges.append(
                    {
                        "id": f"bridge:{pair[0]}::{pair[1]}",
                        "kind": "bridge",
                        "source": left["node_id"],
                        "target": right["node_id"],
                        "label": BRIDGE_LABEL,
                        "bridge_group": group["key"],
                        "cross_ontology": True,
                    }
                )
    return edges


def _format(value: Any) -> str:
    if value is None:
        return "—"
    return json.dumps(value, ensure_ascii=False) if isinstance(value, (dict, list)) else str(value)


class NetworkService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.ontologies = OntologyService(db)
        self.repo = OntologyRuntimeRepository(db)

    async def _section(
        self, ontology: OntologyRecord, domains: Mapping[UUID, str], counts: Mapping[UUID, int]
    ) -> dict[str, Any]:
        release = await self.ontologies.current_release(ontology)
        version = release or await self.ontologies.effective_version(ontology)
        stats = dict(version.stats or {}) if version is not None else {}
        return {
            "id": ontology.id,
            "name": ontology.name,
            "domain": domains.get(ontology.domain_id, ""),
            "published": release is not None,
            "release_id": release.id if release else None,
            "version": release.version_number if release else None,
            "type_count": int(stats.get("object_types", 0)),
            "link_type_count": int(stats.get("link_types", 0)),
            "instance_count": counts.get(ontology.id, 0) if release else 0,
        }

    async def overview(self, workspace_id: UUID) -> list[dict[str, Any]]:
        ontologies = await self.ontologies.list_ontology_records(workspace_id)
        domains = await self.ontologies.domain_names([item.domain_id for item in ontologies])
        counts = await self.repo.total_instances([item.id for item in ontologies])
        return [await self._section(item, domains, counts) for item in ontologies]

    def _instance_node(
        self,
        ontology: OntologyRecord,
        object_type: Mapping[str, Any] | None,
        record: OntologyObjectInstanceRecord,
    ) -> dict[str, Any]:
        properties = dict(record.properties or {})
        computed = dict(record.computed or {})
        return {
            "id": instance_node_id(ontology.id, record.instance_key),
            "entity_id": record.instance_key,
            "kind": "instance",
            "label": object_label(object_type, record.primary_key_value, properties),
            "secondary_label": snap.display_name(object_type) if object_type else None,
            "object_type_id": str(record.object_type_id),
            "object_type_label": snap.display_name(object_type) if object_type else None,
            "color": (object_type or {}).get("color"),
            "source": record.source,
            "external_id": record.external_id,
            "preview": [
                {
                    "name": str(prop.get("name")),
                    "label": prop.get("display_name") or prop.get("name"),
                    "value": _format(
                        properties.get(str(prop.get("name")), computed.get(str(prop.get("name"))))
                    ),
                }
                for prop in (object_type or {}).get("properties", [])[:3]
                if isinstance(prop, Mapping)
            ],
            "updated_at": iso(record.updated_at),
            "ontology_id": ontology.id,
            "ontology_name": ontology.name,
        }

    def _relation_edge(
        self,
        ontology: OntologyRecord,
        link_types: Mapping[str, Mapping[str, Any]],
        link: OntologyLinkInstanceRecord,
        keys: Mapping[UUID, str],
    ) -> dict[str, Any]:
        link_type = link_types.get(str(link.link_type_id)) or {}
        return {
            "id": f"{ontology.id}:link:{link.link_key}",
            "entity_id": link.link_key,
            "kind": "relation",
            "source": instance_node_id(ontology.id, keys[link.source_instance_id]),
            "target": instance_node_id(ontology.id, keys[link.target_instance_id]),
            "label": snap.display_name(link_type) if link_type else str(link.link_type_id),
            "link_type_id": str(link.link_type_id),
            "cardinality": link_type.get("cardinality"),
            "properties": dict(link.properties or {}),
            "ontology_id": ontology.id,
            "ontology_name": ontology.name,
        }

    async def graph(
        self,
        workspace_id: UUID,
        ontology_ids: Sequence[UUID],
        level: int,
        query: str | None,
        limit_per_type: int,
        bridge_same_name: bool,
    ) -> dict[str, Any]:
        keyword = (query or "").strip().lower() or None
        errors: list[dict[str, Any]] = []
        selected: list[OntologyRecord] = []
        for ontology_id in graph_ontology_ids(ontology_ids):
            record = await self.ontologies.find_ontology(workspace_id, ontology_id)
            if record is None:
                errors.append({"ontology_id": ontology_id, "message": "本体不存在或已删除"})
            else:
                selected.append(record)
        domains = await self.ontologies.domain_names([item.domain_id for item in selected])
        counts_total = await self.repo.total_instances([item.id for item in selected])
        nodes: list[dict[str, Any]] = []
        edges: list[dict[str, Any]] = []
        for ontology in selected:
            release = await self.ontologies.current_release(ontology)
            version: OntologyVersionRecord | None = release or await self.ontologies.effective_version(
                ontology
            )
            if version is None:
                continue
            data = snap.normalize_snapshot(version.snapshot)
            counts = await self.repo.instance_counts(ontology.id, release.id) if release else {}
            types = {str(item.get("id")): item for item in data["object_types"]}
            link_types = {str(item.get("id")): item for item in data["link_types"]}
            for type_id, item in types.items():
                nodes.append(
                    {
                        "id": type_node_id(ontology.id, type_id),
                        "entity_id": type_id,
                        "kind": "object_type",
                        "label": snap.display_name(item),
                        "technical_name": item.get("name"),
                        "object_type_id": type_id,
                        "count": counts.get(type_id, 0),
                        "color": item.get("color"),
                        "description": item.get("description"),
                        "ontology_id": ontology.id,
                        "ontology_name": ontology.name,
                    }
                )
            for type_id, item in link_types.items():
                edges.append(
                    {
                        "id": f"{ontology.id}:schema:{type_id}",
                        "entity_id": type_id,
                        "kind": "schema_relation",
                        "source": type_node_id(ontology.id, str(item.get("source_object_type_id"))),
                        "target": type_node_id(ontology.id, str(item.get("target_object_type_id"))),
                        "label": snap.display_name(item),
                        "link_type_id": type_id,
                        "cardinality": item.get("cardinality"),
                        "ontology_id": ontology.id,
                        "ontology_name": ontology.name,
                    }
                )
            if level != 2 or release is None:
                continue
            visible: dict[UUID, str] = {}
            for type_id, object_type in types.items():
                stmt = (
                    select(OntologyObjectInstanceRecord)
                    .where(
                        OntologyObjectInstanceRecord.ontology_id == ontology.id,
                        OntologyObjectInstanceRecord.release_id == release.id,
                        OntologyObjectInstanceRecord.object_type_id == type_id,
                    )
                    .order_by(OntologyObjectInstanceRecord.updated_at.desc())
                )
                if keyword:
                    # 同参考：实例 ID、外部 ID、存储属性、派生值；另外匹配主键原值。
                    pattern = f"%{keyword}%"
                    stmt = stmt.where(
                        or_(
                            OntologyObjectInstanceRecord.instance_key.ilike(pattern),
                            OntologyObjectInstanceRecord.external_id.ilike(pattern),
                            OntologyObjectInstanceRecord.primary_key_value.ilike(pattern),
                            OntologyObjectInstanceRecord.properties.cast(Text()).ilike(pattern),
                            OntologyObjectInstanceRecord.computed.cast(Text()).ilike(pattern),
                        )
                    )
                for instance in await self.db.scalars(stmt.limit(limit_per_type)):
                    visible[instance.id] = instance.instance_key
                    node = self._instance_node(ontology, object_type, instance)
                    nodes.append(node)
                    edges.append(
                        {
                            "id": f"{ontology.id}:contains:{instance.instance_key}",
                            "kind": "contains",
                            "source": type_node_id(ontology.id, type_id),
                            "target": node["id"],
                            "label": "实例",
                            "ontology_id": ontology.id,
                            "ontology_name": ontology.name,
                        }
                    )
                    if keyword:
                        for index, prop in enumerate((object_type.get("properties") or [])[:6]):
                            if not isinstance(prop, Mapping):
                                continue
                            name = str(prop.get("name"))
                            property_id = f"{ontology.id}:property:{instance.instance_key}:{index}"
                            nodes.append(
                                {
                                    "id": property_id,
                                    "entity_id": f"{instance.instance_key}:{name}",
                                    "kind": "property",
                                    "label": prop.get("display_name") or name,
                                    "secondary_label": _format(
                                        (instance.properties or {}).get(
                                            name, (instance.computed or {}).get(name)
                                        )
                                    ),
                                    "object_type_id": type_id,
                                    "ontology_id": ontology.id,
                                    "ontology_name": ontology.name,
                                }
                            )
                            attribute_edge = {
                                "id": f"{ontology.id}:attribute:{instance.instance_key}:{index}",
                                "kind": "attribute",
                                "source": node["id"],
                                "target": property_id,
                                "label": "属性",
                                "ontology_id": ontology.id,
                                "ontology_name": ontology.name,
                            }
                            edges.append(attribute_edge)
            if visible:
                ids = list(visible)
                link_stmt = select(OntologyLinkInstanceRecord).where(
                    OntologyLinkInstanceRecord.source_instance_id.in_(ids),
                    OntologyLinkInstanceRecord.target_instance_id.in_(ids),
                )
                for link in await self.db.scalars(link_stmt.limit(EDGE_BUDGET)):
                    edges.append(self._relation_edge(ontology, link_types, link, visible))
        groups: list[dict[str, Any]] = []
        if bridge_same_name:
            groups = bridge_groups([node for node in nodes if node["kind"] == "object_type"])
            edges.extend(bridge_edges(groups))
        kept_nodes = nodes[:NODE_BUDGET]
        kept_ids = {item["id"] for item in kept_nodes}
        valid = [
            item for item in edges if item["source"] in kept_ids and item["target"] in kept_ids
        ]
        kept_edges = valid[:EDGE_BUDGET]
        dropped = len(edges) - len(kept_edges)
        sections = [await self._section(item, domains, counts_total) for item in selected]
        return {
            "level": level,
            "query": (query or "").strip() or None,
            "limit_per_type": limit_per_type,
            "ontologies": sections,
            "errors": errors,
            "nodes": kept_nodes,
            "edges": kept_edges,
            "bridges": {"enabled": bridge_same_name, "groups": groups},
            "meta": {
                "node_budget": NODE_BUDGET,
                "edge_budget": EDGE_BUDGET,
                "truncated": len(nodes) > NODE_BUDGET or dropped > 0,
                "dropped_edges": dropped,
                "node_count": len(kept_nodes),
                "edge_count": len(kept_edges),
                "selected_ontologies": len(selected),
                "total_instances": sum(item["instance_count"] for item in sections),
            },
        }

    async def _runtime(
        self, workspace_id: UUID, ontology_id: UUID, release_id: UUID | None = None
    ) -> tuple[OntologyRecord, OntologyVersionRecord, dict[str, Any]]:
        """读当前发布；带了 release_id（建图时所用发布）就先比对，不是当前发布直接拒绝，避免画布和分析混两个版本。"""
        ontology = await self.ontologies.get_ontology(workspace_id, ontology_id)
        release = await self.ontologies.require_release(ontology)
        if release_id is not None and release_id != release.id:
            raise ontology_error(
                "release_context_changed",
                "当前发布版本已变化，请刷新后重试",
                {"expected_release_id": release_id, "current_release_id": release.id},
            )
        return ontology, release, snap.normalize_snapshot(release.snapshot)

    async def _instance(self, ontology: OntologyRecord, key: str) -> OntologyObjectInstanceRecord:
        record = await self.repo.instance(ontology.id, key)
        if record is None:
            raise ontology_error("instance_not_found", f"实例 {key} 不存在")
        return record

    async def instance_detail(
        self, workspace_id: UUID, ontology_id: UUID, key: str, release_id: UUID | None = None
    ) -> dict[str, Any]:
        ontology, _, data = await self._runtime(workspace_id, ontology_id, release_id)
        record = await self._instance(ontology, key)
        object_type = snap.find_element(data, "object_types", str(record.object_type_id)) or {}
        return {
            "id": record.instance_key,
            "label": object_label(
                object_type, record.primary_key_value, dict(record.properties or {})
            ),
            "object_type": {
                "id": str(record.object_type_id),
                "name": object_type.get("name", str(record.object_type_id)),
                "display_name": snap.display_name(object_type) or str(record.object_type_id),
                "primary_key": object_type.get("primary_key"),
                "properties": [
                    {
                        "name": prop.get("name"),
                        "display_name": prop.get("display_name"),
                        "type": prop.get("type"),
                    }
                    for prop in object_type.get("properties") or []
                    if isinstance(prop, Mapping)
                ],
            },
            "properties": dict(record.properties or {}),
            "computed": dict(record.computed or {}),
            "source": record.source,
            "external_id": record.external_id,
        }

    async def _neighbors(
        self, ontology: OntologyRecord, release_id: UUID, frontier: Sequence[UUID], direction: str
    ) -> list[OntologyLinkInstanceRecord]:
        if not frontier:
            return []
        conditions = []
        if direction != "incoming":
            conditions.append(OntologyLinkInstanceRecord.source_instance_id.in_(list(frontier)))
        if direction != "outgoing":
            conditions.append(OntologyLinkInstanceRecord.target_instance_id.in_(list(frontier)))
        stmt = select(OntologyLinkInstanceRecord).where(
            OntologyLinkInstanceRecord.ontology_id == ontology.id,
            OntologyLinkInstanceRecord.release_id == release_id,
            or_(*conditions),
        )
        return list(await self.db.scalars(stmt.limit(EDGE_BUDGET * 2)))

    async def paths(
        self,
        workspace_id: UUID,
        ontology_id: UUID,
        source_key: str,
        target_key: str,
        direction: str,
        max_depth: int,
        max_paths: int,
        release_id: UUID | None = None,
    ) -> dict[str, Any]:
        ontology, release, data = await self._runtime(workspace_id, ontology_id, release_id)
        source = await self._instance(ontology, source_key)
        target = await self._instance(ontology, target_key)
        max_depth = max(1, min(MAX_DEPTH, max_depth))
        max_paths = max(1, min(5, max_paths))
        # 逐层 BFS：记下每个节点的全部前驱（同层多条），再从目标回溯出最多 max_paths 条最短路径。
        parents: dict[UUID, list[tuple[UUID, OntologyLinkInstanceRecord]]] = {source.id: []}
        depth_of = {source.id: 0}
        frontier = [source.id]
        truncated = False
        for depth in range(1, max_depth + 1):
            if not frontier or target.id in depth_of:
                break
            next_frontier: list[UUID] = []
            for link in await self._neighbors(ontology, release.id, frontier, direction):
                pairs = []
                if direction != "incoming" and link.source_instance_id in frontier:
                    pairs.append((link.source_instance_id, link.target_instance_id))
                if direction != "outgoing" and link.target_instance_id in frontier:
                    pairs.append((link.target_instance_id, link.source_instance_id))
                for origin, node in pairs:
                    if node in depth_of and depth_of[node] < depth:
                        continue
                    if node not in depth_of:
                        depth_of[node] = depth
                        next_frontier.append(node)
                    parents.setdefault(node, []).append((origin, link))
            if len(depth_of) > NODE_BUDGET:
                truncated = True
                break
            frontier = next_frontier
        found: list[tuple[list[UUID], list[OntologyLinkInstanceRecord]]] = []

        def walk(node: UUID, nodes: list[UUID], links: list[OntologyLinkInstanceRecord]) -> None:
            if len(found) >= max_paths:
                return
            if node == source.id:
                found.append((list(reversed(nodes)), list(reversed(links))))
                return
            for origin, link in parents.get(node, []):
                if origin in nodes:
                    continue
                walk(origin, [*nodes, origin], [*links, link])

        if target.id in depth_of:
            walk(target.id, [target.id], [])
        records = await self.repo.instances_by_ids(sorted({node for path, _ in found for node in path}))
        keys = {item.id: item.instance_key for item in records.values()}
        types = {str(item.get("id")): item for item in data["object_types"]}
        link_types = {str(item.get("id")): item for item in data["link_types"]}
        used = {link.id: link for _, links in found for link in links}
        return {
            "kind": "path",
            "source_instance_id": source.instance_key,
            "target_instance_id": target.instance_key,
            "source_label": object_label(
                types.get(str(source.object_type_id)),
                source.primary_key_value,
                dict(source.properties or {}),
            ),
            "target_label": object_label(
                types.get(str(target.object_type_id)),
                target.primary_key_value,
                dict(target.properties or {}),
            ),
            "direction": direction,
            "max_depth": max_depth,
            "paths": [
                {
                    "node_ids": [instance_node_id(ontology.id, keys[node]) for node in path],
                    "edge_ids": [f"{ontology.id}:link:{link.link_key}" for link in links],
                    "hops": len(links),
                }
                for path, links in found
            ],
            "nodes": [
                self._instance_node(ontology, types.get(str(item.object_type_id)), item)
                for item in records.values()
            ],
            "edges": [
                self._relation_edge(ontology, link_types, link, keys) for link in used.values()
            ],
            "found": bool(found),
            "truncated": truncated,
        }

    async def impact(
        self,
        workspace_id: UUID,
        ontology_id: UUID,
        key: str,
        prop: str,
        proposed: Any,
        direction: str,
        max_depth: int,
        release_id: UUID | None = None,
    ) -> dict[str, Any]:
        ontology, release, data = await self._runtime(workspace_id, ontology_id, release_id)
        origin = await self._instance(ontology, key)
        types = {str(item.get("id")): item for item in data["object_types"]}
        link_types = {str(item.get("id")): item for item in data["link_types"]}
        object_type = types.get(str(origin.object_type_id)) or {}
        definition = next(
            (
                item
                for item in object_type.get("properties") or []
                if isinstance(item, Mapping) and item.get("name") == prop
            ),
            None,
        )
        if definition is None:
            raise ontology_error("validation_failed", f"属性 {prop} 不属于该实例的对象类型")
        max_depth = max(1, min(MAX_DEPTH, max_depth))
        depth_of = {origin.id: 0}
        used: dict[UUID, OntologyLinkInstanceRecord] = {}
        frontier = [origin.id]
        truncated = False
        for depth in range(1, max_depth + 1):
            if not frontier:
                break
            next_frontier: list[UUID] = []
            for link in await self._neighbors(ontology, release.id, frontier, direction):
                for origin_id, node in (
                    (link.source_instance_id, link.target_instance_id),
                    (link.target_instance_id, link.source_instance_id),
                ):
                    if origin_id not in frontier or node in depth_of:
                        continue
                    if direction == "outgoing" and origin_id != link.source_instance_id:
                        continue
                    if direction == "incoming" and origin_id != link.target_instance_id:
                        continue
                    depth_of[node] = depth
                    used[link.id] = link
                    next_frontier.append(node)
            frontier = next_frontier
            if len(depth_of) > NODE_BUDGET:
                truncated = True
                break
        entries = sorted(depth_of.items(), key=lambda item: item[1])[:200]
        truncated = truncated or len(depth_of) > 200
        records = await self.repo.instances_by_ids([node for node, _ in entries])
        keys = {item.id: item.instance_key for item in records.values()}
        impacts: list[dict[str, Any]] = []
        for node, depth in entries:
            record = records.get(node)
            if record is None:
                continue
            item_type = types.get(str(record.object_type_id))
            impacts.append(
                {
                    "instance_id": record.instance_key,
                    "node_id": instance_node_id(ontology.id, record.instance_key),
                    "label": object_label(
                        item_type, record.primary_key_value, dict(record.properties or {})
                    ),
                    "object_type": snap.display_name(item_type)
                    if item_type
                    else str(record.object_type_id),
                    "depth": depth,
                    "classification": "changed"
                    if depth == 0
                    else "direct"
                    if depth == 1
                    else "indirect",
                    "certainty": "high" if depth <= 1 else "medium" if depth == 2 else "low",
                }
            )
        visible = set(keys)
        return {
            "kind": "impact",
            "mode": "reachability",
            "change": {
                "instance_id": origin.instance_key,
                "instance_label": object_label(
                    object_type, origin.primary_key_value, dict(origin.properties or {})
                ),
                "object_type": snap.display_name(object_type),
                "property": prop,
                "property_label": definition.get("display_name") or prop,
                "current_value": (origin.properties or {}).get(
                    prop, (origin.computed or {}).get(prop)
                ),
                "proposed_value": proposed,
            },
            "direction": direction,
            "max_depth": max_depth,
            "summary": {
                "related": sum(1 for item in impacts if item["depth"] > 0),
                "direct": sum(1 for item in impacts if item["depth"] == 1),
                "indirect": sum(1 for item in impacts if item["depth"] > 1),
            },
            "impacts": impacts,
            "nodes": [
                self._instance_node(ontology, types.get(str(item.object_type_id)), item)
                for item in records.values()
            ],
            "edges": [
                self._relation_edge(ontology, link_types, link, keys)
                for link in used.values()
                if link.source_instance_id in visible and link.target_instance_id in visible
            ],
            "truncated": truncated,
            "disclaimer": DISCLAIMER,
        }


# ====================================================================== 脚本


async def read_network_overview(db: AsyncSession, workspace_id: UUID) -> list[dict[str, Any]]:
    return await NetworkService(db).overview(workspace_id)


async def read_network_graph(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_ids: list[UUID],
    level: int,
    query: str | None,
    limit_per_type: int,
    bridge_same_name: bool,
) -> dict[str, Any]:
    return await NetworkService(db).graph(
        workspace_id, ontology_ids, level, query, limit_per_type, bridge_same_name
    )


async def read_instance_detail(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, key: str, release_id: UUID | None = None
) -> dict[str, Any]:
    return await NetworkService(db).instance_detail(workspace_id, ontology_id, key, release_id)


async def find_paths(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    source_key: str,
    target_key: str,
    direction: str,
    max_depth: int,
    max_paths: int,
    release_id: UUID | None = None,
) -> dict[str, Any]:
    return await NetworkService(db).paths(
        workspace_id,
        ontology_id,
        source_key,
        target_key,
        direction,
        max_depth,
        max_paths,
        release_id,
    )


async def analyze_impact(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    key: str,
    prop: str,
    proposed: Any,
    direction: str,
    max_depth: int,
    release_id: UUID | None = None,
) -> dict[str, Any]:
    return await NetworkService(db).impact(
        workspace_id, ontology_id, key, prop, proposed, direction, max_depth, release_id
    )
