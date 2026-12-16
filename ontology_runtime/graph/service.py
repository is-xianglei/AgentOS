"""图投影的数据层：给 Neo4j 重建读出当前发布的实例与关系，写回投影状态（D13）。"""

from dataclasses import dataclass
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.service import AuthorizationService
from ontology import snapshot as snap
from ontology.errors import ontology_error
from ontology.projection import object_label
from ontology.service import OntologyService
from ontology_runtime.repository import OntologyRuntimeRepository


@dataclass(frozen=True)
class ProjectionRows:
    ontology_id: UUID
    release_id: UUID | None
    nodes: tuple[dict[str, Any], ...]
    edges: tuple[dict[str, Any], ...]


async def read_projection_rows(db: AsyncSession, ontology_id: UUID) -> ProjectionRows:
    ontologies = OntologyService(db)
    ontology = await ontologies.get_ontology_by_id(ontology_id)
    release = await ontologies.current_release(ontology)
    if release is None:
        return ProjectionRows(ontology.id, None, (), ())
    data = snap.normalize_snapshot(release.snapshot)
    types = {str(item.get("id")): item for item in data["object_types"]}
    link_types = {str(item.get("id")): item for item in data["link_types"]}
    repo = OntologyRuntimeRepository(db)
    instances = await repo.instances(ontology.id, release.id)
    keys = {item.id: item.instance_key for item in instances}
    nodes = tuple(
        {
            "key": f"{ontology.id}::{item.instance_key}",
            "instance_key": item.instance_key,
            "type_id": str(item.object_type_id),
            "type_name": snap.display_name(types.get(str(item.object_type_id)) or {}),
            "label": object_label(
                types.get(str(item.object_type_id)),
                item.primary_key_value,
                dict(item.properties or {}),
            ),
            "properties": snap.canonical_json(
                {**dict(item.properties or {}), **dict(item.computed or {})}
            ),
        }
        for item in instances
    )
    links = await repo.links(ontology.id, release.id)
    edges = tuple(
        {
            "link_key": item.link_key,
            "type_id": str(item.link_type_id),
            "type_name": snap.display_name(link_types.get(str(item.link_type_id)) or {}),
            "source": f"{ontology.id}::{keys[item.source_instance_id]}",
            "target": f"{ontology.id}::{keys[item.target_instance_id]}",
        }
        for item in links
        if item.source_instance_id in keys and item.target_instance_id in keys
    )
    return ProjectionRows(ontology.id, release.id, nodes, edges)


async def set_projection_status(db: AsyncSession, ontology_id: UUID, status: str, error: str | None) -> None:
    ontology = await OntologyService(db).get_ontology_by_id(ontology_id, for_update=True)
    ontology.projection_status = status
    ontology.projection_error = error[:2000] if error else None


async def begin_resync(db: AsyncSession, workspace_id: UUID, ontology_id: UUID, user_id: UUID) -> None:
    """工作区管理员手动重建：置为 projecting 作围栏。"""
    await AuthorizationService(db).require(workspace_id, user_id, Permission.ONTOLOGY_MANAGE)
    ontology = await OntologyService(db).get_ontology(workspace_id, ontology_id, for_update=True)
    if ontology.projection_status == "projecting":
        raise ontology_error("ontology_projection_not_ready", "图投影正在重建")
    ontology.projection_status = "projecting"


async def check_projection(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, admin_user_id: UUID | None = None
) -> UUID:
    """/graph 接口的前置检查：投影就绪才可查；admin_user_id 给出时还要求工作区管理员。"""
    if admin_user_id is not None:
        await AuthorizationService(db).require(
            workspace_id, admin_user_id, Permission.ONTOLOGY_MANAGE
        )
    ontology = await OntologyService(db).get_ontology(workspace_id, ontology_id)
    if ontology.projection_status != "ready":
        raise ontology_error("ontology_projection_not_ready")
    return ontology.id
