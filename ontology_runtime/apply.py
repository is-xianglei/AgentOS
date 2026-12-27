"""从数据集灌入的数据层（docs/ontology-design.html「主流程 · 从数据集灌入」）。

begin_apply 校验并把映射数据源置为 applying（配置了 Neo4j 时把投影置为 projecting 作围栏）→ 动作层读数据、
算投影 → write_apply 按 instance_key upsert 并补事实 → 动作层重建 Neo4j → finish_apply
置 applied / failed、恢复投影状态后评估哨兵。
"""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from dataset.service import DatasetContent, DatasetService
from ontology import snapshot as snap
from ontology.errors import ontology_error
from ontology.gates import resolve_mapping_target
from ontology.models import OntologyRecord
from ontology.projection import datasets_for_mappings, link_ids_for_dataset
from ontology.release import neo4j_configured
from ontology.service import OntologyService
from ontology_runtime.models import OntologyMappingSourceRecord
from ontology_runtime.repository import OntologyRuntimeRepository
from ontology_runtime.service import ApplyOutcome, OntologyRuntimeService, utc_now


@dataclass(frozen=True)
class ApplyTicket:
    workspace_id: UUID
    ontology_id: UUID
    release_id: UUID
    mapping_id: str
    dataset_id: UUID
    dataset_version_id: UUID | None
    mapping_ids: tuple[str, ...]
    dataset_ids: tuple[UUID, ...]
    snapshot: dict[str, Any]
    object_type_ids: tuple[str, ...]
    link_type_ids: tuple[str, ...]
    fenced: bool


@dataclass(frozen=True)
class AutoApplyTarget:
    workspace_id: UUID
    ontology_id: UUID
    mapping_id: str
    release_id: UUID
    dataset_id: UUID
    version_id: UUID


def _needs_apply(source: OntologyMappingSourceRecord, version_id: UUID, curated: bool) -> bool:
    if source.mapping_kind != "object":
        return False
    if source.status == "applied" and source.applied_dataset_version_id == version_id:
        return False
    return source.auto_apply_on_review if curated else source.auto_apply_on_version


async def begin_apply(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    mapping_id: str,
    *,
    expected: AutoApplyTarget | None = None,
    expected_release_id: UUID | None = None,
) -> ApplyTicket | None:
    ontologies = OntologyService(db)
    runtime = OntologyRuntimeRepository(db)
    datasets = DatasetService(db)
    ontology: OntologyRecord | None
    if expected is None:
        ontology = await ontologies.get_ontology(workspace_id, ontology_id, for_update=True)
    else:
        # 发现目标与执行时分属不同事务，等待本体锁期间发布和已灌入版本都可能变化。
        ontology = await ontologies.find_ontology_by_id(ontology_id, for_update=True)
        if (
            ontology is None
            or ontology.workspace_id != workspace_id
            or ontology.current_release_id != expected.release_id
        ):
            return None
    # 从旧发布页面提交的手动灌入必须在修改映射状态前拒绝。
    if expected_release_id is not None and ontology.current_release_id != expected_release_id:
        raise ontology_error(
            "release_context_changed",
            "当前发布版本已变化，请刷新数据映射后重新灌入",
            {
                "expected_release_id": expected_release_id,
                "current_release_id": ontology.current_release_id,
            },
        )
    release = await ontologies.require_release(ontology)
    if ontology.projection_status != "ready":
        raise ontology_error("ontology_projection_not_ready")
    data = snap.normalize_snapshot(release.snapshot)
    mapping = snap.find_element(data, "mappings", mapping_id)
    if mapping is None:
        raise ontology_error(
            "mapping_not_found", "当前发布中没有该映射", {"mapping_id": mapping_id}
        )
    target = resolve_mapping_target(mapping, data["object_types"])
    if target is None:
        raise ontology_error("mapping_target_unbound", "映射尚未绑定对象实体，不能灌入")
    sources = await runtime.mapping_sources_for(release.id, mapping_id, for_update=True)
    dataset_id = snap.parse_snapshot_uuid(mapping.get("curated_dataset_id"))
    if (
        not sources
        or dataset_id is None
        or not any(item.dataset_id == dataset_id for item in sources)
    ):
        raise ontology_error("mapping_not_in_current_release")
    if expected is not None:
        if dataset_id != expected.dataset_id:
            return None
        dataset = await datasets.get(workspace_id, dataset_id, for_update=True)
        if dataset.latest_version_id != expected.version_id:
            return None
        if not any(
            source.dataset_id == dataset_id
            and _needs_apply(source, expected.version_id, dataset.kind == "curated")
            for source in sources
        ):
            return None
    else:
        dataset = await datasets.get(workspace_id, dataset_id)
    await datasets.require_reviewed(dataset)
    latest = await datasets.latest_version(dataset)
    link_ids = link_ids_for_dataset(data, dataset_id)
    # 关系两端要按主键定位实例：端点数据集的对象映射也参与投影，但只用来建索引，不写入（见动作层过滤）。
    endpoint_datasets = datasets_for_mappings(data, sorted(link_ids))
    helpers = {
        str(item.get("id"))
        for item in data["mappings"]
        if snap.parse_snapshot_uuid(item.get("curated_dataset_id")) in endpoint_datasets
    }
    mapping_ids = (mapping_id, *sorted((link_ids | helpers) - {mapping_id}))
    for source in sources:
        source.status = "applying"
        source.last_error = None
    fenced = neo4j_configured()
    if fenced:
        ontology.projection_status = "projecting"
    link_types = {
        str(item.get("link_type_id"))
        for item in data["link_mappings"]
        if str(item.get("id")) in link_ids
    }
    return ApplyTicket(
        workspace_id=workspace_id,
        ontology_id=ontology.id,
        release_id=release.id,
        mapping_id=mapping_id,
        dataset_id=dataset_id,
        dataset_version_id=latest.id if latest else None,
        mapping_ids=mapping_ids,
        dataset_ids=tuple(sorted(datasets_for_mappings(data, mapping_ids))),
        snapshot=data,
        object_type_ids=(str(target.get("id")),),
        link_type_ids=tuple(sorted(link_types)),
        fenced=fenced,
    )


async def read_apply_datasets(db: AsyncSession, ticket: ApplyTicket) -> list[DatasetContent]:
    service = DatasetService(db)
    contents = []
    records = await service.by_ids(ticket.workspace_id, list(ticket.dataset_ids))
    for dataset_id, record in records.items():
        approved_only = dataset_id != ticket.dataset_id
        contents.append(await service.read_content(record, approved_only=approved_only))
    return contents


async def write_apply(
    db: AsyncSession,
    ticket: ApplyTicket,
    objects: Sequence[dict[str, Any]],
    links: Sequence[dict[str, Any]],
    actor_user_id: UUID | None,
) -> ApplyOutcome:
    ontologies = OntologyService(db)
    ontology = await ontologies.get_ontology_by_id(ticket.ontology_id, for_update=True)
    if ontology.current_release_id != ticket.release_id:
        raise ontology_error("release_context_changed", "灌入期间当前发布已切换")
    dataset = await DatasetService(db).get(ticket.workspace_id, ticket.dataset_id)
    if dataset.latest_version_id != ticket.dataset_version_id:
        raise ontology_error("conflict", "灌入期间数据集出了新版本，请重新灌入")
    release = await ontologies.get_version(ontology, ticket.release_id)
    outcome = await OntologyRuntimeService(db).apply_projection(
        ontology,
        release,
        ticket.mapping_id,
        ticket.dataset_id,
        ticket.dataset_version_id,
        objects,
        links,
        ticket.object_type_ids,
        ticket.link_type_ids,
        actor_user_id,
    )
    await _record_link_versions(db, ticket)
    return outcome


async def _record_link_versions(db: AsyncSession, ticket: ApplyTicket) -> None:
    """引用这个数据集的关系映射随本次灌入重算了关系实例：按角色记下所用的数据版本，
    读工作区时回填成 __applied_{edge,source,target}_version_id__。"""
    runtime = OntologyRuntimeRepository(db)
    now = utc_now()
    for link_id in sorted(link_ids_for_dataset(ticket.snapshot, ticket.dataset_id)):
        for source in await runtime.mapping_sources_for(
            ticket.release_id, link_id, for_update=True
        ):
            if source.dataset_id != ticket.dataset_id:
                continue
            source.status = "applied"
            source.applied_dataset_version_id = ticket.dataset_version_id
            source.last_applied_at = now
            source.last_error = None


async def finish_apply(
    db: AsyncSession, ticket: ApplyTicket, error: str | None, projection_error: str | None
) -> None:
    """收尾：映射数据源置 applied / failed，投影围栏恢复。"""
    ontologies = OntologyService(db)
    runtime = OntologyRuntimeRepository(db)
    ontology = await ontologies.get_ontology_by_id(ticket.ontology_id, for_update=True)
    if ticket.fenced:
        ontology.projection_status = "failed" if projection_error else "ready"
        ontology.projection_error = projection_error
    for source in await runtime.mapping_sources_for(
        ticket.release_id, ticket.mapping_id, for_update=True
    ):
        if error is not None:
            source.status = "failed"
            source.last_error = error[:2000]
        elif source.status == "applying":
            source.status = "applied"


async def auto_apply_targets(
    db: AsyncSession, dataset_id: UUID, version_id: UUID, event_type: str
) -> list[AutoApplyTarget]:
    """发现当前发布下可能需要自动灌入的映射，不持有本体锁。"""
    ontologies = OntologyService(db)
    datasets = DatasetService(db)
    dataset = await datasets.find(None, dataset_id)
    # 旧消息和重投不能触发新版本的灌入，已删除的数据集也不用重试。
    if dataset is None or dataset.latest_version_id != version_id:
        return []
    curated = dataset.kind == "curated"
    if curated != (event_type == "review_approved"):
        return []
    if curated and await datasets.review_status(dataset) != "approved":
        return []
    targets: list[AutoApplyTarget] = []
    for source in await OntologyRuntimeRepository(db).mapping_sources_by_dataset([dataset_id]):
        if not _needs_apply(source, version_id, curated):
            continue
        ontology = await ontologies.find_ontology_by_id(source.ontology_id)
        if ontology is None or ontology.current_release_id != source.release_id:
            continue
        target = AutoApplyTarget(
            workspace_id=ontology.workspace_id,
            ontology_id=ontology.id,
            mapping_id=str(source.mapping_id),
            release_id=source.release_id,
            dataset_id=dataset_id,
            version_id=version_id,
        )
        targets.append(target)
    return targets
