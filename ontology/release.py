"""发布的数据层（docs/ontology-design.html「主流程 · 发布」）：校验 → 新建发布节点 → 整批重写正式投影。

发布行写入后快照不再修改（D4）；当前发布指针 current_release_id 是运行态唯一的读写依据。Neo4j 投影由
动作层在提交后重建：配置了 Neo4j 时先把 projection_status 置为 projecting，重建完再置 ready 或 failed。
"""

from dataclasses import dataclass
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from ontology import snapshot as snap
from ontology.errors import ontology_error
from ontology.schemas import VersionNodeItem
from ontology.service import OntologyService, next_release_number, require_manager, utc_now
from ontology.trial import TrialService, impact_report
from ontology_runtime.facts import lock_ontology_runtime
from ontology_runtime.service import OntologyRuntimeService


@dataclass(frozen=True)
class PromoteRequestValues:
    trial_run_id: UUID
    impact_hash: str
    version_label: str | None


@dataclass(frozen=True)
class PromoteOutcome:
    node: VersionNodeItem
    ontology_id: UUID
    release_id: UUID
    needs_projection: bool
    objects: int
    links: int


def neo4j_configured() -> bool:
    return bool(settings.neo4j_uri and settings.neo4j_user and settings.neo4j_password)


async def promote_version(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    version_id: UUID,
    actor_user_id: UUID,
    values: PromoteRequestValues,
) -> PromoteOutcome:
    await require_manager(db, workspace_id, actor_user_id, "只有工作区管理员可以发布")
    ontologies = OntologyService(db)
    ontology = await ontologies.get_ontology(workspace_id, ontology_id, for_update=True)
    # 运行态冲突要在写入前、和动作执行同一把锁下再查一次，比对之后不能再有动作改正式数据（同参考）
    await lock_ontology_runtime(db, ontology.id)
    draft = await ontologies.get_version(ontology, version_id, for_update=True)
    if draft.node_kind != "draft":
        raise ontology_error("promotion_requires_draft", "只能晋级草稿分支")
    if draft.lifecycle_status != "trial_ready":
        raise ontology_error("trial_ready_required", "只有已通过并冻结的试跑态版本可以发布")
    if ontology.projection_status != "ready":
        raise ontology_error("ontology_projection_not_ready")
    trial = (await ontologies.repo.latest_trials([draft.id])).get(draft.id)
    if trial is None or trial.id != values.trial_run_id or trial.status != "passed":
        raise ontology_error("trial_run_mismatch", "试跑记录已变化，请刷新后重试")
    report = await impact_report(TrialService(db), ontology, draft)
    if values.impact_hash != report["impact_hash"]:
        raise ontology_error(
            "impact_hash_mismatch",
            "影响分析已变化，请重新查看发布前检查",
            {"impact_hash": report["impact_hash"]},
        )
    if report["base_outdated"]:
        raise ontology_error("draft_base_outdated")
    readiness = report["release_readiness"]
    conflicts = readiness["runtime_state_conflicts"]
    if conflicts["total_count"]:
        raise ontology_error(
            "runtime_state_conflict",
            "试跑候选会覆盖当前发布版中的非数据湖运行态事实；发布已在写入前停止，请重新审核运行态与候选值",
            {"runtime_state_conflicts": conflicts},
        )
    if not readiness["ready"]:
        raise ontology_error(
            "release_blocked",
            f"仍有 {readiness['blocking_count']} 项发布条件未满足",
            {"errors": readiness["errors"]},
        )
    previous = await ontologies.current_release(ontology)
    base_snapshot = previous.snapshot if previous is not None else None
    number = next_release_number(
        [
            item.version_number
            for item in await ontologies.repo.list_versions_light(ontology.id)
            if item.node_kind == "release"
        ]
    )
    now = utc_now()
    frozen = snap.normalize_snapshot(draft.snapshot)
    release = await ontologies.repo.add_version(
        ontology_id=ontology.id,
        version_number=number,
        version_label=(values.version_label or "").strip() or draft.version_label,
        description=draft.description,
        node_kind="release",
        lifecycle_status="released",
        parent_version_id=previous.id if previous is not None else None,
        promoted_from_id=draft.id,
        revision=0,
        snapshot=frozen,
        snapshot_hash=snap.snapshot_hash(frozen),
        stats=snap.snapshot_stats(frozen),
        canvas_layout=dict(draft.canvas_layout or {}),
        semantic=dict(draft.semantic) if draft.semantic else None,
        change_summary={
            key: report[key] for key in ("impact_hash", "total", "breaking", "resources")
        },
        published_at=now,
        created_by_user_id=actor_user_id,
    )
    release.base_release_id = release.id
    draft.lifecycle_status = "superseded"
    if previous is not None:
        previous.lifecycle_status = "superseded"
    retained = set((trial.result or {}).get("retained_action_keys", []))
    objects = [
        {
            "object_type_id": str(item.object_type_id),
            "instance_key": item.instance_key,
            "primary_key_value": item.primary_key_value,
            "properties": dict(item.properties or {}),
            "computed": dict(item.computed or {}),
            "external_id": item.external_id,
            "source_dataset_version_id": item.source_dataset_version_id,
            "source": "action" if item.instance_key in retained else "pipeline",
        }
        for item in await ontologies.repo.trial_objects(trial.id)
    ]
    links = [
        {
            "link_type_id": str(item.link_type_id),
            "link_key": item.link_key,
            "source_instance_key": item.source_instance_key,
            "target_instance_key": item.target_instance_key,
            "properties": dict(item.properties or {}),
            "source_dataset_version_id": item.source_dataset_version_id,
        }
        for item in await ontologies.repo.trial_links(trial.id)
    ]
    counts = (trial.result or {}).get("counts") or {}
    if len(objects) != int(counts.get("objects", -1)) or len(links) != int(counts.get("links", -1)):
        raise ontology_error(
            "release_blocked",
            "试跑投影与试跑结果的计数不一致，请重新试跑",
            {"errors": [{"code": "trial_stale", "message": "试跑投影计数不一致"}]},
        )
    pins = {
        UUID(item["dataset_id"]): UUID(item["version_id"])
        for item in trial.dataset_versions or []
        if item.get("version_id") is not None
    }
    stats = await OntologyRuntimeService(db).activate_release(
        ontology, release, previous, base_snapshot, objects, links, pins, actor_user_id
    )
    ontology.current_release_id = release.id
    if ontology.status != "archived":
        ontology.status = "published"
    needs_projection = neo4j_configured()
    if needs_projection:
        ontology.projection_status = "projecting"
        ontology.projection_error = None
    await ontologies.repo.delete_trial_projection(draft.id)
    await db.flush()
    return PromoteOutcome(
        node=(await ontologies.version_nodes([release]))[0],
        ontology_id=ontology.id,
        release_id=release.id,
        needs_projection=needs_projection,
        objects=stats.objects,
        links=stats.links,
    )
