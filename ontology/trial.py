"""试跑、预检与影响分析的数据层（docs/ontology-design.html「主流程 · 试跑」）。

试跑分阶段执行：begin_trial 认领执行权并钉住数据版本，read_trial_datasets 读取数据，动作层解码并由
compute_trial 计算投影与门禁，最后 finish_trial 校验令牌后写投影、冻结草稿。租约过期的 running 试跑在下一次
发起时回收为 stale。
"""

import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from dataset.service import DatasetContent, DatasetService
from ontology import snapshot as snap
from ontology.errors import ontology_error
from ontology.gates import (
    DatasetInfo,
    action_rule_issues,
    mapping_dataset_ids,
    mapping_issues,
    mapping_warnings,
    structure_issues,
)
from ontology.impact import diff_snapshots, impact_hash
from ontology.models import OntologyRecord, OntologyTrialRunRecord, OntologyVersionRecord
from ontology.projection import ProjectionDataset, ProjectionResult, project
from ontology.schemas import TrialRunItem
from ontology.semantic import semantic_issues, semantic_overview
from ontology.sentinels import (
    InstanceView,
    LinkView,
    action_target_alias,
    match_sentinel,
    plan_effects,
    primary_alias,
    render_parameters,
    validate_action,
)
from ontology.service import OntologyService, revision_of, utc_now

TRIAL_LEASE_SECONDS = 3600
SAMPLE_LIMIT = 5


@dataclass(frozen=True)
class DatasetPin:
    dataset_id: UUID
    version_id: UUID | None
    version_no: int
    checksum: str
    row_count: int


@dataclass(frozen=True)
class TrialTicket:
    trial_id: UUID
    claim_token: str
    ontology_id: UUID
    version_id: UUID
    snapshot: dict[str, Any]
    pins: tuple[DatasetPin, ...]
    datasets: tuple[DatasetInfo, ...]
    semantic_errors: tuple[dict[str, Any], ...]


@dataclass(frozen=True)
class TrialOutcome:
    errors: tuple[dict[str, Any], ...]
    warnings: tuple[dict[str, Any], ...]
    sentinels: tuple[dict[str, Any], ...]
    objects: tuple[dict[str, Any], ...] = ()
    links: tuple[dict[str, Any], ...] = ()
    facts: int = 0


async def dataset_infos(
    service: DatasetService, workspace_id: UUID, ids: Sequence[UUID], *, for_share: bool = False
) -> dict[UUID, DatasetInfo]:
    infos: dict[UUID, DatasetInfo] = {}
    records = await service.by_ids(workspace_id, ids, for_share=for_share)
    for dataset_id, record in records.items():
        approved = await service.has_approved_version(record.id)
        infos[dataset_id] = DatasetInfo(
            id=record.id,
            name=record.name,
            kind=record.kind,
            columns=tuple(str(item.get("name")) for item in record.columns or []),
            review_status=await service.review_status(record),
            has_approved_version=approved or record.kind != "curated",
        )
    return infos


class TrialService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.ontologies = OntologyService(db)
        self.datasets = DatasetService(db)

    async def _semantic_errors(
        self, ontology: OntologyRecord, version: OntologyVersionRecord
    ) -> list[dict[str, Any]]:
        base = None
        if version.base_release_id and version.base_release_id != version.id:
            base_version = await self.ontologies.repo.get_version(
                ontology.id, version.base_release_id
            )
            base = base_version.snapshot if base_version else None
        issues = semantic_issues(version.semantic, version.snapshot, version.snapshot_hash, base)
        return [
            {**item, "target_id": item["id"], "target_name": item["name"]}
            for item in issues
            if item["code"] == "semantic_business_missing"
        ]

    async def preflight(self, workspace_id: UUID, ontology_id: UUID, version_id: UUID) -> dict[str, Any]:
        ontology = await self.ontologies.get_ontology(workspace_id, ontology_id)
        version = await self.ontologies.get_version(ontology, version_id)
        editable = version.node_kind == "draft" and version.lifecycle_status == "editing"
        running = (await self.ontologies.repo.latest_trials([version.id])).get(version.id)
        busy = (
            running is not None
            and running.status == "running"
            and running.lease_until is not None
            and running.lease_until > utc_now()
        )
        outdated = version.base_release_id != ontology.current_release_id
        infos = await dataset_infos(
            self.datasets, workspace_id, sorted(mapping_dataset_ids(version.snapshot))
        )
        version_issue = {"kind": "version", "id": str(version.id), "name": version.version_number}

        def check(check_id: str, label: str, errors: list[dict[str, Any]]) -> dict[str, Any]:
            return {
                "id": check_id,
                "label": label,
                "status": "fail" if errors else "pass",
                "errors": errors,
            }

        checks = [
            check(
                "editable_draft",
                "可编辑草稿",
                []
                if editable
                else [
                    {
                        **version_issue,
                        "code": "version_not_editable",
                        "message": "只有编辑中的草稿可以试跑",
                    }
                ],
            ),
            check(
                "single_flight",
                "没有进行中的试跑",
                [
                    {
                        **version_issue,
                        "code": "trial_already_running",
                        "message": "该草稿已有试跑在运行",
                    }
                ]
                if busy
                else [],
            ),
            check(
                "base_up_to_date",
                "基线为当前发布",
                [
                    {
                        **version_issue,
                        "code": "draft_base_outdated",
                        "message": "草稿基线不是当前发布版，请先基于最新发布版创建草稿",
                    }
                ]
                if outdated
                else [],
            ),
            check("structure", "结构引用完整", structure_issues(version.snapshot)),
            check("action_rules", "动作执行规则", action_rule_issues(version.snapshot)),
            check("mapping_contract", "映射契约", mapping_issues(version.snapshot, infos)),
            check(
                "semantic_consistency",
                "业务语义一致",
                await self._semantic_errors(ontology, version),
            ),
        ]
        return {
            "ok": all(item["status"] == "pass" for item in checks),
            "version_id": version.id,
            "revision": revision_of(version),
            "checks": checks,
        }

    async def start(
        self, workspace_id: UUID, ontology_id: UUID, version_id: UUID, actor_user_id: UUID
    ) -> TrialTicket:
        ontology = await self.ontologies.get_ontology(workspace_id, ontology_id, for_update=True)
        version = await self.ontologies.get_version(ontology, version_id, for_update=True)
        if version.node_kind != "draft" or version.lifecycle_status != "editing":
            raise ontology_error(
                "trial_requires_editing_draft",
                "只有编辑中的草稿可以试跑；试跑通过的版本已冻结，如需修改请从它创建新草稿",
            )
        if version.base_release_id != ontology.current_release_id:
            raise ontology_error("draft_base_outdated")
        now = utc_now()
        running = await self.ontologies.repo.running_trial(version.id)
        if running is not None:
            if running.lease_until is not None and running.lease_until > now:
                raise ontology_error("trial_already_running")
            running.status = "stale"
            running.claim_token = None
            running.completed_at = now
            await self.db.flush()
        ids = sorted(mapping_dataset_ids(version.snapshot))
        infos = await dataset_infos(self.datasets, workspace_id, ids)
        pins: list[DatasetPin] = []
        records = await self.datasets.by_ids(workspace_id, ids)
        for dataset_id, record in records.items():
            pinned = await self.datasets.pin(record, approved_only=True)
            if pinned is None:
                continue
            pins.append(
                DatasetPin(
                    dataset_id, pinned.id, pinned.version_no, pinned.checksum, pinned.rowcount
                )
            )
        token = str(uuid.uuid4())
        trial = await self.ontologies.repo.add_trial(
            ontology_id=ontology.id,
            version_id=version.id,
            revision=version.revision,
            snapshot_hash=version.snapshot_hash,
            base_release_id=ontology.current_release_id,
            status="running",
            dataset_versions=[
                {
                    "dataset_id": str(pin.dataset_id),
                    "version_id": str(pin.version_id) if pin.version_id else None,
                    "version_no": pin.version_no,
                    "checksum": pin.checksum,
                    "row_count": pin.row_count,
                }
                for pin in pins
            ],
            claim_token=token,
            lease_until=now + timedelta(seconds=TRIAL_LEASE_SECONDS),
            created_by_user_id=actor_user_id,
        )
        await self.ontologies.repo.delete_trial_projection(version.id, keep_trial_id=trial.id)
        return TrialTicket(
            trial_id=trial.id,
            claim_token=token,
            ontology_id=ontology.id,
            version_id=version.id,
            snapshot=snap.normalize_snapshot(version.snapshot),
            pins=tuple(pins),
            datasets=tuple(infos.values()),
            semantic_errors=tuple(await self._semantic_errors(ontology, version)),
        )

    async def read_datasets(self, workspace_id: UUID, pins: Sequence[DatasetPin]) -> list[DatasetContent]:
        contents: list[DatasetContent] = []
        records = await self.datasets.by_ids(workspace_id, [pin.dataset_id for pin in pins])
        for pin in pins:
            record = records.get(pin.dataset_id)
            if record is None or pin.version_id is None:
                continue
            contents.append(await self.datasets.read_content(record, version_id=pin.version_id))
        return contents

    async def _trial(
        self, trial_id: UUID, token: str
    ) -> tuple[OntologyTrialRunRecord, OntologyVersionRecord, OntologyRecord]:
        trial = await self.db.get(OntologyTrialRunRecord, trial_id, with_for_update=True)
        if trial is None or trial.status != "running" or trial.claim_token != token:
            raise ontology_error("trial_run_mismatch", "试跑执行权已失效（租约过期或被回收）")
        ontology = await self.ontologies.get_ontology_by_id(trial.ontology_id, for_update=True)
        version = await self.ontologies.get_version(ontology, trial.version_id, for_update=True)
        return trial, version, ontology

    async def finish(self, trial_id: UUID, token: str, outcome: TrialOutcome) -> OntologyTrialRunRecord:
        trial, version, ontology = await self._trial(trial_id, token)
        now = utc_now()
        trial.claim_token = None
        trial.completed_at = now
        changed = (
            version.revision != trial.revision
            or version.snapshot_hash != trial.snapshot_hash
            or version.lifecycle_status != "editing"
            or ontology.current_release_id != trial.base_release_id
        )
        result = {
            "counts": {
                "objects": len(outcome.objects),
                "links": len(outcome.links),
                "facts": outcome.facts,
                "datasets": len(trial.dataset_versions or []),
            },
            "errors": list(outcome.errors),
            "warnings": list(outcome.warnings),
            "sentinels": list(outcome.sentinels),
            "actions_executed": 0,
            "side_effects": "blocked",
        }
        if changed:
            trial.status = "stale"
            result["errors"] = [
                {
                    "code": "trial_stale",
                    "kind": "trialRun",
                    "id": str(trial.id),
                    "message": "试跑期间草稿或当前发布发生了变化",
                }
            ]
            trial.result = result
            await self.db.flush()
            return trial
        if outcome.errors:
            trial.status = "failed"
            trial.result = result
            await self.db.flush()
            return trial
        # 仅在明确保留运行态对象的试跑中记录来源，普通数据集投影不产生此项。
        retained = [
            item["instance_key"] for item in outcome.objects if item.get("source") == "action"
        ]
        if retained:
            result["retained_action_keys"] = retained
        await self.ontologies.repo.add_trial_objects(
            [
                {
                    "trial_run_id": trial.id,
                    "object_type_id": item["object_type_id"],
                    "instance_key": item["instance_key"],
                    "primary_key_value": item["primary_key_value"],
                    "properties": item.get("properties") or {},
                    "computed": item.get("computed") or {},
                    "external_id": item.get("external_id"),
                    "source_dataset_id": item.get("source_dataset_id"),
                    "source_dataset_version_id": item.get("source_dataset_version_id"),
                }
                for item in outcome.objects
            ]
        )
        await self.ontologies.repo.add_trial_links(
            [
                {
                    "trial_run_id": trial.id,
                    "link_type_id": item["link_type_id"],
                    "link_key": item["link_key"],
                    "source_instance_key": item["source_instance_key"],
                    "target_instance_key": item["target_instance_key"],
                    "properties": item.get("properties") or {},
                    "source_dataset_version_id": item.get("source_dataset_version_id"),
                }
                for item in outcome.links
            ]
        )
        base = await self.ontologies.current_release(ontology)
        trial.impact_hash = impact_hash(
            diff_snapshots(base.snapshot if base else None, version.snapshot)
        )
        trial.status = "passed"
        trial.result = result
        version.lifecycle_status = "trial_ready"
        await self.ontologies.repo.touch(ontology.id)
        await self.db.flush()
        return trial

    async def fail(self, trial_id: UUID, token: str, message: str) -> None:
        trial = await self.db.get(OntologyTrialRunRecord, trial_id, with_for_update=True)
        if trial is None or trial.status != "running" or trial.claim_token != token:
            return
        trial.status = "failed"
        trial.claim_token = None
        trial.completed_at = utc_now()
        trial.result = {
            "counts": {
                "objects": 0,
                "links": 0,
                "facts": 0,
                "datasets": len(trial.dataset_versions or []),
            },
            "errors": [
                {
                    "code": "trial_execution_failed",
                    "kind": "trialRun",
                    "id": str(trial.id),
                    "message": message[:500],
                }
            ],
            "warnings": [],
            "sentinels": [],
            "actions_executed": 0,
            "side_effects": "blocked",
        }

    async def impact(self, workspace_id: UUID, ontology_id: UUID, version_id: UUID) -> dict[str, Any]:
        ontology = await self.ontologies.get_ontology(workspace_id, ontology_id)
        version = await self.ontologies.get_version(ontology, version_id)
        if version.node_kind != "draft":
            raise ontology_error(
                "impact_requires_draft", "发布版没有影响分析，请选择草稿或试跑版本"
            )
        return await impact_report(self, ontology, version)


async def impact_report(
    service: TrialService, ontology: OntologyRecord, version: OntologyVersionRecord
) -> dict[str, Any]:
    # 运行态冲突要读正式实例和事实，属 ontology_runtime 域；本模块不在顶层导入它
    from ontology_runtime.conflicts import empty_report, runtime_state_conflicts

    current = await service.ontologies.current_release(ontology)
    conflicts = empty_report()
    diff = diff_snapshots(current.snapshot if current else None, version.snapshot)
    digest = impact_hash(diff)
    outdated = version.base_release_id != ontology.current_release_id
    trial = (await service.ontologies.repo.latest_trials([version.id])).get(version.id)
    # 已通过旧版试跑的冻结草稿也必须满足当前动作门禁。
    errors = action_rule_issues(version.snapshot)
    version_issue = {"kind": "version", "id": str(version.id), "name": version.version_number}
    if outdated:
        errors.append(
            {
                **version_issue,
                "code": "draft_base_outdated",
                "message": "草稿基线不是当前发布，需要从最新发布重新分草稿",
            }
        )
    if version.lifecycle_status != "trial_ready" or trial is None or trial.status != "passed":
        errors.append(
            {
                **version_issue,
                "code": "trial_stale",
                "message": "草稿还没有试跑通过，或试跑之后又改动过",
            }
        )
    elif trial.snapshot_hash != version.snapshot_hash or trial.impact_hash != digest:
        errors.append(
            {**version_issue, "code": "trial_stale", "message": "试跑结果已过期，请重新试跑"}
        )
    else:
        objects, links = await service.ontologies.repo.trial_counts(trial.id)
        counts = (trial.result or {}).get("counts") or {}
        if objects != int(counts.get("objects", -1)) or links != int(counts.get("links", -1)):
            errors.append(
                {
                    **version_issue,
                    "code": "trial_stale",
                    "message": "试跑投影与试跑结果的计数不一致，请重新试跑",
                }
            )
        elif current is not None:
            trial_objects = await service.ontologies.repo.trial_objects(trial.id)
            trial_links = await service.ontologies.repo.trial_links(trial.id)
            conflicts = await runtime_state_conflicts(
                service.db,
                ontology.id,
                current.id,
                trial_objects,
                trial_links,
            )
            if conflicts["total_count"]:
                errors.append(
                    {
                        "kind": "runtimeState",
                        "id": str(trial.id),
                        "name": version.version_number,
                        "field": "runtime_state_conflicts",
                        "code": "runtime_state_conflict",
                        "message": "试跑候选会覆盖当前发布版中的非数据湖运行态事实，"
                        "系统不会自动选择保留或覆盖",
                        "conflict_count": conflicts["total_count"],
                    }
                )
    if ontology.projection_status != "ready":
        errors.append(
            {
                **version_issue,
                "code": "ontology_projection_not_ready",
                "message": f"图投影状态为 {ontology.projection_status}，需要先修复",
            }
        )
    semantic = dict(version.semantic) if version.semantic else None
    base = current.snapshot if current else None
    issues = semantic_issues(semantic, version.snapshot, version.snapshot_hash, base)
    # 同参考 runtime_state_service：就绪或有运行态冲突时不给修复路径；基线过期要先合并最新发布（rebase），
    # 否则从这个已冻结的版本再分一个草稿补齐（create_draft）。
    if not errors or conflicts["total_count"]:
        repair_strategy = None
    elif outdated:
        repair_strategy = "rebase"
    else:
        repair_strategy = "create_draft"
    return {
        "impact_hash": digest,
        "base_outdated": outdated,
        "breaking_count": len(diff["breaking"]),
        "breaking": [
            {"message": item["message"], "kind": item["kind"], "id": item["id"]}
            for item in diff["breaking"]
        ],
        "total": diff["total"],
        "resources": diff["resources"],
        "semantic_overview": semantic_overview(
            semantic, version.snapshot, version.snapshot_hash, issues
        ),
        "world_model_impact": [],
        "release_readiness": {
            "ready": not errors,
            "blocking_count": len(errors),
            "errors": errors,
            "trial_run_id": trial.id if trial is not None else None,
            "runtime_state_conflicts": conflicts,
            "repair_strategy": repair_strategy,
            "repair_source_version_id": ontology.current_release_id if outdated else version.id,
        },
    }


def compute_trial(
    ticket: TrialTicket,
    datasets: Mapping[UUID, ProjectionDataset],
    now: datetime,
) -> TrialOutcome:
    """门禁 → 投影 → 哨兵预览（只计划、不执行，side_effects 恒为 blocked）。"""
    infos = {item.id: item for item in ticket.datasets}
    snapshot = ticket.snapshot
    errors = [
        *structure_issues(snapshot),
        *action_rule_issues(snapshot),
        *mapping_issues(snapshot, infos),
        *ticket.semantic_errors,
    ]
    warnings = mapping_warnings(snapshot, infos)
    for dataset_id in mapping_dataset_ids(snapshot):
        info = infos.get(dataset_id)
        if info is not None and dataset_id not in datasets:
            errors.append(
                {
                    "code": "dataset_review_pending",
                    "kind": "dataset",
                    "id": str(dataset_id),
                    "name": info.name,
                    "message": f"数据集「{info.name}」没有可用的版本",
                }
            )
    if errors:
        return TrialOutcome(errors=tuple(errors), warnings=tuple(warnings), sentinels=())
    projection = project(ticket.ontology_id, snapshot, datasets, now=now)
    warnings.extend(projection.warnings)
    sentinels = preview_sentinels(snapshot, projection, now)
    facts = sum(
        1 + len(item.get("properties") or {}) + len(item.get("computed") or {})
        for item in projection.objects
    ) + len(projection.links)
    return TrialOutcome(
        errors=(),
        warnings=tuple(warnings),
        sentinels=tuple(sentinels),
        objects=tuple(projection.objects),
        links=tuple(projection.links),
        facts=facts,
    )


def preview_sentinels(
    snapshot: Mapping[str, Any], projection: ProjectionResult, now: datetime
) -> list[dict[str, Any]]:
    views: dict[str, list[InstanceView]] = {}
    by_key: dict[str, InstanceView] = {}
    for item in projection.objects:
        view = InstanceView(
            key=item["instance_key"],
            type_id=item["object_type_id"],
            values={**dict(item.get("properties") or {}), **dict(item.get("computed") or {})},
            properties=dict(item.get("properties") or {}),
        )
        views.setdefault(view.type_id, []).append(view)
        by_key[view.key] = view
    links = [
        LinkView(
            item["link_key"],
            item["link_type_id"],
            item["source_instance_key"],
            item["target_instance_key"],
        )
        for item in projection.links
    ]
    actions = {str(item.get("id")): item for item in snapshot.get("actions") or []}
    functions = {str(item.get("id")): item for item in snapshot.get("functions") or []}
    results: list[dict[str, Any]] = []
    for sentinel in snapshot.get("sentinels") or []:
        enabled = bool(sentinel.get("enabled", False))
        muted = bool(sentinel.get("muted", True))
        activation = "disabled" if not enabled else "muted" if muted else "active"
        base = {
            "id": str(sentinel.get("id")),
            "name": snap.display_name(sentinel),
            "activation": activation,
            "side_effects": "blocked",
            "errors": [],
        }
        if activation == "disabled" or sentinel.get("trigger_mode") == "on_pattern":
            results.append(
                {
                    **base,
                    "matched": 0,
                    "candidate_count": 0,
                    "candidate_cap_reached": False,
                    "parameter_error_count": 0,
                    "planned_actions": 0,
                    "planned_action_samples": [],
                    "planned_actions_truncated": False,
                    "skipped": True,
                }
            )
            continue
        evaluation = match_sentinel(sentinel, views, links, now)
        samples: list[dict[str, Any]] = []
        parameter_errors = 0
        planned = 0
        if activation == "active":
            for match in evaluation.matches:
                for action_id in sentinel.get("action_ids") or []:
                    action = actions.get(str(action_id))
                    if action is None:
                        continue
                    planned += 1
                    alias = action_target_alias(sentinel, action)
                    target = by_key.get(match.get(alias, "")) if alias else None
                    parameters = render_parameters(
                        (sentinel.get("action_parameters") or {}).get(str(action_id)),
                        match,
                        by_key.get,
                        now,
                        primary=primary_alias(sentinel),
                        event={
                            "edge": "enter",
                            "match_key": snap.match_key(match),
                            "occurred_at": now.isoformat(),
                            "sentinel_id": str(sentinel.get("id")),
                            "sentinel_name": snap.display_name(sentinel),
                        },
                    )
                    validation = validate_action(action, target, parameters, functions, now)
                    if validation:
                        parameter_errors += 1
                    if len(samples) < SAMPLE_LIMIT:
                        samples.append(
                            {
                                "action_id": str(action_id),
                                "action_name": snap.display_name(action),
                                "edge": "enter",
                                "target_instance_id": target.key if target else None,
                                "match": match,
                                "parameters": parameters,
                                "status": "invalid" if validation else "planned",
                                "effects": [
                                    {**effect, "status": "blocked", "committed": False}
                                    for effect in plan_effects(
                                        action, target, parameters, snapshot, now
                                    )
                                ],
                                "validation_errors": validation,
                                "error_message": None,
                                "side_effects": "blocked",
                            }
                        )
        results.append(
            {
                **base,
                "matched": len(evaluation.matches),
                "candidate_count": evaluation.candidates,
                "candidate_cap_reached": evaluation.cap_reached,
                "parameter_error_count": parameter_errors,
                "planned_actions": planned,
                "planned_action_samples": samples,
                "planned_actions_truncated": planned > len(samples),
                "skipped": False,
            }
        )
    return results


async def trial_item(service: TrialService, trial: OntologyTrialRunRecord) -> TrialRunItem:
    names = await service.ontologies.user_names([trial.created_by_user_id])
    return service.ontologies.trial_item(trial, names)


# ====================================================================== 脚本


async def read_preflight(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, version_id: UUID
) -> dict[str, Any]:
    return await TrialService(db).preflight(workspace_id, ontology_id, version_id)


async def begin_trial(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, version_id: UUID, actor_user_id: UUID
) -> TrialTicket:
    return await TrialService(db).start(workspace_id, ontology_id, version_id, actor_user_id)


async def read_trial_datasets(
    db: AsyncSession, workspace_id: UUID, pins: tuple[DatasetPin, ...]
) -> list[DatasetContent]:
    return await TrialService(db).read_datasets(workspace_id, pins)


async def finish_trial(
    db: AsyncSession, trial_id: UUID, claim_token: str, outcome: TrialOutcome
) -> TrialRunItem:
    service = TrialService(db)
    return await trial_item(service, await service.finish(trial_id, claim_token, outcome))


async def fail_trial(db: AsyncSession, trial_id: UUID, claim_token: str, message: str) -> None:
    await TrialService(db).fail(trial_id, claim_token, message)


async def read_trial(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, version_id: UUID, trial_id: UUID
) -> TrialRunItem:
    service = TrialService(db)
    ontology = await service.ontologies.get_ontology(workspace_id, ontology_id)
    version = await service.ontologies.get_version(ontology, version_id)
    trial = await service.ontologies.repo.get_trial(version.id, trial_id)
    if trial is None:
        raise ontology_error("version_not_found", "试跑记录不存在", {"trial_run_id": trial_id})
    return await trial_item(service, trial)


async def read_impact(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, version_id: UUID
) -> dict[str, Any]:
    return await TrialService(db).impact(workspace_id, ontology_id, version_id)
