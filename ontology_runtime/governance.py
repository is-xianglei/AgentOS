"""治理推演与图谱运行的数据层：总览、运行汇总、自治等级、哨兵、触发记录、事实流、动作日志、执行动作、审批裁决、测试函数。

统计按当前发布实时聚合，不建汇总表（D7）；缓存在动作层。
"""

import time
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from core.responses import PageResponse
from ontology import snapshot as snap
from ontology.errors import ontology_error
from ontology.expression import ExpressionError, evaluate
from ontology.gates import mapping_binding_mode
from ontology.models import OntologyRecord, OntologyVersionRecord
from ontology.service import OntologyService, require_manager
from ontology_runtime.action_engine import ActionEngine, ActionRequest, view_of
from ontology_runtime.cdc import CdcService
from ontology_runtime.evaluation import ExternalEffect
from ontology_runtime.facts import FactDraft, FactWriter, lock_ontology_runtime
from ontology_runtime.models import OntologyActionLogRecord, OntologyDynamicSentinelRecord
from ontology_runtime.repository import OntologyRuntimeRepository
from ontology_runtime.service import OntologyRuntimeService
from ontology_runtime.triggers import SentinelTrigger
from ontology_runtime.views import fact_view, firing_view, iso, log_view, notification_view

PROMOTE_MIN_DECISIONS = 10
PROMOTE_RATE = 0.95
OBSERVE_RATE = 0.5
DEMOTE_FAILURE_RATE = 0.2
MAX_SUMMARY_DAYS = 92


def utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class ActionOutcome:
    log: dict[str, Any]
    external: tuple[ExternalEffect, ...]
    execution_log: dict[str, Any] | None = None
    decision_fact_id: UUID | None = None


class GovernanceService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = OntologyRuntimeRepository(db)
        self.ontologies = OntologyService(db)
        self.runtime = OntologyRuntimeService(db)

    async def context(
        self,
        workspace_id: UUID,
        ontology_id: UUID,
        release_id: UUID | None = None,
        *,
        for_update: bool = False,
    ) -> tuple[OntologyRecord, OntologyVersionRecord]:
        ontology = await self.ontologies.get_ontology(workspace_id, ontology_id, for_update=for_update)
        if for_update and ontology.status == "archived":
            raise ontology_error("release_context_changed", "本体已归档，无法执行动作或修改运行状态")
        return ontology, await self.ontologies.require_release(ontology, release_id)

    async def _release_numbers(self, ontology: OntologyRecord) -> dict[UUID, str]:
        return await self.ontologies.version_numbers(ontology.id)

    async def _log_views(
        self,
        ontology: OntologyRecord,
        release: OntologyVersionRecord,
        logs: Sequence[OntologyActionLogRecord],
    ) -> list[dict[str, Any]]:
        names = await self.ontologies.user_names(
            [item.actor_user_id for item in logs] + [item.decided_by_user_id for item in logs]
        )
        numbers = await self._release_numbers(ontology)
        snapshot = snap.normalize_snapshot(release.snapshot)
        type_names = {
            str(item.get("id")): snap.display_name(item) for item in snapshot["object_types"]
        }
        keys = sorted({item.target_instance_key for item in logs if item.target_instance_key})
        records = await self.repo.instances_by_keys(ontology.id, keys)
        labels = self.runtime.labels_for(snapshot, list(records.values()))
        return [
            log_view(
                item, names=names, release_numbers=numbers, type_names=type_names, labels=labels
            )
            for item in logs
        ]

    # -------------------------------------------------------------- 统计

    async def _days(
        self, ontology: OntologyRecord, release: OntologyVersionRecord, days: list[str], now: datetime
    ) -> list[dict[str, Any]]:
        start = datetime.fromisoformat(days[0]).replace(tzinfo=UTC)
        end = datetime.fromisoformat(days[-1]).replace(tzinfo=UTC) + timedelta(days=1)
        buckets: dict[str, dict[str, Any]] = {
            day: {
                "date": day,
                "firings": {"fired": 0, "error": 0},
                "action_runs": {"success": 0, "failed": 0},
                "pending_approvals": 0,
                "decisions": {"approved": 0, "rejected": 0, "total": 0, "approval_rate": None},
            }
            for day in days
        }
        for day, status, count in await self.repo.firing_days(ontology.id, release.id, start, end):
            bucket = buckets.get(day)
            if bucket is None:
                continue
            if status in {"fired", "pending"}:
                bucket["firings"]["fired"] += count
            elif status == "error":
                bucket["firings"]["error"] += count
        for day, status, count in await self.repo.action_log_days(ontology.id, release.id, start, end):
            bucket = buckets.get(day)
            if bucket is None:
                continue
            if status == "success":
                bucket["action_runs"]["success"] += count
            elif status == "failed":
                bucket["action_runs"]["failed"] += count
        approval_end = min(end, now)
        opened: dict[str, int] = {}
        if start < approval_end:
            for day, event, count in await self.repo.approval_days(
                ontology.id, release.id, start, approval_end
            ):
                if event == "opened":
                    opened[day] = count
                else:
                    buckets[day]["decisions"][event] = count
        pending = 0
        today = now.date().isoformat()
        for day, bucket in buckets.items():
            if day > today:
                break
            decisions = bucket["decisions"]
            total = decisions["approved"] + decisions["rejected"]
            decisions["total"] = total
            decisions["approval_rate"] = decisions["approved"] / total if total else None
            pending += opened.get(day, 0) - total
            bucket["pending_approvals"] = pending
        return [buckets[day] for day in days]

    async def runtime_summary(
        self, workspace_id: UUID, ontology_id: UUID, start: date, end: date
    ) -> dict[str, Any]:
        if end < start or (end - start).days + 1 > MAX_SUMMARY_DAYS:
            raise ontology_error(
                "validation_failed", f"日期区间必须有效且不超过 {MAX_SUMMARY_DAYS} 天"
            )
        ontology, release = await self.context(workspace_id, ontology_id)
        days = [
            (start + timedelta(days=offset)).isoformat() for offset in range((end - start).days + 1)
        ]
        return {
            "start": start.isoformat(),
            "end": end.isoformat(),
            "days": await self._days(ontology, release, days, utc_now()),
        }

    async def overview(self, workspace_id: UUID, ontology_id: UUID) -> dict[str, Any]:
        from dataset.service import DatasetService

        ontology, release = await self.context(workspace_id, ontology_id)
        snapshot = snap.normalize_snapshot(release.snapshot)
        sentinels = await self.runtime.sentinel_views(ontology, release, snapshot["sentinels"])
        action_runtimes = await self.repo.action_runtimes(release.id)
        counts = await self.repo.instance_counts(ontology.id, release.id)
        by_source = await self.repo.instance_source_counts(ontology.id, release.id)
        link_counts = await self.repo.link_counts(ontology.id, release.id)
        link_total = sum(link_counts.values())
        modes = [
            mapping_binding_mode(item, snapshot["object_types"]) for item in snapshot["mappings"]
        ]
        auto_apply = sum(
            1
            for item in snapshot["mappings"]
            if (item.get("field_mapping") or {}).get("__auto_apply_on_review__")
            or (item.get("field_mapping") or {}).get("__auto_apply_on_version__")
        )
        now = utc_now()
        today = now.date()
        days = [(today - timedelta(days=offset)).isoformat() for offset in range(6, -1, -1)]
        daily = await self._days(ontology, release, days, now)
        pending = daily[-1]["pending_approvals"]
        decided = await self.repo.decision_counts(ontology.id, release.id)
        recent = await self.repo.decided_logs(ontology.id, release.id, 20)
        approved_recent = sum(1 for item in recent if item.status == "approved")
        facts = await self.repo.fact_counts(ontology.id, release.id, release.published_at)
        fired = sum(day["firings"]["fired"] for day in daily)
        errored = sum(day["firings"]["error"] for day in daily)
        success = sum(day["action_runs"]["success"] for day in daily)
        failed = sum(day["action_runs"]["failed"] for day in daily)
        datasets = await DatasetService(self.db).by_ids(
            workspace_id,
            [
                dataset_id
                for item in snapshot["mappings"]
                if (dataset_id := snap.parse_snapshot_uuid(item.get("curated_dataset_id"))) is not None
            ],
        )
        service = DatasetService(self.db)
        review_blocked = 0
        for item in datasets.values():
            if item.kind != "curated":
                continue
            if await service.review_status(item) in {"pending_review", "rejected"}:
                review_blocked += 1
        health: list[dict[str, Any]] = []
        if pending:
            health.append(
                {
                    "level": "action",
                    "message": f"{pending} 条动作等待审批",
                    "hint": "到治理页批准或拒绝，决策会写入事实流",
                    "target": "governance",
                }
            )
        if review_blocked:
            health.append(
                {
                    "level": "warn",
                    "message": f"{review_blocked} 个映射引用的数据集待审核或已驳回",
                    "hint": "审核通过前不能预览或重新灌入，实例停留在上一个已批准版本",
                    "target": "data-mapping",
                }
            )
        unmapped = [
            snap.display_name(item)
            for item in snapshot["link_types"]
            if not any(
                str(mapping.get("link_type_id")) == str(item.get("id"))
                for mapping in snapshot["link_mappings"]
            )
        ]
        if unmapped:
            health.append(
                {
                    "level": "warn",
                    "message": f"{len(unmapped)} 个关系未配置映射：{'、'.join(unmapped)}",
                    "hint": "未配置映射的关系不会产生关系实例",
                    "target": "data-mapping",
                }
            )
        auto_create = modes.count("auto_create")
        if auto_create:
            health.append(
                {
                    "level": "warn",
                    "message": f"{auto_create} 条映射未绑定对象实体",
                    "hint": "建议在映射维护里显式绑定，防止产生平行类型",
                    "target": "data-mapping",
                }
            )
        legacy_objects, legacy_links = await self.repo.legacy_counts(ontology.id)
        if legacy_objects + legacy_links:
            health.append(
                {
                    "level": "warn",
                    "message": f"{legacy_objects + legacy_links} 条历史实例未归属当前发布",
                    "hint": "在实例数据页执行「归属到当前发布」",
                    "target": "data",
                }
            )
        if errored:
            health.append(
                {
                    "level": "warn",
                    "message": f"近 7 天有 {errored} 次哨兵评估出错",
                    "hint": "查看运行历史的哨兵触发记录，多为条件表达式写错",
                    "target": "governance",
                }
            )
        enabled = [item for item in sentinels if item["enabled"]]
        if enabled and all(item["muted"] for item in enabled):
            health.append(
                {
                    "level": "warn",
                    "message": "所有哨兵都处于影子（静默）状态",
                    "hint": "确认规律无误后解除静默让治理真正生效",
                    "target": "governance",
                }
            )
        if not sentinels:
            health.append(
                {
                    "level": "info",
                    "message": "已有数据但还没有哨兵",
                    "hint": "在图谱编辑器建哨兵，让平台替你盯住状态变化",
                    "target": "design",
                }
            )
        if not counts:
            health.append(
                {
                    "level": "info",
                    "message": "模型已就绪但还没有实例数据",
                    "hint": "到「数据映射」把数据灌进来",
                    "target": "data-mapping",
                }
            )
        requires = [
            item
            for item in snapshot["actions"]
            if (
                action_runtimes[str(item.get("id"))].requires_approval
                if str(item.get("id")) in action_runtimes
                else bool(item.get("requires_approval"))
            )
        ]
        return {
            "release": self.runtime.release_summary(release),
            "model": {
                "object_types": len(snapshot["object_types"]),
                "link_types": len(snapshot["link_types"]),
                "actions": len(snapshot["actions"]),
                "actions_requiring_approval": len(requires),
                "functions": len(snapshot["functions"]),
                "sentinels": {
                    "total": len(sentinels),
                    "enabled": len(enabled),
                    "muted": sum(1 for item in sentinels if item["muted"]),
                },
            },
            "data": {
                "instances": sum(counts.values()),
                "instances_by_source": by_source,
                "link_instances": link_total,
                "mappings": {
                    "total": len(snapshot["mappings"]),
                    "bound": modes.count("bound"),
                    "name_match": modes.count("name_match"),
                    "auto_create": auto_create,
                    "auto_apply": auto_apply,
                },
                "top_types": sorted(
                    (
                        {
                            "id": str(item.get("id")),
                            "name": snap.display_name(item),
                            "count": counts.get(str(item.get("id")), 0),
                        }
                        for item in snapshot["object_types"]
                    ),
                    key=lambda item: -counts.get(str(item["id"]), 0),
                )[:5],
            },
            "runtime": {
                "pending_approvals": pending,
                "decisions": {
                    "total": sum(decided.values()),
                    "approved": decided.get("approved", 0),
                    "rejected": decided.get("rejected", 0),
                    "recent_approval_rate": approved_recent / len(recent) if recent else None,
                },
                "firings_7d": {"total": fired + errored, "fired": fired, "error": errored},
                "action_runs_7d": {"total": success + failed, "success": success, "failed": failed},
                "daily_7d": daily,
            },
            "facts": {"total": sum(facts.values()), "by_kind": facts},
            "health": health,
        }

    async def autonomy(
        self, workspace_id: UUID, ontology_id: UUID, release_id: UUID | None
    ) -> list[dict[str, Any]]:
        ontology, release = await self.context(workspace_id, ontology_id, release_id)
        return [
            await self._autonomy_stat(ontology, release, action)
            for action in snap.normalize_snapshot(release.snapshot)["actions"]
        ]

    async def _autonomy_stat(
        self, ontology: OntologyRecord, release: OntologyVersionRecord, action: Mapping[str, Any]
    ) -> dict[str, Any]:
        snapshot = snap.normalize_snapshot(release.snapshot)
        action_id = str(action.get("id"))
        sentinels = [
            item
            for item in await self.runtime.sentinel_views(ontology, release, snapshot["sentinels"])
            if action_id in [str(value) for value in item.get("action_ids") or []]
        ]
        runtimes = await self.repo.action_runtimes(release.id)
        runtime = runtimes.get(action_id)
        requires = (
            runtime.requires_approval
            if runtime is not None
            else bool(action.get("requires_approval"))
        )
        active = [item for item in sentinels if item["enabled"]]
        shadow = bool(active) and all(item["muted"] for item in active)
        level = "L0" if shadow else "L1" if requires else "L2"
        logs = [
            item
            for item in await self.repo.logs_by_action(ontology.id, release.id, 500)
            if str(item.action_id) == action_id
        ]
        decisions = sorted(
            (item for item in logs if item.status in {"approved", "rejected"}),
            key=lambda item: item.decided_at or item.executed_at,
            reverse=True,
        )
        approved = sum(1 for item in decisions if item.status == "approved")
        recent = decisions[:20]
        recent_rate = (
            sum(1 for item in recent if item.status == "approved") / len(recent) if recent else None
        )
        auto = [
            item
            for item in logs
            if item.status in {"success", "failed"} and item.related_log_id is None
        ]
        auto_failed = sum(1 for item in auto if item.status == "failed")
        recommendation: str | None = None
        reason: str | None = None
        if level == "L0":
            recommendation, reason = "observe", "绑定的哨兵全部处于影子状态，先观察命中是否符合预期"
        elif (
            level == "L1"
            and len(recent) >= PROMOTE_MIN_DECISIONS
            and (recent_rate or 0) >= PROMOTE_RATE
        ):
            recommendation = "promote"
            reason = f"近 {len(recent)} 次人工决策批准率 {round((recent_rate or 0) * 100)}%，可考虑改为自动执行"
        elif level == "L1" and recent_rate is not None and recent_rate < OBSERVE_RATE:
            recommendation = "observe"
            reason = f"近 {len(recent)} 次批准率 {round(recent_rate * 100)}%，动作参数或哨兵条件可能需要调整"
        elif level == "L2" and len(auto) >= 10 and auto_failed / len(auto) > DEMOTE_FAILURE_RATE:
            recommendation = "demote"
            reason = f"自动执行失败率 {round(auto_failed / len(auto) * 100)}%，建议改回人审"
        return {
            "action_id": action_id,
            "action_name": snap.display_name(action),
            "requires_approval": requires,
            "level": level,
            "shadow": shadow,
            "sentinels": [
                {
                    "id": item["id"],
                    "name": snap.display_name(item),
                    "muted": item["muted"],
                    "enabled": item["enabled"],
                }
                for item in sentinels
            ],
            "decisions": {
                "approved": approved,
                "rejected": len(decisions) - approved,
                "total": len(decisions),
                "approval_rate": approved / len(decisions) if decisions else None,
                "recent_count": len(recent),
                "recent_approval_rate": recent_rate,
            },
            "auto_runs": {"total": len(auto), "failed": auto_failed},
            "pending": sum(1 for item in logs if item.status == "pending"),
            "recommendation": recommendation,
            "recommendation_reason": reason,
            "thresholds": {
                "promote_min_decisions": PROMOTE_MIN_DECISIONS,
                "promote_rate": PROMOTE_RATE,
            },
        }

    async def set_autonomy(
        self, workspace_id: UUID, ontology_id: UUID, action_id: str, level: str, actor: UUID
    ) -> dict[str, Any]:
        if level not in {"L1", "L2"}:
            raise ontology_error("validation_failed", "只能在 L1（人审）与 L2（自动）之间切换")
        ontology, release = await self.context(workspace_id, ontology_id, for_update=True)
        action = snap.find_element(release.snapshot, "actions", action_id)
        if action is None:
            raise ontology_error("action_not_found", details={"action_id": action_id})
        await self.repo.upsert_action_runtime(ontology.id, release.id, action_id, level == "L1", actor)
        await self.db.flush()
        return await self._autonomy_stat(ontology, release, action)

    # -------------------------------------------------------------- 列表

    async def sentinels(
        self, workspace_id: UUID, ontology_id: UUID, release_id: UUID | None
    ) -> list[dict[str, Any]]:
        ontology, release = await self.context(workspace_id, ontology_id, release_id)
        return await self.runtime.sentinel_views(
            ontology, release, snap.normalize_snapshot(release.snapshot)["sentinels"]
        )

    async def firings(
        self, workspace_id: UUID, ontology_id: UUID, release_id: UUID | None, limit: int
    ) -> list[dict[str, Any]]:
        ontology, release = await self.context(workspace_id, ontology_id, release_id)
        numbers = await self._release_numbers(ontology)
        return [
            firing_view(item, numbers) for item in await self.repo.firings(ontology.id, release.id, limit)
        ]

    async def notifications(
        self,
        workspace_id: UUID,
        ontology_id: UUID,
        release_id: UUID | None,
        include_history: bool,
        limit: int,
    ) -> list[dict[str, Any]]:
        """站内通知（同参考 list_notifications）：默认只看当前发布，include_history 时看本体全部。"""
        ontology = await self.ontologies.get_ontology(workspace_id, ontology_id)
        selected = (
            None
            if include_history
            else (await self.ontologies.require_release(ontology, release_id)).id
        )
        numbers = await self._release_numbers(ontology)
        return [
            notification_view(item, numbers)
            for item in await self.repo.notifications(
                ontology.id, selected, history=include_history, limit=limit
            )
        ]

    async def recent_facts(
        self,
        workspace_id: UUID,
        ontology_id: UUID,
        release_id: UUID | None,
        kind: str | None,
        limit: int,
    ) -> list[dict[str, Any]]:
        ontology = await self.ontologies.get_ontology(workspace_id, ontology_id)
        release = (
            await self.ontologies.current_release(ontology)
            if release_id is None
            else await self.ontologies.require_release(ontology, release_id)
        )
        facts = await self.repo.recent_facts(
            ontology.id, release.id if release else None, kind=kind, limit=limit
        )
        names = await self.ontologies.user_names([item.actor_user_id for item in facts])
        numbers = await self._release_numbers(ontology)
        keys = sorted({item.subject_key for item in facts if item.subject_kind == "object"})
        records = await self.repo.instances_by_keys(ontology.id, keys)
        labels = self.runtime.labels_for(
            release.snapshot if release else {}, list(records.values())
        )
        versions = await self.runtime.dataset_version_labels(ontology.workspace_id, facts)
        result = []
        for item in facts:
            view = fact_view(item, names, versions)
            view["subject_label"] = labels.get(item.subject_key, item.subject_key)
            view["ontology_version"] = numbers.get(item.release_id) if item.release_id else None
            result.append(view)
        return result

    async def logs(
        self,
        workspace_id: UUID,
        ontology_id: UUID,
        limit: int,
        *,
        release_id: UUID | None = None,
        action_id: str | None = None,
        status: str | None = None,
        offset: int | None = None,
    ) -> list[dict[str, Any]] | PageResponse[dict[str, Any]]:
        ontology = await self.ontologies.get_ontology(workspace_id, ontology_id)
        if release_id is None:
            release = await self.ontologies.current_release(ontology)
        else:
            release = await self.ontologies.require_release(ontology, release_id)
        paged = any(value is not None for value in (release_id, action_id, status, offset))
        total = 0
        if paged:
            logs, total = await self.repo.action_logs_page(
                ontology.id,
                release_id=release_id,
                action_id=action_id,
                status=status,
                offset=offset or 0,
                limit=limit,
            )
        else:
            logs = await self.repo.action_logs(ontology.id, limit=limit)
        if release is None:
            names = await self.ontologies.user_names([item.actor_user_id for item in logs])
            items = [log_view(item, names=names, release_numbers={}) for item in logs]
        else:
            items = await self._log_views(ontology, release, logs)
        if paged:
            return PageResponse(items=items, total=total, offset=offset or 0, limit=limit)
        return items

    async def pending(
        self, workspace_id: UUID, ontology_id: UUID, release_id: UUID | None
    ) -> list[dict[str, Any]]:
        ontology, release = await self.context(workspace_id, ontology_id, release_id)
        logs = await self.repo.action_logs(
            ontology.id, release_id=release.id, status="pending", limit=500
        )
        return await self._log_views(ontology, release, logs)

    # -------------------------------------------------------------- 执行与裁决

    async def run_action(
        self,
        workspace_id: UUID,
        ontology_id: UUID,
        action_id: str,
        target_key: str | None,
        parameters: dict[str, Any],
        dry_run: bool,
        actor: UUID | None,
        *,
        trigger_source: str = "manual",
        session_id: UUID | None = None,
        expected_release_id: UUID | None = None,
        idempotency_key: str | None = None,
    ) -> ActionOutcome:
        ontology, release = await self.context(workspace_id, ontology_id, for_update=True)
        if expected_release_id is not None and (
            release.id != expected_release_id
            or ontology.status != "published"
            or ontology.projection_status != "ready"
        ):
            raise ontology_error("release_context_changed")
        engine = ActionEngine(self.db, ontology.id, release.id, release.snapshot, utc_now())
        run = await engine.run(
            ActionRequest(
                action_id=action_id,
                target_instance_key=target_key,
                parameters=parameters,
                dry_run=dry_run,
                trigger_source=trigger_source,
                actor_user_id=actor,
                session_id=session_id,
                idempotency_key=idempotency_key,
            )
        )
        for trigger in run.triggers:
            await CdcService(self.db).enqueue(trigger)
        external = (
            (ExternalEffect(run.log.id, ontology.id, tuple(run.external)),) if run.external else ()
        )
        return ActionOutcome((await self._log_views(ontology, release, [run.log]))[0], external)

    async def application_status(
        self,
        ontology_id: UUID,
        action_id: str,
        log_id: UUID,
        version_id: UUID,
        session_id: UUID,
        user_id: UUID,
    ) -> dict[str, Any]:
        """应用只可读取当前用户、会话和版本发起的动作，审批通过后查实际执行结果。"""
        log = await self.repo.action_log(ontology_id, log_id)
        if (
            not log
            or log.action_id != action_id
            or log.trigger_source != f"application:{version_id}"
            or log.session_id != session_id
            or log.actor_user_id != user_id
        ):
            raise ontology_error("action_log_not_found")
        if log.status == "approved":
            execution = None
            if log.related_log_id:
                execution = await self.repo.action_log(ontology_id, log.related_log_id)
            if not execution or execution.related_log_id != log.id:
                return {"log_id": log_id, "status": "executing"}
            log = execution
        status = log.status
        if any(effect.get("status") == "failed" for effect in log.effects):
            status = "failed"
        elif status == "success" and any(x.get("status") == "pending" for x in log.effects):
            status = "executing"
        result = {"log_id": log_id, "status": status}
        if status == "pending":
            result["message"] = "该操作需要管理员审批"
        elif status == "failed":
            result["message"] = "业务动作执行失败，请检查参数和目标状态"
        return result

    async def _check_application_approval(
        self, workspace_id: UUID, ontology_id: UUID, log_id: UUID
    ) -> None:
        from application.runtime_service import ApplicationRuntimeService

        log = await self.repo.action_log(ontology_id, log_id)
        if not log or log.status != "pending" or not log.trigger_source.startswith("application:"):
            return
        if not log.actor_user_id or not log.session_id:
            raise AgentException.message("动作原发起人或会话已失效", status_code=409)
        service = ApplicationRuntimeService(self.db)
        access = await service.resolve(
            workspace_id, log.actor_user_id, log.session_id, for_write=True
        )
        contract = service.require_action(access, ontology_id, log.action_id)
        if (
            log.trigger_source != f"application:{access.application_version_id}"
            or contract.current_release_id != log.release_id
        ):
            raise ontology_error("release_context_changed")

    async def decide(
        self,
        workspace_id: UUID,
        ontology_id: UUID,
        log_id: UUID,
        decision: str,
        reason: str | None,
        release_id: UUID | None,
        actor: UUID,
    ) -> ActionOutcome:
        await require_manager(self.db, workspace_id, actor, "只有工作区管理员可以审批")
        # 与发布、执行动作保持一致，先锁应用，再锁本体与审批日志。
        if decision == "approved":
            await self._check_application_approval(workspace_id, ontology_id, log_id)
        ontology = await self.ontologies.get_ontology(workspace_id, ontology_id, for_update=True)
        if ontology.status == "archived":
            raise ontology_error("release_context_changed", "本体已归档，无法裁决动作")
        log = await self.repo.action_log(ontology.id, log_id, for_update=True)
        if log is None:
            raise ontology_error("action_log_not_found", details={"log_id": log_id})
        if log.status != "pending":
            raise ontology_error("decision_already_made")
        if log.release_id != ontology.current_release_id or (
            release_id is not None and release_id != log.release_id
        ):
            raise ontology_error("release_context_changed")
        release = await self.ontologies.require_release(ontology)
        await lock_ontology_runtime(self.db, ontology.id)
        now = utc_now()
        log.status = decision
        log.decided_by_user_id = actor
        log.decided_at = now
        log.decision_reason = reason
        writer = FactWriter(self.db, ontology.id, release.id)
        writer.add(
            FactDraft(
                "action_log",
                str(log.id),
                "decision",
                "decision",
                {"decision": decision, "reason": reason},
                f"user://{actor}",
                actor_user_id=actor,
                caused_by=f"log:{log.id}",
            )
        )
        await writer.flush()
        fact = await self.repo.facts_for_subject(
            ontology.id, str(log.id), property_name="decision", offset=0, limit=1
        )
        match = await self.repo.match(log.sentinel_match_id) if log.sentinel_match_id else None
        execution_view: dict[str, Any] | None = None
        external: tuple[ExternalEffect, ...] = ()
        if decision == "approved":
            engine = ActionEngine(self.db, ontology.id, release.id, release.snapshot, now)
            target_key = log.target_instance_key
            if target_key:
                target = await self.repo.instance(ontology.id, target_key, for_update=True)
                if log.trigger_source.startswith("application:"):
                    if (
                        not target
                        or target.object_type_id != log.object_type_id
                        or target.release_id != release.id
                    ):
                        raise ontology_error("instance_not_found", "动作目标已失效")
                elif target is None:
                    target_key = None
            run = await engine.run(
                ActionRequest(
                    action_id=str(log.action_id),
                    target_instance_key=target_key,
                    parameters=dict(log.parameters or {}),
                    trigger_source="approval",
                    actor_user_id=actor,
                    sentinel_match_id=log.sentinel_match_id,
                    force_execute=True,
                )
            )
            for trigger in run.triggers:
                await CdcService(self.db).enqueue(trigger)
            run.log.related_log_id = log.id
            log.related_log_id = run.log.id
            await self.db.flush()
            execution_view = (await self._log_views(ontology, release, [run.log]))[0]
            if run.external:
                external = (ExternalEffect(run.log.id, ontology.id, tuple(run.external)),)
            if match is not None:
                match.runtime_status = (
                    "completed" if run.log.status == "success" else "failed_enter"
                )
        else:
            if not log.trigger_source.startswith("application:"):
                log.idempotency_key = None
            if match is not None:
                match.runtime_status = "completed"
        await self.db.flush()
        return ActionOutcome(
            (await self._log_views(ontology, release, [log]))[0],
            external,
            execution_log=execution_view,
            decision_fact_id=fact[0].id if fact else None,
        )

    async def record_external(
        self, log_id: UUID, ontology_id: UUID, results: Sequence[dict[str, Any]]
    ) -> None:
        log = await self.repo.action_log(ontology_id, log_id, for_update=True)
        if log is None:
            return
        by_description = {item.get("description"): item for item in results}
        effects = []
        for effect in log.effects or []:
            outcome = by_description.get(effect.get("description"))
            effects.append({**effect, **outcome} if outcome else effect)
        log.effects = effects
        if any(item.get("status") == "failed" for item in results):
            log.error_message = "部分外部效果执行失败"

    async def test_function(
        self,
        workspace_id: UUID,
        ontology_id: UUID,
        function_id: str,
        params: dict[str, Any],
        instance_key: str | None,
        object_props: dict[str, Any] | None,
    ) -> dict[str, Any]:
        ontology = await self.ontologies.get_ontology(workspace_id, ontology_id)
        version = await self.ontologies.effective_version(ontology)
        fn = snap.find_element(version.snapshot if version else {}, "functions", function_id)
        if fn is None:
            raise ontology_error("function_not_found", details={"function_id": function_id})
        started = time.monotonic()

        def result(**body: Any) -> dict[str, Any]:
            return {
                **body,
                "duration_ms": max(1, int((time.monotonic() - started) * 1000)),
                "timestamp": iso(utc_now()),
            }

        if not fn.get("enabled", True):
            return result(success=False, error="函数未启用")
        if fn.get("language", "expression") != "expression":
            return result(
                success=False, error="第一版只支持 expression 函数，TypeScript 函数暂不执行"
            )
        record = await self.repo.instance(ontology.id, instance_key) if instance_key else None
        if instance_key and record is None:
            return result(success=False, error=f"实例 {instance_key} 不存在")
        target = dict(view_of(record).values) if record is not None else dict(object_props or {})
        scope: dict[str, Any] = {"": {**target, **params}, "object": target, "params": params}
        logs: list[str] = []
        if (
            fn.get("function_type") == "object_set"
            and fn.get("target_object_type_id")
            and ontology.current_release_id
        ):
            records = await self.repo.instances(
                ontology.id, ontology.current_release_id, [str(fn["target_object_type_id"])]
            )
            scope["objects"] = [dict(view_of(item).values) for item in records]
            logs.append(f"对象集合 {len(records)} 条")
        elif record is not None:
            logs.append(f"目标实例 {record.instance_key}")
        try:
            value = evaluate(str(fn.get("body") or ""), scope, utc_now())
        except ExpressionError as exc:
            return result(success=False, error=str(exc), logs=logs)
        return result(success=True, result=value, logs=logs)

    async def object_set_aggregates(
        self, workspace_id: UUID, ontology_id: UUID, object_type_id: str
    ) -> list[dict[str, Any]]:
        """集合指标（同参考 compute_object_set_aggregates）：该类型下所有启用的对象集函数，在当前发布的全部实例上求值。

        参考里 TypeScript 函数交前端引擎计算；这里不做前端沙箱，和测试函数一样直接报不支持。
        """
        ontology, release = await self.context(workspace_id, ontology_id)
        functions = [
            item
            for item in snap.normalize_snapshot(release.snapshot)["functions"]
            if item.get("function_type") == "object_set"
            and str(item.get("target_object_type_id")) == object_type_id
            and item.get("enabled", True)
        ]
        if not functions:
            return []
        objects = [
            dict(view_of(item).values)
            for item in await self.repo.instances(ontology.id, release.id, [object_type_id])
        ]
        now = utc_now()
        result: list[dict[str, Any]] = []
        for fn in functions:
            started = time.monotonic()
            language = str(fn.get("language") or "expression")
            item: dict[str, Any] = {
                "function_id": str(fn.get("id")),
                "name": fn.get("name"),
                "display_name": snap.display_name(fn),
                "return_type": fn.get("return_type"),
                "language": language,
                "success": False,
                "result": None,
                "error": None,
                "client_side": False,
            }
            if language != "expression":
                item["error"] = "第一版只支持 expression 函数，TypeScript 函数暂不执行"
            else:
                scope = {"": {}, "object": {}, "params": {}, "objects": objects}
                try:
                    item["result"] = evaluate(str(fn.get("body") or ""), scope, now)
                    item["success"] = True
                except ExpressionError as exc:
                    item["error"] = str(exc)
            item["duration_ms"] = int((time.monotonic() - started) * 1000)
            result.append(item)
        return result

    # -------------------------------------------------------------- 动态哨兵（助手）

    async def export_dynamic_definitions(
        self, ontology_id: UUID, release_id: UUID
    ) -> list[dict[str, Any]]:
        """只导出仍绑定当前发布的定义，排除试跑报告、会话、审批和执行状态。"""
        rows = await self.repo.dynamic_sentinels(ontology_id, release_id=release_id)
        return [{**row.definition, "id": str(row.sentinel_id)} for row in rows]

    async def import_dynamic_definitions(
        self,
        release: OntologyVersionRecord,
        definitions: Sequence[dict[str, Any]],
        actor_user_id: UUID,
    ) -> None:
        """导入包已校验引用和分配新 ID。新发布未试跑，必须重新试跑才允许启用。"""
        for definition in definitions:
            record = OntologyDynamicSentinelRecord(
                ontology_id=release.ontology_id,
                sentinel_id=definition["id"],
                bound_release_id=release.id,
                definition=definition,
                status="disabled",
                enabled=False,
                muted=True,
                validation_report={"passed": True, "errors": [], "compatibility": "current_release"},
                created_by_user_id=actor_user_id,
            )
            self.db.add(record)
        await self.db.flush()

    async def upsert_dynamic_sentinel(
        self,
        workspace_id: UUID,
        ontology_id: UUID,
        definition: dict[str, Any],
        actor: UUID | None,
        session_id: UUID | None,
    ) -> dict[str, Any]:
        from ontology.gates import structure_issues

        ontology, release = await self.context(workspace_id, ontology_id, for_update=True)
        snapshot = snap.normalize_snapshot(release.snapshot)
        sentinel_id = str(definition.get("id") or "")
        if not snap.is_uuid(sentinel_id):
            sentinel_id = str(uuid.uuid4())
        if any(str(item.get("id")) == sentinel_id for item in snapshot["sentinels"]):
            raise ontology_error("validation_failed", "动态哨兵的 ID 不能和发布快照里的哨兵重复")
        definition = {**definition, "id": sentinel_id}
        probe = {**snapshot, "sentinels": [definition]}
        issues = [item for item in structure_issues(probe) if item["kind"] == "sentinel"]
        report = {
            "passed": not issues,
            "errors": [{"message": item["message"]} for item in issues],
            "compatibility": "current_release",
        }
        record = await self.repo.dynamic_sentinel(ontology.id, sentinel_id, for_update=True)
        if record is not None and record.retired_at is not None:
            raise ontology_error("sentinel_not_found")
        if record is None:
            record = OntologyDynamicSentinelRecord(
                ontology_id=ontology.id,
                sentinel_id=sentinel_id,
                bound_release_id=release.id,
                definition=definition,
                status="disabled",
                enabled=False,
                muted=True,
                validation_report=report,
                session_id=session_id,
                created_by_user_id=actor,
            )
            self.db.add(record)
        else:
            # 定义可能重新绑定到另一个发布，只清理原绑定的命中、模式状态和游标。
            if record.bound_release_id is not None:
                await self.repo.clear_sentinel_state(record.bound_release_id, sentinel_id)
            record.definition = definition
            record.definition_revision += 1
            record.last_scanned_at = None
            record.bound_release_id = release.id
            record.validation_report = report
            record.enabled = False
            record.status = "disabled"
        await self.db.flush()
        sentinel_views = await self.runtime.dynamic_sentinel_views(ontology, None)
        return next(
            item for item in sentinel_views if item["id"] == sentinel_id
        )

    async def trial_dynamic_sentinel(
        self, workspace_id: UUID, ontology_id: UUID, sentinel_id: str
    ) -> dict[str, Any]:
        from ontology.sentinels import (
            InstanceView,
            LinkView,
            bound_link_type_ids,
            bound_type_ids,
            match_sentinel,
        )

        ontology, release = await self.context(workspace_id, ontology_id, for_update=True)
        record = await self.repo.dynamic_sentinel(ontology.id, sentinel_id, for_update=True)
        if record is None or record.retired_at is not None:
            raise ontology_error("sentinel_not_found")
        definition = dict(record.definition or {})
        types = sorted(bound_type_ids(definition))
        records = await self.repo.instances(ontology.id, release.id, types)
        views: dict[str, list[InstanceView]] = {}
        ids: dict[UUID, str] = {}
        for item in records:
            view = view_of(item)
            views.setdefault(view.type_id, []).append(view)
            ids[item.id] = item.instance_key
        links = [
            LinkView(
                item.link_key,
                str(item.link_type_id),
                ids[item.source_instance_id],
                ids[item.target_instance_id],
            )
            for item in await self.repo.links(
                ontology.id, release.id, sorted(bound_link_type_ids(definition))
            )
            if item.source_instance_id in ids and item.target_instance_id in ids
        ]
        evaluation = match_sentinel(definition, views, links, utc_now())
        passed = bool((record.validation_report or {}).get("passed"))
        report = {
            "passed": passed,
            "release_id": str(release.id),
            "candidate_count": evaluation.candidates,
            "match_count": len(evaluation.matches),
            "planned_action_count": len(evaluation.matches)
            * len(definition.get("action_ids") or []),
        }
        record.last_trial_at = utc_now()
        record.last_trial_release_id = release.id
        record.last_trial_revision = record.definition_revision
        record.last_trial_report = report
        await self.db.flush()
        return report

    async def set_dynamic_sentinel_state(
        self, workspace_id: UUID, ontology_id: UUID, sentinel_id: str, enabled: bool, muted: bool
    ) -> dict[str, Any]:
        ontology, release = await self.context(workspace_id, ontology_id, for_update=True)
        record = await self.repo.dynamic_sentinel(ontology.id, sentinel_id, for_update=True)
        if record is None or record.retired_at is not None:
            raise ontology_error("sentinel_not_found")
        if enabled:
            report = record.last_trial_report or {}
            current = (
                record.last_trial_release_id == release.id
                and record.last_trial_revision == record.definition_revision
                and report.get("passed")
                and record.bound_release_id == release.id
            )
            if not current:
                raise ontology_error(
                    "validation_failed", "启用前必须在当前发布和当前定义下试跑通过"
                )
            if not record.enabled:
                record.enable_generation += 1
                activation_event = SentinelTrigger(
                    ontology_id=ontology.id,
                    release_id=release.id,
                    event_kind="dynamic_activation",
                    sentinel_id=sentinel_id,
                    enable_generation=record.enable_generation,
                    definition_revision=record.definition_revision,
                )
                await CdcService(self.db).enqueue(activation_event)
        elif record.enabled and record.bound_release_id is not None:
            await self.repo.clear_sentinel_state(record.bound_release_id, sentinel_id)
        record.enabled = enabled
        record.muted = muted
        record.status = "disabled" if not enabled else "shadow" if muted else "online"
        await self.db.flush()
        sentinel_views = await self.runtime.dynamic_sentinel_views(ontology, None)
        return next(
            item for item in sentinel_views if item["id"] == sentinel_id
        )

    async def retire_dynamic_sentinel(
        self, workspace_id: UUID, ontology_id: UUID, sentinel_id: str
    ) -> None:
        """退役助手创建的动态哨兵，保留记录以便审计。"""
        ontology, _ = await self.context(workspace_id, ontology_id, for_update=True)
        record = await self.repo.dynamic_sentinel(ontology.id, sentinel_id, for_update=True)
        if record is None or record.retired_at is not None:
            raise ontology_error("sentinel_not_found")
        if record.bound_release_id is not None:
            await self.repo.clear_sentinel_state(record.bound_release_id, sentinel_id)
        record.retired_at = utc_now()
        record.enabled = False
        record.muted = True
        record.status = "disabled"
        await self.db.flush()

    async def set_sentinel_state(
        self,
        workspace_id: UUID,
        ontology_id: UUID,
        sentinel_id: str,
        enabled: bool | None,
        muted: bool | None,
        expected_release_id: UUID,
        expected_generation: int,
    ) -> dict[str, Any]:
        """当前发布内置哨兵的启停与静默（同参考 operational-state），按发布 ID 和 enable_generation 做乐观锁。

        停用时清掉命中、模式状态和事件游标，再启用就是新的生命周期。从停用到启用、或启用中解除静默时
        enable_generation 加 1；监听变化的哨兵另写一条 builtin_activation 事件，按现有实例评估一次。
        """
        ontology = await self.ontologies.get_ontology(workspace_id, ontology_id, for_update=True)
        if ontology.status == "archived":
            raise ontology_error("release_context_changed", "本体已归档，无法修改哨兵运行状态")
        if ontology.current_release_id != expected_release_id:
            raise ontology_error(
                "release_context_changed",
                "当前发布已变化，请刷新后重试",
                {"current_release_id": ontology.current_release_id},
            )
        release = await self.ontologies.require_release(ontology)
        definition = snap.find_element(release.snapshot, "sentinels", sentinel_id)
        runtime = await self.repo.sentinel_runtime(release.id, sentinel_id, for_update=True)
        if definition is None or runtime is None:
            raise ontology_error(
                "sentinel_not_found",
                "该哨兵不在当前发布里，请刷新后重试",
                {"current_release_id": release.id},
            )
        if runtime.enable_generation != expected_generation:
            raise ontology_error(
                "sentinel_state_conflict",
                details={
                    "expected_generation": expected_generation,
                    "current_generation": runtime.enable_generation,
                    "current_release_id": release.id,
                },
            )
        was_enabled, was_muted = runtime.enabled, runtime.muted
        target_enabled = was_enabled if enabled is None else enabled
        target_muted = was_muted if muted is None else muted
        activation = (not was_enabled and target_enabled) or (
            was_enabled and target_enabled and was_muted and not target_muted
        )
        runtime.enabled = target_enabled
        runtime.muted = target_muted
        if was_enabled and not target_enabled:
            await self.repo.clear_sentinel_state(release.id, sentinel_id)
        if activation:
            runtime.enable_generation += 1
            if definition.get("on_change", True):
                activation_event = SentinelTrigger(
                    ontology_id=ontology.id,
                    release_id=release.id,
                    event_kind="builtin_activation",
                    sentinel_id=sentinel_id,
                    enable_generation=runtime.enable_generation,
                )
                await CdcService(self.db).enqueue(activation_event)
        await self.db.flush()
        return (await self.runtime.sentinel_views(ontology, release, [definition]))[0]


# ====================================================================== 脚本


async def read_overview(db: AsyncSession, workspace_id: UUID, ontology_id: UUID) -> dict[str, Any]:
    return await GovernanceService(db).overview(workspace_id, ontology_id)


async def read_runtime_summary(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, start: date, end: date
) -> dict[str, Any]:
    return await GovernanceService(db).runtime_summary(workspace_id, ontology_id, start, end)


async def read_autonomy(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, release_id: UUID | None
) -> list[dict[str, Any]]:
    return await GovernanceService(db).autonomy(workspace_id, ontology_id, release_id)


async def set_autonomy_level(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, action_id: str, level: str, actor: UUID
) -> dict[str, Any]:
    return await GovernanceService(db).set_autonomy(workspace_id, ontology_id, action_id, level, actor)


async def read_sentinels(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, release_id: UUID | None
) -> list[dict[str, Any]]:
    return await GovernanceService(db).sentinels(workspace_id, ontology_id, release_id)


async def set_sentinel_state(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    sentinel_id: str,
    enabled: bool | None,
    muted: bool | None,
    expected_release_id: UUID,
    expected_generation: int,
) -> dict[str, Any]:
    return await GovernanceService(db).set_sentinel_state(
        workspace_id,
        ontology_id,
        sentinel_id,
        enabled,
        muted,
        expected_release_id,
        expected_generation,
    )


async def read_notifications(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    release_id: UUID | None,
    include_history: bool,
    limit: int,
) -> list[dict[str, Any]]:
    return await GovernanceService(db).notifications(
        workspace_id, ontology_id, release_id, include_history, limit
    )


async def read_object_set_aggregates(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, object_type_id: str
) -> list[dict[str, Any]]:
    return await GovernanceService(db).object_set_aggregates(workspace_id, ontology_id, object_type_id)


async def read_firings(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, release_id: UUID | None, limit: int
) -> list[dict[str, Any]]:
    return await GovernanceService(db).firings(workspace_id, ontology_id, release_id, limit)


async def read_recent_facts(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    release_id: UUID | None,
    kind: str | None,
    limit: int,
) -> list[dict[str, Any]]:
    return await GovernanceService(db).recent_facts(workspace_id, ontology_id, release_id, kind, limit)


async def read_action_logs(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    limit: int,
    *,
    release_id: UUID | None = None,
    action_id: str | None = None,
    status: str | None = None,
    offset: int | None = None,
) -> list[dict[str, Any]] | PageResponse[dict[str, Any]]:
    return await GovernanceService(db).logs(
        workspace_id,
        ontology_id,
        limit,
        release_id=release_id,
        action_id=action_id,
        status=status,
        offset=offset,
    )


async def read_pending_actions(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, release_id: UUID | None
) -> list[dict[str, Any]]:
    return await GovernanceService(db).pending(workspace_id, ontology_id, release_id)


async def run_action(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    action_id: str,
    target_key: str | None,
    parameters: dict[str, Any],
    dry_run: bool,
    actor: UUID | None,
    trigger_source: str = "manual",
    session_id: UUID | None = None,
) -> ActionOutcome:
    return await GovernanceService(db).run_action(
        workspace_id,
        ontology_id,
        action_id,
        target_key,
        parameters,
        dry_run,
        actor,
        trigger_source=trigger_source,
        session_id=session_id,
    )


async def decide_action(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    log_id: UUID,
    decision: str,
    reason: str | None,
    release_id: UUID | None,
    actor: UUID,
) -> ActionOutcome:
    return await GovernanceService(db).decide(
        workspace_id, ontology_id, log_id, decision, reason, release_id, actor
    )


async def record_external_effects(
    db: AsyncSession, log_id: UUID, ontology_id: UUID, results: list[dict[str, Any]]
) -> None:
    await GovernanceService(db).record_external(log_id, ontology_id, results)


async def run_function_test(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    function_id: str,
    params: dict[str, Any],
    instance_key: str | None,
    object_props: dict[str, Any] | None,
) -> dict[str, Any]:
    return await GovernanceService(db).test_function(
        workspace_id, ontology_id, function_id, params, instance_key, object_props
    )


async def upsert_dynamic_sentinel(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    definition: dict[str, Any],
    actor: UUID | None,
    session_id: UUID | None,
) -> dict[str, Any]:
    return await GovernanceService(db).upsert_dynamic_sentinel(
        workspace_id, ontology_id, definition, actor, session_id
    )


async def trial_dynamic_sentinel(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, sentinel_id: str
) -> dict[str, Any]:
    return await GovernanceService(db).trial_dynamic_sentinel(workspace_id, ontology_id, sentinel_id)


async def set_dynamic_sentinel_state(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, sentinel_id: str, enabled: bool, muted: bool
) -> dict[str, Any]:
    return await GovernanceService(db).set_dynamic_sentinel_state(
        workspace_id, ontology_id, sentinel_id, enabled, muted
    )


async def retire_dynamic_sentinel(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, sentinel_id: str
) -> None:
    await GovernanceService(db).retire_dynamic_sentinel(workspace_id, ontology_id, sentinel_id)
