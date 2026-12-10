"""哨兵评估（docs/ontology-design.html「主流程 · 哨兵评估」）：CDC Worker 认领一条 outbox 事件后在一个写入操作里执行。

步骤：事件所属发布已不是当前发布就置为 superseded；按事件类型挑出要评估的哨兵（快照定义叠加运行开关，
加上已启用的动态哨兵）；算命中集，与 ontology_sentinel_matches 比较得出 entered / left；on_pattern 哨兵
按游标消费实例变更事件推进模式状态；写 firing；未静默的哨兵按 action_parameters 生成动作调用，需要审批的写
pending 日志，其余直接执行，幂等键为 sentinel:<sha256>。动作引起的实例变化再写进 outbox，级联深度超过 8 就停止。
"""

import hashlib
import re
import time
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

from ontology import snapshot as snap
from ontology.expression import ExpressionError, evaluate, evaluate_bool
from ontology.models import OntologyRecord, OntologyVersionRecord
from ontology.sentinels import (
    InstanceView,
    LinkView,
    action_target_alias,
    bound_link_type_ids,
    bound_type_ids,
    match_sentinel,
    primary_alias,
    render_parameters,
)
from ontology.service import OntologyService
from ontology_runtime.action_engine import ActionEngine, ActionRequest, view_of
from ontology_runtime.capture import MAX_CASCADE_DEPTH, CaptureContext, set_capture_context
from ontology_runtime.models import (
    OntologyCdcOutboxRecord,
    OntologySentinelFiringRecord,
    OntologySentinelMatchRecord,
    OntologySentinelPatternStateRecord,
)
from ontology_runtime.repository import OntologyRuntimeRepository
from ontology_runtime.views import firing_view, iso

MAX_ATTEMPTS = 4
CLAIM_LEASE_SECONDS = 900
PATTERN_EVENT_BATCH = 2000


@dataclass(frozen=True)
class OutboxTicket:
    event_id: int
    claim_token: str


@dataclass(frozen=True)
class ExternalEffect:
    log_id: int
    ontology_id: int
    effects: tuple[dict[str, Any], ...]


@dataclass(frozen=True)
class EvaluationOutcome:
    event_id: int
    status: str
    evaluated: int
    fired: int
    external: tuple[ExternalEffect, ...] = ()
    cascaded: bool = False


@dataclass(frozen=True)
class ManualRunOutcome:
    summary: dict[str, Any]
    external: tuple[ExternalEffect, ...] = ()


@dataclass
class _Sentinel:
    definition: dict[str, Any]
    enabled: bool
    muted: bool
    enable_generation: int
    dynamic: bool
    definition_revision: int = 1

    @property
    def id(self) -> str:
        return str(self.definition.get("id"))


@dataclass
class _Run:
    external: list[ExternalEffect] = field(default_factory=list)
    evaluated: int = 0
    fired: int = 0


def utc_now() -> datetime:
    return datetime.now(UTC)


def _sha(*parts: Any) -> str:
    return hashlib.sha256("|".join(str(part) for part in parts).encode("utf-8")).hexdigest()


class SentinelEvaluator:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = OntologyRuntimeRepository(db)
        self.ontologies = OntologyService(db)

    # -------------------------------------------------------------- 认领与收尾

    async def claim(self, limit: int) -> list[OutboxTicket]:
        now = utc_now()
        records = await self.repo.claim_outbox(
            now=now, stale_before=now - timedelta(seconds=CLAIM_LEASE_SECONDS), limit=limit
        )
        tickets = []
        for record in records:
            if record.attempts >= MAX_ATTEMPTS:
                record.status = "dead"
                record.processed_at = now
                continue
            token = str(uuid.uuid4())
            record.status = "processing"
            record.claim_token = token
            record.claimed_at = now
            record.attempts += 1
            tickets.append(OutboxTicket(record.id, token))
        await self.db.flush()
        return tickets

    async def fail(self, event_id: int, token: str, message: str) -> None:
        record = await self.repo.outbox(event_id, for_update=True)
        if record is None or record.claim_token != token or record.status != "processing":
            return
        record.claim_token = None
        record.last_error = message[:2000]
        if record.attempts >= MAX_ATTEMPTS:
            record.status = "dead"
            record.processed_at = utc_now()
        else:
            record.status = "retry"
            record.available_at = utc_now() + timedelta(seconds=15 * 2**record.attempts)

    # -------------------------------------------------------------- 评估

    async def _sentinels(
        self, ontology: OntologyRecord, release: OntologyVersionRecord
    ) -> list[_Sentinel]:
        data = snap.normalize_snapshot(release.snapshot)
        runtimes = await self.repo.sentinel_runtimes(release.id)
        items = []
        for definition in data["sentinels"]:
            runtime = runtimes.get(str(definition.get("id")))
            items.append(
                _Sentinel(
                    definition=dict(definition),
                    enabled=runtime.enabled if runtime else bool(definition.get("enabled")),
                    muted=runtime.muted if runtime else bool(definition.get("muted", True)),
                    enable_generation=runtime.enable_generation if runtime else 1,
                    dynamic=False,
                )
            )
        for record in await self.repo.dynamic_sentinels(ontology.id, release_id=release.id):
            if not record.enabled:
                continue
            items.append(
                _Sentinel(
                    definition={**dict(record.definition or {}), "id": str(record.sentinel_id)},
                    enabled=True,
                    muted=record.muted,
                    enable_generation=record.enable_generation,
                    dynamic=True,
                    definition_revision=record.definition_revision,
                )
            )
        return items

    def _selected(
        self, event: OntologyCdcOutboxRecord, sentinels: Sequence[_Sentinel]
    ) -> list[_Sentinel]:
        enabled = [item for item in sentinels if item.enabled]
        kind = event.event_kind
        if kind in {"scheduled_scan", "dynamic_activation", "builtin_activation"}:
            return [item for item in enabled if item.id == str(event.sentinel_id)]
        if kind == "release_activation":
            return [item for item in enabled if item.definition.get("trigger_mode") != "on_pattern"]
        type_id = str(event.type_id)
        selected = []
        for item in enabled:
            if item.definition.get("trigger_mode") == "on_pattern":
                if kind == "object_change" and type_id in bound_type_ids(item.definition):
                    selected.append(item)
                continue
            if not item.definition.get("on_change", True):
                continue
            types = (
                bound_link_type_ids(item.definition)
                if kind == "link_change"
                else bound_type_ids(item.definition)
            )
            if type_id in types:
                selected.append(item)
        return selected

    async def process(self, ticket: OutboxTicket) -> EvaluationOutcome:
        event = await self.repo.outbox(ticket.event_id, for_update=True)
        if event is None or event.claim_token != ticket.claim_token or event.status != "processing":
            return EvaluationOutcome(ticket.event_id, "skipped", 0, 0)
        now = utc_now()
        ontology = await self.ontologies.find_ontology_by_id(event.ontology_id, for_update=True)
        if (
            ontology is None
            or ontology.current_release_id != event.release_id
            or event.release_id is None
        ):
            event.status = "superseded"
            event.processed_at = now
            event.claim_token = None
            return EvaluationOutcome(event.id, "superseded", 0, 0)
        release = await self.ontologies.get_version(ontology, event.release_id)
        set_capture_context(
            self.db.sync_session,
            CaptureContext(chain_id=str(event.chain_id), cascade_depth=event.cascade_depth + 1),
        )
        run = _Run()
        trigger = {
            "scheduled_scan": "schedule",
            "release_activation": "manual",
            "dynamic_activation": "manual",
            "builtin_activation": "manual",
        }.get(event.event_kind, "on_change")
        for sentinel in self._selected(event, await self._sentinels(ontology, release)):
            run.evaluated += 1
            # 模式哨兵的触发记录一直记为 on_change，保持原口径
            await self._evaluate_one(
                ontology, release, sentinel, event.cascade_depth, trigger, "on_change", now, run
            )
            if event.event_kind == "scheduled_scan" and not sentinel.dynamic:
                runtime = (await self.repo.sentinel_runtimes(release.id)).get(sentinel.id)
                if runtime is not None:
                    runtime.last_scanned_at = now
        event.status = "completed"
        event.processed_at = utc_now()
        event.claim_token = None
        event.result = {"evaluated": run.evaluated, "fired": run.fired}
        await self.db.flush()
        cascaded = bool(
            (await self.db.scalars(
                select(OntologyCdcOutboxRecord.id).where(
                    OntologyCdcOutboxRecord.chain_id == str(event.chain_id),
                    OntologyCdcOutboxRecord.status == "pending",
                )
            )).first()
        )
        return EvaluationOutcome(
            event.id, "completed", run.evaluated, run.fired, tuple(run.external), cascaded
        )

    async def _evaluate_one(
        self,
        ontology: OntologyRecord,
        release: OntologyVersionRecord,
        sentinel: _Sentinel,
        cascade_depth: int,
        trigger: str,
        pattern_trigger: str,
        now: datetime,
        run: _Run,
    ) -> OntologySentinelFiringRecord | None:
        """评估一个哨兵；单个哨兵出错只写一条 error 触发记录，不影响同批的其他哨兵。"""
        started = time.monotonic()
        try:
            async with self.db.begin_nested():
                if sentinel.definition.get("trigger_mode") == "on_pattern":
                    firing = await self._evaluate_pattern(
                        ontology, release, sentinel, cascade_depth, pattern_trigger, now, run
                    )
                else:
                    firing = await self._evaluate(
                        ontology, release, sentinel, cascade_depth, trigger, now, run
                    )
                if firing is not None:
                    firing.duration_ms = int((time.monotonic() - started) * 1000)
                return firing
        except DBAPIError:
            # 时限与锁冲突交给网关统一处理（整事务回滚、可能重做），不当成哨兵自身的错误。
            raise
        except Exception as exc:  # noqa: BLE001  单个哨兵失败不影响同一批里的其他哨兵
            firing = OntologySentinelFiringRecord(
                ontology_id=ontology.id,
                release_id=release.id,
                sentinel_id=sentinel.id,
                sentinel_name=snap.display_name(sentinel.definition)[:200],
                trigger_source=trigger,
                status="error",
                error=f"{type(exc).__name__}: {exc}"[:2000],
                duration_ms=int((time.monotonic() - started) * 1000),
            )
            self.db.add(firing)
            return firing

    async def run_manual(
        self, ontology: OntologyRecord, release: OntologyVersionRecord
    ) -> tuple[list[OntologySentinelFiringRecord], _Run]:
        """手动触发（同参考 run_manual）：当场评估当前发布里所有启用的哨兵，触发来源记为 manual。

        沿用边沿语义：on_enter 只对新进入的命中执行动作，run_on_all 对全部命中执行；静默的只记录。
        动作引起的实例变化照常写进 outbox，由 CDC Worker 级联评估。
        """
        now = utc_now()
        set_capture_context(
            self.db.sync_session,
            CaptureContext(chain_id=str(uuid.uuid4()), cascade_depth=1),
        )
        run = _Run()
        firings: list[OntologySentinelFiringRecord] = []
        for sentinel in await self._sentinels(ontology, release):
            if not sentinel.enabled:
                continue
            run.evaluated += 1
            firing = await self._evaluate_one(
                ontology, release, sentinel, 0, "manual", "manual", now, run
            )
            if firing is None:
                # 模式哨兵没有新事件时不产生记录；手动触发要给每个哨兵一条结果
                firing = self._firing(ontology, release, sentinel, "manual")
                firing.status = "no_change"
            firings.append(firing)
        await self.db.flush()
        return firings, run

    async def _views(
        self,
        ontology: OntologyRecord,
        release: OntologyVersionRecord,
        definition: Mapping[str, Any],
    ) -> tuple[dict[str, list[InstanceView]], list[LinkView], dict[str, InstanceView]]:
        types = sorted(bound_type_ids(definition))
        records = await self.repo.instances(ontology.id, release.id, types)
        by_type: dict[str, list[InstanceView]] = {}
        by_key: dict[str, InstanceView] = {}
        ids: dict[int, str] = {}
        for record in records:
            view = view_of(record)
            by_type.setdefault(view.type_id, []).append(view)
            by_key[view.key] = view
            ids[record.id] = record.instance_key
        link_types = sorted(bound_link_type_ids(definition))
        links = []
        if link_types:
            for link in await self.repo.links(ontology.id, release.id, link_types):
                source, target = ids.get(link.source_instance_id), ids.get(link.target_instance_id)
                if source and target:
                    links.append(LinkView(link.link_key, str(link.link_type_id), source, target))
        return by_type, links, by_key

    def _firing(
        self,
        ontology: OntologyRecord,
        release: OntologyVersionRecord,
        sentinel: _Sentinel,
        trigger: str,
    ) -> OntologySentinelFiringRecord:
        firing = OntologySentinelFiringRecord(
            ontology_id=ontology.id,
            release_id=release.id,
            sentinel_id=sentinel.id,
            sentinel_name=snap.display_name(sentinel.definition)[:200],
            trigger_source=trigger,
            status="no_match",
            matches=[],
            entered=[],
            left_keys=[],
            action_results=[],
        )
        self.db.add(firing)
        return firing

    async def _evaluate(
        self,
        ontology: OntologyRecord,
        release: OntologyVersionRecord,
        sentinel: _Sentinel,
        cascade_depth: int,
        trigger: str,
        now: datetime,
        run: _Run,
    ) -> OntologySentinelFiringRecord:
        by_type, links, by_key = await self._views(ontology, release, sentinel.definition)
        result = match_sentinel(sentinel.definition, by_type, links, now)
        current = {snap.match_key(item): item for item in result.matches}
        previous = await self.repo.matches(release.id, sentinel.id)
        mode = sentinel.definition.get("trigger_mode") or "on_enter"
        entered = [key for key in current if key not in previous]
        left = [key for key in previous if key not in current]
        firing = self._firing(ontology, release, sentinel, trigger)
        firing.match_count = len(current)
        firing.matches = list(current.values())[:200]
        firing.entered = entered[:500]
        firing.left_keys = left[:500]
        for key, match in current.items():
            values = {alias: dict(by_key[k].values) for alias, k in match.items() if k in by_key}
            record = previous.get(key)
            if record is None:
                record = OntologySentinelMatchRecord(
                    ontology_id=ontology.id,
                    release_id=release.id,
                    sentinel_id=sentinel.id,
                    match_key=key,
                    match_detail={"binding": match, "values": values},
                    runtime_status="completed",
                    execution_epoch=0,
                    first_seen_at=now,
                    last_seen_at=now,
                )
                self.db.add(record)
                previous[key] = record
            else:
                record.last_seen_at = now
                record.match_detail = {"binding": match, "values": values}
        await self.db.flush()
        targets: list[tuple[str, str, dict[str, str]]] = []
        if mode == "run_on_all":
            targets = [(key, "enter", match) for key, match in current.items()]
        else:
            targets = [(key, "enter", current[key]) for key in entered]
            if mode == "on_enter_leave":
                targets += [
                    (key, "leave", dict((previous[key].match_detail or {}).get("binding") or {}))
                    for key in left
                ]
        if not current and not left:
            firing.status = "no_match"
        elif not targets:
            firing.status = "no_change"
        elif sentinel.muted:
            firing.status = "muted"
        elif cascade_depth + 1 > MAX_CASCADE_DEPTH:
            firing.status = "skipped"
            firing.error = f"级联深度超过 {MAX_CASCADE_DEPTH}，不再执行动作"
        else:
            firing.status = await self._act(
                ontology, release, sentinel, targets, previous, by_key, firing, now, run
            )
        for key in left:
            record = previous.get(key)
            if record is not None and record.runtime_status not in {"pending_leave"}:
                await self.db.delete(record)
        if firing.status in {"fired", "pending"}:
            run.fired += 1
        await self.db.flush()
        return firing

    async def _act(
        self,
        ontology: OntologyRecord,
        release: OntologyVersionRecord,
        sentinel: _Sentinel,
        targets: Sequence[tuple[str, str, dict[str, str]]],
        matches: Mapping[str, OntologySentinelMatchRecord],
        by_key: Mapping[str, InstanceView],
        firing: OntologySentinelFiringRecord,
        now: datetime,
        run: _Run,
    ) -> str:
        engine = ActionEngine(self.db, ontology.id, release.id, release.snapshot, now)
        results: list[dict[str, Any]] = []
        pending = False
        for key, edge, match in targets:
            record = matches.get(key)
            if (
                record is not None
                and edge == "enter"
                and sentinel.definition.get("trigger_mode") == "run_on_all"
            ):
                record.execution_epoch += 1
            epoch = record.execution_epoch if record is not None else 0
            status_prefix = "enter" if edge == "enter" else "leave"
            for action_id in sentinel.definition.get("action_ids") or []:
                action = snap.find_element(release.snapshot, "actions", str(action_id))
                if action is None:
                    # 同参考：快照里找不到的动作也记一条失败结果，不静默跳过
                    results.append(
                        {
                            "action_id": str(action_id),
                            "log_id": None,
                            "status": "failed",
                            "target_instance_id": None,
                            "edge": edge,
                            "match_key": key,
                            "effects": [],
                            "error_message": "动作不存在",
                            "validation_errors": ["missing_action"],
                        }
                    )
                    continue
                alias = action_target_alias(sentinel.definition, action)
                target_key = match.get(alias) if alias else None
                if target_key and target_key not in by_key:
                    target_key = None
                parameters = render_parameters(
                    (sentinel.definition.get("action_parameters") or {}).get(str(action_id)),
                    match,
                    by_key.get,
                    now,
                    primary=primary_alias(sentinel.definition),
                    event={
                        "edge": edge,
                        "match_key": key,
                        "occurred_at": (
                            record.first_seen_at if record is not None else now
                        ).isoformat(),
                        "sentinel_id": sentinel.id,
                        "sentinel_name": snap.display_name(sentinel.definition),
                    },
                )
                idempotency = "sentinel:" + _sha(
                    release.id, sentinel.id, key, edge, epoch, sentinel.enable_generation, action_id
                )
                outcome = await engine.run(
                    ActionRequest(
                        action_id=str(action_id),
                        target_instance_key=target_key,
                        parameters=parameters,
                        trigger_source=f"sentinel:{sentinel.id}"[:64],
                        sentinel_match_id=record.id if record is not None else None,
                        idempotency_key=idempotency,
                    )
                )
                log = outcome.log
                # 同参考 evaluator._append：结果里带上效果、错误和校验错误，触发记录不依赖动作日志也能看全；
                # webhook 与通知在提交后才发，发送结果只回写动作日志
                results.append(
                    {
                        "action_id": str(action_id),
                        "log_id": log.id,
                        "status": log.status,
                        "target_instance_id": target_key,
                        "edge": edge,
                        "match_key": key,
                        "effects": list(log.effects or []),
                        "error_message": log.error_message,
                        "validation_errors": list(log.validation_errors or []),
                    }
                )
                if outcome.external:
                    run.external.append(
                        ExternalEffect(log.id, ontology.id, tuple(outcome.external))
                    )
                if log.status == "pending":
                    pending = True
                if record is not None:
                    record.runtime_status = (
                        f"pending_{status_prefix}"
                        if log.status == "pending"
                        else f"failed_{status_prefix}"
                        if log.status == "failed"
                        else "completed"
                    )
        firing.action_results = results
        return "pending" if pending else "fired"

    # -------------------------------------------------------------- 事件模式（CEP）

    async def _evaluate_pattern(
        self,
        ontology: OntologyRecord,
        release: OntologyVersionRecord,
        sentinel: _Sentinel,
        cascade_depth: int,
        trigger: str,
        now: datetime,
        run: _Run,
    ) -> OntologySentinelFiringRecord | None:
        pattern = sentinel.definition.get("pattern") or {}
        stages = [stage for stage in pattern.get("stages") or [] if isinstance(stage, Mapping)]
        if not stages:
            return None
        cursor = await self.repo.cursor(ontology.id, release.id, sentinel.id)
        type_ids = sorted({str(stage.get("object_type_id")) for stage in stages})
        events = await self.repo.events_after(
            ontology.id, release.id, type_ids, cursor.event_id, PATTERN_EVENT_BATCH
        )
        states = await self.repo.pattern_states(release.id, sentinel.id)
        keys = sorted({item.instance_key for item in events} | set(states))
        records = await self.repo.instances_by_keys(ontology.id, keys)
        views = {key: view_of(record) for key, record in records.items()}
        absence = bool((pattern.get("absence") or {}).get("enabled"))
        total_window = pattern.get("within")
        # 每个完成项：别名 → 实例 key，以及各阶段命中时的快照（完成条件按快照求值，同参考）
        completed: list[tuple[dict[str, str], dict[str, Any]]] = []

        def holds(stage: Mapping[str, Any], view: InstanceView | None) -> bool:
            if view is None or view.type_id != str(stage.get("object_type_id")):
                return False
            alias = str(stage.get("alias") or "s")
            return evaluate_bool(
                stage.get("filter"), {alias: dict(view.values), "": dict(view.values)}, now
            )

        def deadline(stage: Mapping[str, Any], start: datetime) -> datetime | None:
            seconds = stage.get("within") or total_window
            return start + timedelta(seconds=float(seconds)) if seconds else None

        def finish(state: OntologySentinelPatternStateRecord) -> None:
            state.status = "completed"
            completed.append(
                (
                    {
                        str(stages[index].get("alias") or f"s{index}"): state.correlation_key
                        for index in range(len(stages))
                    },
                    dict(state.snapshots or {}),
                )
            )

        aggregate = pattern.get("aggregate")
        if isinstance(aggregate, Mapping) and aggregate.get("property"):
            # 窗口聚合（同参考 _process_aggregate）：只看第一阶段，指标上穿阈值时完成一次，回落后才能再触发
            stage = stages[0]
            alias = str(stage.get("alias") or "s0")
            prop = str(aggregate.get("property"))
            window = timedelta(seconds=float(aggregate.get("window") or 0))
            for item in events:
                cursor.event_id = item.id
                if item.property_key != prop or str(item.object_type_id) != str(
                    stage.get("object_type_id")
                ):
                    continue
                view = views.get(item.instance_key)
                if view is None:
                    continue
                samples = await self.repo.event_values(
                    ontology.id,
                    release.id,
                    item.instance_key,
                    prop,
                    item.occurred_at - window,
                    item.id,
                )
                matching = [
                    value
                    for value in samples
                    if holds(stage, replace(view, values={**view.values, prop: value}))
                ]
                metric = aggregate_metric(str(aggregate.get("function") or "count"), matching)
                if metric is None:
                    continue
                above = threshold_holds(
                    str(aggregate.get("comparison") or "gte"),
                    metric,
                    float(aggregate.get("threshold") or 0),
                )
                state = states.get(item.instance_key)
                was_above = bool((state.snapshots or {}).get("__above__")) if state else False
                if above and not was_above:
                    completed.append(({alias: item.instance_key}, {alias: dict(view.values)}))
                if state is None:
                    state = OntologySentinelPatternStateRecord(
                        ontology_id=ontology.id,
                        release_id=release.id,
                        sentinel_id=sentinel.id,
                        correlation_key=item.instance_key[:255],
                        stage_index=0,
                        deadline=None,
                        snapshots={},
                        status="active",
                        definition_revision=sentinel.definition_revision,
                        enable_generation=sentinel.enable_generation,
                    )
                    self.db.add(state)
                    states[item.instance_key] = state
                state.snapshots = {"__above__": above}
            events_for_stages: list[Any] = []
        else:
            events_for_stages = list(events)

        for item in events_for_stages:
            cursor.event_id = item.id
            view = views.get(item.instance_key)
            corr = item.instance_key
            state = states.get(corr)
            occurred = item.occurred_at
            if state is not None and state.deadline is not None and state.deadline < occurred:
                if absence and state.stage_index == len(stages) - 1:
                    finish(state)
                else:
                    state.status = "completed"
                states.pop(corr, None)
                state = None
            if state is not None:
                stage = stages[state.stage_index]
                if holds(stage, view):
                    if absence and state.stage_index == len(stages) - 1:
                        state.status = "completed"
                        states.pop(corr, None)
                        continue
                    snapshots = dict(state.snapshots or {})
                    snapshots[str(stage.get("alias") or state.stage_index)] = (
                        dict(view.values) if view else {}
                    )
                    state.snapshots = snapshots
                    state.stage_index += 1
                    if state.stage_index >= len(stages):
                        finish(state)
                        states.pop(corr, None)
                    else:
                        state.deadline = deadline(stages[state.stage_index], occurred)
                continue
            if holds(stages[0], view):
                if len(stages) == 1 and not absence:
                    alias0 = str(stages[0].get("alias") or "s0")
                    completed.append(({alias0: corr}, {alias0: dict(view.values) if view else {}}))
                    continue
                state = OntologySentinelPatternStateRecord(
                    ontology_id=ontology.id,
                    release_id=release.id,
                    sentinel_id=sentinel.id,
                    correlation_key=corr[:255],
                    stage_index=1,
                    deadline=deadline(stages[1] if len(stages) > 1 else stages[0], occurred),
                    snapshots={
                        str(stages[0].get("alias") or "s0"): dict(view.values) if view else {}
                    },
                    status="active",
                    definition_revision=sentinel.definition_revision,
                    enable_generation=sentinel.enable_generation,
                )
                self.db.add(state)
                states[corr] = state
        for state in list(states.values()):
            if state.deadline is not None and state.deadline < now:
                if absence and state.stage_index == len(stages) - 1:
                    finish(state)
                else:
                    state.status = "completed"
        await self.db.flush()
        matches = filter_by_condition(
            str(pattern.get("condition") or "").strip(),
            [str(stage.get("alias") or f"s{index}") for index, stage in enumerate(stages)],
            completed,
            now,
        )
        if not events and not matches:
            return None
        firing = self._firing(ontology, release, sentinel, trigger)
        firing.match_count = len(matches)
        firing.matches = matches[:200]
        if not matches:
            firing.status = "no_match"
            return firing
        targets = []
        all_views: dict[str, InstanceView] = dict(views)
        for position, match in enumerate(matches):
            # 同一批事件里同一实例可能完成多次（每条属性事件各算一次，同参考），序号让命中键不撞
            key = _sha(sentinel.id, match, now.isoformat(), position)
            record = OntologySentinelMatchRecord(
                ontology_id=ontology.id,
                release_id=release.id,
                sentinel_id=sentinel.id,
                match_key=key[:64],
                match_detail={"binding": match},
                runtime_status="completed",
                execution_epoch=0,
                first_seen_at=now,
                last_seen_at=now,
            )
            self.db.add(record)
            await self.db.flush()
            targets.append((record.match_key, "enter", match, record))
        firing.entered = [item[0] for item in targets]
        if sentinel.muted:
            firing.status = "muted"
        elif cascade_depth + 1 > MAX_CASCADE_DEPTH:
            firing.status = "skipped"
            firing.error = f"级联深度超过 {MAX_CASCADE_DEPTH}，不再执行动作"
        else:
            records_map = {item[0]: item[3] for item in targets}
            firing.status = await self._act(
                ontology,
                release,
                sentinel,
                [(k, e, m) for k, e, m, _ in targets],
                records_map,
                all_views,
                firing,
                now,
                run,
            )
        if firing.status in {"fired", "pending"}:
            run.fired += 1
        return firing


# ====================================================================== 事件模式：聚合与完成条件


def aggregate_metric(function: str, values: Sequence[Any]) -> float | None:
    """窗口聚合指标（同参考 _aggregate_metric）：count 数样本；其余要求数值，混进非数值时抛 TypeError。"""
    if function == "count":
        return float(len(values))
    numeric: list[float] = []
    for value in values:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise TypeError(f"聚合属性包含非数值样本: {value!r}（{function} 要求数值）")
        numeric.append(float(value))
    if not numeric:
        return None
    if function == "avg":
        return sum(numeric) / len(numeric)
    if function == "sum":
        return sum(numeric)
    return min(numeric) if function == "min" else max(numeric)


def threshold_holds(comparison: str, metric: float, threshold: float) -> bool:
    if comparison == "gte":
        return metric >= threshold
    if comparison == "gt":
        return metric > threshold
    if comparison == "lte":
        return metric <= threshold
    return metric < threshold


def filter_by_condition(
    condition: str,
    aliases: Sequence[str],
    completed: Sequence[tuple[dict[str, str], Mapping[str, Any]]],
    now: datetime,
) -> list[dict[str, str]]:
    """模式完成条件（同参考 _filter_completions_by_condition）：按各阶段命中时的快照求值，成立的才算完成。

    条件引用的阶段在这次完成里没有快照（典型的是缺席模式）就判否；条件本身写错抛 ValueError，记为错误触发。
    """
    if not condition:
        return [match for match, _ in completed]
    kept: list[dict[str, str]] = []
    for match, snapshots in completed:
        scope = {
            alias: dict(values)
            for alias, values in snapshots.items()
            if not alias.startswith("__") and isinstance(values, Mapping)
        }
        if any(
            alias not in scope and re.search(rf"\b{re.escape(alias)}\b", condition)
            for alias in aliases
        ):
            continue
        try:
            if bool(evaluate(condition, scope, now)):
                kept.append(match)
        except ExpressionError as exc:
            raise ValueError(f"模式条件「{condition}」无法求值: {exc}") from exc
    return kept


# ====================================================================== 定时扫描


async def enqueue_scheduled_scans(db: AsyncSession, now: datetime) -> int:
    """到期的定时扫描写成 scheduled_scan 事件；去重键含上次成功扫描时间，多进程并发也只落一行。"""
    from ontology.models import OntologyRecord as Ontology

    ontologies = list(await db.scalars(select(Ontology).where(Ontology.current_release_id.is_not(None))))
    repo = OntologyRuntimeRepository(db)
    created = 0
    for ontology in ontologies:
        release = await db.get(OntologyVersionRecord, ontology.current_release_id)
        if release is None:
            continue
        runtimes = await repo.sentinel_runtimes(release.id)
        for definition in snap.normalize_snapshot(release.snapshot)["sentinels"]:
            runtime = runtimes.get(str(definition.get("id")))
            if runtime is None or not runtime.enabled:
                continue
            pattern = definition.get("trigger_mode") == "on_pattern"
            if not definition.get("on_schedule") and not pattern:
                continue
            interval = max(15, int(definition.get("scan_interval_seconds") or 300))
            last = runtime.last_scanned_at
            if last is not None and last + timedelta(seconds=interval) > now:
                continue
            key = f"scheduled_scan:{_sha(release.id, runtime.sentinel_id, last.isoformat() if last else '')}"[
                :100
            ]
            stmt = (
                pg_insert(OntologyCdcOutboxRecord)
                .values(
                    chain_id=str(uuid.uuid4()),
                    ontology_id=ontology.id,
                    release_id=release.id,
                    event_kind="scheduled_scan",
                    sentinel_id=str(runtime.sentinel_id),
                    dedupe_key=key,
                    status="pending",
                    changed_keys=[],
                    mapping_ids=[],
                )
                .on_conflict_do_nothing(
                    index_elements=["dedupe_key"],
                    index_where=OntologyCdcOutboxRecord.dedupe_key.is_not(None),
                )
            )
            result = await db.execute(stmt)
            created += int(result.rowcount or 0)
    return created


# ====================================================================== 脚本


async def claim_outbox_events(db: AsyncSession, limit: int) -> list[OutboxTicket]:
    return await SentinelEvaluator(db).claim(limit)


async def process_outbox_event(db: AsyncSession, ticket: OutboxTicket) -> EvaluationOutcome:
    return await SentinelEvaluator(db).process(ticket)


async def fail_outbox_event(db: AsyncSession, ticket: OutboxTicket, message: str) -> None:
    await SentinelEvaluator(db).fail(ticket.event_id, ticket.claim_token, message)


async def run_sentinels_manually(db: AsyncSession, workspace_id: int, ontology_id: int) -> ManualRunOutcome:
    """手动触发当前发布的全部启用哨兵；锁本体行，与 CDC Worker 的评估串行。"""
    ontologies = OntologyService(db)
    ontology = await ontologies.get_ontology(workspace_id, ontology_id, for_update=True)
    release = await ontologies.require_release(ontology)
    firings, run = await SentinelEvaluator(db).run_manual(ontology, release)

    def count(status: str) -> int:
        return sum(1 for item in firings if item.status == status)

    numbers = {release.id: release.version_number}
    summary = {
        "release_id": release.id,
        "evaluated": len(firings),
        "fired": count("fired"),
        "errors": count("error"),
        "no_change": count("no_change"),
        "no_match": count("no_match"),
        "pending": count("pending"),
        "muted": count("muted"),
        "firings": [firing_view(item, numbers) for item in firings],
    }
    return ManualRunOutcome(summary, tuple(run.external))


OUTBOX_COUNTED_STATUSES = ("held", "pending", "processing", "retry", "completed", "dead")


def _outbox_view(record: OntologyCdcOutboxRecord, *, detail: bool = False) -> dict[str, Any]:
    view = {
        "event_id": record.id,
        "chain_id": str(record.chain_id),
        "release_id": record.release_id,
        "event_kind": record.event_kind,
        "sentinel_id": str(record.sentinel_id) if record.sentinel_id else None,
        "status": record.status,
        "cascade_depth": record.cascade_depth,
        "attempts": record.attempts,
        "error": record.last_error,
        "available_at": iso(record.available_at),
        "claimed_at": iso(record.claimed_at),
        "updated_at": iso(record.updated_at),
    }
    if detail:
        view.update(
            type_id=str(record.type_id) if record.type_id else None,
            result=record.result,
            created_at=iso(record.created_at),
            processed_at=iso(record.processed_at),
        )
    return view


async def read_cdc_status(
    db: AsyncSession,
    workspace_id: int,
    ontology_id: int,
    release_id: int | None,
    include_history: bool,
) -> dict[str, Any]:
    """CDC outbox 的持久状态（同参考 cdc_dispatch_status）：默认只看当前发布，include_history 时看本体全部事件。

    旧发布的死信不影响当前发布的健康判断；Worker 是否在跑由动作层补上。
    """
    ontologies = OntologyService(db)
    ontology = await ontologies.get_ontology(workspace_id, ontology_id)
    selected = (
        (await ontologies.require_release(ontology, release_id)).id
        if release_id is not None
        else None
        if include_history
        else ontology.current_release_id
    )
    history = include_history and release_id is None
    repo = OntologyRuntimeRepository(db)
    durable = dict.fromkeys(OUTBOX_COUNTED_STATUSES, 0)
    durable.update(await repo.outbox_status_counts(ontology.id, selected, history=history))
    errors = [
        _outbox_view(item)
        for item in await repo.outbox_rows(
            ontology.id, selected, history=history, errors_only=True, limit=20
        )
    ]
    recent = (
        [
            _outbox_view(item, detail=True)
            for item in await repo.outbox_rows(ontology.id, selected, history=history, limit=100)
        ]
        if include_history
        else []
    )
    return {
        "ontology_id": ontology.id,
        "release_id": selected,
        "scope": "history"
        if history
        else "release"
        if release_id is not None
        else "current_release",
        "durable": durable,
        "last_errors": errors,
        "dead_letters": [item for item in errors if item["status"] == "dead"],
        "recent_events": recent,
        "max_cascade_depth": MAX_CASCADE_DEPTH,
        "claim_timeout_seconds": CLAIM_LEASE_SECONDS,
    }


async def schedule_scans(db: AsyncSession) -> int:
    return await enqueue_scheduled_scans(db, utc_now())


async def cleanup_runtime_events(db: AsyncSession) -> int:
    repo = OntologyRuntimeRepository(db)
    now = utc_now()
    return await repo.cleanup_outbox(now - timedelta(hours=168), 10_000) + await repo.cleanup_events(
        now - timedelta(days=7), 1_000_000
    )
