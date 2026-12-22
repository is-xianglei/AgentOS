"""本体运行态的动作层。自动评估由 JetStream 派发，定时检查只决定哪些哨兵到期。"""

import asyncio
import logging
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import httpx
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from core.task_queue import ConsumerSpec
from database.engine import AsyncSessionLocal
from dataset.actions import decode_parquet
from dataset.rows import typed_row
from ontology.actions import invalidate
from ontology.projection import ProjectionDataset, project
from ontology_runtime import apply as apply_scripts
from ontology_runtime import evaluation as evaluation_scripts
from ontology_runtime import governance as governance_scripts
from ontology_runtime.evaluation import ExternalEffect, SentinelEvaluator
from ontology_runtime.graph.actions import configured as neo4j_configured
from ontology_runtime.graph.actions import rebuild_projection
from ontology_runtime.triggers import EVALUATE_TOPIC, SentinelTrigger

logger = logging.getLogger(__name__)

_scan_task: asyncio.Task[None] | None = None


# ------------------------------------------------------------------ 外部效果（webhook）


async def deliver_external(db: AsyncSession, effects: Sequence[ExternalEffect]) -> None:
    """发出 webhook 并将结果回写动作日志。站内通知已在执行事务里写入。"""
    deliveries: list[tuple[ExternalEffect, list[dict[str, Any]]]] = []
    for item in effects:
        results: list[dict[str, Any]] = []
        for effect in item.effects:
            if effect.get("type") == "webhook":
                url = str(effect.get("url") or "")
                if not url.startswith(("http://", "https://")):
                    results.append(
                        {
                            "description": effect.get("description"),
                            "status": "failed",
                            "error": "webhook 地址无效",
                        }
                    )
                    continue
                try:
                    async with httpx.AsyncClient(timeout=10) as client:
                        response = await client.request(
                            str(effect.get("method") or "POST"),
                            url,
                            headers=dict(effect.get("headers") or {}),
                            content=str(effect.get("body") or ""),
                        )
                    results.append(
                        {
                            "description": effect.get("description"),
                            "status": "applied" if response.status_code < 400 else "failed",
                            "http_status": response.status_code,
                        }
                    )
                except httpx.HTTPError as exc:
                    results.append(
                        {
                            "description": effect.get("description"),
                            "status": "failed",
                            "error": type(exc).__name__,
                        }
                    )
        deliveries.append((item, results))
    # 所有 HTTP 调用结束后再锁住动作日志，单条回写失败不回滚其余结果。
    for item, results in deliveries:
        try:
            async with db.begin_nested():
                await governance_scripts.record_external_effects(
                    db, item.log_id, item.ontology_id, results
                )
        except Exception:  # 回写失败只记日志，外部效果已经发出
            logger.exception("回写动作外部效果失败，日志ID=%s", item.log_id)


async def _deliver_after_commit(db: AsyncSession, effects: Sequence[ExternalEffect]) -> None:
    """先提交业务变更。投递结果由请求或消费入口在下一事务中提交。"""
    if effects:
        await db.commit()
        await deliver_external(db, effects)


# ------------------------------------------------------------------ 动作执行与裁决


async def run_action(
    db: AsyncSession,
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
) -> dict[str, Any]:
    outcome = await governance_scripts.run_action(
        db,
        workspace_id,
        ontology_id,
        action_id,
        target_key,
        parameters,
        dry_run,
        actor,
        trigger_source,
        session_id,
    )
    await _deliver_after_commit(db, outcome.external)
    await invalidate()
    return outcome.log


async def decide(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    log_id: UUID,
    decision: str,
    reason: str | None,
    release_id: UUID | None,
    actor: UUID,
) -> dict[str, Any]:
    outcome = await governance_scripts.decide_action(
        db,
        workspace_id,
        ontology_id,
        log_id,
        decision,
        reason,
        release_id,
        actor,
    )
    await _deliver_after_commit(db, outcome.external)
    await invalidate()
    return {
        "pending_log": outcome.log,
        "execution_log": outcome.execution_log,
        "decision_fact_id": outcome.decision_fact_id,
    }


# ------------------------------------------------------------------ 哨兵运行控制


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
    view = await governance_scripts.set_sentinel_state(
        db,
        workspace_id,
        ontology_id,
        sentinel_id,
        enabled,
        muted,
        expected_release_id,
        expected_generation,
    )
    await invalidate()
    return view


async def run_sentinels(db: AsyncSession, workspace_id: UUID, ontology_id: UUID) -> dict[str, Any]:
    """手动触发时同步评估并返回汇总，提交后将级联评估交给 JetStream。"""
    outcome = await evaluation_scripts.run_sentinels_manually(db, workspace_id, ontology_id)
    await _deliver_after_commit(db, outcome.external)
    await invalidate()
    return outcome.summary


# ------------------------------------------------------------------ 灌入


async def apply_mapping(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    mapping_id: str,
    actor: UUID | None,
    *,
    expected: apply_scripts.AutoApplyTarget | None = None,
    expected_release_id: UUID | None = None,
) -> dict[str, Any] | None:
    """同步灌入并返回本轮评估结果。过期或已处理的自动灌入消息直接跳过。"""
    ticket = await apply_scripts.begin_apply(
        db,
        workspace_id,
        ontology_id,
        mapping_id,
        expected=expected,
        expected_release_id=expected_release_id,
    )
    if ticket is None:
        return None
    error: str | None = None
    try:
        contents = await apply_scripts.read_apply_datasets(db, ticket)
        datasets = {
            content.dataset_id: ProjectionDataset(
                id=content.dataset_id,
                kind=content.kind,
                version_id=content.version_id,
                rows=tuple(
                    typed_row(row, content.columns)
                    for row in (
                        content.rows if content.rows is not None else decode_parquet(content.blob)
                    )
                ),
                primary_key=content.primary_key,
            )
            for content in contents
        }
        projection = await asyncio.to_thread(
            project,
            ticket.ontology_id,
            ticket.snapshot,
            datasets,
            mapping_ids=set(ticket.mapping_ids),
            now=datetime.now(UTC),
        )
        objects = [
            item
            for item in projection.objects
            if item["source_dataset_id"] == ticket.dataset_id
            and item["object_type_id"] in ticket.object_type_ids
        ]
        outcome = await apply_scripts.write_apply(db, ticket, objects, projection.links, actor)
    except BaseException as exc:
        error = f"{type(exc).__name__}: {exc}"
        await apply_scripts.finish_apply(db, ticket, error, None)
        await invalidate()
        raise
    projection_error: str | None = None
    if ticket.fenced and neo4j_configured():
        status = await rebuild_projection(db, ticket.ontology_id)
        if status != "ready":
            projection_error = "Neo4j 投影重建失败"
    await apply_scripts.finish_apply(db, ticket, None, projection_error)
    # 本请求仍持有本体锁，直接评估本次变更，避免等待另一个事务读取未提交的投影。
    evaluator = SentinelEvaluator(db)
    evaluated = fired = 0
    external: list[ExternalEffect] = []
    for trigger in outcome.triggers:
        result = await evaluator.process(trigger)
        evaluated += result.evaluated
        fired += result.fired
        external.extend(result.external)
    await _deliver_after_commit(db, external)
    await invalidate()
    return {
        "total_entities": outcome.total_entities,
        "total_relations": outcome.total_relations,
        "sentinel_dispatch": {"evaluated": evaluated, "fired": fired},
    }


# ------------------------------------------------------------------ 消费与调度


async def handle_evaluation(payload: dict[str, Any]) -> None:
    if "id" not in payload:
        logger.error("哨兵评估消息缺少幂等 ID，已丢弃")
        return
    try:
        event = SentinelTrigger.model_validate(payload)
    except ValidationError as exc:
        logger.error("哨兵评估消息格式错误，已丢弃，错误数=%s", exc.error_count())
        return
    async with AsyncSessionLocal() as db:
        outcome = await SentinelEvaluator(db).process(event)
        await _deliver_after_commit(db, outcome.external)
        await db.commit()
    if outcome.evaluated:
        await invalidate()


def ontology_consumers() -> list[ConsumerSpec]:
    if not settings.ontology_workers_enabled:
        return []
    consumer = ConsumerSpec(
        name=EVALUATE_TOPIC,
        durable="agentos-ontology-evaluate",
        handler=handle_evaluation,
    )
    return [consumer]


async def _scan_loop() -> None:
    ticks = 0
    while True:
        try:
            async with AsyncSessionLocal() as db:
                await evaluation_scripts.schedule_scans(db)
                ticks += 1
                if ticks % 240 == 0:
                    await evaluation_scripts.cleanup_runtime_events(db)
                await db.commit()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("检查哨兵扫描计划失败")
        await asyncio.sleep(settings.ontology_scan_interval_seconds)


def start_ontology_workers() -> None:
    """启动定时检查，消息消费者由应用统一注册。"""
    global _scan_task
    if _scan_task is not None or not settings.ontology_workers_enabled:
        return
    _scan_task = asyncio.create_task(_scan_loop(), name="ontology-scan-worker")


async def stop_ontology_workers() -> None:
    from ontology.actions import close_cache
    from ontology_runtime.graph.actions import close_driver

    global _scan_task
    task, _scan_task = _scan_task, None
    if task is not None:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    await close_driver()
    await close_cache()
