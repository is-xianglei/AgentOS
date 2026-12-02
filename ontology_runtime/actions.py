"""本体运行态的动作层：灌入编排、动作执行与裁决的提交后处理、CDC Worker、扫描 Worker、数据集版本事件 Worker。

两个 Worker 随 API 进程的 lifespan 启动（D8）：CDC Worker 用 SKIP LOCKED 加 claim_token 认领 outbox 行；扫描 Worker
每隔 ontology_scan_interval_seconds 把到期的定时扫描写成 scheduled_scan 事件，并清理过期的 outbox 与变更事件。
提交后把唤醒放进进程内队列，加快分发；库里的 outbox 才是权威，唤醒丢了也会在下一次轮询认领。
"""

import asyncio
import logging
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

import httpx

from core.config import settings
from dataset import service as dataset_scripts
from dataset.actions import decode_parquet
from dataset.rows import typed_row
from harness.app.uow_port import DetachedUnitOfWork
from ontology.actions import invalidate
from ontology.projection import ProjectionDataset, project
from ontology_runtime import apply as apply_scripts
from ontology_runtime import evaluation as evaluation_scripts
from ontology_runtime import governance as governance_scripts
from ontology_runtime import service as runtime_scripts
from ontology_runtime.evaluation import ExternalEffect
from ontology_runtime.graph.actions import configured as neo4j_configured
from ontology_runtime.graph.actions import rebuild_projection

logger = logging.getLogger(__name__)

APPLY_WAIT_SECONDS = 30
_BATCH = 20


# ------------------------------------------------------------------ 唤醒


class _Wake:
    """进程内唤醒：提交后置位，Worker 立即去库里认领；没有 Worker 时什么也不做。"""

    def __init__(self) -> None:
        self.event: asyncio.Event | None = None

    def set(self) -> None:
        if self.event is not None:
            self.event.set()


_cdc_wake = _Wake()
_workers: list[asyncio.Task[None]] = []
_uow: DetachedUnitOfWork | None = None
# 本进程最近一轮评估的错误（同参考 _last_dispatch_error）：有事件失败时记下，下一轮成功处理后清空
_last_worker_error: str | None = None
_CDC_WORKER_NAME = "ontology-cdc-worker"


def after_runtime_change() -> None:
    _cdc_wake.set()


# ------------------------------------------------------------------ 外部效果（webhook）


async def deliver_external(uow: DetachedUnitOfWork, effects: Sequence[ExternalEffect]) -> None:
    """提交后发出 webhook，结果回写到日志的 effects。站内通知已在执行事务里写入，不经这里。"""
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
        try:
            await uow.write(
                governance_scripts.record_external_effects, item.log_id, item.ontology_id, results
            )
        except Exception:  # noqa: BLE001  回写失败只记日志，外部效果已经发出
            logger.exception("回写动作外部效果失败，日志ID=%s", item.log_id)


# ------------------------------------------------------------------ 动作执行与裁决


async def run_action(
    uow: DetachedUnitOfWork,
    workspace_id: int,
    ontology_id: int,
    action_id: str,
    target_key: str | None,
    parameters: dict[str, Any],
    dry_run: bool,
    actor: int | None,
    *,
    trigger_source: str = "manual",
    session_id: int | None = None,
) -> dict[str, Any]:
    outcome = await uow.write(
        governance_scripts.run_action,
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
    await invalidate()
    after_runtime_change()
    if outcome.external:
        await deliver_external(uow, outcome.external)
    return outcome.log


async def decide(
    uow: DetachedUnitOfWork,
    workspace_id: int,
    ontology_id: int,
    log_id: int,
    decision: str,
    reason: str | None,
    release_id: int | None,
    actor: int,
) -> dict[str, Any]:
    outcome = await uow.write(
        governance_scripts.decide_action,
        workspace_id,
        ontology_id,
        log_id,
        decision,
        reason,
        release_id,
        actor,
    )
    await invalidate()
    after_runtime_change()
    if outcome.external:
        await deliver_external(uow, outcome.external)
    return {
        "pending_log": outcome.log,
        "execution_log": outcome.execution_log,
        "decision_fact_id": outcome.decision_fact_id,
    }


# ------------------------------------------------------------------ 哨兵运行控制


async def set_sentinel_state(
    uow: DetachedUnitOfWork,
    workspace_id: int,
    ontology_id: int,
    sentinel_id: str,
    enabled: bool | None,
    muted: bool | None,
    expected_release_id: int,
    expected_generation: int,
) -> dict[str, Any]:
    view = await uow.write(
        governance_scripts.set_sentinel_state,
        workspace_id,
        ontology_id,
        sentinel_id,
        enabled,
        muted,
        expected_release_id,
        expected_generation,
    )
    await invalidate()
    after_runtime_change()
    return view


async def run_sentinels(
    uow: DetachedUnitOfWork, workspace_id: int, ontology_id: int
) -> dict[str, Any]:
    """手动触发：同步评估并返回汇总；动作的 webhook 在提交后发出，级联评估交给 CDC Worker。"""
    outcome = await uow.write(evaluation_scripts.run_sentinels_manually, workspace_id, ontology_id)
    await invalidate()
    after_runtime_change()
    if outcome.external:
        await deliver_external(uow, outcome.external)
    return outcome.summary


# ------------------------------------------------------------------ 灌入


async def apply_mapping(
    uow: DetachedUnitOfWork, workspace_id: int, ontology_id: int, mapping_id: str, actor: int | None
) -> dict[str, Any]:
    """同步执行灌入，返回前等待哨兵评估完成，sentinel_dispatch 即评估结果。"""
    ticket = await uow.write(apply_scripts.begin_apply, workspace_id, ontology_id, mapping_id)
    chain_id = str(uuid.uuid4())
    error: str | None = None
    try:
        contents = await uow.read(apply_scripts.read_apply_datasets, ticket)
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
        outcome = await uow.write(
            apply_scripts.write_apply,
            ticket,
            [
                item
                for item in projection.objects
                if item["source_dataset_id"] == ticket.dataset_id
                and item["object_type_id"] in ticket.object_type_ids
            ],
            projection.links,
            chain_id,
            actor,
        )
    except BaseException as exc:
        error = f"{type(exc).__name__}: {exc}"
        await uow.write(apply_scripts.finish_apply, ticket, error, None)
        await uow.write(runtime_scripts.release_held_events, chain_id)
        await invalidate()
        raise
    projection_error: str | None = None
    if ticket.fenced and neo4j_configured():
        status = await rebuild_projection(uow, ticket.ontology_id)
        if status != "ready":
            projection_error = "Neo4j 投影重建失败"
    await uow.write(apply_scripts.finish_apply, ticket, None, projection_error)
    await uow.write(runtime_scripts.release_held_events, chain_id)
    after_runtime_change()
    await invalidate()
    progress = await _wait_chain(uow, chain_id)
    return {
        "total_entities": outcome.total_entities,
        "total_relations": outcome.total_relations,
        "sentinel_dispatch": {"evaluated": progress["evaluated"], "fired": progress["fired"]},
    }


async def _wait_chain(uow: DetachedUnitOfWork, chain_id: str) -> dict[str, Any]:
    """按因果链等待评估完成；本进程没有 Worker 时自己就地处理，超时返回已完成的部分。"""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + APPLY_WAIT_SECONDS
    progress = await uow.read(runtime_scripts.chain_progress, chain_id)
    while progress["done"] < progress["total"] and loop.time() < deadline:
        if not _workers:
            await process_outbox_batch(uow)
        else:
            await asyncio.sleep(0.2)
        progress = await uow.read(runtime_scripts.chain_progress, chain_id)
    return progress


# ------------------------------------------------------------------ Worker


async def process_outbox_batch(uow: DetachedUnitOfWork) -> int:
    """认领一批 outbox 事件并逐条评估；返回处理条数。"""
    global _last_worker_error
    tickets = await uow.write(evaluation_scripts.claim_outbox_events, _BATCH)
    failure: str | None = None
    for ticket in tickets:
        try:
            outcome = await uow.write(evaluation_scripts.process_outbox_event, ticket)
        except Exception as exc:  # noqa: BLE001  单条事件失败按退避重试，不打断整批
            logger.exception("哨兵评估失败，outbox ID=%s", ticket.event_id)
            failure = f"{type(exc).__name__}: {exc}"[:2000]
            await uow.write(evaluation_scripts.fail_outbox_event, ticket, failure)
            continue
        if outcome.external:
            await deliver_external(uow, outcome.external)
        if outcome.fired:
            await invalidate()
    if failure is not None:
        _last_worker_error = failure
    elif tickets:
        _last_worker_error = None
    return len(tickets)


def cdc_worker_alive() -> bool:
    return any(task.get_name() == _CDC_WORKER_NAME and not task.done() for task in _workers)


async def cdc_status(
    uow: DetachedUnitOfWork,
    workspace_id: int,
    ontology_id: int,
    release_id: int | None,
    include_history: bool,
) -> dict[str, Any]:
    """CDC 状态（同参考）：死信和重试都为 0、且开启 Worker 时 Worker 在跑才算正常；四种在途状态都为 0 才算空闲。

    Worker 是否在跑、最近错误只反映处理本次请求的进程。
    """
    status = await uow.read(
        evaluation_scripts.read_cdc_status, workspace_id, ontology_id, release_id, include_history
    )
    durable = status["durable"]
    alive = cdc_worker_alive()
    active = sum(durable.get(key, 0) for key in ("held", "pending", "processing", "retry"))
    return {
        **status,
        "healthy": durable.get("dead", 0) == 0
        and durable.get("retry", 0) == 0
        and (not settings.ontology_workers_enabled or alive),
        "quiescent": active == 0,
        "worker_alive": alive,
        "last_error": _last_worker_error,
    }


async def _cdc_loop(uow: DetachedUnitOfWork) -> None:
    global _last_worker_error
    event = asyncio.Event()
    _cdc_wake.event = event
    while True:
        try:
            handled = await process_outbox_batch(uow)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001  数据库抖动等，下一轮重试
            logger.exception("CDC Worker 本轮处理失败")
            _last_worker_error = f"{type(exc).__name__}: {exc}"[:2000]
            handled = 0
        if handled:
            continue
        event.clear()
        try:
            await asyncio.wait_for(event.wait(), timeout=settings.ontology_cdc_poll_seconds)
        except TimeoutError:
            pass


async def _apply_from_event(
    uow: DetachedUnitOfWork, ticket: dataset_scripts.VersionEventTicket
) -> dict[str, Any]:
    targets = await uow.read(apply_scripts.auto_apply_targets, ticket.dataset_id, ticket.event_type)
    results = []
    for workspace_id, ontology_id, mapping_id in targets:
        result = await apply_mapping(uow, workspace_id, ontology_id, mapping_id, None)
        results.append({"ontology_id": ontology_id, "mapping_id": mapping_id, **result})
    return {"applied": results}


async def _scan_loop(uow: DetachedUnitOfWork) -> None:
    ticks = 0
    while True:
        try:
            created = await uow.write(evaluation_scripts.schedule_scans)
            if created:
                after_runtime_change()
            events = await uow.write(dataset_scripts.claim_version_events, 5)
            for ticket in events:
                try:
                    result = await _apply_from_event(uow, ticket)
                    await uow.write(
                        dataset_scripts.finish_version_event,
                        ticket.event_id,
                        ticket.claim_token,
                        result,
                        None,
                    )
                except Exception as exc:  # noqa: BLE001  按指数退避重试
                    logger.exception("自动灌入失败，数据集版本事件ID=%s", ticket.event_id)
                    await uow.write(
                        dataset_scripts.finish_version_event,
                        ticket.event_id,
                        ticket.claim_token,
                        None,
                        f"{type(exc).__name__}: {exc}",
                    )
            ticks += 1
            if ticks % 240 == 0:
                await uow.write(evaluation_scripts.cleanup_runtime_events)
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001
            logger.exception("扫描 Worker 本轮处理失败")
        await asyncio.sleep(settings.ontology_scan_interval_seconds)


def start_ontology_workers(uow: DetachedUnitOfWork) -> None:
    """lifespan 启动时调用：起 CDC Worker 与扫描 Worker（ontology_workers_enabled=false 时不起）。"""
    global _uow
    if _workers or not settings.ontology_workers_enabled:
        return
    _uow = uow
    _workers.append(asyncio.create_task(_cdc_loop(uow), name=_CDC_WORKER_NAME))
    _workers.append(asyncio.create_task(_scan_loop(uow), name="ontology-scan-worker"))


async def stop_ontology_workers() -> None:
    from ontology.actions import close_cache
    from ontology_runtime.graph.actions import close_driver

    tasks = list(_workers)
    _workers.clear()
    _cdc_wake.event = None
    for task in tasks:
        task.cancel()
    for task in tasks:
        try:
            await task
        except asyncio.CancelledError:
            pass
    await close_driver()
    await close_cache()
