"""数据任务池的动作层（docs/data-integration-design.html T2、T3、T6）。

API 进程：任务增删改查后重载调度 job，手动触发与定时触发都只发 NATS 消息；APScheduler 在 lifespan 里
启动，另挂每 300 秒一次的对账。执行进程（python main.py pipeline-executor）消费消息：领取租约 → 前置
检查并建运行记录 → 跑引擎 → 同一事务入湖并收尾；失败时运行与任务置 failed，n8n 本次上传的文件删除。
Cron 按标准 crontab 解释（周字段 0、7 为周日），时区 Asia/Shanghai。
"""

import asyncio
import contextlib
import logging
import os
import signal
import time
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID
from zoneinfo import ZoneInfo

from sqlalchemy.ext.asyncio import AsyncSession

from core import task_queue
from core.config import settings
from core.errors import AgentException
from core.task_queue import ConsumerSpec, TaskQueueUnavailable
from database.engine import AsyncSessionLocal
from dataset.assets import actions as asset_actions
from dataset.assets.service import UploadScope
from dataset.pipeline import actions as pipeline_actions
from dataset.pipeline import n8n_contract as wf
from dataset.pipeline import service as pipeline_scripts
from dataset.pipeline.n8n import actions as n8n_actions
from dataset.service import dataset_error
from dataset.tasks import service as task_scripts
from dataset.tasks.schemas import (
    PipelineTaskCreate,
    PipelineTaskItem,
    PipelineTaskPage,
    PipelineTaskUpdate,
    TaskDeleteResult,
    TriggerResult,
)
from dataset.tasks.service import RunPrecheck, RunTicket, ScheduleSpec

logger = logging.getLogger(__name__)

TOPIC = "pipeline.task.execute"
DURABLE = "agentos-pipeline-executor"
RECONCILE_SECONDS = 300
JOB_PREFIX = "pipe_task:"
_RECONCILE_JOB = "pipeline_executions:reconcile"
_SHANGHAI = ZoneInfo("Asia/Shanghai")
_DOW_NAMES = ("sun", "mon", "tue", "wed", "thu", "fri", "sat")
_DISPATCH_FAILED = "任务派发失败：消息通道不可用，请稍后重试"
_scheduler: Any = None


class PipelineRunError(RuntimeError):
    """引擎跑完但结果不能入湖（脚本报错、输出带令牌等），消息是给用户看的中文原文。"""


# ------------------------------------------------------------------ Cron 与下次执行时间


def _day_of_week(field: str) -> str:
    """标准 crontab 的周字段（0、7 为周日）换成 APScheduler 3.x 的英文缩写，避免 0=周一的错位。"""
    if field in ("*", "?"):
        return "*"
    names: list[str] = []
    for item in field.split(","):
        token, _, step = item.partition("/")
        if any(char.isalpha() for char in token):
            names.append(item.lower())
            continue
        if token == "*":
            start, end = 0, 6
        elif "-" in token:
            first, last = token.split("-", 1)
            start, end = int(first), int(last)
        else:
            start = int(token)
            end = 6 if step else start
        if not (0 <= start <= 7 and 0 <= end <= 7):
            raise ValueError(f"星期取值超出 0-7：{item}")
        for value in range(start, end + 1, int(step) if step else 1):
            name = _DOW_NAMES[value % 7]
            if name not in names:
                names.append(name)
    if not names:
        raise ValueError(f"星期字段无效：{field}")
    return ",".join(names)


def cron_trigger(expression: str) -> Any:
    from apscheduler.triggers.cron import CronTrigger

    parts = expression.split()
    if len(parts) != 5:
        raise ValueError(f"Wrong number of fields; got {len(parts)}, expected 5")
    return CronTrigger(
        minute=parts[0],
        hour=parts[1],
        day=parts[2],
        month=parts[3],
        day_of_week=_day_of_week(parts[4]),
        timezone=_SHANGHAI,
    )


def validate_cron(schedule_type: str | None, expression: str | None) -> None:
    """5 段表达式能否解析（段数与非空由数据层按参考顺序报错）。"""
    text = (expression or "").strip()
    if schedule_type != "CRON" or len(text.split()) != 5:
        return
    try:
        cron_trigger(text)
    except (TypeError, ValueError) as exc:
        raise dataset_error("validation_failed", f"cron 表达式无效：{exc}") from exc


def _fallback_next_run(item: PipelineTaskItem) -> datetime | None:
    """调度器里没有实时 job 时的推算（同参考 _computed_next_run）。"""
    if not item.enabled:
        return None
    if item.schedule_type == "INTERVAL" and item.interval_seconds > 0:
        return (item.last_run_at or datetime.now(UTC)) + timedelta(seconds=item.interval_seconds)
    if item.schedule_type == "CRON" and item.cron_expression:
        try:
            trigger = cron_trigger(item.cron_expression)
        except TypeError, ValueError:
            return None
        return trigger.get_next_fire_time(None, datetime.now(_SHANGHAI))
    return None


def with_next_runs(items: Sequence[PipelineTaskItem]) -> None:
    for item in items:
        job = _scheduler.get_job(f"{JOB_PREFIX}{item.id}") if _scheduler is not None else None
        item.next_run_at = job.next_run_time if job is not None else _fallback_next_run(item)


# ------------------------------------------------------------------ 派发


def _message(workspace_id: UUID, task_id: UUID, trigger_type: str, full_refresh: bool) -> dict:
    return {
        "workspace_id": str(workspace_id),
        "task_id": str(task_id),
        "trigger_type": trigger_type,
        "full_refresh": full_refresh,
        "dispatched_at": datetime.now(UTC).isoformat(),
    }


async def dispatch(
    workspace_id: UUID, task_id: UUID, trigger_type: str, full_refresh: bool, msg_key: str
) -> None:
    await task_queue.publish(
        TOPIC,
        _message(workspace_id, task_id, trigger_type, full_refresh),
        f"pipeline.task:{task_id}:{trigger_type}:{msg_key}",
    )


async def trigger(db: AsyncSession,
    workspace_id: UUID, task_id: UUID, full_refresh: bool
) -> TriggerResult:
    await task_scripts.check_task_trigger(db, workspace_id, task_id)
    try:
        await dispatch(workspace_id, task_id, "manual", full_refresh, str(time.time_ns()))
    except TaskQueueUnavailable as exc:
        raise dataset_error("task_queue_unavailable", _DISPATCH_FAILED) from exc
    return TriggerResult(status="triggered", task_id=task_id)


async def _fire(spec: ScheduleSpec) -> None:
    """定时触发：Msg-Id 带计划时刻（Cron 取分钟、间隔取周期序号），多个 API 进程同时到点时被去重。"""
    now = datetime.now(_SHANGHAI)
    if spec.schedule_type == "INTERVAL" and spec.interval_seconds > 0:
        key = f"i{int(now.timestamp()) // spec.interval_seconds}"
    else:
        key = now.strftime("c%Y%m%d%H%M")
    try:
        await dispatch(spec.workspace_id, spec.task_id, "scheduled", False, key)
    except TaskQueueUnavailable:
        logger.warning("定时派发数据任务失败，等下一个周期，任务=%s", spec.task_id)


# ------------------------------------------------------------------ 调度器（API 进程）


def _add_job(spec: ScheduleSpec) -> None:
    from apscheduler.triggers.interval import IntervalTrigger

    if _scheduler is None:
        return
    job_id = f"{JOB_PREFIX}{spec.task_id}"
    with contextlib.suppress(Exception):
        _scheduler.remove_job(job_id)
    if spec.schedule_type == "CRON":
        try:
            trigger_ = cron_trigger(spec.cron_expression)
        except TypeError, ValueError:
            logger.warning("数据任务的 Cron 表达式无效，未注册，任务=%s", spec.task_id)
            return
    elif spec.schedule_type == "INTERVAL" and spec.interval_seconds > 0:
        trigger_ = IntervalTrigger(seconds=spec.interval_seconds, timezone=_SHANGHAI)
    else:
        return
    _scheduler.add_job(
        _fire,
        trigger_,
        args=[spec],
        id=job_id,
        replace_existing=True,
        misfire_grace_time=60,
        coalesce=True,
        max_instances=1,
    )


async def reload_task_job(db: AsyncSession, task_id: UUID) -> None:
    """任务增删改、启停之后重载它的 job；调度器没启动时什么也不做，异常只记日志。"""
    if _scheduler is None:
        return
    try:
        spec = await task_scripts.read_schedule_spec(db, task_id)
        if spec is None:
            with contextlib.suppress(Exception):
                _scheduler.remove_job(f"{JOB_PREFIX}{task_id}")
        else:
            _add_job(spec)
    except Exception:
        logger.exception("重载数据任务调度失败，任务=%s", task_id)


async def _reconcile() -> None:
    try:
        async with AsyncSessionLocal() as db:
            tasks, runs = await task_scripts.reconcile_tasks(db)
            await db.commit()
            if tasks or runs:
                logger.info("数据任务对账：收口任务 %s 个、运行 %s 条", tasks, runs)
    except Exception:
        logger.exception("数据任务对账失败")


async def start_task_scheduler() -> None:
    """lifespan 启动：注册全部启用的定时任务与对账 job；读库失败只记日志，不阻止 API 启动。"""
    global _scheduler
    if _scheduler is not None:
        return
    from apscheduler.schedulers.asyncio import AsyncIOScheduler
    from apscheduler.triggers.interval import IntervalTrigger

    scheduler = AsyncIOScheduler(timezone=_SHANGHAI)
    scheduler.start()
    _scheduler = scheduler
    scheduler.add_job(
        _reconcile,
        IntervalTrigger(seconds=RECONCILE_SECONDS, timezone=_SHANGHAI),
        args=[],
        id=_RECONCILE_JOB,
        replace_existing=True,
        misfire_grace_time=60,
        coalesce=True,
        max_instances=1,
    )
    try:
        async with AsyncSessionLocal() as db:
            specs = await task_scripts.list_schedulable_tasks(db)
    except Exception:
        logger.exception("加载数据任务调度失败")
        return
    for spec in specs:
        _add_job(spec)


def stop_task_scheduler() -> None:
    global _scheduler
    scheduler, _scheduler = _scheduler, None
    if scheduler is not None:
        scheduler.shutdown(wait=False)


# ------------------------------------------------------------------ 接口包装（写后重载 job）


async def list_tasks(db: AsyncSession,
    workspace_id: UUID, **filters: Any
) -> PipelineTaskPage:
    page = await task_scripts.list_tasks(
        db,
        workspace_id,
        filters["search"],
        filters["status"],
        filters["enabled"],
        filters["pipeline_id"],
        filters["page"],
        filters["page_size"],
    )
    with_next_runs(page.items)
    return page


async def read_task(db: AsyncSession, workspace_id: UUID, task_id: UUID) -> PipelineTaskItem:
    item = await task_scripts.read_task(db, workspace_id, task_id)
    with_next_runs([item])
    return item


async def create_task(db: AsyncSession,
    workspace_id: UUID, user_id: UUID, body: PipelineTaskCreate
) -> PipelineTaskItem:
    validate_cron(body.schedule_type, body.cron_expression)
    item = await task_scripts.create_task(db, workspace_id, user_id, body)
    await reload_task_job(db, item.id)
    with_next_runs([item])
    return item


async def update_task(db: AsyncSession,
    workspace_id: UUID, task_id: UUID, body: PipelineTaskUpdate
) -> PipelineTaskItem:
    if body.cron_expression is not None:
        current = await task_scripts.read_task(db, workspace_id, task_id)
        validate_cron(body.schedule_type or current.schedule_type, body.cron_expression)
    item = await task_scripts.update_task(db, workspace_id, task_id, body)
    await reload_task_job(db, item.id)
    with_next_runs([item])
    return item


async def delete_task(db: AsyncSession, workspace_id: UUID, task_id: UUID) -> TaskDeleteResult:
    result = await task_scripts.delete_task(db, workspace_id, task_id)
    await reload_task_job(db, task_id)
    return result


async def toggle_task(db: AsyncSession,
    workspace_id: UUID, task_id: UUID, enabled: bool
) -> PipelineTaskItem:
    item = await task_scripts.toggle_task(db, workspace_id, task_id, enabled)
    await reload_task_job(db, task_id)
    with_next_runs([item])
    return item


# ------------------------------------------------------------------ 执行（执行进程）


async def _run_python(ticket: RunTicket) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    script = str((ticket.definition.get("python") or {}).get("script") or "")
    if not script.strip():
        raise PipelineRunError("该 Python 脚本流水线尚未保存脚本，无法运行。")
    run = await pipeline_actions.run_python(
        script, timeout=settings.python_script_timeout_seconds, params=dict(ticket.run_params)
    )
    if run.error is not None:
        raise PipelineRunError(run.error)
    if run.format_error is not None:
        raise PipelineRunError(f"脚本输出格式不合格：{run.format_error}")
    return run.rows, {"duration_ms": run.duration_ms, "stdout_tail": run.stdout[-500:]}


def _owner() -> str:
    return f"{os.getpid()}:{uuid.uuid4().hex[:16]}"


async def _run_n8n(db: AsyncSession,
    ticket: RunTicket, invocation_id: str
) -> tuple[list[dict[str, Any]], dict[str, Any], list[UUID]]:
    """持工作流锁调 webhook（带 run_id、增量参数与用途为 run 的上传入口），输出里的 file_ref 换成规范形式。"""
    owner = _owner()
    await pipeline_scripts.acquire_engine_lock(
        db,
        ticket.workspace_id,
        ticket.pipeline_id,
        owner,
        settings.n8n_wait_seconds + 60,
    )
    try:
        payload: dict[str, Any] = {"source": "agentos-task", "run_id": invocation_id}
        if ticket.cursor_column:
            payload["incremental"] = dict(ticket.run_params)
        gateway = asset_actions.file_gateway(
            UploadScope(
                workspace_id=ticket.workspace_id,
                pipeline_id=ticket.pipeline_id,
                workflow_id=pipeline_scripts.n8n_workflow_id(ticket.definition),
                invocation_id=invocation_id,
                purpose="run",
                owner_user_id=ticket.owner_user_id,
            )
        )
        if gateway is not None:
            payload["file_gateway"] = gateway
        rows, meta = await n8n_actions.run_published(ticket.definition, payload)
        rows = wf.strip_control_keys(rows)
        if gateway is not None and wf.contains_text(rows, gateway["token"]):
            raise PipelineRunError(
                "末端输出包含本次文件网关短时令牌。请删除该字段，只保留上传响应中的 file_ref。"
            )
        rows, file_ids = await asset_actions.resolve_run_refs(
            db, ticket.workspace_id, ticket.pipeline_id, invocation_id, rows
        )
    finally:
        await pipeline_scripts.release_engine_lock(
            db, ticket.workspace_id, ticket.pipeline_id, owner
        )
    metadata = {
        **meta,
        "file_invocation_id": invocation_id,
        "file_asset_ids": [str(asset_id) for asset_id in file_ids],
    }
    return rows, metadata, file_ids


def _error_text(exc: BaseException) -> str:
    if isinstance(exc, AgentException):
        return exc.message
    return str(exc) or type(exc).__name__


async def execute_ticket(db: AsyncSession, ticket: RunTicket) -> str:
    """跑引擎并入湖；返回运行结果 success / failed / superseded。"""
    invocation_id = f"task-run-{ticket.run_id}" if ticket.engine == "n8n" else None
    try:
        if ticket.engine == "python":
            rows, meta = await _run_python(ticket)
            file_ids: list[UUID] = []
        elif ticket.engine == "n8n" and invocation_id is not None:
            rows, meta, file_ids = await _run_n8n(db, ticket, invocation_id)
        else:
            raise PipelineRunError(
                f"未知采集引擎「{ticket.engine}」，已注册引擎：['n8n', 'python']。"
                "系统自定义（canvas）与 route A/B/C 流水线已下线。"
            )
        completion = await task_scripts.complete_task_run(
            db, ticket, rows, meta, file_ids, invocation_id
        )
    except asyncio.CancelledError:
        await asyncio.shield(_fail(db, ticket, "执行进程退出，本次执行已中断", invocation_id))
        raise
    except Exception as exc:
        if not isinstance(exc, (AgentException, PipelineRunError)):
            logger.exception("数据任务执行异常，任务=%s，运行=%s", ticket.task_id, ticket.run_id)
        await _fail(db, ticket, _error_text(exc), invocation_id)
        return "failed"
    if completion.object_keys:
        await asset_actions.delete_objects(completion.object_keys)
    if completion.status == "superseded" and invocation_id is not None:
        await asset_actions.abandon_refs(db, ticket.pipeline_id, invocation_id)
    return completion.status


async def _fail(db: AsyncSession,
    ticket: RunTicket, error: str, invocation_id: str | None
) -> None:
    try:
        await task_scripts.fail_task_run(db, ticket, error[:4000])
    except Exception:
        logger.exception("记录数据任务失败状态出错，任务=%s", ticket.task_id)
    if invocation_id is not None:
        try:
            await asset_actions.abandon_refs(db, ticket.pipeline_id, invocation_id)
        except Exception:
            logger.warning("删除本次运行上传的附件失败，运行=%s", ticket.run_id, exc_info=True)


async def handle_task_message(db: AsyncSession, payload: dict[str, Any]) -> None:
    """一条执行消息：领取租约 → 前置检查并建运行记录 → 执行。业务失败都落库后正常返回（ack）。"""
    try:
        workspace_id = UUID(payload["workspace_id"])
        task_id = UUID(payload["task_id"])
    except (KeyError, TypeError, ValueError, AttributeError):
        logger.error("数据任务消息缺少 workspace_id / task_id，已丢弃")
        return
    trigger_type = "scheduled" if payload.get("trigger_type") == "scheduled" else "manual"
    full_refresh = bool(payload.get("full_refresh"))
    claim = await task_scripts.claim_task(db, workspace_id, task_id)
    if claim is None:
        logger.info("数据任务正在执行中或已删除，跳过本次消息，任务=%s", task_id)
        return
    try:
        ticket = await task_scripts.begin_task_run(
            db,
            workspace_id,
            task_id,
            claim.token,
            trigger_type,
            full_refresh,
        )
    except Exception as exc:
        logger.exception("数据任务运行记录初始化失败，任务=%s", task_id)
        await task_scripts.release_task_claim(
            db,
            claim,
            "failed",
            f"流水线运行记录初始化失败：{_error_text(exc)}",
        )
        return
    if isinstance(ticket, RunPrecheck):
        return
    await execute_ticket(db, ticket)


async def run_executor() -> int:
    """执行进程主循环：没配置 NATS 返回 1；收到 SIGTERM / SIGINT 后停止拉取，在途执行最多等 25 秒。"""
    if not task_queue.task_queue_configured():
        logger.error("执行进程需要 AGENTOS_NATS_URL（JetStream 消息通道），请先配置后再启动")
        return 1

    async def handler(payload: dict[str, Any]) -> None:
        async with AsyncSessionLocal() as db:
            try:
                await handle_task_message(db, payload)
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)
    task_queue.start_consumers(
        [
            ConsumerSpec(
                name=TOPIC,
                durable=DURABLE,
                handler=handler,
                concurrency=settings.pipeline_executor_concurrency,
            )
        ]
    )
    logger.info("数据任务执行进程已启动，并发 %s", settings.pipeline_executor_concurrency)
    try:
        await stop.wait()
    finally:
        await task_queue.stop_consumers()
        await task_queue.close_connection()
    return 0
