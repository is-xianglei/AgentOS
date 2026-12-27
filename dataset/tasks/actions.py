"""数据任务池的动作层（docs/data-integration-design.html T2、T3、T6）。

API 进程：任务增删改查后重载调度 job，手动触发与定时触发都只发 NATS 消息；APScheduler 在 lifespan 里
启动，每 300 秒核对租约和各实例的调度计划。执行进程先提交租约和运行记录，在事务外运行引擎和
暂存数据，再用独立事务入湖并收尾。失败时单独记录失败，清理 n8n 本次上传的文件。
Cron 按标准 crontab 解释（周字段 0、7 为周日），时区 Asia/Shanghai。
"""

import asyncio
import contextlib
import logging
import os
import signal
import time
import traceback
import uuid
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID
from zoneinfo import ZoneInfo

from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from core import task_queue
from core.config import settings
from core.errors import AgentException, DatabaseTimeoutError
from core.task_queue import ConsumerSpec, TaskQueueUnavailable
from database.engine import AsyncSessionLocal
from database.errors import database_timeout_error
from dataset.assets import actions as asset_actions
from dataset.assets.service import FileAssetService, UploadScope
from dataset.pipeline import actions as pipeline_actions
from dataset.pipeline import n8n_contract as wf
from dataset.pipeline import service as pipeline_scripts
from dataset.pipeline.n8n import actions as n8n_actions
from dataset.rows import to_text
from dataset.service import dataset_error
from dataset.tasks import service as task_scripts
from dataset.tasks.ingest import IngestRequest, LakeIngest
from dataset.tasks.schemas import (
    PipelineTaskCreate,
    PipelineTaskItem,
    PipelineTaskPage,
    PipelineTaskUpdate,
    TaskDeleteResult,
    TaskTrigger,
    TriggerResult,
)
from dataset.tasks.service import RunPrecheck, RunTicket, ScheduleSpec, TaskService
from datasource.actions import SourceCursor, read_batches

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


async def dispatch(trigger: TaskTrigger) -> None:
    payload = trigger.model_dump(mode="json", exclude_none=True)
    message_id = f"pipeline.task:{trigger.task_id}:{trigger.trigger_id}"
    await task_queue.publish(TOPIC, payload, message_id)


async def trigger(
    db: AsyncSession,
    workspace_id: UUID,
    task_id: UUID,
    full_refresh: bool,
    user_id: UUID,
    idempotency_key: UUID | None,
) -> TriggerResult:
    operation_id = idempotency_key or uuid.uuid4()
    trigger_id = f"manual:{user_id}:{operation_id}"
    schedule_version = await TaskService(db).check_trigger(
        workspace_id, task_id, trigger_id, full_refresh
    )
    result = TriggerResult(status="triggered", task_id=task_id, trigger_id=trigger_id)
    if schedule_version is None:
        return result
    message = TaskTrigger(
        workspace_id=workspace_id,
        task_id=task_id,
        trigger_type="manual",
        trigger_id=trigger_id,
        schedule_version=schedule_version,
        triggered_by_user_id=user_id,
        full_refresh=full_refresh,
        dispatched_at=datetime.now(UTC),
    )
    try:
        await dispatch(message)
    except TaskQueueUnavailable as exc:
        raise dataset_error("task_queue_unavailable", _DISPATCH_FAILED) from exc
    return result


async def _fire(spec: ScheduleSpec) -> None:
    """定时触发由任务、计划版本及调度时隙唯一确定，各 API 进程生成相同的消息标识。"""
    now = datetime.now(_SHANGHAI)
    if spec.schedule_type == "INTERVAL" and spec.interval_seconds > 0:
        slot = f"i{int(now.timestamp()) // spec.interval_seconds}"
    else:
        slot = now.strftime("c%Y%m%d%H%M")
    message = TaskTrigger(
        workspace_id=spec.workspace_id,
        task_id=spec.task_id,
        trigger_type="scheduled",
        trigger_id=f"scheduled:{spec.schedule_version}:{slot}",
        schedule_version=spec.schedule_version,
        dispatched_at=now.astimezone(UTC),
    )
    try:
        await dispatch(message)
    except TaskQueueUnavailable:
        logger.warning("定时派发数据任务失败，等下一个周期，任务=%s", spec.task_id)


# ------------------------------------------------------------------ 调度器（API 进程）


def _add_job(spec: ScheduleSpec) -> None:
    from apscheduler.triggers.interval import IntervalTrigger

    if _scheduler is None:
        return
    job_id = f"{JOB_PREFIX}{spec.task_id}"
    job = _scheduler.get_job(job_id)
    if job is not None and job.args == (spec,):
        return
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


def _sync_jobs(specs: Sequence[ScheduleSpec]) -> None:
    """同步其他 API 实例提交的调度变更，未变的长间隔任务保留原来的触发时间。"""
    if _scheduler is None:
        return
    expected = {f"{JOB_PREFIX}{spec.task_id}": spec for spec in specs}
    for job in _scheduler.get_jobs():
        if not job.id.startswith(JOB_PREFIX):
            continue
        spec = expected.get(job.id)
        if spec is None:
            _scheduler.remove_job(job.id)
        elif job.args == (spec,):
            del expected[job.id]
    for spec in expected.values():
        _add_job(spec)


async def _reconcile() -> None:
    try:
        async with AsyncSessionLocal.begin() as db:
            tasks, runs = await task_scripts.reconcile_tasks(db)
        if tasks or runs:
            logger.info("数据任务对账：收口任务 %s 个、运行 %s 条", tasks, runs)
    except Exception:
        logger.exception("数据任务对账失败")
    try:
        async with AsyncSessionLocal() as db:
            specs = await task_scripts.list_schedulable_tasks(db)
        _sync_jobs(specs)
    except Exception:
        logger.exception("同步数据任务调度计划失败")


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
    _sync_jobs(specs)


def stop_task_scheduler() -> None:
    global _scheduler
    scheduler, _scheduler = _scheduler, None
    if scheduler is not None:
        scheduler.shutdown(wait=False)


# ------------------------------------------------------------------ 接口包装（写后重载 job）


async def list_tasks(db: AsyncSession, workspace_id: UUID, **filters: Any) -> PipelineTaskPage:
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


async def create_task(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, body: PipelineTaskCreate
) -> PipelineTaskItem:
    validate_cron(body.schedule_type, body.cron_expression)
    item = await task_scripts.create_task(db, workspace_id, user_id, body)
    await reload_task_job(db, item.id)
    with_next_runs([item])
    return item


async def update_task(
    db: AsyncSession, workspace_id: UUID, task_id: UUID, body: PipelineTaskUpdate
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


async def toggle_task(
    db: AsyncSession, workspace_id: UUID, task_id: UUID, enabled: bool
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


def _source_cursor(ticket: RunTicket) -> SourceCursor | None:
    if not ticket.cursor_column:
        return None
    columns = {item["field_key"]: item for item in ticket.definitions}
    column = columns.get(ticket.cursor_column)
    if column is None:
        raise PipelineRunError("增量游标列不在流水线发布契约中。")
    primary = [item for item in ticket.definitions if item["is_primary_key"]]
    keys = tuple(item["source_key"] for item in primary)
    since = None if ticket.full_refresh else ticket.run_params.get("cursor_since") or None
    # 单调唯一 ID 严格向后读。非唯一游标在能识别旧行时重读边界，容纳同一时间戳的迟到行。
    inclusive = keys != (column["source_key"],) and (
        bool(keys) or ticket.write_mode == "append_dedup"
    )
    return SourceCursor(
        column=column["source_key"],
        field_type=column["field_type"],
        since=since,
        primary_key=keys,
        inclusive=inclusive,
        max_rows_per_run=ticket.max_rows_per_run,
        after_key=ticket.cursor_key if inclusive and since else None,
        primary_key_types=tuple(item["field_type"] for item in primary),
    )


def _page_boundary(
    cursor: SourceCursor, last: dict[str, Any], extra: dict[str, Any]
) -> list[str] | None:
    """只保存本页末行的位置。两行排序键完全相同时，严格续读会把后一行永久跳过。"""
    columns = (cursor.column, *cursor.primary_key)
    if all(last.get(name) == extra.get(name) for name in columns):
        raise PipelineRunError(
            "同步上限处出现相同增量值和重复主键，无法安全续读。请先在源查询中消除重复主键。"
        )
    if not cursor.inclusive:
        return None
    values = []
    for column in cursor.primary_key:
        value = to_text(last.get(column))
        if value is None or not value.strip():
            raise PipelineRunError("分次同步的主键不能为空，请检查源查询。")
        values.append(value)
    return values


async def _run_sql(ticket: RunTicket, meta: dict[str, Any]) -> AsyncIterator[list[dict[str, Any]]]:
    """取数和暂存期间不占用业务库连接，周期性检查使用权时单独开短会话。"""
    source = ticket.source
    if source is None:
        raise PipelineRunError("数据任务缺少可用的数据源连接")
    sql = ticket.definition["sql"]
    cursor = _source_cursor(ticket)
    started = checked = time.monotonic()
    batch_count = 0
    remaining = ticket.max_rows_per_run
    last_row = None
    if remaining is not None:
        meta["has_more"] = False
    try:
        batches = read_batches(source, str(sql.get("query") or ""), cursor=cursor)
        async with contextlib.aclosing(batches):
            async for batch in batches:
                if remaining is not None and cursor is not None:
                    # 源端多取一行判断是否还有下一页。探测行可能单独落在第一个超限批次。
                    if len(batch) > remaining:
                        if ticket.full_refresh:
                            raise PipelineRunError(
                                "全量刷新超过每次任务最大同步条数，已取消写入。"
                                "请使用增量执行，或调整上限后再全量刷新。"
                            )
                        extra = batch[remaining]
                        batch = batch[:remaining]
                        boundary = batch[-1] if batch else last_row
                        if boundary is None:
                            raise PipelineRunError("每次任务最大同步条数必须为正整数。")
                        meta["has_more"] = True
                        meta["cursor_key_after"] = _page_boundary(cursor, boundary, extra)
                        if not batch:
                            break
                    remaining -= len(batch)
                    if remaining == 0:
                        last_row = batch[-1]
                batch_count += 1
                yield batch
                if meta.get("has_more"):
                    break
                if time.monotonic() - checked < 30:
                    continue
                async with AsyncSessionLocal() as db:
                    await TaskService(db).check_sql_read(ticket)
                checked = time.monotonic()
    except AgentException, DatabaseTimeoutError, PipelineRunError:
        raise
    except Exception as exc:
        raise PipelineRunError(f"数据库查询失败：{type(exc).__name__}") from exc
    meta.update(
        duration_ms=int((time.monotonic() - started) * 1000),
        source_type=source.source_type,
        data_source_id=sql["data_source_id"],
        connection_version=ticket.source_version,
        batch_count=batch_count,
        source_ordered=cursor is not None,
    )


def _owner() -> str:
    return f"{os.getpid()}:{uuid.uuid4().hex[:16]}"


async def _run_n8n(
    ticket: RunTicket, invocation_id: str
) -> tuple[list[dict[str, Any]], dict[str, Any], list[UUID]]:
    """持工作流锁调 webhook（带 run_id、增量参数与用途为 run 的上传入口），输出里的 file_ref 换成规范形式。"""
    owner = _owner()
    async with AsyncSessionLocal.begin() as db:
        await pipeline_scripts.acquire_engine_lock(
            db, ticket.workspace_id, ticket.pipeline_id, owner, settings.n8n_wait_seconds + 60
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
        async with AsyncSessionLocal() as db:
            rows, file_ids = await asset_actions.resolve_run_refs(
                db, ticket.workspace_id, ticket.pipeline_id, invocation_id, rows
            )
    finally:
        async with AsyncSessionLocal.begin() as db:
            await pipeline_scripts.release_engine_lock(
                db, ticket.workspace_id, ticket.pipeline_id, owner
            )
    metadata = {
        **meta,
        "file_invocation_id": invocation_id,
        "file_asset_ids": [str(asset_id) for asset_id in file_ids],
    }
    return rows, metadata, file_ids


def _error_text(exc: Exception) -> str:
    if isinstance(exc, (AgentException, DatabaseTimeoutError)):
        return exc.message
    if isinstance(exc, PipelineRunError):
        return str(exc)
    translated = database_timeout_error(exc)
    if translated is not None:
        return translated.message
    return "数据任务执行异常，请查看服务端日志"


async def execute_ticket(ticket: RunTicket) -> str:
    """先在事务外取数并暂存，收尾提交后才向队列确认。"""
    invocation_id = f"task-run-{ticket.run_id}" if ticket.engine == "n8n" else None
    try:
        rows: list[dict[str, Any]] | AsyncIterator[list[dict[str, Any]]]
        file_ids: list[UUID] = []
        if ticket.engine == "python":
            rows, meta = await _run_python(ticket)
        elif ticket.engine == "sql":
            meta = {}
            rows = _run_sql(ticket, meta)
        elif ticket.engine == "n8n" and invocation_id is not None:
            rows, meta, file_ids = await _run_n8n(ticket, invocation_id)
        else:
            raise PipelineRunError(f"未知采集引擎「{ticket.engine}」")
        request = IngestRequest(
            workspace_id=ticket.workspace_id,
            write_mode=ticket.write_mode,
            skip_empty=ticket.skip_empty,
            soft_delete_column=ticket.soft_delete_column,
            cursor_column=ticket.cursor_column,
            definitions=ticket.definitions,
            engine_columns=ticket.engine_columns,
            rows=rows,
            actor_user_id=ticket.owner_user_id,
            recover_legacy_cursor=bool(ticket.run_params.get("recover_legacy_cursor")),
            cursor_since=ticket.run_params.get("cursor_since") or None,
        )
        async with (
            LakeIngest.stage(ticket.baseline, request) as staged,
            AsyncSessionLocal.begin() as db,
        ):
            completion = await TaskService(db).complete_run(
                ticket, staged, meta, file_ids, invocation_id
            )
    except asyncio.CancelledError:
        await asyncio.shield(_fail(ticket, "执行进程退出，本次执行已中断", invocation_id))
        raise
    except Exception as exc:  # noqa: BLE001  引擎或事务失败均需独立收尾，异常文本不能直接写日志
        message = _error_text(exc)
        if not isinstance(exc, (AgentException, PipelineRunError)):
            # 驱动异常文本可能带有 SQL 绑定参数、业务数据或租约令牌，只保留脱敏消息和调用栈。
            logger.error(
                "数据任务执行异常，任务=%s，运行=%s，异常=%s，原因=%s\n%s",
                ticket.task_id,
                ticket.run_id,
                type(exc).__name__,
                message,
                "".join(traceback.format_tb(exc.__traceback__)),
                extra={"task_id": str(ticket.task_id), "run_id": str(ticket.run_id)},
            )
        await _fail(ticket, message, invocation_id)
        return "failed"
    if completion.object_keys:
        await asset_actions.delete_objects(completion.object_keys)
    if completion.status == "superseded" and invocation_id is not None:
        await _abandon_uploads(ticket.pipeline_id, invocation_id)
    return completion.status


async def _abandon_uploads(pipeline_id: UUID, invocation_id: str) -> None:
    async with AsyncSessionLocal.begin() as db:
        keys = await FileAssetService(db).abandon(pipeline_id, invocation_id)
    await asset_actions.delete_objects(keys)


async def _fail(ticket: RunTicket, error: str, invocation_id: str | None) -> None:
    # 失败记录提交异常时向队列报告。若重投仍见有效租约，最终由租约对账收口。
    async with AsyncSessionLocal.begin() as db:
        await TaskService(db).fail_run(ticket, error[:4000])
    if invocation_id is not None:
        await _abandon_uploads(ticket.pipeline_id, invocation_id)


async def process_task_message(payload: dict[str, Any]) -> None:
    """领取和建档共同提交，只有成功领取的新触发才会执行引擎。"""
    if (
        "trigger_id" not in payload
        and "schedule_version" not in payload
        and isinstance(payload.get("dispatched_at"), str)
    ):
        # 升级前已发布的消息以原派发时间去重，只能匹配迁移时的首版计划。
        payload = {
            **payload,
            "trigger_id": f"legacy:{payload['dispatched_at']}",
            "schedule_version": 1,
        }
    try:
        trigger = TaskTrigger.model_validate(payload)
    except ValidationError:
        logger.error("数据任务消息格式无效，已丢弃")
        return
    async with AsyncSessionLocal.begin() as db:
        ticket = await TaskService(db).begin_run(trigger)
    if isinstance(ticket, RunPrecheck):
        logger.info(
            "数据任务未启动，任务=%s，状态=%s",
            trigger.task_id,
            ticket.status,
            extra={"task_id": str(trigger.task_id), "trigger_id": trigger.trigger_id},
        )
        return
    await execute_ticket(ticket)


async def run_executor() -> int:
    """执行进程主循环：没配置 NATS 返回 1；收到 SIGTERM / SIGINT 后停止拉取，在途执行最多等 25 秒。"""
    if not task_queue.task_queue_configured():
        logger.error("执行进程需要 AGENTOS_NATS_URL（JetStream 消息通道），请先配置后再启动")
        return 1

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
                handler=process_task_message,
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
