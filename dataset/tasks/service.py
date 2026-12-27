"""数据任务池的数据层（docs/data-integration-design.html「D4 数据任务池」，照参考 pipeline_tasks）。

任务的增删改查与校验、统计、执行记录与审计；执行进程用的租约领取、运行开始、成功收尾、失败收尾与
对账也在这里。Cron 表达式的解析和下次执行时间在动作层（依赖 APScheduler），这里只做非空与段数检查。
"""

import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, time, timedelta
from typing import Any
from uuid import UUID
from zoneinfo import ZoneInfo

from sqlalchemy import or_
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from core.json_types import is_json_object
from dataset.assets.service import FileAssetService
from dataset.models import PipelineRecord, PipelineRunRecord, PipelineTaskRecord
from dataset.pipeline import contract
from dataset.repository import DatasetRepository
from dataset.rows import parse_primary_key
from dataset.service import dataset_error, public_review_status, utc_now
from dataset.tasks.ingest import (
    IngestBaseline,
    IngestOutcome,
    LakeIngest,
    StagedIngest,
    max_watermark,
)
from dataset.tasks.repository import TaskRepository, escape_like
from dataset.tasks.schemas import (
    ContractColumn,
    LakeImpactSummary,
    PipelineOption,
    PipelineOptions,
    PipelineTaskCreate,
    PipelineTaskItem,
    PipelineTaskPage,
    PipelineTaskUpdate,
    RecentTaskRun,
    RunAudit,
    RunAuditOutput,
    RunAuditPipeline,
    SelectableContract,
    SelectableCurated,
    SelectablePipeline,
    SelectablePipelines,
    TaskDeleteResult,
    TaskRunItem,
    TaskRunPage,
    TaskStats,
    TaskTrendDay,
    TaskTrigger,
)
from datasource import service as datasource_service
from datasource.service import SourceConnection

LEASE = timedelta(hours=6)
RECENT_RUNS = 30
DEFAULT_MAX_ROWS_PER_RUN = 10_000
_SHANGHAI = ZoneInfo("Asia/Shanghai")
_NOT_FOUND = "数据任务不存在"
STALE_TASK_ERROR = "执行中断（进程退出），租约过期后由对账器收口"
STALE_RUN_ERROR = "执行中断（进程退出），由对账器收口"
SUPERSEDED_ERROR = "执行租约已被接管或任务已删除，本次结果未入湖"


@dataclass(frozen=True)
class ScheduleSpec:
    task_id: UUID
    workspace_id: UUID
    schedule_type: str
    cron_expression: str
    interval_seconds: int
    schedule_version: int


@dataclass(frozen=True)
class RunPrecheck:
    """前置检查没过：failed 记失败，skipped 是定时触发时流水线已停用，superseded 是租约已丢。"""

    status: str
    error: str
    run_id: UUID | None = None


@dataclass(frozen=True)
class RunTicket:
    """执行进程跑引擎、入湖所需的全部快照。"""

    workspace_id: UUID
    task_id: UUID
    token: str = field(repr=False)
    run_id: UUID
    pipeline_id: UUID
    pipeline_name: str
    engine: str
    definition: dict[str, Any]
    trigger_type: str
    full_refresh: bool
    write_mode: str
    skip_empty: bool
    soft_delete_column: str
    cursor_column: str
    run_params: dict[str, Any]
    definitions: tuple[dict[str, Any], ...]
    engine_columns: tuple[str, ...]
    owner_user_id: UUID | None
    triggered_by_user_id: UUID | None
    pipeline_version: int
    schedule_version: int
    baseline: IngestBaseline
    source: SourceConnection | None = field(repr=False)
    source_version: int | None
    max_rows_per_run: int | None = None
    cursor_key: tuple[str, ...] | None = None


@dataclass(frozen=True)
class RunCompletion:
    status: str
    object_keys: tuple[str, ...]
    rows_out: int = 0


def _impact_summary(stats: Mapping[str, Any] | None) -> LakeImpactSummary | None:
    impact = (stats or {}).get("lake_impact")
    if not is_json_object(impact):
        return None
    try:
        return LakeImpactSummary(
            added=int(impact.get("added") or 0),
            updated=int(impact.get("updated") or 0),
            deleted=int(impact.get("deleted") or 0),
        )
    except TypeError, ValueError:
        return None


def _int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except TypeError, ValueError:
        return default


def _names(tasks: Sequence[PipelineTaskRecord]) -> str:
    names = "、".join(item.name for item in tasks[:3])
    return names + ("…" if len(tasks) > 3 else "")


def _cursor_error(
    cursor: str,
    definitions: Sequence[Mapping[str, Any]],
    write_mode: str,
    engine: str,
    *,
    max_rows_per_run: int | None = None,
    full_refresh: bool = False,
) -> str | None:
    """保存和执行共用校验，防止历史任务用增量结果覆盖已有数据。"""
    if max_rows_per_run is not None:
        if engine != "sql" or not cursor:
            return "每次任务最大同步条数仅适用于已设置增量字段的 SQL 任务。"
        if write_mode == "overwrite":
            return "全量覆盖必须读取完整快照，请清空每次任务最大同步条数。"
        if not contract.primary_keys(definitions):
            return "按条数分次同步需要流水线声明主键，以便在相同水位下准确续读。"
    if not cursor:
        return None
    types = {item["field_key"]: item["field_type"] for item in definitions}
    if cursor not in types:
        return f"增量游标列「{cursor}」不在流水线发布契约中"
    if write_mode == "overwrite" and not full_refresh:
        return (
            "增量读取不能使用「全量覆盖」，否则会删除本批未返回的历史数据。"
            "请清空增量水位字段或更换入库策略。"
        )
    if types[cursor] not in {"integer", "float", "timestamp", "string"}:
        return f"增量游标列「{cursor}」必须是数值、时间或文本。"
    if (
        engine == "sql"
        and write_mode == "append"
        and types[cursor] == "timestamp"
        and not contract.primary_keys(definitions)
    ):
        return "无主键的普通追加无法区分相同时间戳下的旧行和新增行，请声明主键或使用追加去重。"
    return None


async def pipeline_task_refs(db: AsyncSession, pipeline_id: UUID) -> list[PipelineTaskRecord]:
    """引用该流水线的任务（不区分是否启用），流水线归档、启停前检查用。"""
    return await TaskRepository(db).by_pipeline(pipeline_id)


def archive_blocked_message(tasks: Sequence[PipelineTaskRecord]) -> str:
    return (
        f"流水线已被 {len(tasks)} 个调度任务引用（{_names(tasks)}），"
        "请先在数据任务池删除或改绑这些任务。"
    )


def enable_blocked_message(name: str, tasks: Sequence[PipelineTaskRecord]) -> str:
    return (
        f"流水线「{name}」已被 {len(tasks)} 个数据任务关联（{_names(tasks)}），"
        "为避免影响任务调度，不允许更改启用状态。请先在数据任务池删除或改绑这些任务，解除关联后再操作。"
    )


async def task_counts(db: AsyncSession, pipeline_ids: Sequence[UUID]) -> dict[UUID, int]:
    return await TaskRepository(db).counts_by_pipeline(pipeline_ids)


class TaskService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = TaskRepository(db)
        self.datasets = DatasetRepository(db)

    async def producer_runs_by_version(
        self, workspace_id: UUID, version_ids: Sequence[UUID]
    ) -> dict[UUID, tuple[UUID | None, UUID]]:
        """由任务域提供版本生产者溯源，避免数据集域直接查询运行表。"""
        return await self.repo.producer_runs_by_version(workspace_id, version_ids)

    # -------------------------------------------------------------- 查找与视图

    async def get(
        self, workspace_id: UUID, task_id: UUID, *, for_update: bool = False
    ) -> PipelineTaskRecord:
        task = await self.repo.get(workspace_id, task_id, for_update=for_update)
        if task is None:
            raise dataset_error("task_not_found", _NOT_FOUND, {"task_id": task_id})
        return task

    async def _items(self, tasks: Sequence[PipelineTaskRecord]) -> list[PipelineTaskItem]:
        pipelines = await self.repo.pipelines([item.pipeline_id for item in tasks])
        latest = await self.repo.latest_runs([item.id for item in tasks])
        return [
            self._item(task, pipelines.get(task.pipeline_id), latest.get(task.id)) for task in tasks
        ]

    def _item(
        self,
        task: PipelineTaskRecord,
        pipeline: PipelineRecord | None,
        last_run: PipelineRunRecord | None,
    ) -> PipelineTaskItem:
        return PipelineTaskItem(
            id=task.id,
            name=task.name,
            description=task.description or "",
            pipeline_id=task.pipeline_id,
            write_mode=task.write_mode,
            primary_key=task.primary_key or "",
            soft_delete_column=task.soft_delete_column or "",
            skip_empty=bool(task.skip_empty),
            cursor_column=task.cursor_column or "",
            max_rows_per_run=task.max_rows_per_run,
            last_cursor_value=task.last_cursor_value or "",
            schedule_type=task.schedule_type,
            cron_expression=task.cron_expression or "",
            interval_seconds=task.interval_seconds or 0,
            enabled=bool(task.enabled),
            status=task.status,
            lease_expires_at=task.lease_expires_at,
            last_run_at=task.last_run_at,
            last_rows=task.last_rows or 0,
            last_error=task.last_error or "",
            created_by_user_id=task.created_by_user_id,
            created_at=task.created_at,
            updated_at=task.updated_at,
            pipeline_name=pipeline.name if pipeline is not None else "(已删除)",
            pipeline_engine=pipeline.engine if pipeline is not None else None,
            pipeline_status=(pipeline.status or "draft") if pipeline is not None else "deleted",
            pipeline_enabled=bool(pipeline.enabled) if pipeline is not None else False,
            pipeline_version=(pipeline.version or 1) if pipeline is not None else None,
            last_impact=_impact_summary(last_run.stats) if last_run is not None else None,
        )

    async def item(self, workspace_id: UUID, task_id: UUID) -> PipelineTaskItem:
        return (await self._items([await self.get(workspace_id, task_id)]))[0]

    async def page(
        self,
        workspace_id: UUID,
        *,
        search: str,
        status: str,
        enabled: bool | None,
        pipeline_id: UUID | None,
        page: int,
        page_size: int,
    ) -> PipelineTaskPage:
        tasks, total = await self.repo.page(
            workspace_id,
            search=search,
            status=status,
            enabled=enabled,
            pipeline_id=pipeline_id,
            offset=(page - 1) * page_size,
            limit=page_size,
        )
        return PipelineTaskPage(
            total=total, items=await self._items(tasks), page=page, page_size=page_size
        )

    # -------------------------------------------------------------- 统计与候选

    async def stats(self, workspace_id: UUID) -> TaskStats:
        """任务按状态计数；运行只统计任务触发的，「今天」按上海时区自然日（同参考）。"""
        tasks = await self.repo.all_in_workspace(workspace_id)
        counts = {name: 0 for name in ("running", "success", "idle", "failed")}
        for task in tasks:
            counts[task.status] = counts.get(task.status, 0) + 1
        today = utc_now().astimezone(_SHANGHAI).date()
        start_today = datetime.combine(today, time.min, tzinfo=_SHANGHAI)
        today_runs, today_errors = await self.repo.run_counts(workspace_id, start_today)
        total_runs, total_errors = await self.repo.run_counts(workspace_id, None)
        days = {(today - timedelta(days=offset)).isoformat(): [0, 0] for offset in range(6, -1, -1)}
        for created_at, status in await self.repo.run_days(
            workspace_id, start_today - timedelta(days=6)
        ):
            key = created_at.astimezone(_SHANGHAI).date().isoformat()
            if key in days:
                days[key][0] += 1
                days[key][1] += 1 if status == "failed" else 0
        rows, _ = await self.repo.run_page(self.repo.task_runs(workspace_id), 0, RECENT_RUNS)
        recent = [
            RecentTaskRun(
                id=run.id,
                task_id=task.id,
                task_name=task.name,
                pipeline_name=pipeline.name if pipeline is not None else "(流水线已删除)",
                status=run.status,
                trigger_type=str(
                    (run.stats or {}).get("trigger_type") or run.trigger_type or "manual"
                ),
                started_at=run.started_at or run.created_at,
                finished_at=run.finished_at,
                rows_out=_int((run.stats or {}).get("rows_out")),
                lake_impact=_impact_summary(run.stats),
                error_message=run.error_log or "",
            )
            for run, task, pipeline in rows
        ]
        return TaskStats(
            total=len(tasks),
            running=counts["running"],
            success=counts["success"],
            idle=counts["idle"],
            failed=counts["failed"],
            enabled=sum(1 for task in tasks if task.enabled),
            today_runs=today_runs,
            today_errors=today_errors,
            total_runs=total_runs,
            total_errors=total_errors,
            trend_7d=[
                TaskTrendDay(date=key, runs=value[0], errors=value[1])
                for key, value in days.items()
            ],
            recent_runs=recent,
        )

    async def pipeline_options(self, workspace_id: UUID) -> PipelineOptions:
        counts: dict[UUID, int] = {}
        for task in await self.repo.all_in_workspace(workspace_id):
            counts[task.pipeline_id] = counts.get(task.pipeline_id, 0) + 1
        pipelines = await self.repo.pipelines(list(counts))
        items = [
            PipelineOption(
                id=pipeline_id,
                name=pipelines[pipeline_id].name if pipeline_id in pipelines else "(流水线已删除)",
                task_count=count,
            )
            for pipeline_id, count in counts.items()
        ]
        items.sort(key=lambda item: (item.name, item.id))
        return PipelineOptions(items=items)

    async def selectable(self, workspace_id: UUID) -> SelectablePipelines:
        """已发布且启用的流水线；既没有契约也没有产出数据的跳过（同参考 selection_service）。"""
        items: list[SelectablePipeline] = []
        for pipeline in await self.repo.selectable_pipelines(workspace_id):
            definitions = contract.normalize_definitions(pipeline.column_definitions)
            pipeline_contract = (
                SelectableContract(
                    primary_key=",".join(contract.primary_keys(definitions)),
                    columns=[
                        ContractColumn(
                            name=item["field_key"],
                            type=item["field_type"],
                            field_name=item["field_name"],
                            is_primary_key=item["is_primary_key"],
                            nullable=item["nullable"],
                        )
                        for item in definitions
                    ],
                )
                if definitions
                else None
            )
            curated: list[SelectableCurated] = []
            for dataset in await self.datasets.curated_by_producer(workspace_id, pipeline.id):
                latest = (
                    await self.datasets.version(dataset.id, dataset.latest_version_id)
                    if dataset.latest_version_id
                    else None
                )
                if latest is None or latest.rowcount <= 0:
                    continue
                curated.append(
                    SelectableCurated(
                        id=dataset.id,
                        name=dataset.name,
                        rowcount=latest.rowcount,
                        version_no=latest.version_no,
                        primary_key=dataset.primary_key or "",
                        review_status=public_review_status(latest.review_status),
                        columns=[
                            {"name": str(item["name"]), "type": str(item.get("type") or "string")}
                            for item in dataset.columns or []
                        ],
                    )
                )
            if pipeline_contract is None and not curated:
                continue
            items.append(
                SelectablePipeline(
                    id=pipeline.id,
                    name=pipeline.name,
                    engine=pipeline.engine,
                    version=pipeline.version or 1,
                    domain=pipeline.domain or "通用",
                    status=pipeline.status,
                    total_rows=sum(item.rowcount for item in curated),
                    contract=pipeline_contract,
                    curated_datasets=curated,
                    updated_at=pipeline.updated_at,
                )
            )
        items.sort(
            key=lambda item: item.updated_at.isoformat() if item.updated_at else "", reverse=True
        )
        return SelectablePipelines(items=items, total=len(items))

    # -------------------------------------------------------------- 新建、修改、删除、启停

    async def _validate(
        self,
        workspace_id: UUID,
        values: Mapping[str, Any],
        *,
        existing: PipelineTaskRecord | None,
        check_primary_key: bool,
    ) -> tuple[PipelineRecord, list[str]]:
        """校验顺序与文案照参考 validation_service；Cron 能否解析由动作层先查。"""

        def fail(message: str) -> Exception:
            return dataset_error("validation_failed", message)

        pipeline_id = values.get("pipeline_id")
        if not pipeline_id:
            raise fail("必须选择要调度的流水线")
        pipeline = await self.repo.pipeline(workspace_id, pipeline_id)
        if pipeline is None:
            raise fail("所选流水线不存在")
        if (pipeline.status or "draft") != "published":
            raise fail(
                f"流水线「{pipeline.name}」尚未发布，任务只能调度已发布的流水线。请先在流水线编辑向导中完成发布。"
            )
        rebinding = existing is None or existing.pipeline_id != pipeline.id
        if rebinding and pipeline.enabled is False:
            raise fail(
                f"流水线「{pipeline.name}」未启用，任务只能挂接已启用的流水线。请先在流水线列表打开启用开关。"
            )
        definitions = contract.normalize_definitions(pipeline.column_definitions)
        keys = contract.primary_keys(definitions)
        fields = {item["field_key"] for item in definitions}
        requested = parse_primary_key(values.get("primary_key"))
        if check_primary_key and requested and requested != keys:
            raise fail(
                "数据任务不再定义主键；主键必须来自已发布流水线的数据契约"
                + (f"（当前契约：{','.join(keys)}）" if keys else "（当前流水线未声明主键）")
            )
        if values.get("write_mode") == "upsert" and not keys:
            raise fail("「主键合并」要求流水线在发布契约中声明主键；请返回流水线补齐契约后重新发布")
        soft = str(values.get("soft_delete_column") or "").strip()
        if soft and soft not in fields:
            raise fail(f"软删除列「{soft}」不在流水线发布契约中")
        cursor = str(values.get("cursor_column") or "").strip()
        error = _cursor_error(
            cursor,
            definitions,
            values["write_mode"],
            pipeline.engine,
            max_rows_per_run=values.get("max_rows_per_run"),
        )
        if error:
            raise fail(error)
        schedule = values.get("schedule_type") or "MANUAL"
        if schedule == "CRON":
            expression = str(values.get("cron_expression") or "").strip()
            if not expression:
                raise fail("CRON 调度必须填写 cron 表达式")
            if len(expression.split()) != 5:
                raise fail("cron 表达式须为 5 段格式：分 时 日 月 周")
        if schedule == "INTERVAL":
            interval = values.get("interval_seconds")
            if not interval or int(interval) < 10:
                raise fail("固定间隔调度的间隔必须 ≥ 10 秒")
        return pipeline, keys

    async def create(
        self, workspace_id: UUID, user_id: UUID, body: PipelineTaskCreate
    ) -> PipelineTaskItem:
        values = body.model_dump()
        pipeline, keys = await self._validate(
            workspace_id, values, existing=None, check_primary_key=True
        )
        cursor = (body.cursor_column or "").strip()
        limit = body.max_rows_per_run
        if (
            "max_rows_per_run" not in body.model_fields_set
            and pipeline.engine == "sql"
            and cursor
            and keys
        ):
            limit = DEFAULT_MAX_ROWS_PER_RUN
        task = await self.repo.add(
            PipelineTaskRecord(
                workspace_id=workspace_id,
                pipeline_id=pipeline.id,
                name=body.name,
                description=body.description,
                write_mode=body.write_mode,
                primary_key=",".join(keys),
                soft_delete_column=(body.soft_delete_column or "").strip(),
                skip_empty=body.skip_empty,
                cursor_column=cursor,
                max_rows_per_run=limit,
                last_cursor_value="",
                schedule_type=body.schedule_type,
                cron_expression=(body.cron_expression or "").strip(),
                interval_seconds=body.interval_seconds or 0,
                enabled=body.enabled,
                status="idle",
                created_by_user_id=user_id,
            )
        )
        return (await self._items([task]))[0]

    async def update(
        self, workspace_id: UUID, task_id: UUID, body: PipelineTaskUpdate
    ) -> PipelineTaskItem:
        task = await self.get(workspace_id, task_id, for_update=True)
        # 显式 null 用来取消上限，省略该字段的旧客户端不会改变此设置。
        fields = {
            name
            for name in body.model_fields_set
            if name == "max_rows_per_run" or getattr(body, name) is not None
        }
        current = {
            "pipeline_id": task.pipeline_id,
            "write_mode": task.write_mode,
            "enabled": task.enabled,
            "skip_empty": task.skip_empty,
            "soft_delete_column": task.soft_delete_column,
            "cursor_column": task.cursor_column,
            "max_rows_per_run": task.max_rows_per_run,
            "schedule_type": task.schedule_type,
            "cron_expression": task.cron_expression,
            "interval_seconds": task.interval_seconds,
        }
        values = {**current, **{name: getattr(body, name) for name in fields}}
        pipeline, keys = await self._validate(
            workspace_id, values, existing=task, check_primary_key="primary_key" in fields
        )
        # 改绑后即使游标同名，两个来源的水位也不能复用。
        cursor = str(values.get("cursor_column") or "").strip()
        source_changed = task.pipeline_id != pipeline.id or cursor != (task.cursor_column or "")
        if source_changed:
            task.last_cursor_value = ""
        if source_changed or values["max_rows_per_run"] is None:
            task.cursor_key = None
        for name in fields - {"primary_key", "pipeline_id", "cursor_column"}:
            value = getattr(body, name)
            if name in ("soft_delete_column", "cron_expression"):
                value = str(value).strip()
            setattr(task, name, value)
        task.cursor_column = cursor
        task.primary_key = ",".join(keys)
        task.pipeline_id = pipeline.id
        # 只有实际执行配置变化才使旧消息失效，完整表单重提和修改描述不影响在途任务。
        if any(getattr(task, name) != old for name, old in current.items()):
            task.schedule_version += 1
        task.updated_at = utc_now()
        await self.db.flush()
        return (await self._items([task]))[0]

    async def delete(self, workspace_id: UUID, task_id: UUID) -> TaskDeleteResult:
        """软删任务并把它的运行记录与任务解绑（同参考外键 SET NULL），流水线与已入湖数据不受影响。"""
        previous_token = (await self.get(workspace_id, task_id)).execution_token
        running = await self.repo.unfinished_runs(task_id)
        task = await self.get(workspace_id, task_id, for_update=True)
        if task.execution_token and task.execution_token != previous_token:
            raise dataset_error("conflict", "删除期间任务已开始新一轮执行，请重试")
        now = utc_now()
        for run in running:
            run.status = "failed"
            run.error_log = SUPERSEDED_ERROR
            run.finished_at = now
        await self.repo.detach_runs(task.id)
        task.is_deleted = True
        task.deleted_at = now
        task.execution_token = None
        task.lease_expires_at = None
        await self.db.flush()
        return TaskDeleteResult(status="ok")

    async def toggle(self, workspace_id: UUID, task_id: UUID, enabled: bool) -> PipelineTaskItem:
        task = await self.get(workspace_id, task_id, for_update=True)
        if enabled:
            pipeline = await self.repo.pipeline(workspace_id, task.pipeline_id)
            if pipeline is None or pipeline.status != "published" or pipeline.enabled is False:
                raise dataset_error("conflict", "关联流水线未发布或已停用，不能启用该调度任务")
        if task.enabled != enabled:
            task.schedule_version += 1
        task.enabled = enabled
        task.updated_at = utc_now()
        await self.db.flush()
        return (await self._items([task]))[0]

    async def check_trigger(
        self, workspace_id: UUID, task_id: UUID, trigger_id: str, full_refresh: bool
    ) -> int | None:
        """同一操作者重试已受理的请求时不再重复派发。"""
        task = await self.get(workspace_id, task_id)
        existing = await self.repo.run_for_trigger(task.id, trigger_id)
        if existing is not None:
            snapshot = existing.stats.get("config_snapshot") or {}
            if bool(snapshot.get("full_refresh")) != full_refresh:
                raise dataset_error("conflict", "同一操作标识不能更改全量刷新选项")
            return None
        if task.execution_token and task.lease_expires_at and task.lease_expires_at > utc_now():
            raise dataset_error("conflict", "任务正在执行中，请稍后再试")
        return task.schedule_version

    # -------------------------------------------------------------- 调度

    @staticmethod
    def _spec(task: PipelineTaskRecord) -> ScheduleSpec:
        return ScheduleSpec(
            task_id=task.id,
            workspace_id=task.workspace_id,
            schedule_type=task.schedule_type,
            cron_expression=task.cron_expression or "",
            interval_seconds=task.interval_seconds or 0,
            schedule_version=task.schedule_version,
        )

    async def schedulable(self) -> list[ScheduleSpec]:
        return [self._spec(task) for task in await self.repo.schedulable()]

    async def schedule_spec(self, task_id: UUID) -> ScheduleSpec | None:
        """单个任务当前的调度配置；已删除、停用或手动触发时为 None（调度器据此移除 job）。"""
        task = await self.repo.get(None, task_id)
        if task is None or not task.enabled or task.schedule_type not in ("CRON", "INTERVAL"):
            return None
        return self._spec(task)

    # -------------------------------------------------------------- 执行（执行进程调用）

    async def begin_run(self, trigger: TaskTrigger) -> RunTicket | RunPrecheck:
        """一次短事务完成去重、接管、领取租约、运行建档及快照检查。"""
        workspace_id, task_id = trigger.workspace_id, trigger.task_id
        current = await self.repo.get(workspace_id, task_id)
        now = utc_now()
        if current is None or (
            current.execution_token and current.lease_expires_at and current.lease_expires_at > now
        ):
            return RunPrecheck(status="skipped", error="任务已删除或正在执行")

        # 接管与收尾都先锁运行再锁任务。等待并发认领提交后，SQL 会重新判断有效租约。
        expired = []
        if current.status == "running":
            expired = await self.repo.unfinished_runs(task_id)
        task = await self.repo.claimable(workspace_id, task_id, now)
        if task is None:
            return RunPrecheck(status="skipped", error="任务已删除或正在执行")
        if trigger.schedule_version != task.schedule_version:
            return RunPrecheck(status="skipped", error="任务派发后配置已变更")
        if trigger.trigger_type == "scheduled" and (
            not task.enabled or task.schedule_type not in ("CRON", "INTERVAL")
        ):
            return RunPrecheck(status="skipped", error="定时任务已停用")

        existing = await self.repo.run_for_trigger(task_id, trigger.trigger_id)
        if existing is not None:
            if existing.status in ("pending", "running"):
                self._release(task, "failed", error=STALE_TASK_ERROR)
                existing.status = "failed"
                existing.error_log = STALE_RUN_ERROR
                existing.finished_at = now
            return RunPrecheck(status="skipped", error="触发已处理", run_id=existing.id)
        if task.last_run_at and trigger.dispatched_at <= task.last_run_at:
            return RunPrecheck(status="skipped", error="上次执行期间积压的触发已跳过")

        for run in expired:
            run.status = "failed"
            run.error_log = STALE_RUN_ERROR
            run.finished_at = now
        task.status = "running"
        task.execution_token = str(uuid.uuid4())
        task.lease_expires_at = now + LEASE
        task.last_error = ""
        task.updated_at = now
        return await self._prepare_run(task, trigger)

    @staticmethod
    def _release(
        task: PipelineTaskRecord,
        status: str,
        *,
        rows: int = 0,
        error: str = "",
        cursor: str | None = None,
    ) -> None:
        now = utc_now()
        task.status = status
        task.execution_token = None
        task.lease_expires_at = None
        task.last_run_at = now
        task.last_rows = rows
        task.last_error = error
        if cursor is not None:
            task.last_cursor_value = cursor
        task.updated_at = now

    async def _prepare_run(
        self, task: PipelineTaskRecord, trigger: TaskTrigger
    ) -> RunTicket | RunPrecheck:
        """校验发布快照和运行条件，记录本次执行读取的目标版本。"""
        workspace_id = trigger.workspace_id
        trigger_type = trigger.trigger_type
        full_refresh = trigger.full_refresh
        pipeline = await self.repo.pipeline(workspace_id, task.pipeline_id)
        error: str | None = None
        skipped = False
        if pipeline is None:
            error = "关联的流水线不存在，可能已被删除"
        elif (pipeline.status or "draft") != "published":
            error = f"流水线「{pipeline.name}」当前状态为未发布，任务只能触发已发布的流水线"
        elif pipeline.enabled is False:
            skipped = trigger_type == "scheduled"
            error = (
                f"流水线「{pipeline.name}」已停用，本次调度已跳过（启用后自动恢复）"
                if skipped
                else f"流水线「{pipeline.name}」已停用，请在流水线列表打开启用开关后再调度"
            )
        definitions = (
            contract.normalize_definitions(pipeline.column_definitions)
            if pipeline is not None
            else []
        )
        keys = contract.primary_keys(definitions)
        if error is None and task.write_mode == "upsert" and not keys:
            error = "主键合并无法执行：关联流水线的已发布数据契约没有主键"
        cursor = (task.cursor_column or "").strip()
        if error is None and pipeline is not None:
            error = _cursor_error(
                cursor,
                definitions,
                task.write_mode,
                pipeline.engine,
                max_rows_per_run=task.max_rows_per_run,
                full_refresh=full_refresh,
            )
        if error is not None or pipeline is None:
            self._release(task, "idle" if skipped else "failed", error=error or "")
            await self.db.flush()
            return RunPrecheck(status="skipped" if skipped else "failed", error=error or "")
        run_params: dict[str, Any] = {
            "cursor_column": cursor,
            "cursor_since": "" if full_refresh else (task.last_cursor_value or ""),
            "full_refresh": full_refresh,
        }
        if task.max_rows_per_run is not None:
            run_params["max_rows_per_run"] = task.max_rows_per_run
        if pipeline.engine == "sql" and cursor and run_params["cursor_since"]:
            previous = await self.repo.last_watermark_stats(task.id, pipeline.id)
            if (
                previous
                and (previous.get("run_params") or {}).get("cursor_column") == cursor
                and not (previous.get("sql_execution") or {}).get("source_ordered")
            ):
                # 旧执行器没有下推水位，且把数值按字符串取最大。旧 LIMIT 返回的行
                # 未必是最小的连续一段，需要核对完整来源后才能安全续读。
                if not keys and task.write_mode == "append":
                    error = "旧版增量水位需要重读核对，无主键的追加无法识别旧行，请改用追加去重。"
                    self._release(task, "failed", error=error)
                    await self.db.flush()
                    return RunPrecheck(status="failed", error=error)
                run_params["recover_legacy_cursor"] = True
                run_params["cursor_since"] = ""
            elif (
                previous
                and (previous.get("run_params") or {}).get("recover_legacy_cursor")
                and (previous.get("sql_execution") or {}).get("has_more")
            ):
                # 旧任务的一次历史核对可能跨多轮，剩余页仍要跳过完全相同的旧行。
                run_params["recover_legacy_cursor"] = True
        version = pipeline.version or 1
        stats: dict[str, Any] = {
            "triggered_by": f"task:{task.id}",
            "trigger_type": trigger_type,
            "triggered_by_user_id": (
                str(trigger.triggered_by_user_id) if trigger.triggered_by_user_id else None
            ),
            "config_snapshot": {
                "task_name": task.name,
                "pipeline_id": str(pipeline.id),
                "pipeline_name": pipeline.name,
                "pipeline_version": version,
                "write_mode": task.write_mode,
                "primary_key": ",".join(keys),
                "primary_key_source": "pipeline_contract",
                "soft_delete_column": task.soft_delete_column or "",
                "skip_empty": bool(task.skip_empty),
                "cursor_column": cursor,
                "max_rows_per_run": task.max_rows_per_run,
                "full_refresh": full_refresh,
                "schedule_type": task.schedule_type,
                "schedule_version": task.schedule_version,
                "cron_expression": task.cron_expression or "",
                "interval_seconds": task.interval_seconds or 0,
            },
            "pipeline_version": version,
        }
        if cursor:
            stats["run_params"] = run_params
        now = utc_now()
        run = await self.repo.add(
            PipelineRunRecord(
                pipeline_id=pipeline.id,
                task_id=task.id,
                status="running",
                trigger_type=trigger_type,
                trigger_id=trigger.trigger_id,
                started_at=now,
                stats=stats,
            )
        )
        definition = dict(pipeline.definition or {})
        source = None
        source_version = None
        try:
            snapshot = await self.repo.snapshot(pipeline.id, version)
            if snapshot is None:
                raise dataset_error("conflict", f"Pipeline v{version} 缺少发布快照，拒绝执行")
            if dict(snapshot.definition or {}) != definition or list(
                snapshot.column_definitions or []
            ) != list(pipeline.column_definitions or []):
                raise dataset_error("conflict", "流水线与发布快照不一致，已拒绝本次执行")
            baseline = await LakeIngest(self.db).baseline(pipeline)
            if pipeline.engine == "sql":
                if trigger_type == "manual" and trigger.triggered_by_user_id is None:
                    raise dataset_error("conflict", "无法确认手动触发人，请重新触发任务")
                sql = definition.get("sql") or {}
                source, source_version = await datasource_service.task_source(
                    self.db,
                    workspace_id,
                    task.created_by_user_id,
                    trigger.triggered_by_user_id,
                    sql,
                )
        except AgentException as exc:
            run.status = "failed"
            run.error_log = exc.message
            run.finished_at = utc_now()
            self._release(task, "failed", error=exc.message)
            await self._mark_failed_pipeline(task, run, version, exc.message)
            await self.db.flush()
            return RunPrecheck(status="failed", error=exc.message, run_id=run.id)

        run.stats["baseline_dataset_id"] = str(baseline.dataset_id) if baseline.dataset_id else None
        run.stats["baseline_version_id"] = str(baseline.version_id) if baseline.version_id else None
        config = definition.get(pipeline.engine) or {}
        column_key = "expected_columns" if pipeline.engine == "n8n" else "output_columns"
        engine_columns = config.get(column_key) or []
        await self.db.flush()
        if task.execution_token is None:
            raise AgentException.message("数据任务尚未取得执行租约")
        return RunTicket(
            workspace_id=workspace_id,
            task_id=task.id,
            token=task.execution_token,
            run_id=run.id,
            pipeline_id=pipeline.id,
            pipeline_name=pipeline.name,
            pipeline_version=version,
            schedule_version=task.schedule_version,
            engine=pipeline.engine,
            definition=definition,
            trigger_type=trigger_type,
            full_refresh=full_refresh,
            write_mode=task.write_mode,
            skip_empty=bool(task.skip_empty),
            soft_delete_column=task.soft_delete_column or "",
            cursor_column=cursor,
            max_rows_per_run=task.max_rows_per_run,
            cursor_key=(
                tuple(task.cursor_key) if run_params["cursor_since"] and task.cursor_key else None
            ),
            run_params=run_params,
            definitions=tuple(definitions),
            engine_columns=tuple(str(item) for item in engine_columns),
            owner_user_id=task.created_by_user_id,
            triggered_by_user_id=trigger.triggered_by_user_id,
            baseline=baseline,
            source=source,
            source_version=source_version,
        )

    @staticmethod
    def _mark_pipeline(pipeline: PipelineRecord | None, status: str, error: str | None) -> None:
        if pipeline is None:
            return
        pipeline.last_run_status = status
        pipeline.last_run_at = utc_now()
        pipeline.last_run_error = error

    async def _mark_failed_pipeline(
        self, task: PipelineTaskRecord, run: PipelineRunRecord, version: int, error: str
    ) -> None:
        """流水线摘要不能阻塞失败记录和租约释放，也不能覆盖较新运行的结果。"""
        pipeline = await self.repo.pipeline(
            task.workspace_id, run.pipeline_id, for_update=True, skip_locked=True
        )
        if pipeline is None or (pipeline.version or 1) != version:
            return
        if pipeline.last_run_at and (not run.started_at or pipeline.last_run_at > run.started_at):
            return
        self._mark_pipeline(pipeline, "failed", error)

    @staticmethod
    def _check_task_config(task: PipelineTaskRecord, ticket: RunTicket) -> None:
        if not task.lease_expires_at or task.lease_expires_at <= utc_now():
            raise dataset_error("conflict", "执行租约已过期，本次结果未入湖")
        if (
            task.status != "running"
            or task.pipeline_id != ticket.pipeline_id
            or task.schedule_version != ticket.schedule_version
            or task.write_mode != ticket.write_mode
            or task.cursor_column != ticket.cursor_column
            or task.max_rows_per_run != ticket.max_rows_per_run
            or task.created_by_user_id != ticket.owner_user_id
            or (ticket.trigger_type == "scheduled" and not task.enabled)
        ):
            raise dataset_error("conflict", "取数期间任务配置已变更，本次结果未入湖")

    async def check_sql_read(self, ticket: RunTicket) -> None:
        """批次间只做短暂的无锁复核，失去租约或授权后停止继续读取。"""
        task = await self.repo.get(ticket.workspace_id, ticket.task_id)
        if task is None or task.execution_token != ticket.token:
            raise dataset_error("conflict", SUPERSEDED_ERROR)
        self._check_task_config(task, ticket)
        await datasource_service.recheck_task_source(
            self.db,
            ticket.workspace_id,
            ticket.owner_user_id,
            ticket.triggered_by_user_id,
            ticket.definition["sql"],
            expected_version=ticket.source_version,
        )

    async def complete_run(
        self,
        ticket: RunTicket,
        staged: StagedIngest,
        engine_meta: Mapping[str, Any],
        file_ids: Sequence[UUID],
        invocation_id: str | None,
    ) -> RunCompletion:
        """按运行、任务、流水线和目标的顺序锁定本次结果，复核后原子入湖。"""
        run = await self.repo.run(ticket.run_id, for_update=True)
        if run is None or run.status not in ("pending", "running"):
            return RunCompletion(status="superseded", object_keys=())
        task = await self.repo.get(ticket.workspace_id, ticket.task_id, for_update=True)
        if task is None or task.execution_token != ticket.token:
            run.status = "failed"
            run.error_log = SUPERSEDED_ERROR
            run.finished_at = utc_now()
            return RunCompletion(status="superseded", object_keys=())
        self._check_task_config(task, ticket)
        if run.task_id != task.id or run.pipeline_id != ticket.pipeline_id:
            raise dataset_error("conflict", "运行记录与当前任务不一致，本次结果未入湖")
        pipeline = await self.repo.pipeline(
            ticket.workspace_id, ticket.pipeline_id, for_update=True
        )
        if (
            pipeline is None
            or pipeline.status != "published"
            or not pipeline.enabled
            or (pipeline.version or 1) != ticket.pipeline_version
            or pipeline.engine != ticket.engine
            or pipeline.definition != ticket.definition
            or tuple(contract.normalize_definitions(pipeline.column_definitions))
            != ticket.definitions
        ):
            raise dataset_error("conflict", "取数期间流水线发布配置已变更，本次结果未入湖")
        if ticket.engine == "sql":
            await datasource_service.recheck_task_source(
                self.db,
                ticket.workspace_id,
                ticket.owner_user_id,
                ticket.triggered_by_user_id,
                ticket.definition["sql"],
                expected_version=ticket.source_version,
                for_share=True,
            )
        if ticket.max_rows_per_run is not None and staged.row_count > ticket.max_rows_per_run:
            raise dataset_error(
                "validation_failed", "取数结果超过每次任务最大同步条数，本次未入湖。"
            )
        outcome = await LakeIngest(self.db).ingest(pipeline, staged)
        keys: list[str] = []
        if invocation_id is not None:
            keys = await FileAssetService(self.db).commit_run(
                ticket.workspace_id,
                ticket.pipeline_id,
                invocation_id,
                file_ids,
                outcome.dataset_version_id,
            )
        cursor: str | None = None
        if not outcome.skipped and outcome.watermark and ticket.cursor_column:
            field_types = {item["field_key"]: item["field_type"] for item in ticket.definitions}
            if ticket.engine == "sql" and engine_meta.get("source_ordered"):
                # SQL 已按源列的实际类型和排序规则筛选、排序，不能再套用本地字符串顺序。
                cursor = outcome.watermark
            else:
                previous = None if ticket.full_refresh else task.last_cursor_value or None
                cursor = max_watermark(
                    previous, outcome.watermark, field_types[ticket.cursor_column]
                )
        elif (
            outcome.skipped
            and ticket.max_rows_per_run is not None
            and ticket.run_params.get("cursor_since")
            and (staged.row_count or ticket.run_params.get("recover_legacy_cursor"))
        ):
            # 同水位整页均无变化也完成了本页核对。记录未变的水位，防止沿用旧页的恢复标记。
            cursor = task.last_cursor_value
        if not task.lease_expires_at or task.lease_expires_at <= utc_now():
            raise dataset_error("conflict", "入湖期间执行租约已过期，本次写入已回滚")
        if ticket.max_rows_per_run is not None and (not ticket.full_refresh or cursor is not None):
            # 一页可能全是已入湖的边界行。即使无需新版本，也要续到下一页，读完后再重查边界。
            task.cursor_key = engine_meta.get("cursor_key_after")
        run.stats = self._success_stats(run.stats or {}, ticket, engine_meta, outcome, cursor)
        run.status = "success"
        run.finished_at = utc_now()
        run.dataset_version_id = outcome.dataset_version_id
        self._release(task, "success", rows=outcome.rows_out, cursor=cursor)
        self._mark_pipeline(pipeline, "success", None)
        await self.db.flush()
        return RunCompletion(status="success", object_keys=tuple(keys), rows_out=outcome.rows_out)

    @staticmethod
    def _success_stats(
        stats: Mapping[str, Any],
        ticket: RunTicket,
        engine_meta: Mapping[str, Any],
        outcome: IngestOutcome,
        cursor: str | None,
    ) -> dict[str, Any]:
        # 入湖只知道本批最大值，运行审计应记录实际写回任务的水位。
        output = dict(outcome.output)
        if "watermark_after" in output:
            output["watermark_after"] = cursor
        dataset_id = str(outcome.curated_dataset_id) if outcome.curated_dataset_id else None
        result = {
            **dict(stats),
            "engine": ticket.engine,
            f"{ticket.engine}_execution": dict(engine_meta),
            "rows_in": output.get("rows_in", outcome.rows_out),
            "rows_out": outcome.rows_out,
            "lake_rows": outcome.lake_rows or 0,
            "write_mode": ticket.write_mode,
            "gate_warnings": list(outcome.warnings) or None,
            "skipped_outputs": [output] if outcome.skipped else None,
            "curated_dataset_id": dataset_id,
            "curated_dataset_ids": [dataset_id] if dataset_id else [],
            "lake_impact": outcome.impact_summary,
            "meta": {"outputs": [output]},
        }
        if cursor is not None:
            result["watermark_after"] = cursor
        return result

    async def fail_run(self, ticket: RunTicket, error: str) -> None:
        """收尾冲突或提交结果不确定时，只能更新仍属于本次租约的非终态记录。"""
        run = await self.repo.run(ticket.run_id, for_update=True)
        if run is None or run.status not in ("pending", "running"):
            return
        task = await self.repo.get(ticket.workspace_id, ticket.task_id, for_update=True)
        run.status = "failed"
        run.finished_at = utc_now()
        if task is None or task.execution_token != ticket.token:
            run.error_log = SUPERSEDED_ERROR
            return
        run.error_log = error
        self._release(task, "failed", error=error or "执行失败")
        if (
            task.pipeline_id == ticket.pipeline_id
            and task.schedule_version == ticket.schedule_version
        ):
            await self._mark_failed_pipeline(task, run, ticket.pipeline_version, error)
        await self.db.flush()

    async def reconcile(self) -> tuple[int, int]:
        """结束租约丢失或过期的任务和运行。正在收尾的记录留给持锁方处理。"""
        now = utc_now()
        tasks = await self.repo.expired_running(now)
        for task in tasks:
            self._release(task, "failed", error=STALE_TASK_ERROR)
        await self.db.flush()
        runs = await self.repo.orphan_runs(now)
        for run in runs:
            run.status = "failed"
            run.error_log = STALE_RUN_ERROR
            run.finished_at = now
        await self.db.flush()
        return len(tasks), len(runs)

    # -------------------------------------------------------------- 执行记录

    @staticmethod
    def _run_item(
        run: PipelineRunRecord,
        task: PipelineTaskRecord | None = None,
        pipeline: PipelineRecord | None = None,
        *,
        named: bool = False,
    ) -> TaskRunItem:
        stats = run.stats or {}
        item = TaskRunItem(
            id=run.id,
            status=run.status,
            trigger_type=str(stats.get("trigger_type") or run.trigger_type or "manual"),
            created_at=run.created_at,
            started_at=run.started_at,
            finished_at=run.finished_at,
            rows_in=_int(stats.get("rows_in")),
            rows_out=_int(stats.get("rows_out")),
            has_more=(stats.get("sql_execution") or {}).get("has_more"),
            lake_rows=stats.get("lake_rows"),
            write_mode=stats.get("write_mode"),
            skipped_outputs=stats.get("skipped_outputs") or None,
            curated_dataset_ids=list(stats.get("curated_dataset_ids") or []),
            lake_impact=_impact_summary(stats),
            config_snapshot=stats.get("config_snapshot"),
            error_message=run.error_log or "",
        )
        if named:
            item.task_id = task.id if task is not None else run.task_id
            item.task_name = task.name if task is not None else None
            item.pipeline_id = run.pipeline_id
            item.pipeline_name = pipeline.name if pipeline is not None else "(流水线已删除)"
        return item

    def _filtered(
        self,
        stmt: Any,
        *,
        status: str | None,
        trigger_type: str | None,
        created_from: datetime | None,
        created_to: datetime | None,
    ) -> Any:
        if created_from is not None and created_to is not None and created_from > created_to:
            raise dataset_error("validation_failed", "开始时间不能晚于结束时间")
        if status:
            stmt = stmt.where(PipelineRunRecord.status == status)
        if trigger_type == "manual":
            stmt = stmt.where(
                or_(
                    PipelineRunRecord.trigger_type.is_(None),
                    PipelineRunRecord.trigger_type == "manual",
                )
            )
        elif trigger_type:
            stmt = stmt.where(PipelineRunRecord.trigger_type == trigger_type)
        if created_from is not None:
            stmt = stmt.where(PipelineRunRecord.created_at >= created_from)
        if created_to is not None:
            stmt = stmt.where(PipelineRunRecord.created_at <= created_to)
        return stmt

    async def histories(
        self,
        workspace_id: UUID,
        task_id: UUID | None,
        *,
        page: int,
        page_size: int,
        status: str | None,
        trigger_type: str | None,
        created_from: datetime | None,
        created_to: datetime | None,
        search: str = "",
        pipeline_id: UUID | None = None,
    ) -> TaskRunPage:
        stmt = self._filtered(
            self.repo.task_runs(workspace_id),
            status=status,
            trigger_type=trigger_type,
            created_from=created_from,
            created_to=created_to,
        )
        if task_id is not None:
            await self.get(workspace_id, task_id)
            stmt = stmt.where(PipelineRunRecord.task_id == task_id)
        if search:
            pattern = f"%{escape_like(search)}%"
            stmt = stmt.where(
                or_(
                    PipelineTaskRecord.name.ilike(pattern, escape="\\"),
                    PipelineRecord.name.ilike(pattern, escape="\\"),
                )
            )
        if pipeline_id is not None:
            stmt = stmt.where(PipelineRunRecord.pipeline_id == pipeline_id)
        rows, total = await self.repo.run_page(stmt, (page - 1) * page_size, page_size)
        return TaskRunPage(
            total=total,
            items=[
                self._run_item(run, task, pipeline, named=task_id is None)
                for run, task, pipeline in rows
            ],
            page=page,
            page_size=page_size,
        )

    async def audit(self, workspace_id: UUID, task_id: UUID, run_id: UUID) -> RunAudit:
        task = await self.repo.get(workspace_id, task_id)
        run = await self.repo.run(run_id)
        if task is None or run is None or run.task_id != task.id:
            raise dataset_error("run_not_found", "执行记录不存在")
        pipeline = await self.repo.pipeline(workspace_id, run.pipeline_id)
        stats = run.stats or {}
        names = await self.datasets.by_ids(
            workspace_id,
            [
                UUID(item["curated_dataset_id"])
                for item in (stats.get("meta") or {}).get("outputs") or []
                if is_json_object(item) and item.get("curated_dataset_id")
            ],
        )
        outputs = []
        for item in (stats.get("meta") or {}).get("outputs") or []:
            if not is_json_object(item):
                continue
            raw_id = item.get("curated_dataset_id")
            dataset_id = UUID(raw_id) if raw_id else None
            dataset = names.get(dataset_id) if dataset_id is not None else None
            outputs.append(
                RunAuditOutput(
                    curated_dataset_id=dataset_id,
                    curated_dataset_name=item.get("curated_dataset_name")
                    or (dataset.name if dataset is not None else None),
                    version_no=item.get("version_no"),
                    dataset_version_id=item.get("dataset_version_id"),
                    table_name=item.get("table_name"),
                    rows_out=_int(item.get("rows_out")),
                    lake_rows=item.get("lake_rows"),
                    primary_key=item.get("primary_key"),
                    output_columns=list(item.get("output_columns") or []),
                    output_sample=list(item.get("output_sample") or []),
                    lake_impact=item.get("lake_impact"),
                    skipped=item.get("skipped"),
                    gate_warnings=item.get("gate_warnings"),
                )
            )
        return RunAudit(
            id=run.id,
            task_id=task.id,
            status=run.status,
            trigger_type=str(stats.get("trigger_type") or run.trigger_type or "manual"),
            started_at=run.started_at,
            finished_at=run.finished_at,
            created_at=run.created_at,
            rows_in=_int(stats.get("rows_in")),
            rows_out=_int(stats.get("rows_out")),
            has_more=(stats.get("sql_execution") or {}).get("has_more"),
            lake_rows=stats.get("lake_rows"),
            write_mode=stats.get("write_mode"),
            lake_impact=_impact_summary(stats),
            config_snapshot=stats.get("config_snapshot"),
            run_params=stats.get("run_params"),
            watermark_after=stats.get("watermark_after"),
            pipeline=RunAuditPipeline(
                id=run.pipeline_id,
                name=pipeline.name if pipeline is not None else "(已删除)",
                version=pipeline.version if pipeline is not None else None,
                status=pipeline.status if pipeline is not None else "deleted",
                domain=(pipeline.domain or "通用") if pipeline is not None else "通用",
            ),
            outputs=outputs,
            error_message=run.error_log or "",
        )


# ====================================================================== 脚本


async def list_tasks(
    db: AsyncSession,
    workspace_id: UUID,
    search: str,
    status: str,
    enabled: bool | None,
    pipeline_id: UUID | None,
    page: int,
    page_size: int,
) -> PipelineTaskPage:
    return await TaskService(db).page(
        workspace_id,
        search=search,
        status=status,
        enabled=enabled,
        pipeline_id=pipeline_id,
        page=page,
        page_size=page_size,
    )


async def read_task(db: AsyncSession, workspace_id: UUID, task_id: UUID) -> PipelineTaskItem:
    return await TaskService(db).item(workspace_id, task_id)


async def read_task_stats(db: AsyncSession, workspace_id: UUID) -> TaskStats:
    return await TaskService(db).stats(workspace_id)


async def read_pipeline_options(db: AsyncSession, workspace_id: UUID) -> PipelineOptions:
    return await TaskService(db).pipeline_options(workspace_id)


async def read_selectable_pipelines(db: AsyncSession, workspace_id: UUID) -> SelectablePipelines:
    return await TaskService(db).selectable(workspace_id)


async def create_task(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, body: PipelineTaskCreate
) -> PipelineTaskItem:
    return await TaskService(db).create(workspace_id, user_id, body)


async def update_task(
    db: AsyncSession, workspace_id: UUID, task_id: UUID, body: PipelineTaskUpdate
) -> PipelineTaskItem:
    return await TaskService(db).update(workspace_id, task_id, body)


async def delete_task(db: AsyncSession, workspace_id: UUID, task_id: UUID) -> TaskDeleteResult:
    return await TaskService(db).delete(workspace_id, task_id)


async def toggle_task(
    db: AsyncSession, workspace_id: UUID, task_id: UUID, enabled: bool
) -> PipelineTaskItem:
    return await TaskService(db).toggle(workspace_id, task_id, enabled)


async def list_schedulable_tasks(db: AsyncSession) -> list[ScheduleSpec]:
    return await TaskService(db).schedulable()


async def read_schedule_spec(db: AsyncSession, task_id: UUID) -> ScheduleSpec | None:
    return await TaskService(db).schedule_spec(task_id)


async def reconcile_tasks(db: AsyncSession) -> tuple[int, int]:
    return await TaskService(db).reconcile()


async def list_task_histories(
    db: AsyncSession,
    workspace_id: UUID,
    task_id: UUID | None,
    page: int,
    page_size: int,
    status: str | None,
    trigger_type: str | None,
    created_from: datetime | None,
    created_to: datetime | None,
    search: str,
    pipeline_id: UUID | None,
) -> TaskRunPage:
    return await TaskService(db).histories(
        workspace_id,
        task_id,
        page=page,
        page_size=page_size,
        status=status,
        trigger_type=trigger_type,
        created_from=created_from,
        created_to=created_to,
        search=search,
        pipeline_id=pipeline_id,
    )


async def read_run_audit(
    db: AsyncSession, workspace_id: UUID, task_id: UUID, run_id: UUID
) -> RunAudit:
    return await TaskService(db).audit(workspace_id, task_id, run_id)
