"""数据任务池接口的 Schema（docs/data-integration-design.html「D4 数据任务池」，字段照参考）。"""

from datetime import datetime
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, Field, field_validator

WriteMode = Literal["overwrite", "append", "upsert", "append_dedup"]
ScheduleType = Literal["MANUAL", "CRON", "INTERVAL"]
RowsPerRun = Annotated[int, Field(strict=True, gt=0, le=2_147_483_647)]


class LakeImpactSummary(BaseModel):
    added: int
    updated: int
    deleted: int


class PipelineTaskItem(BaseModel):
    id: UUID
    name: str
    description: str
    pipeline_id: UUID
    write_mode: str
    primary_key: str
    soft_delete_column: str
    skip_empty: bool
    cursor_column: str
    max_rows_per_run: int | None
    last_cursor_value: str
    schedule_type: str
    cron_expression: str
    interval_seconds: int
    enabled: bool
    status: str
    lease_expires_at: datetime | None
    last_run_at: datetime | None
    last_rows: int
    last_error: str
    created_by_user_id: UUID | None
    created_at: datetime | None
    updated_at: datetime | None
    pipeline_name: str
    pipeline_engine: str | None
    pipeline_status: str
    pipeline_enabled: bool
    pipeline_version: int | None
    next_run_at: datetime | None = None
    last_impact: LakeImpactSummary | None = None


class PipelineTaskPage(BaseModel):
    total: int
    items: list[PipelineTaskItem]
    page: int
    page_size: int


def _required_text(value: str) -> str:
    text = value.strip()
    if not text:
        raise ValueError("不能为空")
    return text


class PipelineTaskCreate(BaseModel):
    name: str = Field(min_length=1, max_length=200)
    description: str = Field(min_length=1, max_length=1000)
    pipeline_id: UUID
    write_mode: WriteMode = "overwrite"
    primary_key: str | None = Field(default="", description="已废弃：主键只来自流水线发布契约")
    soft_delete_column: str | None = ""
    cursor_column: str | None = ""
    max_rows_per_run: RowsPerRun | None = Field(
        default=None,
        description="每次任务最大同步条数。有主键的 SQL 增量任务省略时默认 10000，传 null 不限。",
    )
    skip_empty: bool = True
    schedule_type: ScheduleType = "MANUAL"
    cron_expression: str | None = ""
    interval_seconds: int | None = 0
    enabled: bool = True

    @field_validator("name", "description")
    @classmethod
    def _check_text(cls, value: str) -> str:
        return _required_text(value)


class PipelineTaskUpdate(BaseModel):
    """只改请求里出现的字段（按 model_fields_set 判断）。"""

    name: str | None = Field(default=None, min_length=1, max_length=200)
    description: str | None = Field(default=None, min_length=1, max_length=1000)
    pipeline_id: UUID | None = None
    write_mode: WriteMode | None = None
    primary_key: str | None = None
    soft_delete_column: str | None = None
    cursor_column: str | None = None
    max_rows_per_run: RowsPerRun | None = Field(
        default=None, description="每次任务最大同步条数。省略沿用原值，传 null 取消上限。"
    )
    skip_empty: bool | None = None
    schedule_type: ScheduleType | None = None
    cron_expression: str | None = None
    interval_seconds: int | None = None
    enabled: bool | None = None

    @field_validator("name", "description")
    @classmethod
    def _check_text(cls, value: str | None) -> str | None:
        return None if value is None else _required_text(value)


class TaskDeleteResult(BaseModel):
    status: Literal["ok"]


class TaskTrigger(BaseModel, frozen=True):
    """队列中同一次投递和重投共用触发标识，时间用于丢弃上一轮执行期间积压的调度。"""

    workspace_id: UUID
    task_id: UUID
    trigger_id: str = Field(min_length=1, max_length=200)
    trigger_type: Literal["manual", "scheduled"]
    triggered_by_user_id: UUID | None = None
    schedule_version: int = Field(gt=0)
    full_refresh: bool = False
    dispatched_at: AwareDatetime


class TriggerResult(BaseModel):
    status: Literal["triggered"]
    task_id: UUID
    trigger_id: str


class TaskTrendDay(BaseModel):
    date: str
    runs: int
    errors: int


class RecentTaskRun(BaseModel):
    id: UUID
    task_id: UUID
    task_name: str
    pipeline_name: str
    status: str
    trigger_type: str
    started_at: datetime | None
    finished_at: datetime | None
    rows_out: int
    lake_impact: LakeImpactSummary | None
    error_message: str


class TaskStats(BaseModel):
    total: int
    running: int
    success: int
    idle: int
    failed: int
    enabled: int
    today_runs: int
    today_errors: int
    total_runs: int
    total_errors: int
    trend_7d: list[TaskTrendDay]
    recent_runs: list[RecentTaskRun]


class PipelineOption(BaseModel):
    id: UUID
    name: str
    task_count: int


class PipelineOptions(BaseModel):
    items: list[PipelineOption]


class ContractColumn(BaseModel):
    name: str
    type: str
    field_name: str
    is_primary_key: bool
    nullable: bool


class SelectableContract(BaseModel):
    primary_key: str
    columns: list[ContractColumn]


class SelectableCurated(BaseModel):
    id: UUID
    name: str
    rowcount: int
    version_no: int
    primary_key: str
    review_status: str
    columns: list[dict[str, str]]


class SelectablePipeline(BaseModel):
    id: UUID
    name: str
    engine: str
    version: int
    domain: str
    status: str
    total_rows: int
    contract: SelectableContract | None
    curated_datasets: list[SelectableCurated]
    updated_at: datetime | None


class SelectablePipelines(BaseModel):
    items: list[SelectablePipeline]
    total: int


class TaskRunItem(BaseModel):
    id: UUID
    status: str
    trigger_type: str
    created_at: datetime | None
    started_at: datetime | None
    finished_at: datetime | None
    rows_in: int
    rows_out: int
    has_more: bool | None = None
    lake_rows: int | None
    write_mode: str | None
    skipped_outputs: list[dict[str, Any]] | None
    curated_dataset_ids: list[UUID]
    lake_impact: LakeImpactSummary | None
    config_snapshot: dict[str, Any] | None
    error_message: str
    task_id: UUID | None = None
    task_name: str | None = None
    pipeline_id: UUID | None = None
    pipeline_name: str | None = None


class TaskRunPage(BaseModel):
    total: int
    items: list[TaskRunItem]
    page: int
    page_size: int


class RunAuditPipeline(BaseModel):
    id: UUID
    name: str
    version: int | None
    status: str
    domain: str


class RunAuditOutput(BaseModel):
    curated_dataset_id: UUID | None
    curated_dataset_name: str | None
    version_no: int | None
    dataset_version_id: UUID | None
    table_name: str | None
    rows_out: int
    lake_rows: int | None
    primary_key: str | None
    output_columns: list[str]
    output_sample: list[dict[str, Any]]
    lake_impact: dict[str, Any] | None
    skipped: str | None
    gate_warnings: list[str] | None


class RunAudit(BaseModel):
    id: UUID
    task_id: UUID
    status: str
    trigger_type: str
    started_at: datetime | None
    finished_at: datetime | None
    created_at: datetime | None
    rows_in: int
    rows_out: int
    has_more: bool | None = None
    lake_rows: int | None
    write_mode: str | None
    lake_impact: LakeImpactSummary | None
    config_snapshot: dict[str, Any] | None
    run_params: dict[str, Any] | None
    watermark_after: str | None
    pipeline: RunAuditPipeline
    outputs: list[RunAuditOutput]
    error_message: str
