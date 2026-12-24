"""数据流水线接口的 Schema（docs/data-integration-design.html「D3 数据流水线」，字段照参考）。"""

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, Field


class PipelineItem(BaseModel):
    id: UUID
    name: str
    domain: str
    description: str
    source_dataset_id: UUID | None
    definition: dict[str, Any]
    status: str
    engine: str
    enabled: bool
    column_definitions: list[dict[str, Any]]
    version: int
    target_curated_ids: list[UUID]
    task_count: int
    created_at: datetime | None
    updated_at: datetime | None
    last_run_id: UUID | None = None
    last_run_status: str | None = None
    last_run_at: datetime | None = None
    last_run_error: str | None = None


class TrendDay(BaseModel):
    date: str
    runs: int
    errors: int
    success: int = 0


class PipelineOverview(BaseModel):
    total: int
    published: int
    enabled: int
    latest_failed: int
    trend_7d: list[TrendDay]


class PipelinePage(BaseModel):
    items: list[PipelineItem]
    total: int
    page: int
    page_size: int
    overview: PipelineOverview


class PipelineCreate(BaseModel):
    name: str = Field(max_length=200)
    domain: str = Field(default="通用", max_length=64)
    description: str = ""
    definition: dict[str, Any] = Field(default_factory=dict)


class PipelineUpdate(BaseModel):
    """只改请求里出现的字段（按 model_fields_set 判断）。"""

    name: str | None = Field(default=None, max_length=200)
    domain: str | None = Field(default=None, max_length=64)
    description: str | None = None
    definition: dict[str, Any] | None = None
    column_definitions: list[dict[str, Any]] | None = None


class ArchiveResult(BaseModel):
    status: Literal["archived"]
    id: UUID


class PublishBody(BaseModel):
    enable: bool = False


class PublishResult(BaseModel):
    id: UUID
    status: str
    version: int
    enabled: bool
    warnings: list[str] | None


class EnabledBody(BaseModel):
    enabled: bool


class DryRunOutput(BaseModel):
    dataset_name: str
    dataset_exists: bool
    rows_out: int
    columns: list[str]
    raw_columns: list[str] = Field(description="应用字段契约前的原始输出列")
    raw_column_types: dict[str, str] = Field(
        default_factory=dict, description="SQL 查询原始输出列的建议字段类型"
    )
    sample: list[dict[str, Any]]
    gate_error: str | None
    pk: str
    pk_source: str
    warnings: list[str]
    drift: dict[str, list[str]] | None


class DryRunResult(BaseModel):
    dry_run_id: str
    engine: str
    rows_in: int
    rows_out: int
    outputs: list[DryRunOutput]


class DryRunRows(BaseModel):
    total: int
    page: int
    page_size: int
    columns: list[str]
    rows: list[dict[str, Any]]


class ValidateBody(BaseModel):
    column_definitions: list[dict[str, Any]] = Field(default_factory=list)


class ValidationIssue(BaseModel):
    field_key: str
    severity: Literal["error", "warning"]
    message: str


class ValidationResult(BaseModel):
    valid: bool
    errors: list[ValidationIssue]


class PipelineRunView(BaseModel):
    id: UUID
    status: str
    stats: dict[str, Any]
    error_log: str | None
    started_at: datetime | None
    finished_at: datetime | None


class ScriptBody(BaseModel):
    script: str = ""


class ScriptExecution(BaseModel):
    ok: bool
    format_valid: bool
    format_error: str | None
    row_count: int
    columns: list[str]
    sample: list[dict[str, Any]]
    stdout: str
    error: str | None
    traceback: str
    duration_ms: int
    timeout_seconds: int


class ScriptCancelResult(BaseModel):
    cancelled: bool


class ScriptSaveResult(BaseModel):
    pipeline: PipelineItem
    execution: ScriptExecution


class ScriptVersionView(BaseModel):
    id: UUID
    version_no: int
    script: str
    output_columns: list[str]
    row_count: int
    duration_ms: int
    created_at: datetime | None


class ScriptVersionList(BaseModel):
    items: list[ScriptVersionView]


class N8nStatus(BaseModel):
    configured: bool
    enabled: bool
    api_url: str
    reachable: bool | None = None
    error: str | None = None


class PythonStatus(BaseModel):
    configured: bool


class StewardStatus(BaseModel):
    n8n: N8nStatus
    python: PythonStatus
    llmReady: bool
    pipelineCounts: dict[str, int]


class BootstrapBody(BaseModel):
    name: str = Field(default="", max_length=200)
    description: str = ""
