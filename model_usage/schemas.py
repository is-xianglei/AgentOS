"""当前成员在本工作区的个人模型用量查询契约。"""

from dataclasses import dataclass
from datetime import date, datetime
from typing import Literal
from uuid import UUID
from zoneinfo import ZoneInfo

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

type CallStatus = Literal["success", "failed", "timeout", "cancelled", "unknown"]


@dataclass(frozen=True)
class UsageWindow:
    start: datetime
    end: datetime
    zone: ZoneInfo
    granularity: Literal["hour", "day"]


class ModelUsageQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")

    start_date: date = Field(description="用户时区内的起始日期，含当天")
    end_date: date = Field(description="用户时区内的结束日期，含当天")
    timezone: str = Field(min_length=1, max_length=128, description="IANA 时区名")
    provider: str | None = Field(default=None, min_length=1, pattern=r"^[^\x00]+$")
    model: str | None = Field(default=None, min_length=1, pattern=r"^[^\x00]+$")
    source: str | None = Field(default=None, min_length=1, pattern=r"^[^\x00]+$")
    status: CallStatus | None = None
    session_id: UUID | None = None
    turn_id: UUID | None = None
    started_from: AwareDatetime | None = Field(default=None, description="收窄至指定时间起，含")
    started_before: AwareDatetime | None = Field(default=None, description="收窄至指定时间前，不含")


class ModelUsageCallsQuery(ModelUsageQuery):
    cursor: str | None = Field(default=None, min_length=1, max_length=128)
    limit: int = Field(default=50, ge=1, le=200)


class TokenCounts(BaseModel):
    """各项独立统计，未取得有效样本时返回空值。"""

    total_tokens: int | None
    input_tokens: int | None
    output_tokens: int | None
    uncached_input_tokens: int | None
    cache_read_tokens: int | None
    cache_creation_tokens: int | None
    reasoning_tokens: int | None


class UsageMetrics(TokenCounts):
    requests: int
    succeeded: int
    failed: int
    timed_out: int
    cancelled: int
    unknown: int
    complete: int
    partial: int
    missing: int
    success_rate: float | None = Field(description="成功请求占比，排除取消和结果未知的请求")
    cache_hit_rate: float | None = Field(description="有效样本中缓存读取占总输入的比例")
    cache_samples: int
    uncached_samples: int
    reasoning_samples: int
    throughput_tps: float | None = Field(description="端到端吞吐，单位 Tokens/s")
    throughput_samples: int
    decode_tps: float | None = Field(description="解码速度，单位 Tokens/s")
    decode_samples: int
    avg_ttft_ms: float | None
    p95_ttft_ms: float | None
    ttft_samples: int
    avg_first_text_ms: float | None
    p95_first_text_ms: float | None
    first_text_samples: int


class ModelMetrics(UsageMetrics):
    provider: str
    model: str


class SourceMetrics(UsageMetrics):
    source: str


class TrendMetrics(ModelMetrics):
    bucket_start: datetime = Field(description="用户时区内的分组起点，带 UTC 偏移")


class ModelUsageResponse(BaseModel):
    collection_started_at: datetime | None
    coverage: Literal["full", "partial", "none"] = Field(description="采集起点对查询区间的覆盖")
    granularity: Literal["hour", "day"]
    overview: UsageMetrics
    models: list[ModelMetrics]
    sources: list[SourceMetrics]
    trend: list[TrendMetrics] = Field(description="按模型和时间分组，仅返回有请求的分组")


class ModelCallResponse(TokenCounts):
    """只公开调用归属和计量字段，不包含供应商请求 ID 与原始用量对象。"""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    logical_call_id: UUID
    attempt_no: int
    workspace_id: UUID
    user_id: UUID
    source: str
    scenario: str
    session_id: UUID | None
    turn_id: UUID | None
    agent_id: UUID | None
    run_id: UUID | None
    activation_id: UUID | None
    task_id: UUID | None
    provider: str
    model_provider_id: UUID | None
    model: str
    response_model: str | None
    effort: str | None
    is_streaming: bool
    reported_total_tokens: int | None
    usage_status: Literal["complete", "partial", "missing"]
    started_at: datetime
    finished_at: datetime
    duration_ms: int
    ttft_ms: int | None
    first_text_ms: int | None
    decode_duration_ms: int | None
    status: CallStatus
    stop_reason: str | None
    error_type: str | None


class ModelUsageCallsResponse(BaseModel):
    items: list[ModelCallResponse]
    next_cursor: str | None
