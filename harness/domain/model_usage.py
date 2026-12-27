"""模型生成请求的归属与计量快照。保留缺失值，不包含会话内容。"""

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal
from uuid import UUID


@dataclass(frozen=True, kw_only=True)
class ModelCallOwner:
    """由可信调用方传入，模型配置场景和实际业务来源可不同。"""

    workspace_id: UUID | None
    user_id: UUID | None
    scenario: str
    source: str
    model_provider_id: UUID | None = None
    session_id: UUID | None = None
    turn_id: UUID | None = None
    agent_id: UUID | None = None
    run_id: UUID | None = None
    activation_id: UUID | None = None
    task_id: UUID | None = None


@dataclass(frozen=True, kw_only=True)
class ModelCall(ModelCallOwner):
    """一次 SDK 生成的最终记录。显式重试继承逻辑 ID，另分配明细 ID。"""

    id: UUID
    logical_call_id: UUID
    attempt_no: int
    provider: str
    model: str
    is_streaming: bool
    started_at: datetime
    finished_at: datetime
    duration_ms: int
    status: Literal["success", "failed", "timeout", "cancelled", "unknown"]
    usage_status: Literal["complete", "partial", "missing"]
    provider_request_id: str | None = None
    response_model: str | None = None
    effort: str | None = None
    stop_reason: str | None = None
    error_type: str | None = None
    provider_usage: dict[str, Any] | None = None
    input_tokens: int | None = None
    uncached_input_tokens: int | None = None
    cache_read_tokens: int | None = None
    cache_creation_tokens: int | None = None
    output_tokens: int | None = None
    reasoning_tokens: int | None = None
    reported_total_tokens: int | None = None
    total_tokens: int | None = None
    ttft_ms: int | None = None
    first_text_ms: int | None = None
    decode_duration_ms: int | None = None
