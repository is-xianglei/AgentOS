"""用量明细独立于会话生命周期。归属 ID 仅作逻辑引用，写入不等待外层事务。"""

from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import BigInteger, CheckConstraint, DateTime, Index, Text, func
from sqlalchemy.ext.mutable import MutableDict
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, UUIDPrimaryKey, json_type


class ModelUsageStartRecord(Base):
    """建表时写入唯一一行，使没有任何请求的工作区也能区分尚未采集和零用量。"""

    __tablename__ = "model_usage_start"
    __table_args__ = (
        CheckConstraint("id = 1", name="ck_model_usage_start_singleton"),
        {"schema": "runtime", "comment": "全站模型用量采集起点"},
    )

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=False, comment="固定为 1")
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), comment="首次启用采集的时间"
    )


class ModelCallRecord(Base):
    __tablename__ = "model_calls"
    __table_args__ = (
        Index("ix_model_calls_person_time", "workspace_id", "user_id", "started_at", "id"),
        CheckConstraint("attempt_no > 0", name="ck_model_calls_attempt"),
        CheckConstraint(
            "status IN ('success', 'failed', 'timeout', 'cancelled', 'unknown')",
            name="ck_model_calls_status",
        ),
        CheckConstraint(
            "usage_status IN ('complete', 'partial', 'missing')", name="ck_model_calls_usage"
        ),
        CheckConstraint(
            "jsonb_typeof(provider_usage) = 'object'", name="ck_model_calls_provider_usage"
        ),
        CheckConstraint(
            "least(input_tokens, uncached_input_tokens, cache_read_tokens, cache_creation_tokens, "
            "output_tokens, reasoning_tokens, reported_total_tokens, total_tokens, duration_ms, "
            "ttft_ms, first_text_ms, decode_duration_ms) >= 0",
            name="ck_model_calls_nonnegative",
        ),
        {"schema": "runtime", "comment": "每次模型生成的用量和耗时明细"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="单次生成请求ID")
    logical_call_id: Mapped[UUID] = mapped_column(comment="关联同一生成目标的多次请求")
    attempt_no: Mapped[int] = mapped_column(comment="显式尝试序号，从 1 开始")
    workspace_id: Mapped[UUID | None] = mapped_column(comment="工作区ID（关联 workspaces.id 主键）")
    user_id: Mapped[UUID | None] = mapped_column(comment="用户ID（关联 users.id 主键）")
    session_id: Mapped[UUID | None] = mapped_column(comment="会话ID（关联 sessions.id 主键）")
    turn_id: Mapped[UUID | None] = mapped_column(comment="回合ID（关联 session_turns.id 主键）")
    agent_id: Mapped[UUID | None] = mapped_column(comment="智能体ID（关联 agents.id 主键）")
    run_id: Mapped[UUID | None] = mapped_column(comment="子运行ID（关联 subagent_runs.id 主键）")
    activation_id: Mapped[UUID | None] = mapped_column(
        comment="队友激活ID（关联 team_activations.id 主键）"
    )
    task_id: Mapped[UUID | None] = mapped_column(comment="记忆任务ID（关联 memory_jobs.id 主键）")
    model_provider_id: Mapped[UUID | None] = mapped_column(
        comment="工作区端点ID（关联 model_providers.provider_id 主键）"
    )
    source: Mapped[str] = mapped_column(Text, comment="实际业务来源")
    scenario: Mapped[str] = mapped_column(Text, comment="配置解析场景")
    provider: Mapped[str] = mapped_column(Text, comment="供应商协议")
    provider_request_id: Mapped[str | None] = mapped_column(Text, comment="上游 HTTP 请求标识")
    model: Mapped[str] = mapped_column(Text, comment="请求使用的模型名")
    response_model: Mapped[str | None] = mapped_column(Text, comment="响应报告的模型名")
    effort: Mapped[str | None] = mapped_column(Text, comment="请求指定的思考强度")
    is_streaming: Mapped[bool] = mapped_column(comment="是否使用流式传输")
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), comment="请求开始时间")
    finished_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), comment="请求结束时间")
    duration_ms: Mapped[int] = mapped_column(BigInteger, comment="请求耗时毫秒数")
    ttft_ms: Mapped[int | None] = mapped_column(BigInteger, comment="首个有效输出延迟毫秒数")
    first_text_ms: Mapped[int | None] = mapped_column(BigInteger, comment="首字延迟毫秒数")
    decode_duration_ms: Mapped[int | None] = mapped_column(BigInteger, comment="解码耗时毫秒数")
    status: Mapped[str] = mapped_column(Text, comment="请求结果")
    stop_reason: Mapped[str | None] = mapped_column(Text, comment="停止原因")
    error_type: Mapped[str | None] = mapped_column(Text, comment="错误分类")
    usage_status: Mapped[str] = mapped_column(Text, comment="上游用量完整性")
    provider_usage: Mapped[dict[str, Any] | None] = mapped_column(
        MutableDict.as_mutable(json_type(none_as_null=True)), comment="合并后上游报告的用量计数"
    )
    input_tokens: Mapped[int | None] = mapped_column(BigInteger, comment="含缓存输入量")
    uncached_input_tokens: Mapped[int | None] = mapped_column(BigInteger, comment="普通输入量")
    cache_read_tokens: Mapped[int | None] = mapped_column(BigInteger, comment="缓存读取量")
    cache_creation_tokens: Mapped[int | None] = mapped_column(BigInteger, comment="缓存写入量")
    output_tokens: Mapped[int | None] = mapped_column(BigInteger, comment="含推理输出量")
    reasoning_tokens: Mapped[int | None] = mapped_column(BigInteger, comment="其中推理输出量")
    reported_total_tokens: Mapped[int | None] = mapped_column(BigInteger, comment="上游报告的总量")
    total_tokens: Mapped[int | None] = mapped_column(BigInteger, comment="归一化的已知总量")
