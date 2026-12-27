"""为流式与结构化生成记录逐次用量，并初始化采集起点。"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "0023_model_usage"
down_revision = "0022_application_runtime"
branch_labels = None
depends_on = None


def upgrade() -> None:
    start = op.create_table(
        "model_usage_start",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=False, comment="固定为 1"),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
            comment="首次启用采集的时间",
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
            comment="创建时间",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
            comment="更新时间",
        ),
        sa.Column(
            "is_deleted",
            sa.Boolean(),
            nullable=False,
            server_default=sa.false(),
            comment="软删除标记: false 有效 / true 已删除",
        ),
        sa.Column("deleted_at", sa.DateTime(timezone=True), comment="软删除时间, 空表示未删除"),
        sa.CheckConstraint(
            "id = 1",
            name="ck_model_usage_start_singleton",
        ),
        schema="runtime",
        comment="全站模型用量采集起点",
    )
    op.create_index(
        "ix_model_usage_start_is_deleted",
        "model_usage_start",
        ["is_deleted"],
        schema="runtime",
    )
    op.execute(start.insert().values(id=1))

    op.create_table(
        "model_calls",
        sa.Column("id", sa.Uuid(), primary_key=True, comment="单次生成请求ID"),
        sa.Column(
            "logical_call_id", sa.Uuid(), nullable=False, comment="关联同一生成目标的多次请求"
        ),
        sa.Column("attempt_no", sa.Integer(), nullable=False, comment="显式尝试序号，从 1 开始"),
        sa.Column("workspace_id", sa.Uuid(), comment="工作区ID（关联 workspaces.id 主键）"),
        sa.Column("user_id", sa.Uuid(), comment="用户ID（关联 users.id 主键）"),
        sa.Column("session_id", sa.Uuid(), comment="会话ID（关联 sessions.id 主键）"),
        sa.Column("turn_id", sa.Uuid(), comment="回合ID（关联 session_turns.id 主键）"),
        sa.Column("agent_id", sa.Uuid(), comment="智能体ID（关联 agents.id 主键）"),
        sa.Column("run_id", sa.Uuid(), comment="子运行ID（关联 subagent_runs.id 主键）"),
        sa.Column(
            "activation_id", sa.Uuid(), comment="队友激活ID（关联 team_activations.id 主键）"
        ),
        sa.Column("task_id", sa.Uuid(), comment="记忆任务ID（关联 memory_jobs.id 主键）"),
        sa.Column(
            "model_provider_id",
            sa.Uuid(),
            comment="工作区端点ID（关联 model_providers.provider_id 主键）",
        ),
        sa.Column("source", sa.Text(), nullable=False, comment="实际业务来源"),
        sa.Column("scenario", sa.Text(), nullable=False, comment="配置解析场景"),
        sa.Column("provider", sa.Text(), nullable=False, comment="供应商协议"),
        sa.Column("provider_request_id", sa.Text(), comment="上游 HTTP 请求标识"),
        sa.Column("model", sa.Text(), nullable=False, comment="请求使用的模型名"),
        sa.Column("response_model", sa.Text(), comment="响应报告的模型名"),
        sa.Column("effort", sa.Text(), comment="请求指定的思考强度"),
        sa.Column("is_streaming", sa.Boolean(), nullable=False, comment="是否使用流式传输"),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False, comment="请求开始时间"),
        sa.Column(
            "finished_at", sa.DateTime(timezone=True), nullable=False, comment="请求结束时间"
        ),
        sa.Column("duration_ms", sa.BigInteger(), nullable=False, comment="请求耗时毫秒数"),
        sa.Column("ttft_ms", sa.BigInteger(), comment="首个有效输出延迟毫秒数"),
        sa.Column("first_text_ms", sa.BigInteger(), comment="首字延迟毫秒数"),
        sa.Column("decode_duration_ms", sa.BigInteger(), comment="解码耗时毫秒数"),
        sa.Column("status", sa.Text(), nullable=False, comment="请求结果"),
        sa.Column("stop_reason", sa.Text(), comment="停止原因"),
        sa.Column("error_type", sa.Text(), comment="错误分类"),
        sa.Column("usage_status", sa.Text(), nullable=False, comment="上游用量完整性"),
        sa.Column(
            "provider_usage",
            postgresql.JSONB(none_as_null=True),
            comment="合并后上游报告的用量计数",
        ),
        sa.Column("input_tokens", sa.BigInteger(), comment="含缓存输入量"),
        sa.Column("uncached_input_tokens", sa.BigInteger(), comment="普通输入量"),
        sa.Column("cache_read_tokens", sa.BigInteger(), comment="缓存读取量"),
        sa.Column("cache_creation_tokens", sa.BigInteger(), comment="缓存写入量"),
        sa.Column("output_tokens", sa.BigInteger(), comment="含推理输出量"),
        sa.Column("reasoning_tokens", sa.BigInteger(), comment="其中推理输出量"),
        sa.Column("reported_total_tokens", sa.BigInteger(), comment="上游报告的总量"),
        sa.Column("total_tokens", sa.BigInteger(), comment="归一化的已知总量"),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
            comment="创建时间",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
            comment="更新时间",
        ),
        sa.Column(
            "is_deleted",
            sa.Boolean(),
            nullable=False,
            server_default=sa.false(),
            comment="软删除标记: false 有效 / true 已删除",
        ),
        sa.Column("deleted_at", sa.DateTime(timezone=True), comment="软删除时间, 空表示未删除"),
        sa.CheckConstraint(
            "attempt_no > 0",
            name="ck_model_calls_attempt",
        ),
        sa.CheckConstraint(
            "least(input_tokens, uncached_input_tokens, cache_read_tokens, "
            "cache_creation_tokens, output_tokens, reasoning_tokens, reported_total_tokens, "
            "total_tokens, duration_ms, ttft_ms, first_text_ms, decode_duration_ms) >= 0",
            name="ck_model_calls_nonnegative",
        ),
        sa.CheckConstraint(
            "jsonb_typeof(provider_usage) = 'object'",
            name="ck_model_calls_provider_usage",
        ),
        sa.CheckConstraint(
            "status IN ('success', 'failed', 'timeout', 'cancelled', 'unknown')",
            name="ck_model_calls_status",
        ),
        sa.CheckConstraint(
            "usage_status IN ('complete', 'partial', 'missing')",
            name="ck_model_calls_usage",
        ),
        schema="runtime",
        comment="每次模型生成的用量和耗时明细",
    )
    op.create_index(
        "ix_model_calls_is_deleted",
        "model_calls",
        ["is_deleted"],
        schema="runtime",
    )
    op.create_index(
        "ix_model_calls_person_time",
        "model_calls",
        ["workspace_id", "user_id", "started_at", "id"],
        schema="runtime",
    )


def downgrade() -> None:
    op.drop_table("model_calls", schema="runtime")
    op.drop_table("model_usage_start", schema="runtime")
