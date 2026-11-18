"""子运行指回父调用、Workflow 回合的编排状态（docs/short-transaction-design.md §13.1、§7.2，§18 第 9 步）。

- subagent_runs：新增 run_id、caller_key、tool_use_id（父调用：Agent 工具在根运行账本里的那次调用，或 Workflow
  回合的成员步骤）与 stream_offset（结束时的落库水位）；三列父调用键同有同无；状态加 interrupted 并加 CHECK；
  按父调用的索引，以及「同一父调用至多一条 running」的部分唯一索引。加 CHECK 前先查违反行，有则失败并列出。
- workflow_turns：一回合一行，冻结的成员计划、已落库的路由决策与汇总输入、最近一步的落库水位。

Revision ID: 0040_subagent_workflow_turns
Revises: 0039_align_column_comments
"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "0040_subagent_workflow_turns"
down_revision = "0039_align_column_comments"
branch_labels = None
depends_on = None

# 加可空列、建索引与新表都不重写已有数据；等锁有上界，撞上长事务时失败重试而不是挡住其他读写。
_LOCK_TIMEOUT = "SET LOCAL lock_timeout = '5s'"

_RUN_STATUSES = ("running", "succeeded", "failed", "interrupted")
_STATUS_COMMENT_OLD = "运行状态"
_STATUS_COMMENT = "运行状态: running / succeeded / failed / interrupted"
_WORKFLOW_MODES = ("sequential", "parallel", "llm_routing")


def _in(column: str, values: tuple[str, ...]) -> str:
    quoted = ", ".join(f"'{value}'" for value in values)
    return f"{column} IN ({quoted})"


def _fail_on_rows(query: str, message: str) -> None:
    """查出违反行则失败并逐行列出；迁移不替人修数据，人工处理后再迁。"""
    rows = op.get_bind().execute(sa.text(query)).all()
    if rows:
        listed = "\n".join(f"  {tuple(row)}" for row in rows)
        raise RuntimeError(f"{message}，共 {len(rows)} 行：\n{listed}")


def _audit_columns() -> list[sa.Column]:
    # 注释与 database/base.py 中 Base 的审计字段保持一致，避免 autogenerate 报出注释差异。
    return [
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
        sa.Column(
            "deleted_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="软删除时间, 空表示未删除",
        ),
    ]


def upgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    _fail_on_rows(
        f"SELECT id, status FROM subagent_runs WHERE NOT ({_in('status', _RUN_STATUSES)})",
        "subagent_runs 有不在取值范围内的状态，不能加 ck_subagent_runs_status",
    )
    op.add_column(
        "subagent_runs",
        sa.Column(
            "run_id",
            postgresql.UUID(as_uuid=True),
            nullable=True,
            comment="根运行ID(lead / Workflow 回合),子运行沿用它的围栏;空表示第 9 步之前的记录",
        ),
    )
    op.add_column(
        "subagent_runs",
        sa.Column(
            "caller_key",
            sa.String(160),
            nullable=True,
            comment="父调用的发起方: lead / workflow 等,与 tool_calls.caller_key 同义",
        ),
    )
    op.add_column(
        "subagent_runs",
        sa.Column(
            "tool_use_id",
            sa.String(128),
            nullable=True,
            comment="父调用ID: Agent 工具的 tool_use id,Workflow 成员为 member:{agent_id}",
        ),
    )
    op.add_column(
        "subagent_runs",
        sa.Column(
            "stream_offset",
            sa.BigInteger(),
            nullable=True,
            comment="结束时事件流已折叠到的offset(续跑水位),空表示未结束或未记录",
        ),
    )
    op.alter_column(
        "subagent_runs",
        "status",
        existing_type=sa.String(32),
        existing_nullable=False,
        comment=_STATUS_COMMENT,
        existing_comment=_STATUS_COMMENT_OLD,
    )
    op.create_check_constraint(
        "ck_subagent_runs_status", "subagent_runs", _in("status", _RUN_STATUSES)
    )
    op.create_check_constraint(
        "ck_subagent_runs_parent_key",
        "subagent_runs",
        "(run_id IS NULL AND caller_key IS NULL AND tool_use_id IS NULL) OR "
        "(run_id IS NOT NULL AND caller_key IS NOT NULL AND tool_use_id IS NOT NULL)",
    )
    op.create_index(
        "ix_subagent_runs_parent", "subagent_runs", ["run_id", "caller_key", "tool_use_id"]
    )
    op.create_index(
        "uq_subagent_runs_parent_running",
        "subagent_runs",
        ["run_id", "caller_key", "tool_use_id"],
        unique=True,
        postgresql_where=sa.text(
            "status = 'running' AND run_id IS NOT NULL AND is_deleted = false"
        ),
    )

    op.create_table(
        "workflow_turns",
        sa.Column(
            "turn_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("session_turns.id", ondelete="CASCADE"),
            primary_key=True,
            comment="所属Workflow回合ID",
        ),
        sa.Column(
            "session_id",
            sa.Integer(),
            sa.ForeignKey("sessions.id", ondelete="CASCADE"),
            nullable=False,
            comment="所属会话ID",
        ),
        sa.Column(
            "workflow_id",
            sa.Integer(),
            sa.ForeignKey("workflows.id", ondelete="SET NULL"),
            nullable=True,
            comment="冻结计划时的Workflow ID,Workflow被物理删除后为空",
        ),
        sa.Column(
            "mode",
            sa.String(32),
            nullable=False,
            comment="冻结的编排模式: sequential/parallel/llm_routing",
        ),
        sa.Column(
            "members",
            postgresql.JSONB(),
            nullable=False,
            comment="冻结的成员计划:按执行顺序的成员Agent ID列表",
        ),
        sa.Column(
            "routed_agent_id",
            sa.Integer(),
            nullable=True,
            comment="智能路由已落库的决策(选中的成员Agent ID),空表示尚未决策或不是路由模式",
        ),
        sa.Column(
            "merge_agent_ids",
            postgresql.JSONB(),
            nullable=True,
            comment="并行汇总已落库的输入(参与汇总的成员Agent ID),空表示尚未进入汇总",
        ),
        sa.Column(
            "stream_offset",
            sa.BigInteger(),
            nullable=True,
            comment="最近一次编排步骤落库时事件流已折叠到的offset(续跑水位)",
        ),
        *_audit_columns(),
        sa.CheckConstraint(_in("mode", _WORKFLOW_MODES), name="ck_workflow_turns_mode"),
        comment="Workflow回合的编排状态",
    )
    op.create_index("ix_workflow_turns_session_id", "workflow_turns", ["session_id"])
    op.create_index("ix_workflow_turns_workflow_id", "workflow_turns", ["workflow_id"])
    op.create_index("ix_workflow_turns_is_deleted", "workflow_turns", ["is_deleted"])


def downgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.drop_table("workflow_turns")
    # 回到第 9 步之前：interrupted 不在旧取值里，降级前改回 failed（旧代码只认 running / succeeded / failed）。
    op.execute("UPDATE subagent_runs SET status = 'failed' WHERE status = 'interrupted'")
    op.drop_index("uq_subagent_runs_parent_running", table_name="subagent_runs")
    op.drop_index("ix_subagent_runs_parent", table_name="subagent_runs")
    op.drop_constraint("ck_subagent_runs_parent_key", "subagent_runs", type_="check")
    op.drop_constraint("ck_subagent_runs_status", "subagent_runs", type_="check")
    op.alter_column(
        "subagent_runs",
        "status",
        existing_type=sa.String(32),
        existing_nullable=False,
        comment=_STATUS_COMMENT_OLD,
        existing_comment=_STATUS_COMMENT,
    )
    op.drop_column("subagent_runs", "stream_offset")
    op.drop_column("subagent_runs", "tool_use_id")
    op.drop_column("subagent_runs", "caller_key")
    op.drop_column("subagent_runs", "run_id")
