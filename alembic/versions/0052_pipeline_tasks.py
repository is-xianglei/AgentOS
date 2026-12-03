"""数据任务表 pipeline_tasks，运行记录加 task_id（docs/data-integration-design.html D4）。

只建新表、给 pipeline_runs 加一个可空列和索引，不改已有数据。downgrade 先删列再删表。

Revision ID: 0052_pipeline_tasks
Revises: 0051_pipeline_file_assets
"""

import sqlalchemy as sa

from alembic import op

revision = "0052_pipeline_tasks"
down_revision = "0051_pipeline_file_assets"
branch_labels = None
depends_on = None

# 加可空列与外键要对 pipeline_runs 取锁，等锁有上界，撞上长事务时失败重试。
_LOCK_TIMEOUT = "SET LOCAL lock_timeout = '5s'"


def upgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.create_table(
        "pipeline_tasks",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="任务ID"),
        sa.Column("workspace_id", sa.Integer(), nullable=False, comment="所属工作区ID"),
        sa.Column("pipeline_id", sa.BigInteger(), nullable=False, comment="调度的流水线ID"),
        sa.Column("name", sa.String(length=200), nullable=False, comment="任务名称"),
        sa.Column(
            "description", sa.Text(), server_default="", nullable=False, comment="任务描述"
        ),
        sa.Column(
            "write_mode",
            sa.String(length=16),
            server_default="overwrite",
            nullable=False,
            comment="入库方式",
        ),
        sa.Column(
            "primary_key",
            sa.String(length=200),
            server_default="",
            nullable=False,
            comment="流水线发布契约主键的快照，逗号分隔",
        ),
        sa.Column(
            "soft_delete_column",
            sa.String(length=200),
            server_default="",
            nullable=False,
            comment="主键合并时的软删除标识列",
        ),
        sa.Column(
            "skip_empty",
            sa.Boolean(),
            server_default=sa.text("true"),
            nullable=False,
            comment="空输出保护",
        ),
        sa.Column(
            "cursor_column",
            sa.String(length=200),
            server_default="",
            nullable=False,
            comment="增量游标列",
        ),
        sa.Column(
            "last_cursor_value",
            sa.Text(),
            server_default="",
            nullable=False,
            comment="上次成功运行推进到的水位",
        ),
        sa.Column(
            "schedule_type",
            sa.String(length=16),
            server_default="MANUAL",
            nullable=False,
            comment="调度方式",
        ),
        sa.Column(
            "cron_expression",
            sa.String(length=100),
            server_default="",
            nullable=False,
            comment="Cron 表达式（标准 5 段）",
        ),
        sa.Column(
            "interval_seconds",
            sa.Integer(),
            server_default="0",
            nullable=False,
            comment="固定间隔秒数",
        ),
        sa.Column(
            "enabled", sa.Boolean(), server_default=sa.text("true"), nullable=False, comment="是否启用"
        ),
        sa.Column(
            "status",
            sa.String(length=16),
            server_default="idle",
            nullable=False,
            comment="最近一次运行状态",
        ),
        sa.Column("execution_token", sa.String(length=36), nullable=True, comment="执行租约令牌"),
        sa.Column(
            "lease_expires_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="执行租约到期时间",
        ),
        sa.Column(
            "last_run_at", sa.DateTime(timezone=True), nullable=True, comment="最近一次运行时间"
        ),
        sa.Column(
            "last_rows",
            sa.Integer(),
            server_default="0",
            nullable=False,
            comment="最近一次运行的输出行数",
        ),
        sa.Column(
            "last_error", sa.Text(), server_default="", nullable=False, comment="最近一次运行的错误"
        ),
        sa.Column("created_by_user_id", sa.Integer(), nullable=True, comment="创建者用户ID"),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
            comment="创建时间",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
            comment="更新时间",
        ),
        sa.Column(
            "is_deleted",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
            comment="软删除标记: false 有效 / true 已删除",
        ),
        sa.Column(
            "deleted_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="软删除时间, 空表示未删除",
        ),
        sa.CheckConstraint(
            "write_mode IN ('overwrite', 'append', 'upsert', 'append_dedup')",
            name="ck_pipeline_tasks_write_mode",
        ),
        sa.CheckConstraint(
            "schedule_type IN ('MANUAL', 'CRON', 'INTERVAL')",
            name="ck_pipeline_tasks_schedule_type",
        ),
        sa.CheckConstraint(
            "status IN ('idle', 'running', 'success', 'failed')", name="ck_pipeline_tasks_status"
        ),
        sa.ForeignKeyConstraint(["workspace_id"], ["workspaces.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["pipeline_id"], ["pipelines.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["created_by_user_id"], ["users.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        comment="数据任务表",
    )
    op.create_index(op.f("ix_pipeline_tasks_is_deleted"), "pipeline_tasks", ["is_deleted"])
    op.create_index(
        "ix_pipeline_tasks_workspace_created", "pipeline_tasks", ["workspace_id", "created_at"]
    )
    op.create_index("ix_pipeline_tasks_pipeline", "pipeline_tasks", ["pipeline_id"])
    op.create_index("ix_pipeline_tasks_lease", "pipeline_tasks", ["status", "lease_expires_at"])
    op.add_column(
        "pipeline_runs",
        sa.Column(
            "task_id",
            sa.BigInteger(),
            nullable=True,
            comment="触发它的数据任务ID；任务删除后置空",
        ),
    )
    op.create_foreign_key(
        "pipeline_runs_task_id_fkey",
        "pipeline_runs",
        "pipeline_tasks",
        ["task_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_index("ix_pipeline_runs_task_created", "pipeline_runs", ["task_id", "created_at"])


def downgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.drop_index("ix_pipeline_runs_task_created", table_name="pipeline_runs")
    op.drop_constraint("pipeline_runs_task_id_fkey", "pipeline_runs", type_="foreignkey")
    op.drop_column("pipeline_runs", "task_id")
    op.drop_table("pipeline_tasks")
