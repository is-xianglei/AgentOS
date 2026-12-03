"""数据流水线：字段契约、发布凭证、发布快照、运行记录与脚本版本（docs/data-integration-design.html D3）。

pipelines 加 column_definitions 与 validation_attestation 两列，enabled 缺省改为 false、domain 缺省改为
「通用」（同参考项目；本迁移之前没有写入流水线的路径，表内没有存量数据需要改写）；新建三张表。
downgrade 删新表与新列并恢复原缺省值。

Revision ID: 0050_pipeline_release
Revises: 0049_dataset_curated_review
"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "0050_pipeline_release"
down_revision = "0049_dataset_curated_review"
branch_labels = None
depends_on = None

# 加列与改缺省值只改目录，不重写数据；外键要对父表取锁，等锁有上界，撞上长事务时失败重试。
_LOCK_TIMEOUT = "SET LOCAL lock_timeout = '5s'"


def _audit_columns() -> list[sa.Column]:
    return [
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
    ]


def upgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.add_column(
        "pipelines",
        sa.Column(
            "column_definitions",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="字段契约：[{source_key, field_key, field_name, field_type, is_primary_key, nullable}]",
        ),
    )
    op.add_column(
        "pipelines",
        sa.Column(
            "validation_attestation",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=True,
            comment="发布校验凭证：契约哈希、执行哈希、试运行 ID 与输出校验和",
        ),
    )
    op.alter_column(
        "pipelines",
        "enabled",
        existing_type=sa.Boolean(),
        server_default=sa.text("false"),
        existing_nullable=False,
        comment="是否启用；只有已发布才能启用",
        existing_comment="是否启用",
    )
    op.alter_column(
        "pipelines",
        "domain",
        existing_type=sa.String(length=64),
        server_default="通用",
        existing_nullable=False,
        existing_comment="业务领域",
    )
    op.alter_column(
        "pipelines",
        "definition",
        existing_type=postgresql.JSONB(astext_type=sa.Text()),
        existing_nullable=False,
        comment="流水线定义：{engine, python: {script, saved_at, output_columns}}",
        existing_comment="流水线定义",
    )

    op.create_table(
        "pipeline_versions",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="快照ID"),
        sa.Column("pipeline_id", sa.BigInteger(), nullable=False, comment="流水线ID"),
        sa.Column("version", sa.Integer(), nullable=False, comment="发布版本号"),
        sa.Column(
            "definition",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            comment="发布时的流水线定义",
        ),
        sa.Column(
            "column_definitions",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            comment="发布时的字段契约",
        ),
        sa.Column("created_by_user_id", sa.Integer(), nullable=True, comment="发布人用户ID"),
        *_audit_columns(),
        sa.ForeignKeyConstraint(["pipeline_id"], ["pipelines.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["created_by_user_id"], ["users.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        comment="流水线发布快照表",
    )
    op.create_index(op.f("ix_pipeline_versions_is_deleted"), "pipeline_versions", ["is_deleted"])
    op.create_index(
        "uq_pipeline_versions_pipeline_version",
        "pipeline_versions",
        ["pipeline_id", "version"],
        unique=True,
    )

    op.create_table(
        "pipeline_runs",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="运行ID"),
        sa.Column("pipeline_id", sa.BigInteger(), nullable=False, comment="流水线ID"),
        sa.Column("status", sa.String(length=16), nullable=False, comment="状态"),
        sa.Column(
            "trigger_type",
            sa.String(length=16),
            nullable=True,
            comment="触发方式：manual / scheduled",
        ),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True, comment="开始时间"),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True, comment="结束时间"),
        sa.Column(
            "stats",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
            comment="运行统计：引擎执行信息、行数、产物与输出样本",
        ),
        sa.Column("error_log", sa.Text(), nullable=True, comment="错误日志"),
        sa.Column(
            "dataset_version_id", sa.BigInteger(), nullable=True, comment="产出的数据集版本ID"
        ),
        *_audit_columns(),
        sa.CheckConstraint(
            "status IN ('pending', 'running', 'success', 'failed', 'cancelled')",
            name="ck_pipeline_runs_status",
        ),
        sa.CheckConstraint(
            "trigger_type IS NULL OR trigger_type IN ('manual', 'scheduled')",
            name="ck_pipeline_runs_trigger_type",
        ),
        sa.ForeignKeyConstraint(["pipeline_id"], ["pipelines.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(
            ["dataset_version_id"], ["dataset_versions.id"], ondelete="SET NULL"
        ),
        sa.PrimaryKeyConstraint("id"),
        comment="流水线运行记录表",
    )
    op.create_index(op.f("ix_pipeline_runs_is_deleted"), "pipeline_runs", ["is_deleted"])
    op.create_index(
        "ix_pipeline_runs_pipeline_created", "pipeline_runs", ["pipeline_id", "created_at"]
    )
    op.create_index("ix_pipeline_runs_created", "pipeline_runs", ["created_at"])

    op.create_table(
        "pipeline_script_versions",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="脚本版本ID"),
        sa.Column("pipeline_id", sa.BigInteger(), nullable=False, comment="流水线ID"),
        sa.Column("version_no", sa.Integer(), nullable=False, comment="版本号，从 1 开始"),
        sa.Column("script", sa.Text(), nullable=False, comment="脚本全文"),
        sa.Column(
            "output_columns",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="保存复验时的输出列",
        ),
        sa.Column(
            "row_count", sa.Integer(), server_default="0", nullable=False, comment="输出行数"
        ),
        sa.Column(
            "duration_ms",
            sa.Integer(),
            server_default="0",
            nullable=False,
            comment="复验执行耗时（毫秒）",
        ),
        sa.Column("created_by_user_id", sa.Integer(), nullable=True, comment="保存人用户ID"),
        *_audit_columns(),
        sa.ForeignKeyConstraint(["pipeline_id"], ["pipelines.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["created_by_user_id"], ["users.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        comment="流水线脚本版本表",
    )
    op.create_index(
        op.f("ix_pipeline_script_versions_is_deleted"), "pipeline_script_versions", ["is_deleted"]
    )
    op.create_index(
        "uq_pipeline_script_versions_pipeline_no",
        "pipeline_script_versions",
        ["pipeline_id", "version_no"],
        unique=True,
    )


def downgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.drop_table("pipeline_script_versions")
    op.drop_table("pipeline_runs")
    op.drop_table("pipeline_versions")
    op.alter_column(
        "pipelines",
        "definition",
        existing_type=postgresql.JSONB(astext_type=sa.Text()),
        existing_nullable=False,
        comment="流水线定义",
        existing_comment="流水线定义：{engine, python: {script, saved_at, output_columns}}",
    )
    op.alter_column(
        "pipelines",
        "domain",
        existing_type=sa.String(length=64),
        server_default="",
        existing_nullable=False,
        existing_comment="业务领域",
    )
    op.alter_column(
        "pipelines",
        "enabled",
        existing_type=sa.Boolean(),
        server_default=sa.text("true"),
        existing_nullable=False,
        comment="是否启用",
        existing_comment="是否启用；只有已发布才能启用",
    )
    op.drop_column("pipelines", "validation_attestation")
    op.drop_column("pipelines", "column_definitions")
