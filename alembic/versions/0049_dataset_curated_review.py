"""成品数据集审核的行级修正与迁移任务（docs/data-integration-design.html D2）。

只建两张新表，不动已有数据。downgrade 删表，未批准的修正与迁移任务记录随之丢失；已批准的修正已写进
物理表与变更集，不受影响。

Revision ID: 0049_dataset_curated_review
Revises: 0048_dataset_manual_lake
"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "0049_dataset_curated_review"
down_revision = "0048_dataset_manual_lake"
branch_labels = None
depends_on = None

# 建新表不重写已有数据；外键要对父表取 SHARE ROW EXCLUSIVE，等锁有上界，撞上长事务时失败重试。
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
    op.create_table(
        "dataset_review_edits",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="修正ID"),
        sa.Column("dataset_id", sa.BigInteger(), nullable=False, comment="数据集ID"),
        sa.Column(
            "dataset_version_id",
            sa.BigInteger(),
            nullable=False,
            comment="审核的版本ID（即审核ID）",
        ),
        sa.Column(
            "row_pk",
            sa.Text(),
            nullable=False,
            comment="行主键：单主键为值本身，复合主键为紧凑 JSON 数组",
        ),
        sa.Column("field_name", sa.String(length=200), nullable=False, comment="字段标识"),
        sa.Column("old_value", sa.Text(), nullable=True, comment="客户端看到的原值"),
        sa.Column("new_value", sa.Text(), nullable=True, comment="新值"),
        sa.Column("edited_by_user_id", sa.Integer(), nullable=True, comment="修改人用户ID"),
        *_audit_columns(),
        sa.ForeignKeyConstraint(["dataset_id"], ["datasets.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(
            ["dataset_version_id"], ["dataset_versions.id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(["edited_by_user_id"], ["users.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        comment="成品数据集审核行级修正表",
    )
    op.create_index(
        op.f("ix_dataset_review_edits_is_deleted"), "dataset_review_edits", ["is_deleted"]
    )
    op.create_index(
        "ix_dataset_review_edits_version", "dataset_review_edits", ["dataset_version_id", "id"]
    )

    op.create_table(
        "dataset_migration_jobs",
        sa.Column("id", sa.String(length=36), nullable=False, comment="任务ID（uuid4）"),
        sa.Column("workspace_id", sa.Integer(), nullable=False, comment="所属工作区ID"),
        sa.Column("owner_user_id", sa.Integer(), nullable=False, comment="提交人用户ID"),
        sa.Column("source_dataset_id", sa.BigInteger(), nullable=True, comment="源成品数据集ID"),
        sa.Column(
            "source_dataset_name", sa.String(length=200), nullable=False, comment="源成品数据集名称"
        ),
        sa.Column("target_name", sa.String(length=220), nullable=False, comment="副本名称"),
        sa.Column("status", sa.String(length=16), nullable=False, comment="状态"),
        sa.Column("progress", sa.Integer(), nullable=False, comment="进度 0~100"),
        sa.Column("phase", sa.String(length=100), nullable=False, comment="阶段文案"),
        sa.Column("error", sa.Text(), nullable=True, comment="失败原因"),
        sa.Column(
            "result",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=True,
            comment="完成后的副本摘要",
        ),
        sa.Column("dataset_id", sa.BigInteger(), nullable=True, comment="生成的人工数据集ID"),
        *_audit_columns(),
        sa.CheckConstraint(
            "status IN ('queued', 'running', 'completed', 'failed')",
            name="ck_dataset_migration_jobs_status",
        ),
        sa.ForeignKeyConstraint(["workspace_id"], ["workspaces.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["owner_user_id"], ["users.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["source_dataset_id"], ["datasets.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["dataset_id"], ["datasets.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        comment="成品数据集迁移任务表",
    )
    op.create_index(
        op.f("ix_dataset_migration_jobs_is_deleted"), "dataset_migration_jobs", ["is_deleted"]
    )
    op.create_index(
        "ix_dataset_migration_jobs_owner",
        "dataset_migration_jobs",
        ["workspace_id", "owner_user_id", "created_at"],
    )


def downgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.drop_table("dataset_migration_jobs")
    op.drop_table("dataset_review_edits")
