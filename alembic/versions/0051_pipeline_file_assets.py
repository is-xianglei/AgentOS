"""流水线文件资产表 pipeline_file_assets（docs/data-integration-design.html N4）。

只建新表，不动已有数据。downgrade 删表；MinIO 里的文件不随表删除，需按 file-assets/ 前缀人工清理。

Revision ID: 0051_pipeline_file_assets
Revises: 0050_pipeline_release
"""

import sqlalchemy as sa

from alembic import op

revision = "0051_pipeline_file_assets"
down_revision = "0050_pipeline_release"
branch_labels = None
depends_on = None

# 建新表不重写已有数据；外键要对父表取 SHARE ROW EXCLUSIVE，等锁有上界，撞上长事务时失败重试。
_LOCK_TIMEOUT = "SET LOCAL lock_timeout = '5s'"


def upgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.create_table(
        "pipeline_file_assets",
        sa.Column("id", sa.String(length=36), nullable=False, comment="资产ID（uuid4）"),
        sa.Column("workspace_id", sa.Integer(), nullable=False, comment="所属工作区ID"),
        sa.Column("pipeline_id", sa.BigInteger(), nullable=True, comment="流水线ID"),
        sa.Column("workflow_id", sa.String(length=100), nullable=False, comment="n8n 工作流ID"),
        sa.Column(
            "invocation_id",
            sa.String(length=100),
            nullable=False,
            comment="执行ID：试运行ID或运行ID",
        ),
        sa.Column("owner_user_id", sa.Integer(), nullable=True, comment="触发执行的用户ID"),
        sa.Column(
            "dataset_version_id", sa.BigInteger(), nullable=True, comment="提交后关联的数据集版本ID"
        ),
        sa.Column("purpose", sa.String(length=16), nullable=False, comment="用途：preview / run"),
        sa.Column("status", sa.String(length=16), nullable=False, comment="状态"),
        sa.Column("idempotency_key", sa.String(length=200), nullable=False, comment="上传幂等键"),
        sa.Column("original_name", sa.String(length=500), nullable=False, comment="原始文件名"),
        sa.Column("object_key", sa.Text(), nullable=True, comment="MinIO 对象键；删除后清空"),
        sa.Column("size", sa.BigInteger(), nullable=False, comment="字节数"),
        sa.Column("content_type", sa.String(length=200), nullable=False, comment="内容类型"),
        sa.Column("sha256", sa.String(length=64), nullable=False, comment="内容 SHA-256"),
        sa.Column(
            "expires_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="过期时间；空表示永久保留",
        ),
        sa.Column(
            "share_token_hash", sa.String(length=64), nullable=True, comment="匿名分享令牌 SHA-256"
        ),
        sa.Column(
            "share_token_encrypted", sa.Text(), nullable=True, comment="Fernet 加密的匿名分享令牌"
        ),
        sa.Column(
            "share_created_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="匿名分享创建时间",
        ),
        sa.Column(
            "share_revoked_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="匿名分享吊销时间",
        ),
        sa.Column("committed_at", sa.DateTime(timezone=True), nullable=True, comment="提交时间"),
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
        sa.CheckConstraint("purpose IN ('preview', 'run')", name="ck_pipeline_file_assets_purpose"),
        sa.CheckConstraint(
            "status IN ('ready', 'committed', 'deleted')", name="ck_pipeline_file_assets_status"
        ),
        sa.ForeignKeyConstraint(["workspace_id"], ["workspaces.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["pipeline_id"], ["pipelines.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["owner_user_id"], ["users.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(
            ["dataset_version_id"], ["dataset_versions.id"], ondelete="CASCADE"
        ),
        sa.PrimaryKeyConstraint("id"),
        comment="流水线文件资产表",
    )
    op.create_index(
        op.f("ix_pipeline_file_assets_is_deleted"), "pipeline_file_assets", ["is_deleted"]
    )
    op.create_index(
        "uq_pipeline_file_assets_invocation_key",
        "pipeline_file_assets",
        ["pipeline_id", "invocation_id", "idempotency_key"],
        unique=True,
    )
    op.create_index(
        "ix_pipeline_file_assets_expiry", "pipeline_file_assets", ["status", "expires_at"]
    )
    op.create_index(
        "uq_pipeline_file_assets_share", "pipeline_file_assets", ["share_token_hash"], unique=True
    )


def downgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.drop_table("pipeline_file_assets")
