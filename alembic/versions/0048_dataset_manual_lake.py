"""人工数据集的导入任务、分享链接与外部修改（docs/data-integration-design.html D1）。

只建三张新表，不动已有数据。downgrade 删表，未完成的导入任务、分享链接与待审批修改随之丢失；
MinIO 里导入任务的原始文件不随表删除。

Revision ID: 0048_dataset_manual_lake
Revises: 0047_ontology_notifications
"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "0048_dataset_manual_lake"
down_revision = "0047_ontology_notifications"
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
        "dataset_import_jobs",
        sa.Column("id", sa.String(length=36), nullable=False, comment="任务ID（uuid4）"),
        sa.Column("workspace_id", sa.Integer(), nullable=False, comment="所属工作区ID"),
        sa.Column("owner_user_id", sa.Integer(), nullable=False, comment="上传者用户ID"),
        sa.Column("filename", sa.String(length=255), nullable=False, comment="原始文件名"),
        sa.Column(
            "extension", sa.String(length=8), nullable=False, comment="扩展名：csv / xlsx / xls"
        ),
        sa.Column("file_size", sa.BigInteger(), nullable=False, comment="文件字节数"),
        sa.Column(
            "object_key",
            sa.String(length=255),
            nullable=True,
            comment="MinIO 对象键；导入完成后清空",
        ),
        sa.Column("status", sa.String(length=16), nullable=False, comment="状态"),
        sa.Column("progress", sa.Integer(), nullable=False, comment="进度 0~100"),
        sa.Column("phase", sa.String(length=100), nullable=False, comment="阶段文案"),
        sa.Column("error", sa.Text(), nullable=True, comment="失败原因"),
        sa.Column(
            "sheet_name", sa.String(length=100), nullable=True, comment="工作表名；CSV 为 CSV"
        ),
        sa.Column("rowcount", sa.Integer(), nullable=True, comment="全量行数"),
        sa.Column(
            "columns",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="解析出的列：[{name, type}]",
        ),
        sa.Column(
            "preview_rows",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="前 200 行样例",
        ),
        sa.Column(
            "request",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=True,
            comment="最近一次提交的字段设置",
        ),
        sa.Column(
            "result",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=True,
            comment="完成后的数据集摘要",
        ),
        sa.Column("dataset_id", sa.BigInteger(), nullable=True, comment="创建出的数据集ID"),
        *_audit_columns(),
        sa.CheckConstraint(
            "status IN ('queued', 'parsing', 'ready', 'import_queued', 'importing', "
            "'completed', 'failed')",
            name="ck_dataset_import_jobs_status",
        ),
        sa.ForeignKeyConstraint(["workspace_id"], ["workspaces.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["owner_user_id"], ["users.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["dataset_id"], ["datasets.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        comment="数据集导入任务表",
    )
    op.create_index(
        op.f("ix_dataset_import_jobs_is_deleted"), "dataset_import_jobs", ["is_deleted"]
    )
    op.create_index(
        "ix_dataset_import_jobs_owner", "dataset_import_jobs", ["workspace_id", "owner_user_id"]
    )

    op.create_table(
        "dataset_shares",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="分享ID"),
        sa.Column("dataset_id", sa.BigInteger(), nullable=False, comment="数据集ID"),
        sa.Column(
            "token_hash",
            sa.String(length=64),
            nullable=False,
            comment="令牌 SHA-256，公开接口的查找键",
        ),
        sa.Column(
            "token_encrypted",
            sa.Text(),
            server_default="",
            nullable=False,
            comment="Fernet 加密的令牌，列表回显链接用",
        ),
        sa.Column("permission", sa.String(length=8), nullable=False, comment="权限：view / edit"),
        sa.Column(
            "label", sa.String(length=200), server_default="", nullable=False, comment="备注"
        ),
        sa.Column("created_by_user_id", sa.Integer(), nullable=True, comment="创建者用户ID"),
        sa.Column(
            "expires_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="到期时间；空表示长期有效",
        ),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True, comment="停用时间"),
        *_audit_columns(),
        sa.CheckConstraint("permission IN ('view', 'edit')", name="ck_dataset_shares_permission"),
        sa.ForeignKeyConstraint(["dataset_id"], ["datasets.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["created_by_user_id"], ["users.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        comment="人工数据集分享链接表",
    )
    op.create_index(op.f("ix_dataset_shares_is_deleted"), "dataset_shares", ["is_deleted"])
    op.create_index(op.f("ix_dataset_shares_dataset_id"), "dataset_shares", ["dataset_id"])
    op.create_index("uq_dataset_shares_token_hash", "dataset_shares", ["token_hash"], unique=True)

    op.create_table(
        "dataset_share_changes",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="变更ID"),
        sa.Column("share_id", sa.BigInteger(), nullable=False, comment="来源分享ID"),
        sa.Column("dataset_id", sa.BigInteger(), nullable=False, comment="数据集ID"),
        sa.Column("base_version_no", sa.Integer(), nullable=False, comment="提交时看到的版本号"),
        sa.Column(
            "edits",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            comment="{base_version_no, updates, inserts, deletes}",
        ),
        sa.Column(
            "summary",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
            comment="{updated, inserted, deleted, result_rows}",
        ),
        sa.Column("status", sa.String(length=16), nullable=False, comment="状态"),
        sa.Column(
            "review_comment", sa.Text(), server_default="", nullable=False, comment="审批意见"
        ),
        sa.Column("reviewed_by_user_id", sa.Integer(), nullable=True, comment="审批人用户ID"),
        sa.Column("reviewed_at", sa.DateTime(timezone=True), nullable=True, comment="审批时间"),
        sa.Column("applied_version_no", sa.Integer(), nullable=True, comment="通过后生成的版本号"),
        *_audit_columns(),
        sa.CheckConstraint(
            "status IN ('pending', 'approved', 'rejected')",
            name="ck_dataset_share_changes_status",
        ),
        sa.ForeignKeyConstraint(["share_id"], ["dataset_shares.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["dataset_id"], ["datasets.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["reviewed_by_user_id"], ["users.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        comment="人工数据集外部修改表",
    )
    op.create_index(
        op.f("ix_dataset_share_changes_is_deleted"), "dataset_share_changes", ["is_deleted"]
    )
    op.create_index(
        "ix_dataset_share_changes_dataset_status",
        "dataset_share_changes",
        ["dataset_id", "status"],
    )
    op.create_index("ix_dataset_share_changes_share", "dataset_share_changes", ["share_id"])
    op.create_index(
        "uq_dataset_share_changes_pending",
        "dataset_share_changes",
        ["share_id"],
        unique=True,
        postgresql_where=sa.text("status = 'pending' AND is_deleted = false"),
    )


def downgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.drop_table("dataset_share_changes")
    op.drop_table("dataset_shares")
    op.drop_table("dataset_import_jobs")
