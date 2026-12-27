"""为每个应用草稿登记独立的开发卷和临时沙箱。"""

import sqlalchemy as sa

from alembic import op

revision = "0021_application_workspaces"
down_revision = "0020_memory_scope"
branch_labels = None
depends_on = None

_SCHEMA = "application"
_TABLE = "application_workspaces"


def upgrade() -> None:
    op.create_table(
        _TABLE,
        sa.Column(
            "id", sa.Uuid(), primary_key=True, comment="开发工作区 ID，也是持久卷名称的唯一后缀"
        ),
        sa.Column(
            "application_version_id",
            sa.Uuid(),
            sa.ForeignKey(f"{_SCHEMA}.application_versions.id", ondelete="RESTRICT"),
            nullable=False,
            comment="所属应用草稿 ID（关联 application_versions.id 主键）",
        ),
        sa.Column(
            "edit_sequence", sa.BigInteger(), nullable=False, comment="卷内源码最近保存的编辑序号"
        ),
        sa.Column(
            "owner_session_id",
            sa.Uuid(),
            comment="未保存改动的归属会话 ID（关联 sessions.id 主键，删除会话后仍保留改动）",
        ),
        sa.Column(
            "initialized", sa.Boolean(), server_default=sa.false(), nullable=False,
            comment="是否已经完成首次源码恢复",
        ),
        sa.Column("sandbox_id", sa.Text(), comment="当前 Cube 沙箱外部标识"),
        sa.Column("access_token", sa.Text(), comment="沙箱数据面访问凭据"),
        sa.Column("operation_id", sa.Uuid(), comment="当前工具操作或回收任务的租约标识"),
        sa.Column("operation_deadline", sa.DateTime(timezone=True), comment="操作租约到期时间"),
        sa.Column(
            "cleaned_at", sa.DateTime(timezone=True), comment="沙箱与持久卷全部回收成功的时间"
        ),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now(),
            comment="创建时间",
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now(),
            comment="更新时间",
        ),
        sa.Column(
            "is_deleted", sa.Boolean(), nullable=False, server_default=sa.false(),
            comment="软删除标记: false 有效 / true 已删除",
        ),
        sa.Column("deleted_at", sa.DateTime(timezone=True), comment="软删除时间, 空表示未删除"),
        sa.CheckConstraint(
            "(operation_id IS NULL) = (operation_deadline IS NULL) AND edit_sequence >= 0",
            name="ck_application_workspaces_operation",
        ),
        schema=_SCHEMA,
        comment="应用草稿的独立开发卷和沙箱",
    )
    op.create_index(
        "uq_application_workspaces_active", _TABLE, ["application_version_id"],
        schema=_SCHEMA, unique=True, postgresql_where=sa.text("is_deleted = false"),
    )
    op.create_index(
        "ix_application_workspaces_cleanup", _TABLE, ["operation_deadline"],
        schema=_SCHEMA, postgresql_where=sa.text("is_deleted AND cleaned_at IS NULL"),
    )
    op.create_index("ix_application_workspaces_is_deleted", _TABLE, ["is_deleted"], schema=_SCHEMA)


def downgrade() -> None:
    op.drop_table(_TABLE, schema=_SCHEMA)
