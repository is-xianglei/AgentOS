"""增加外部数据库数据源与使用授权。"""

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB, UUID

from alembic import op

revision = "0011_pipeline_data_sources"
down_revision = "0010_sentinel_cdc_outbox"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "data_sources",
        sa.Column("id", UUID(as_uuid=True), nullable=False, comment="数据源ID"),
        sa.Column(
            "workspace_id",
            UUID(as_uuid=True),
            nullable=False,
            comment="所属工作区ID（关联 workspaces.id 主键）",
        ),
        sa.Column("name", sa.String(120), nullable=False, comment="数据源名称"),
        sa.Column(
            "source_type",
            sa.String(20),
            nullable=False,
            comment="数据库类型: mysql/postgresql/starrocks",
        ),
        sa.Column("host", sa.String(255), nullable=False, comment="数据库主机或域名"),
        sa.Column("port", sa.Integer(), nullable=False, comment="数据库服务端口"),
        sa.Column("database_name", sa.String(255), nullable=False, comment="数据库名称"),
        sa.Column("username", sa.String(255), nullable=False, comment="只读连接账号"),
        sa.Column("password", sa.Text(), nullable=False, comment="连接密码，仅服务端使用"),
        sa.Column(
            "ssl_config",
            JSONB(),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
            comment="TLS 配置，不含私密密钥",
        ),
        sa.Column(
            "extra_config",
            JSONB(),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
            comment="数据源扩展配置",
        ),
        sa.Column(
            "connection_version",
            sa.Integer(),
            nullable=False,
            server_default="1",
            comment="连接配置版本",
        ),
        sa.Column(
            "status", sa.String(16), nullable=False, server_default="pending", comment="连接状态"
        ),
        sa.Column("last_error", sa.Text(), nullable=True, comment="最近脱敏错误"),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
            comment="创建时间",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
            comment="更新时间",
        ),
        sa.Column(
            "is_deleted",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
            comment="软删除标记",
        ),
        sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True, comment="软删除时间"),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["workspace_id"], ["organization.workspaces.id"], ondelete="CASCADE"
        ),
        sa.UniqueConstraint("workspace_id", "name", name="uq_data_sources_workspace_name"),
        sa.CheckConstraint(
            "source_type IN ('mysql', 'postgresql', 'starrocks')", name="ck_data_sources_type"
        ),
        sa.CheckConstraint(
            "status IN ('pending', 'active', 'disabled', 'error')", name="ck_data_sources_status"
        ),
        schema="pipeline",
        comment="外部数据库数据源连接",
    )
    op.create_index(
        "ix_data_sources_workspace_status",
        "data_sources",
        ["workspace_id", "status"],
        schema="pipeline",
    )
    op.create_index("ix_data_sources_is_deleted", "data_sources", ["is_deleted"], schema="pipeline")
    op.create_table(
        "data_source_grants",
        sa.Column("id", UUID(as_uuid=True), nullable=False, comment="授权ID"),
        sa.Column(
            "data_source_id",
            UUID(as_uuid=True),
            nullable=False,
            comment="数据源ID（关联 data_sources.id 主键）",
        ),
        sa.Column(
            "member_id",
            UUID(as_uuid=True),
            nullable=False,
            comment="工作区成员ID（关联 workspace_members.id 主键）",
        ),
        sa.Column(
            "granted_by",
            UUID(as_uuid=True),
            nullable=True,
            comment="授权人ID（关联 users.id 主键）",
        ),
        sa.Column(
            "can_query",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("true"),
            comment="是否允许查询",
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
            comment="创建时间",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
            comment="更新时间",
        ),
        sa.Column(
            "is_deleted",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
            comment="软删除标记",
        ),
        sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True, comment="软删除时间"),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["data_source_id"], ["pipeline.data_sources.id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(
            ["member_id"], ["organization.workspace_members.id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(["granted_by"], ["organization.users.id"], ondelete="SET NULL"),
        sa.UniqueConstraint(
            "data_source_id", "member_id", name="uq_data_source_grants_source_member"
        ),
        schema="pipeline",
        comment="数据源使用授权",
    )
    op.create_index(
        "ix_data_source_grants_member", "data_source_grants", ["member_id"], schema="pipeline"
    )
    op.create_index(
        "ix_data_source_grants_is_deleted", "data_source_grants", ["is_deleted"], schema="pipeline"
    )


def downgrade() -> None:
    op.drop_index(
        "ix_data_source_grants_is_deleted", table_name="data_source_grants", schema="pipeline"
    )
    op.drop_index(
        "ix_data_source_grants_member", table_name="data_source_grants", schema="pipeline"
    )
    op.drop_table("data_source_grants", schema="pipeline")
    op.drop_index("ix_data_sources_is_deleted", table_name="data_sources", schema="pipeline")
    op.drop_index("ix_data_sources_workspace_status", table_name="data_sources", schema="pipeline")
    op.drop_table("data_sources", schema="pipeline")
