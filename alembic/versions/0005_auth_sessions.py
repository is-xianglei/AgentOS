"""增加 Refresh Token 会话记录，支持轮换与撤销。"""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import UUID


revision = "0005_auth_sessions"
down_revision = "0004_mapping_knowledge"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "auth_sessions",
        sa.Column("id", UUID(as_uuid=True), nullable=False, comment="认证会话ID"),
        sa.Column(
            "user_id",
            UUID(as_uuid=True),
            nullable=False,
            comment="用户ID（关联 users.id 主键）",
        ),
        sa.Column(
            "workspace_id",
            UUID(as_uuid=True),
            nullable=True,
            comment=(
                "Token 绑定的工作区ID（关联 workspaces.id 主键），"
            "无工作区时为空"
            ),
        ),
        sa.Column(
            "token_hash",
            sa.String(length=64),
            nullable=False,
            comment="Refresh Token 的 SHA-256 摘要，不保存原始令牌",
        ),
        sa.Column(
            "expires_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Refresh Token 过期时间",
        ),
        sa.Column(
            "revoked_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="撤销时间，空表示尚未撤销",
        ),
        sa.Column(
            "replaced_by_id",
            UUID(as_uuid=True),
            nullable=True,
            comment="轮换后替代会话ID（关联 auth_sessions.id 主键）",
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
            comment="软删除标记: false 有效 / true 已删除",
        ),
        sa.Column(
            "deleted_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="软删除时间, 空表示未删除",
        ),
        sa.ForeignKeyConstraint(
            ["user_id"], ["organization.users.id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(
            ["workspace_id"], ["organization.workspaces.id"], ondelete="SET NULL"
        ),
        sa.ForeignKeyConstraint(
            ["replaced_by_id"], ["organization.auth_sessions.id"], ondelete="SET NULL"
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("token_hash", name="uq_auth_sessions_token_hash"),
        schema="organization",
        comment="认证 Refresh Token 会话（仅保存摘要）",
    )
    op.create_index(
        "ix_auth_sessions_user_id", "auth_sessions", ["user_id"], schema="organization"
    )
    op.create_index(
        "ix_auth_sessions_expires_at", "auth_sessions", ["expires_at"], schema="organization"
    )
    op.create_index(
        "ix_auth_sessions_revoked_at", "auth_sessions", ["revoked_at"], schema="organization"
    )
    op.create_index(
        "ix_auth_sessions_is_deleted", "auth_sessions", ["is_deleted"], schema="organization"
    )


def downgrade() -> None:
    op.drop_index(
        "ix_auth_sessions_is_deleted",
        table_name="auth_sessions",
        schema="organization",
    )
    op.drop_index(
        "ix_auth_sessions_revoked_at",
        table_name="auth_sessions",
        schema="organization",
    )
    op.drop_index(
        "ix_auth_sessions_expires_at",
        table_name="auth_sessions",
        schema="organization",
    )
    op.drop_index(
        "ix_auth_sessions_user_id",
        table_name="auth_sessions",
        schema="organization",
    )
    op.drop_table("auth_sessions", schema="organization")
