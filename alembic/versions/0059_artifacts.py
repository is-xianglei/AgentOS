"""会话附件资源表。"""

import sqlalchemy as sa

from alembic import op

revision = "0059_artifacts"
down_revision = "0058_run_event_offsets"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "artifacts",
        sa.Column("id", sa.String(length=36), nullable=False, comment="附件ID（UUID）"),
        sa.Column("workspace_id", sa.Integer(), nullable=False, comment="所属工作区ID"),
        sa.Column("owner_user_id", sa.Integer(), nullable=False, comment="上传用户ID"),
        sa.Column("original_name", sa.String(length=500), nullable=False, comment="原始文件名"),
        sa.Column("content_type", sa.String(length=200), nullable=False, comment="媒体类型"),
        sa.Column("size", sa.BigInteger(), nullable=False, comment="文件大小（字节）"),
        sa.Column("sha256", sa.String(length=64), nullable=False, comment="内容 SHA-256"),
        sa.Column("object_key", sa.Text(), nullable=False, comment="对象存储键"),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
            comment="创建时间",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
            comment="更新时间",
        ),
        sa.Column(
            "is_deleted",
            sa.Boolean(),
            server_default=sa.false(),
            nullable=False,
            comment="软删除标记: false 有效 / true 已删除",
        ),
        sa.Column(
            "deleted_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="软删除时间, 空表示未删除",
        ),
        sa.ForeignKeyConstraint(["workspace_id"], ["workspaces.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["owner_user_id"], ["users.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        comment="会话附件资源元数据",
    )
    op.create_index("ix_artifacts_workspace_id", "artifacts", ["workspace_id"])
    op.create_index("ix_artifacts_owner_user_id", "artifacts", ["owner_user_id"])
    op.create_index("ix_artifacts_is_deleted", "artifacts", ["is_deleted"])
    op.create_index("ix_artifacts_workspace_created", "artifacts", ["workspace_id", "created_at"])
    op.create_index("ix_artifacts_workspace_sha256", "artifacts", ["workspace_id", "sha256"])


def downgrade() -> None:
    op.drop_index("ix_artifacts_workspace_sha256", table_name="artifacts")
    op.drop_index("ix_artifacts_workspace_created", table_name="artifacts")
    op.drop_index("ix_artifacts_is_deleted", table_name="artifacts")
    op.drop_index("ix_artifacts_owner_user_id", table_name="artifacts")
    op.drop_index("ix_artifacts_workspace_id", table_name="artifacts")
    op.drop_table("artifacts")
