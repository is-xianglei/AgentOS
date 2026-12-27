"""把各场景的模型输出上限保存到工作区策略。"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "0026_workspace_model_policy"
down_revision = "0025_agent_model_provider"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "workspace_model_policies",
        sa.Column("id", sa.Uuid(), nullable=False, comment="策略ID"),
        sa.Column(
            "workspace_id",
            sa.Uuid(),
            nullable=False,
            comment="所属工作区ID（关联 workspaces.id 主键）",
        ),
        sa.Column(
            "max_tokens_by_scenario",
            postgresql.JSONB(),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
            comment="各模型场景的最大输出 token 数",
        ),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False,
            comment="创建时间",
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False,
            comment="更新时间",
        ),
        sa.Column(
            "is_deleted", sa.Boolean(), server_default=sa.false(), nullable=False,
            comment="软删除标记: false 有效 / true 已删除",
        ),
        sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True, comment="软删除时间"),
        sa.ForeignKeyConstraint(
            ["workspace_id"], ["organization.workspaces.id"], ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("workspace_id", name="uq_workspace_model_policies_workspace"),
        schema="agent",
        comment="工作区模型调用策略",
    )
    op.create_index(
        "ix_workspace_model_policies_workspace_id",
        "workspace_model_policies",
        ["workspace_id"],
        schema="agent",
    )
    op.create_index(
        "ix_workspace_model_policies_is_deleted",
        "workspace_model_policies",
        ["is_deleted"],
        schema="agent",
    )


def downgrade() -> None:
    op.drop_index("ix_workspace_model_policies_is_deleted", table_name="workspace_model_policies", schema="agent")
    op.drop_index("ix_workspace_model_policies_workspace_id", table_name="workspace_model_policies", schema="agent")
    op.drop_table("workspace_model_policies", schema="agent")
