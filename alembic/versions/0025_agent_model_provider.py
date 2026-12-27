"""允许 Agent 精确绑定工作区的对话模型。"""

import sqlalchemy as sa

from alembic import op

revision = "0025_agent_model_provider"
down_revision = "0024_admin_model_management"
branch_labels = None
depends_on = None


def upgrade() -> None:
    column = sa.Column(
        "model_provider_id",
        sa.Uuid(),
        nullable=True,
        comment="指定的工作区模型ID（关联 model_providers.provider_id 主键）",
    )
    op.add_column("agents", column, schema="agent")
    op.create_foreign_key(
        "fk_agents_model_provider",
        "agents",
        "model_providers",
        ["model_provider_id"],
        ["provider_id"],
        source_schema="agent",
        referent_schema="agent",
        ondelete="RESTRICT",
    )
    op.create_index("ix_agents_model_provider_id", "agents", ["model_provider_id"], schema="agent")


def downgrade() -> None:
    op.drop_index("ix_agents_model_provider_id", table_name="agents", schema="agent")
    op.drop_constraint("fk_agents_model_provider", "agents", schema="agent", type_="foreignkey")
    op.drop_column("agents", "model_provider_id", schema="agent")
