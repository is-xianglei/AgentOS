"""为每版探索草稿保留编译依据与验收明细，旧草稿无报告。"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0030_draft_compilation"
down_revision = "0029_workspace_memory_settings"
branch_labels = None
depends_on = None


def upgrade() -> None:
    report = sa.Column(
        "compilation",
        JSONB(),
        nullable=False,
        server_default=sa.text("'{}'"),
        comment="草稿编译计划、修复尝试、来源绑定、错误定位和覆盖统计",
    )
    op.add_column("ontology_exploration_drafts", report, schema="ontology")


def downgrade() -> None:
    op.drop_column("ontology_exploration_drafts", "compilation", schema="ontology")
