"""把附件引用与待消费的用户发言一起持久化。"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "0060_session_input_artifacts"
down_revision = "0059_artifacts"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "session_inputs",
        sa.Column(
            "artifact_ids",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="随发言提交的附件ID列表",
        ),
    )


def downgrade() -> None:
    op.drop_column("session_inputs", "artifact_ids")
