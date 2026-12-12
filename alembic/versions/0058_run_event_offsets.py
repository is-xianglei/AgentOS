"""将运行事件序号分配状态独立于运行记录。

Revision ID: 0058_run_event_offsets
Revises: 0057_remove_run_recovery_state
"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "0058_run_event_offsets"
down_revision = "0057_remove_run_recovery_state"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "run_event_offsets",
        sa.Column("run_type", sa.String(length=16), nullable=False, comment="运行类型"),
        sa.Column("run_id", postgresql.UUID(as_uuid=True), nullable=False, comment="运行ID"),
        sa.Column(
            "last_offset",
            sa.BigInteger(),
            server_default=sa.text("0"),
            nullable=False,
            comment="已分配的最大事件序号",
        ),
        sa.CheckConstraint(
            "run_type IN ('turn', 'activation')",
            name="ck_run_event_offsets_run_type",
        ),
        sa.PrimaryKeyConstraint("run_type", "run_id"),
        comment="运行事件序号分配状态",
    )
    op.execute(
        sa.text(
            "INSERT INTO run_event_offsets (run_type, run_id, last_offset) "
            "SELECT 'turn', id, last_event_offset FROM session_turns "
            "UNION ALL "
            "SELECT 'activation', id, last_event_offset FROM team_activations"
        )
    )


def downgrade() -> None:
    op.drop_table("run_event_offsets")
