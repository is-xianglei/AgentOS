"""移除 Agent 回合与队友激活的恢复状态。

Revision ID: 0057_remove_run_recovery_state
Revises: 0055_exploration_drafts
"""

import sqlalchemy as sa

from alembic import op

revision = "0057_remove_run_recovery_state"
down_revision = "0055_exploration_drafts"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.drop_index("ix_session_turns_lease_expires_at", table_name="session_turns")
    op.drop_index("ix_session_turns_queued", table_name="session_turns")
    op.drop_index("ix_team_activations_lease_expires_at", table_name="team_activations")
    op.drop_index("ix_team_activations_queued", table_name="team_activations")
    op.drop_column("session_turns", "lease_expires_at")
    op.drop_column("session_turns", "lease_owner")
    op.drop_column("team_activations", "lease_expires_at")
    op.drop_column("team_activations", "lease_owner")
    op.drop_column("session_turns", "attempt")
    op.drop_column("team_activations", "attempt")


def downgrade() -> None:
    op.add_column(
        "team_activations",
        sa.Column(
            "attempt",
            sa.Integer(),
            server_default=sa.text("0"),
            nullable=False,
            comment="执行尝试次数",
        ),
    )
    op.add_column(
        "session_turns",
        sa.Column(
            "attempt",
            sa.Integer(),
            server_default=sa.text("0"),
            nullable=False,
            comment="执行尝试次数",
        ),
    )
    op.add_column(
        "team_activations",
        sa.Column(
            "lease_owner",
            sa.String(length=160),
            nullable=True,
            comment="执行租约持有者(进程实例ID加执行ID),为空表示没有执行中的任务",
        ),
    )
    op.add_column(
        "team_activations",
        sa.Column(
            "lease_expires_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="执行租约到期时间,心跳续约,过期后可被回收",
        ),
    )
    op.add_column(
        "session_turns",
        sa.Column(
            "lease_owner",
            sa.String(length=160),
            nullable=True,
            comment="执行租约持有者(进程实例ID加执行ID),为空表示没有执行中的任务",
        ),
    )
    op.add_column(
        "session_turns",
        sa.Column(
            "lease_expires_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="执行租约到期时间,心跳续约,过期后可被回收或重新认领",
        ),
    )
    op.create_index(
        "ix_team_activations_lease_expires_at",
        "team_activations",
        ["lease_expires_at"],
        postgresql_where=sa.text("lease_owner IS NOT NULL"),
    )
    op.create_index(
        "ix_team_activations_queued",
        "team_activations",
        ["created_at"],
        postgresql_where=sa.text("status = 'queued'"),
    )
    op.create_index(
        "ix_session_turns_lease_expires_at",
        "session_turns",
        ["lease_expires_at"],
        postgresql_where=sa.text("lease_owner IS NOT NULL"),
    )
    op.create_index(
        "ix_session_turns_queued",
        "session_turns",
        ["created_at"],
        postgresql_where=sa.text("status = 'queued'"),
    )
