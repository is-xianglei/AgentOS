"""删除对话模式：sessions 删去 mode_slug 列（标准模式 / 极速模式整体下线）。

不回填：模式下线后会话只按思考强度 thinking_effort 运行；原极速会话的 thinking_effort 已锁成 fast，
删列后按普通会话运行。
downgrade 按 0027 的原定义把列加回（String(20)、NOT NULL、server_default 'standard'、注释「对话模式」），
存量行一律回到 standard，原先的 turbo 值不可恢复。

Revision ID: 0044_drop_session_mode_slug
Revises: 0043_subagent_run_agent_name
"""

import sqlalchemy as sa

from alembic import op

revision = "0044_drop_session_mode_slug"
down_revision = "0043_subagent_run_agent_name"
branch_labels = None
depends_on = None

# 删列只改目录、加带常量默认值的列不重写表，持锁时间短。
# 等锁有上界，撞上运行中的后端时失败重试而不是挡住其他读写。
_LOCK_TIMEOUT = "SET LOCAL lock_timeout = '5s'"


def upgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.drop_column("sessions", "mode_slug")


def downgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.add_column(
        "sessions",
        sa.Column(
            "mode_slug",
            sa.String(20),
            nullable=False,
            server_default="standard",
            comment="对话模式",
        ),
    )
