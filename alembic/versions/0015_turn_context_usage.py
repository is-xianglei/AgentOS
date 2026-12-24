"""持久化主 Agent 轮次的上下文窗口用量。"""

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

from alembic import op

revision = "0015_turn_context_usage"
down_revision = "0014_task_run_row_limit"
branch_labels = None
depends_on = None

_SCHEMA = "runtime"


def upgrade() -> None:
    # 旧轮次无法从消息历史还原供应商用量，保留 SQL NULL。
    op.add_column(
        "session_turns",
        sa.Column(
            "context_usage",
            JSONB(none_as_null=True),
            nullable=True,
            comment="主 Agent 最近一次成功调用的窗口用量或手动压缩后的预览及压缩标记",
        ),
        schema=_SCHEMA,
    )


def downgrade() -> None:
    op.drop_column("session_turns", "context_usage", schema=_SCHEMA)
