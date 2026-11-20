"""客户端发言ID：session_inputs 新增 client_input_id 与按发起用户的部分唯一索引（幂等键）。

docs/short-transaction-design.md §8.1、§8.5：前端为每条发言生成 ID 随请求提交，关联不依赖流是否送达；同一 ID 重复提交
不建第二条输入，返回跟随原输入的流。新会话的请求还没有会话 ID，幂等范围是发起用户；索引只覆盖带 ID 的行，
已软删除的行仍占着它（重复提交不会重新执行）。

Revision ID: 0042_client_input_id
Revises: 0041_drop_legacy_run_state
"""

import sqlalchemy as sa

from alembic import op

revision = "0042_client_input_id"
down_revision = "0041_drop_legacy_run_state"
branch_labels = None
depends_on = None

# 只加一个可空列（不重写表）、建一个部分索引（存量行的新列都是空，索引是空的；建索引期间挡写入，表只有待消费与已入史
# 的输入）；等锁有上界，撞上运行中的后端时失败重试而不是挡住其他读写。
_LOCK_TIMEOUT = "SET LOCAL lock_timeout = '5s'"
_INDEX = "uq_session_inputs_client_input"


def upgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.add_column(
        "session_inputs",
        sa.Column(
            "client_input_id",
            sa.String(length=64),
            nullable=True,
            comment="客户端生成的发言ID(幂等键,同一发起用户内唯一),空表示客户端没有提供",
        ),
    )
    op.create_index(
        _INDEX,
        "session_inputs",
        ["user_id", "client_input_id"],
        unique=True,
        postgresql_where=sa.text("client_input_id IS NOT NULL"),
    )


def downgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.drop_index(_INDEX, table_name="session_inputs")
    op.drop_column("session_inputs", "client_input_id")
