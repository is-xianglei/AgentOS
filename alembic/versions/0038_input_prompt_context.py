"""运行输入的 UserPromptSubmit 附加上下文：session_inputs 新增 additional_context。

docs/short-transaction-design.md §8.1：UserPromptSubmit hook 在提交发言的 HTTP 动作里、入队之前对每条用户发言
执行一次，附加上下文作为该输入的数据随入队落库；组装模型请求时按输入取出，追加在它入史的那条 user 消息之后，
不改写发言原文。续跑不再重新执行 hook。

Revision ID: 0038_input_prompt_context
Revises: 0037_durable_execution
"""

import sqlalchemy as sa

from alembic import op

revision = "0038_input_prompt_context"
down_revision = "0037_durable_execution"
branch_labels = None
depends_on = None

# 只加一个可空列，不重写表；等锁有上界，撞上长事务时失败重试而不是挡住其他读写。
_LOCK_TIMEOUT = "SET LOCAL lock_timeout = '5s'"


def upgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.add_column(
        "session_inputs",
        sa.Column(
            "additional_context",
            sa.Text(),
            nullable=True,
            comment="UserPromptSubmit hook 给出的附加上下文,只进模型请求不改写原文,空表示没有",
        ),
    )


def downgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.drop_column("session_inputs", "additional_context")
