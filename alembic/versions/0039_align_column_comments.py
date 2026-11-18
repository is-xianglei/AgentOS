"""迁移历史与 ORM 声明的列注释对齐。

只由迁移建出来的库（如测试库）上 alembic check 报 6 处注释差异，开发库没有：说明迁移历史建不出 ORM 声明的结构
（开发库当初经别的路径改过注释）。按 ORM 的值改；已进入迁移历史的文件不改。开发库上这些列已是 ORM 的值，
upgrade 是等效变更；downgrade 恢复迁移历史原来的值。

Revision ID: 0039_align_column_comments
Revises: 0038_input_prompt_context
"""

import sqlalchemy as sa

from alembic import op

revision = "0039_align_column_comments"
down_revision = "0038_input_prompt_context"
branch_labels = None
depends_on = None

# 只改注释（COMMENT ON COLUMN），不重写表；等锁有上界，撞上长事务时失败重试而不是挡住其他读写。
_LOCK_TIMEOUT = "SET LOCAL lock_timeout = '5s'"

_SOFT_DELETE_FLAG = "软删除标记: false 有效 / true 已删除"
_SOFT_DELETE_TIME = "软删除时间, 空表示未删除"

# (表, 列, 列类型, 可空, ORM 的注释, 迁移历史原来的注释)
_COMMENTS: tuple[tuple[str, str, sa.types.TypeEngine, bool, str, str], ...] = (
    ("model_providers", "is_deleted", sa.Boolean(), False, _SOFT_DELETE_FLAG, "软删除标记"),
    ("model_providers", "deleted_at", sa.DateTime(timezone=True), True, _SOFT_DELETE_TIME, "软删除时间"),
    ("model_roles", "is_deleted", sa.Boolean(), False, _SOFT_DELETE_FLAG, "软删除标记"),
    ("model_roles", "deleted_at", sa.DateTime(timezone=True), True, _SOFT_DELETE_TIME, "软删除时间"),
    (
        "permission_rules",
        "workspace_id",
        sa.Integer(),
        True,
        "所属工作区(scope=global 时必填; NULL 仅表示迁移前遗留规则)",
        "所属工作区; global 规则必填",
    ),
    (
        "sessions",
        "model_provider_id",
        sa.String(length=36),
        True,
        "本会话指定的模型供应商ID",
        "会话选择的模型供应商",
    ),
)


def upgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    for table, column, type_, nullable, orm_comment, history_comment in _COMMENTS:
        op.alter_column(
            table,
            column,
            existing_type=type_,
            existing_nullable=nullable,
            comment=orm_comment,
            existing_comment=history_comment,
        )


def downgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    for table, column, type_, nullable, orm_comment, history_comment in _COMMENTS:
        op.alter_column(
            table,
            column,
            existing_type=type_,
            existing_nullable=nullable,
            comment=history_comment,
            existing_comment=orm_comment,
        )
