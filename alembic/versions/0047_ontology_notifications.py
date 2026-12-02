"""本体站内通知表 ontology_notifications（同参考项目 Notification）：动作的通知规则在执行事务里写入。

只建新表，不动已有数据。downgrade 删表，已写下的通知随之丢失。

Revision ID: 0047_ontology_notifications
Revises: 0046_ontology_tables
"""

import sqlalchemy as sa

from alembic import op

revision = "0047_ontology_notifications"
down_revision = "0046_ontology_tables"
branch_labels = None
depends_on = None

# 建新表不重写已有数据；外键要对父表取 SHARE ROW EXCLUSIVE，等锁有上界，撞上长事务时失败重试。
_LOCK_TIMEOUT = "SET LOCAL lock_timeout = '5s'"


def upgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.create_table(
        "ontology_notifications",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="通知ID"),
        sa.Column("ontology_id", sa.BigInteger(), nullable=False, comment="所属本体ID"),
        sa.Column("release_id", sa.BigInteger(), nullable=True, comment="写入时的发布ID"),
        sa.Column(
            "action_log_id", sa.BigInteger(), nullable=True, comment="写下这条通知的动作日志ID"
        ),
        sa.Column("action_id", sa.UUID(as_uuid=False), nullable=False, comment="动作ID"),
        sa.Column(
            "sentinel_id", sa.UUID(as_uuid=False), nullable=True, comment="由哨兵触发时的哨兵ID"
        ),
        sa.Column(
            "channel", sa.String(length=16), nullable=False, comment="通道，第一版只有 internal"
        ),
        sa.Column("recipient", sa.String(length=200), nullable=False, comment="收件人"),
        sa.Column(
            "subject", sa.String(length=200), nullable=False, comment="主题；规则没配时取动作名"
        ),
        sa.Column("body", sa.Text(), nullable=False, comment="正文"),
        sa.Column("related_object_id", sa.String(length=64), nullable=True, comment="相关实例 key"),
        sa.Column("status", sa.String(length=16), nullable=False, comment="状态：delivered"),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
            comment="创建时间",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
            comment="更新时间",
        ),
        sa.Column(
            "is_deleted",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
            comment="软删除标记: false 有效 / true 已删除",
        ),
        sa.Column(
            "deleted_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="软删除时间, 空表示未删除",
        ),
        sa.CheckConstraint("status IN ('delivered')", name="ck_ontology_notifications_status"),
        sa.ForeignKeyConstraint(["ontology_id"], ["ontologies.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["release_id"], ["ontology_versions.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(
            ["action_log_id"], ["ontology_action_logs.id"], ondelete="SET NULL"
        ),
        sa.PrimaryKeyConstraint("id"),
        comment="本体站内通知表",
    )
    op.create_index(
        op.f("ix_ontology_notifications_is_deleted"),
        "ontology_notifications",
        ["is_deleted"],
        unique=False,
    )
    op.create_index(
        "ix_ontology_notifications_release_created",
        "ontology_notifications",
        ["ontology_id", "release_id", "created_at"],
        unique=False,
    )


def downgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.drop_index("ix_ontology_notifications_release_created", table_name="ontology_notifications")
    op.drop_index(op.f("ix_ontology_notifications_is_deleted"), table_name="ontology_notifications")
    op.drop_table("ontology_notifications")
