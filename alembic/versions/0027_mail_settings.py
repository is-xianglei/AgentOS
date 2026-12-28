"""新增平台级邮件服务配置，空表表示尚未设置或跳过。"""

import sqlalchemy as sa
from alembic import op

revision = "0027_mail_settings"
down_revision = "0026_workspace_model_policy"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "mail_settings",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=False, comment="固定为 1"),
        sa.Column("enabled", sa.Boolean(), nullable=False, comment="是否启用邮件服务"),
        sa.Column("host", sa.Text(), nullable=False, comment="SMTP 服务器地址"),
        sa.Column("port", sa.Integer(), nullable=False, comment="SMTP 服务器端口"),
        sa.Column("security", sa.Text(), nullable=False, comment="SMTP 连接加密方式"),
        sa.Column("from_email", sa.Text(), nullable=False, comment="发件人邮箱"),
        sa.Column("username", sa.Text(), nullable=False, comment="SMTP 登录账号"),
        sa.Column("encrypted_password", sa.Text(), nullable=False, comment="SMTP 登录凭据密文"),
        sa.Column("timeout_seconds", sa.Integer(), nullable=False, comment="SMTP 请求超时秒数"),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
            comment="创建时间",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
            comment="更新时间",
        ),
        sa.Column(
            "is_deleted",
            sa.Boolean(),
            server_default=sa.false(),
            nullable=False,
            comment="软删除标记: false 有效 / true 已删除",
        ),
        sa.Column("deleted_at", sa.DateTime(timezone=True), comment="软删除时间, 空表示未删除"),
        sa.CheckConstraint("id = 1", name="ck_mail_settings_singleton"),
        sa.CheckConstraint("port BETWEEN 1 AND 65535", name="ck_mail_settings_port"),
        sa.CheckConstraint("security IN ('tls', 'starttls')", name="ck_mail_settings_security"),
        sa.CheckConstraint("timeout_seconds BETWEEN 1 AND 120", name="ck_mail_settings_timeout"),
        schema="organization",
        comment="平台邮件服务配置",
    )
    op.create_index(
        "ix_mail_settings_is_deleted", "mail_settings", ["is_deleted"], schema="organization",
    )


def downgrade() -> None:
    op.drop_index("ix_mail_settings_is_deleted", table_name="mail_settings", schema="organization")
    op.drop_table("mail_settings", schema="organization")
