"""每个工作区独立保存一份邮件配置或跳过记录。"""

from uuid import UUID

from sqlalchemy import CheckConstraint, ForeignKey, Text
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base


class MailSettingsRecord(Base):
    __tablename__ = "mail_settings"
    __table_args__ = (
        CheckConstraint("port BETWEEN 1 AND 65535", name="ck_mail_settings_port"),
        CheckConstraint("security IN ('tls', 'starttls')", name="ck_mail_settings_security"),
        CheckConstraint("timeout_seconds BETWEEN 1 AND 120", name="ck_mail_settings_timeout"),
        {"schema": "organization", "comment": "工作区邮件服务配置"},
    )

    workspace_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="CASCADE"),
        primary_key=True,
        comment="所属工作区ID（关联 workspaces.id 主键）",
    )
    enabled: Mapped[bool] = mapped_column(comment="是否启用邮件服务")
    host: Mapped[str] = mapped_column(Text, comment="SMTP 服务器地址")
    port: Mapped[int] = mapped_column(comment="SMTP 服务器端口")
    security: Mapped[str] = mapped_column(Text, comment="SMTP 连接加密方式")
    from_email: Mapped[str] = mapped_column(Text, comment="发件人邮箱")
    username: Mapped[str] = mapped_column(Text, comment="SMTP 登录账号")
    encrypted_password: Mapped[str] = mapped_column(Text, comment="SMTP 登录凭据密文")
    timeout_seconds: Mapped[int] = mapped_column(comment="SMTP 请求超时秒数")
