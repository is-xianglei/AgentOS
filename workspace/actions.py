"""工作区操作的外部副作用。"""

import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit
from uuid import UUID

from aiosmtplib.errors import SMTPException
from fastapi_mail import (
    ConnectionConfig,
    FastMail,
    MessageSchema,
    MessageType,
    MultipartSubtypeEnum,
)
from fastapi_mail.errors import ConnectionErrors
from jinja2 import Environment, FileSystemLoader, StrictUndefined, select_autoescape
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from core.errors import AgentException
from workspace import service as workspace_scripts
from workspace.schemas import WorkspaceInvitationEmailResponse

logger = logging.getLogger(__name__)

_MAIL_TEMPLATES = Environment(
    loader=FileSystemLoader(Path(__file__).with_name("templates")),
    autoescape=select_autoescape(("html",)),
    undefined=StrictUndefined,
)


def render_registration_invitation_html(
    invitation_url: str,
    expires_utc: str,
    *,
    greeting: str = "你好！",
) -> str:
    """渲染注册邀请邮件，收件链接等动态字段由模板引擎转义。"""
    template = _MAIL_TEMPLATES.get_template("registration_invitation.html")
    return template.render(
        invitation_url=invitation_url,
        expires_utc=expires_utc,
        greeting=greeting,
    )


async def send_registration_invitation(
    db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    email: str,
    expires_at: datetime,
    *,
    recipient_name: str | None = None,
    request_id: str | None = None,
) -> WorkspaceInvitationEmailResponse:
    """先保存注册链接，再通过 SMTP 发送。发信异常时保留链接供管理员复制。"""
    public_base_url = settings.public_base_url
    if not public_base_url or not settings.smtp_host or not settings.smtp_from_email:
        raise AgentException.message(
            "注册邀请邮件未配置，请检查对外访问地址、SMTP 主机和发件邮箱",
            status_code=503,
            error_code="INVITATION_EMAIL_NOT_CONFIGURED",
        )
    try:
        public_url = urlsplit(public_base_url)
        valid_url = (
            public_url.scheme in {"http", "https"}
            and public_url.hostname is not None
            and public_url.username is None
            and not any(character.isspace() for character in public_base_url)
        )
    except ValueError:
        valid_url = False
    if not valid_url:
        raise AgentException.message(
            "注册邀请邮件的对外访问地址无效",
            status_code=503,
            error_code="INVITATION_EMAIL_NOT_CONFIGURED",
        )
    if bool(settings.smtp_username) != bool(settings.smtp_password):
        raise AgentException.message(
            "SMTP 用户名和密码必须同时配置或同时留空",
            status_code=503,
            error_code="INVITATION_EMAIL_NOT_CONFIGURED",
        )

    config = ConnectionConfig(
        MAIL_USERNAME=settings.smtp_username or "",
        MAIL_PASSWORD=settings.smtp_password or SecretStr(""),
        MAIL_SERVER=settings.smtp_host,
        MAIL_PORT=settings.smtp_port,
        MAIL_FROM=settings.smtp_from_email,
        MAIL_FROM_NAME="Hyperreal",
        MAIL_STARTTLS=settings.smtp_security == "starttls",
        MAIL_SSL_TLS=settings.smtp_security == "tls",
        MAIL_DEBUG=0,
        SUPPRESS_SEND=0,
        USE_CREDENTIALS=bool(settings.smtp_username),
        VALIDATE_CERTS=True,
        TIMEOUT=settings.smtp_timeout_seconds,
    )
    mailer = FastMail(config)
    invitation = await workspace_scripts.create_invitation_link(
        db,
        workspace_id,
        actor_user_id,
        expires_at,
        recipient_email=email,
    )
    invitation_url = f"{public_base_url}/#/workspace-invite/{invitation.token}"
    expires_utc = invitation.expires_at.astimezone(UTC).strftime("%Y-%m-%d %H:%M UTC")
    greeting = f"{recipient_name}，你好！" if recipient_name else "你好！"
    plain_body = (
        f"{greeting}\n\n"
        "你受邀注册 Hyperreal 并申请加入工作区。\n\n"
        f"打开邀请链接：{invitation_url}\n"
        f"请于 {expires_utc} 前提交申请。工作区管理员审核通过后即可加入。\n\n"
        "已有 Hyperreal 账号？打开邀请后可登录并提交申请。\n\n"
        "如果你没有预期收到此邀请，可以忽略这封邮件。"
    )
    html_body = render_registration_invitation_html(
        invitation_url, expires_utc, greeting=greeting
    )
    message_data = {
        "recipients": [email],
        "subject": "你受邀注册 Hyperreal",
        "body": plain_body,
        "alternative_body": html_body,
        "subtype": MessageType.plain,
        "multipart_subtype": MultipartSubtypeEnum.alternative,
    }
    message = MessageSchema.model_validate(message_data)

    await db.commit()
    email_status: Literal["sent", "failed"] = "sent"
    try:
        await mailer.send_message(message)
    except (ConnectionErrors, SMTPException, OSError) as exc:
        # SMTP 异常可能携带收件人或服务器回显，只记录异常类型和内部标识。
        context = {
            "request_id": request_id,
            "workspace_id": str(workspace_id),
            "invitation_link_id": str(invitation.id),
            "error_type": type(exc).__name__,
        }
        logger.warning("注册邀请邮件发送失败", extra=context)
        email_status = "failed"
    return WorkspaceInvitationEmailResponse(
        invitation=invitation,
        registration_url=invitation_url,
        email_status=email_status,
    )
