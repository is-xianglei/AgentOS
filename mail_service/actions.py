"""工作区管理员的 SMTP 连通性测试。"""

import logging
from uuid import UUID

from aiosmtplib.errors import SMTPException
from fastapi_mail.connection import Connection
from fastapi_mail.errors import ConnectionErrors
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from mail_service.schemas import MailSettingsRequest, MailTestResponse
from mail_service.service import MailSettingsService, connection_config

logger = logging.getLogger(__name__)


async def check_connection(
    db: AsyncSession, workspace_id: UUID, payload: MailSettingsRequest, request_id: str | None,
) -> MailTestResponse:
    """使用与邀请邮件一致的 TLS 和认证流程，不发信、不保存表单。"""
    password = await MailSettingsService(db, workspace_id).resolve_password(payload)
    config = connection_config(payload.model_copy(update={"password": password}))
    # 此请求只读，等待外部 SMTP 时释放数据库连接。
    await db.commit()
    try:
        async with Connection(config):
            return MailTestResponse(success=True)
    except (ConnectionErrors, SMTPException, OSError) as exc:
        # SMTP 服务器可能回显账号或密钥，日志和响应均不携带其原文。
        context = {
            "request_id": request_id,
            "workspace_id": str(workspace_id),
            "error_type": type(exc).__name__,
        }
        logger.warning("邮件服务器连接或认证失败", extra=context)
        raise AgentException.message(
            "SMTP 连接或认证失败，请检查主机、端口、加密方式和登录凭据",
            status_code=400,
            error_code="MAIL_CONNECTION_FAILED",
        ) from exc
