"""按工作区管理邮件设置，凭据仅在服务端使用。"""

import base64
import hmac
from urllib.parse import urlsplit
from uuid import UUID

from cryptography.fernet import Fernet, InvalidToken
from fastapi_mail import ConnectionConfig
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from core.errors import AgentException
from mail_service.models import MailSettingsRecord
from mail_service.repository import MailSettingsRepository
from mail_service.schemas import MailSettingsRequest, MailSettingsResponse


def _cipher() -> Fernet:
    """从部署密钥派生独立的邮件密钥，各 API 实例可读取同一份配置。"""
    key = hmac.digest(settings.jwt_secret_key.encode(), b"agentos:smtp:v1", "sha256")
    return Fernet(base64.urlsafe_b64encode(key))


def _decrypt_password(record: MailSettingsRecord) -> SecretStr:
    if not record.encrypted_password:
        return SecretStr("")
    try:
        return SecretStr(_cipher().decrypt(record.encrypted_password.encode()).decode())
    except (InvalidToken, UnicodeError) as exc:
        raise AgentException.message(
            "邮件凭据无法解密，请联系工作区管理员重新填写密码或授权码",
            status_code=503,
            error_code="MAIL_CREDENTIALS_UNAVAILABLE",
        ) from exc


def connection_config(payload: MailSettingsRequest) -> ConnectionConfig:
    return ConnectionConfig(
        MAIL_USERNAME=payload.username,
        MAIL_PASSWORD=payload.password or SecretStr(""),
        MAIL_SERVER=payload.host,
        MAIL_PORT=payload.port,
        MAIL_FROM=payload.from_email,
        MAIL_FROM_NAME="Hyperreal",
        MAIL_STARTTLS=payload.security == "starttls",
        MAIL_SSL_TLS=payload.security == "tls",
        MAIL_DEBUG=0,
        SUPPRESS_SEND=0,
        USE_CREDENTIALS=bool(payload.username),
        VALIDATE_CERTS=True,
        TIMEOUT=payload.timeout_seconds,
    )


def invitation_base_url() -> str | None:
    """邀请链接沿用部署的对外地址；无效地址不回显、不用于发信。"""
    value = settings.public_base_url
    if not value or any(character.isspace() for character in value):
        return None
    try:
        url = urlsplit(value)
        if url.scheme not in {"http", "https"} or not url.hostname or url.username is not None:
            return None
        if url.port == 0:
            return None
    except ValueError:
        return None
    return value


def _response(record: MailSettingsRecord | None) -> MailSettingsResponse:
    if record is None or not record.host:
        return MailSettingsResponse(
            configured=False,
            skipped=record is not None,
            enabled=record is None,
            public_base_url=invitation_base_url(),
        )
    return MailSettingsResponse(
        configured=True,
        skipped=False,
        enabled=record.enabled,
        host=record.host,
        port=record.port,
        security=record.security,
        from_email=record.from_email,
        username=record.username,
        has_password=bool(record.encrypted_password),
        timeout_seconds=record.timeout_seconds,
        public_base_url=invitation_base_url(),
    )


class MailSettingsService:
    def __init__(self, db: AsyncSession, workspace_id: UUID) -> None:
        self.repo = MailSettingsRepository(db, workspace_id)

    async def read(self) -> MailSettingsResponse:
        return _response(await self.repo.get())

    async def skip(self) -> MailSettingsResponse:
        """记录当前工作区已跳过此可选步骤，不覆盖已有配置。"""
        return _response(await self.repo.skip())

    async def resolve_password(
        self, payload: MailSettingsRequest, *, for_update: bool = False,
    ) -> SecretStr:
        """保存与测试共用同一条凭据规则，禁止将原密码发往新的连接或账号。"""
        if payload.password:
            if not payload.username:
                raise AgentException.message(
                    "填写密码时必须提供 SMTP 用户名", {"field": "username"}, status_code=400
                )
            return payload.password
        if not payload.username:
            return SecretStr("")

        # 保存时锁住复用凭据的行，避免把其他管理员刚刚换掉的密码写回。
        record = await self.repo.get(for_update=for_update)
        if not record or not record.encrypted_password:
            raise AgentException.message(
                "请输入 SMTP 密码或授权码", {"field": "password"}, status_code=400
            )
        if (
            payload.host != record.host
            or payload.port != record.port
            or payload.security != record.security
            or payload.username != record.username
        ):
            raise AgentException.message(
                "SMTP 连接或账号已变更，请重新填写密码或授权码",
                {"field": "password"},
                status_code=400,
            )
        return _decrypt_password(record)

    async def save(self, payload: MailSettingsRequest) -> MailSettingsResponse:
        password = await self.resolve_password(payload, for_update=True)
        encrypted = ""
        if password:
            encrypted = _cipher().encrypt(password.get_secret_value().encode()).decode("ascii")
        record = await self.repo.save(
            enabled=payload.enabled,
            host=payload.host,
            port=payload.port,
            security=payload.security,
            from_email=payload.from_email,
            username=payload.username,
            encrypted_password=encrypted,
            timeout_seconds=payload.timeout_seconds,
        )
        return _response(record)

    async def outgoing(self) -> MailSettingsRequest:
        """每次发信重新读取，停用和改密在提交后立即生效。"""
        record = await self.repo.get()
        if record is None or not record.enabled or not record.host or not record.from_email:
            raise AgentException.message(
                "当前工作区邮件服务尚未配置或已停用，请联系工作区管理员，或改用邀请链接",
                status_code=503,
                error_code="INVITATION_EMAIL_NOT_CONFIGURED",
            )
        return MailSettingsRequest(
            host=record.host,
            port=record.port,
            security=record.security,
            from_email=record.from_email,
            username=record.username,
            password=_decrypt_password(record),
            timeout_seconds=record.timeout_seconds,
        )
