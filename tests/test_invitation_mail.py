"""用内存配置和模拟 SMTP 验证工作区邀请的邮件内容、事务顺序和失败恢复。"""

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid7

import aiosmtplib
import pytest
from aiosmtplib.errors import SMTPException
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from core.errors import AgentException
from mail_service import service as mail_service
from mail_service.schemas import MailSecurity, MailSettingsRequest
from workspace import actions
from workspace.schemas import WorkspaceInvitationCreatedResponse, WorkspaceInvitationEmailResponse


class InvitationMail:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(settings, "public_base_url", "https://app.example.com")
        monkeypatch.setattr(settings, "jwt_secret_key", uuid7().hex)
        self.db = Mock(spec=AsyncSession)
        self.workspace_id = uuid7()
        self.actor_id = uuid7()
        now = datetime.now(UTC)
        self.link = WorkspaceInvitationCreatedResponse(
            id=uuid7(), token=uuid7().hex, created_at=now, expires_at=now + timedelta(days=14),
        )
        self.url = f"https://app.example.com/#/workspace-invite/{self.link.token}"
        self.create = AsyncMock(return_value=self.link)
        monkeypatch.setattr(actions.workspace_scripts, "create_invitation_link", self.create)
        self.records: dict[UUID, SimpleNamespace] = {}
        monkeypatch.setattr(mail_service, "MailSettingsRepository", self.repository)
        self.smtp = Mock(spec=aiosmtplib.SMTP)
        self.connect = Mock(return_value=self.smtp)
        monkeypatch.setattr(aiosmtplib, "SMTP", self.connect)
        self.order = Mock()
        self.order.attach_mock(self.create, "create")
        self.order.attach_mock(self.db.commit, "commit")
        self.order.attach_mock(self.smtp.connect, "connect")
        self.order.attach_mock(self.smtp.send_message, "send")

    def repository(self, db: AsyncSession, workspace_id: UUID) -> SimpleNamespace:
        assert db is self.db

        async def save(**values: object) -> SimpleNamespace:
            record = SimpleNamespace(**values)
            self.records[workspace_id] = record
            return record

        get = AsyncMock(return_value=self.records.get(workspace_id))
        return SimpleNamespace(get=get, save=save)

    def configure(
        self, *, enabled: bool = True, security: MailSecurity = "starttls", login: bool = False,
    ) -> None:
        request = MailSettingsRequest(
            enabled=enabled,
            host="relay.example.com",
            port=465 if security == "tls" else 587,
            security=security,
            from_email="sender@example.com",
            username="sender" if login else "",
            password=SecretStr("synthetic-value") if login else None,
            timeout_seconds=17,
        )
        asyncio.run(mail_service.MailSettingsService(self.db, self.workspace_id).save(request))

    def send(self) -> WorkspaceInvitationEmailResponse:
        invitation = actions.send_registration_invitation(
            self.db,
            self.workspace_id,
            self.actor_id,
            "guest@example.com",
            self.link.expires_at,
            request_id="test-invitation",
        )
        return asyncio.run(invitation)


@pytest.mark.parametrize(
    "state", ["not_configured", "other_workspace", "disabled", "no_public_url"],
)
def test_unavailable_mail_does_not_create_link(monkeypatch: pytest.MonkeyPatch, state: str) -> None:
    mail = InvitationMail(monkeypatch)
    if state == "other_workspace":
        mail.configure()
        mail.workspace_id = uuid7()
    if state == "disabled":
        mail.configure(enabled=False)
    if state == "no_public_url":
        mail.configure()
        monkeypatch.setattr(settings, "public_base_url", None)

    with pytest.raises(AgentException) as caught:
        mail.send()
    assert caught.value.status_code == 503
    assert caught.value.error_code == "INVITATION_EMAIL_NOT_CONFIGURED"
    mail.create.assert_not_awaited()
    mail.db.commit.assert_not_awaited()
    mail.connect.assert_not_called()


@pytest.mark.parametrize("security", ["tls", "starttls"])
def test_invitation_uses_current_transport_without_login(
    monkeypatch: pytest.MonkeyPatch, security: MailSecurity,
) -> None:
    mail = InvitationMail(monkeypatch)
    mail.configure(security=security)
    result = mail.send()
    assert result.email_status == "sent"
    assert result.registration_url == mail.url
    mail.create.assert_awaited_once_with(
        mail.db, mail.workspace_id, mail.actor_id, mail.link.expires_at,
        recipient_email="guest@example.com",
    )
    assert [event[0] for event in mail.order.mock_calls] == ["create", "commit", "connect", "send"]
    params = mail.connect.call_args.kwargs
    assert params["hostname"] == "relay.example.com" and params["timeout"] == 17
    assert params["port"] == (465 if security == "tls" else 587)
    assert params["validate_certs"] is True
    assert params["use_tls"] is (security == "tls")
    assert params["start_tls"] is (security == "starttls")
    mail.smtp.login.assert_not_awaited()
    message = mail.smtp.send_message.await_args.args[0]
    assert "sender@example.com" in message["From"]
    assert "guest@example.com" in message["To"]
    bodies = {
        part.get_content_type(): part.get_payload(decode=True).decode()
        for part in message.walk()
        if not part.is_multipart()
    }
    assert result.registration_url in bodies["text/plain"]
    assert result.registration_url in bodies["text/html"]

    # 管理员关闭服务后，下次邀请应直接拒绝，不再投递或创建新链接。
    mail.configure(enabled=False)
    with pytest.raises(AgentException):
        mail.send()
    mail.create.assert_awaited_once()
    mail.smtp.send_message.assert_awaited_once()


def test_smtp_failure_keeps_link_and_redacts_error(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    mail = InvitationMail(monkeypatch)
    mail.configure(login=True)
    details = f"synthetic-value guest@example.com {mail.link.token}"
    mail.smtp.send_message.side_effect = SMTPException(details)

    result = mail.send()
    assert [event[0] for event in mail.order.mock_calls] == ["create", "commit", "connect", "send"]
    mail.smtp.login.assert_awaited_once_with("sender", "synthetic-value")
    assert result.email_status == "failed" and result.invitation == mail.link
    assert result.registration_url == mail.url
    assert "synthetic-value" not in result.model_dump_json()
    assert "注册邀请邮件发送失败" in caplog.text
    for record in caplog.records:
        for value in ("synthetic-value", "guest@example.com", mail.link.token):
            assert value not in str(vars(record))


def test_commit_failure_never_contacts_smtp(monkeypatch: pytest.MonkeyPatch) -> None:
    mail = InvitationMail(monkeypatch)
    mail.configure()
    mail.db.commit.side_effect = RuntimeError("提交失败")
    with pytest.raises(RuntimeError, match="提交失败"):
        mail.send()
    mail.create.assert_awaited_once()
    mail.connect.assert_not_called()
