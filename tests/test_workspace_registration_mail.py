import asyncio
from datetime import UTC, datetime, timedelta, timezone
from email.message import Message
from email.utils import parseaddr
from html import escape
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from aiosmtplib.errors import SMTPRecipientRefused
from fastapi_mail import FastMail, MessageSchema
from fastapi_mail.errors import ConnectionErrors
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from workspace import actions as workspace_actions
from workspace.schemas import WorkspaceInvitationCreatedResponse

RECIPIENT = "new-member@example.com"
SMTP_PASSWORD = "smtp-test-password"
PUBLIC_URL = "https://app.example.com/teams/hyperreal&labs"


@pytest.fixture
def invitation(monkeypatch: pytest.MonkeyPatch) -> WorkspaceInvitationCreatedResponse:
    created_at = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    expire_timezone = timezone(timedelta(hours=8))
    invitation = WorkspaceInvitationCreatedResponse(
        id=uuid4(),
        token="test-invitation-token-should-not-be-logged",
        created_at=created_at,
        expires_at=datetime(2027, 1, 1, 12, 30, tzinfo=expire_timezone),
    )
    monkeypatch.setattr(
        workspace_actions.workspace_scripts,
        "create_invitation_link",
        AsyncMock(return_value=invitation),
    )
    return invitation


@pytest.fixture
def smtp_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    overrides = {
        "public_base_url": PUBLIC_URL,
        "smtp_host": "smtp.example.com",
        "smtp_port": 587,
        "smtp_username": "smtp-test-user",
        "smtp_password": SecretStr(SMTP_PASSWORD),
        "smtp_from_email": "support@example.com",
        "smtp_security": "starttls",
        "smtp_timeout_seconds": 5,
    }
    monkeypatch.setattr(
        workspace_actions,
        "settings",
        workspace_actions.settings.model_copy(update=overrides),
    )


@pytest.mark.parametrize(
    ("security", "use_credentials", "recipient_name"),
    [("starttls", True, "王<测试>&"), ("tls", False, None)],
)
def test_registration_invitation_sends_multipart_after_commit(
    monkeypatch: pytest.MonkeyPatch,
    smtp_settings: None,
    invitation: WorkspaceInvitationCreatedResponse,
    security: str,
    use_credentials: bool,
    recipient_name: str | None,
) -> None:
    db = Mock(spec=AsyncSession)
    workspace_id, actor_user_id = uuid4(), uuid4()
    sent: list[Message] = []
    monkeypatch.setattr(workspace_actions.settings, "smtp_security", security)
    if not use_credentials:
        monkeypatch.setattr(workspace_actions.settings, "smtp_username", None)
        monkeypatch.setattr(workspace_actions.settings, "smtp_password", None)

    async def capture_message(mailer: FastMail, message: MessageSchema) -> None:
        db.commit.assert_awaited_once()
        workspace_actions.workspace_scripts.create_invitation_link.assert_awaited_once_with(
            db, workspace_id, actor_user_id, invitation.expires_at, recipient_email=RECIPIENT
        )
        assert mailer.config.MAIL_STARTTLS == (security == "starttls")
        assert mailer.config.MAIL_SSL_TLS == (security == "tls")
        assert mailer.config.VALIDATE_CERTS is True
        assert mailer.config.USE_CREDENTIALS is use_credentials
        assert mailer.config.TIMEOUT == 5
        prepared = await mailer.get_message(message)
        assert isinstance(prepared, Message)
        sent.append(prepared)

    monkeypatch.setattr(FastMail, "send_message", capture_message)
    result = asyncio.run(
        workspace_actions.send_registration_invitation(
            db,
            workspace_id,
            actor_user_id,
            RECIPIENT,
            invitation.expires_at,
            recipient_name=recipient_name,
        )
    )

    assert result.email_status == "sent"
    assert result.invitation == invitation
    assert len(sent) == 1
    message = sent[0]
    assert parseaddr(str(message["To"]))[1] == RECIPIENT
    assert str(message["From"]) == "Hyperreal <support@example.com>"
    assert "Hyperreal" in str(message["Subject"])
    parts: dict[str, str] = {}
    for part in message.walk():
        payload = part.get_payload(decode=True)
        if isinstance(payload, bytes):
            parts[part.get_content_type()] = payload.decode("utf-8")
    url = f"{PUBLIC_URL}/#/workspace-invite/{invitation.token}"
    assert result.registration_url == url
    assert url in parts["text/plain"]
    html = parts["text/html"]
    greeting = f"{recipient_name}，你好！" if recipient_name else "你好！"
    assert greeting in parts["text/plain"]
    assert escape(greeting) in html
    if recipient_name is not None:
        assert greeting not in html
    escaped_url = escape(url, quote=True).replace("&quot;", "&#34;")
    assert html.count(f'href="{escaped_url}"') == 2
    assert "打开注册邀请" in html
    assert "工作区管理员审核通过后" in html
    assert "已有账号" in html
    assert "2027-01-01 04:30 UTC" in parts["text/plain"]
    assert "2027-01-01 04:30 UTC" in html


def test_registration_invitation_template_escapes_dynamic_values() -> None:
    url = 'https://app.example.com/"&<>/#/workspace-invite/preview-token'
    expires = "<2030-01-01>"

    html = workspace_actions.render_registration_invitation_html(url, expires)

    escaped_url = "https://app.example.com/&#34;&amp;&lt;&gt;/#/workspace-invite/preview-token"
    assert html.count(f'href="{escaped_url}"') == 2
    assert f">{escaped_url}</a>" in html
    assert url not in html
    assert "&lt;2030-01-01&gt;" in html
    assert "<2030-01-01>" not in html


@pytest.mark.parametrize("error_type", [ConnectionErrors, SMTPRecipientRefused])
def test_smtp_failure_preserves_invitation_and_redacts_details(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    smtp_settings: None,
    invitation: WorkspaceInvitationCreatedResponse,
    error_type: type[Exception],
) -> None:
    db = Mock(spec=AsyncSession)
    description = f"{RECIPIENT} {SMTP_PASSWORD} {invitation.token}"
    if error_type is ConnectionErrors:
        error = ConnectionErrors(description)
    else:
        error = SMTPRecipientRefused(550, description, RECIPIENT)
    send = AsyncMock(side_effect=error)
    monkeypatch.setattr(FastMail, "send_message", send)

    result = asyncio.run(
        workspace_actions.send_registration_invitation(
            db, uuid4(), uuid4(), RECIPIENT, invitation.expires_at, request_id="request-42"
        )
    )

    db.commit.assert_awaited_once()
    send.assert_awaited_once()
    assert result.email_status == "failed"
    assert result.invitation == invitation
    assert RECIPIENT not in caplog.text
    assert SMTP_PASSWORD not in caplog.text
    assert invitation.token not in caplog.text
    assert caplog.records[-1].exc_info is None
    assert caplog.records[-1].request_id == "request-42"
    assert caplog.records[-1].error_type == error_type.__name__


def test_registration_invitation_does_not_send_on_commit_error(
    monkeypatch: pytest.MonkeyPatch,
    smtp_settings: None,
    invitation: WorkspaceInvitationCreatedResponse,
) -> None:
    db = Mock(spec=AsyncSession)
    db.commit.side_effect = RuntimeError("提交失败")
    send = AsyncMock()
    monkeypatch.setattr(FastMail, "send_message", send)

    with pytest.raises(RuntimeError, match="提交失败"):
        asyncio.run(
            workspace_actions.send_registration_invitation(
                db, uuid4(), uuid4(), RECIPIENT, invitation.expires_at
            )
        )

    db.commit.assert_awaited_once()
    send.assert_not_awaited()


@pytest.mark.parametrize(
    "setting", ["public_base_url", "smtp_host", "smtp_from_email", "smtp_password"]
)
def test_registration_invitation_requires_configuration_before_writing(
    monkeypatch: pytest.MonkeyPatch,
    smtp_settings: None,
    invitation: WorkspaceInvitationCreatedResponse,
    setting: str,
) -> None:
    monkeypatch.setattr(workspace_actions.settings, setting, None)
    db = Mock(spec=AsyncSession)
    send = AsyncMock()
    monkeypatch.setattr(FastMail, "send_message", send)

    with pytest.raises(AgentException) as exc:
        asyncio.run(
            workspace_actions.send_registration_invitation(
                db, uuid4(), uuid4(), RECIPIENT, invitation.expires_at
            )
        )

    assert exc.value.status_code == 503
    assert exc.value.error_code == "INVITATION_EMAIL_NOT_CONFIGURED"
    workspace_actions.workspace_scripts.create_invitation_link.assert_not_awaited()
    db.commit.assert_not_awaited()
    send.assert_not_awaited()
