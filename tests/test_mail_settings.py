"""验证工作区邮件配置的管理范围、凭据处理和连接测试。"""

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call
from uuid import uuid7

import aiosmtplib
import pytest
from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.testclient import TestClient
from sqlalchemy.ext.asyncio import AsyncSession

from api.deps import get_current_active_user, get_db
from api.router import api_router
from auth.actions import issue_tokens
from auth.schemas import UserInfo
from authorization.catalog import PERMISSION_CATALOG, Permission
from authorization.repository import AuthorizationRepository
from core.config import settings
from core.error_handlers import agent_error_handler, validation_error_handler
from core.errors import AgentException
from mail_service import service
from workspace.membership_service import MembershipService


class MailApi:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(settings, "jwt_secret_key", uuid7().hex)
        monkeypatch.setattr(settings, "public_base_url", "https://app.example.org")
        self.db = Mock(spec=AsyncSession)
        self.workspace_id = uuid7()
        self.path = f"/api/workspaces/{self.workspace_id}/mail"
        self.user = UserInfo(
            id=uuid7(), username="admin", email="admin@example.org", created_at=datetime.now(UTC),
        )
        member = SimpleNamespace(id=uuid7())
        self.membership = AsyncMock(return_value=member)
        self.admin_ids = AsyncMock(return_value=[member.id])
        monkeypatch.setattr(MembershipService, "require_active_membership", self.membership)
        monkeypatch.setattr(AuthorizationRepository, "admin_member_ids", self.admin_ids)
        # 即使自定义角色残留同名授权，也必须检查本工作区的系统 Admin 身份。
        grants = AsyncMock(return_value=[(uuid7(), "mail.manage")])
        monkeypatch.setattr(AuthorizationRepository, "grants", grants)
        self.repo = Mock(spec=service.MailSettingsRepository)
        self.repo.get.return_value = None
        self.repo.save.side_effect = self.save
        self.repo.skip.side_effect = self.skip
        self.repository = Mock(return_value=self.repo)
        monkeypatch.setattr(service, "MailSettingsRepository", self.repository)
        self.smtp = Mock(spec=aiosmtplib.SMTP)
        self.connect = Mock(return_value=self.smtp)
        monkeypatch.setattr(aiosmtplib, "SMTP", self.connect)
        app = FastAPI()
        app.add_exception_handler(AgentException, agent_error_handler)
        app.add_exception_handler(RequestValidationError, validation_error_handler)
        app.include_router(api_router)
        app.dependency_overrides[get_current_active_user] = lambda: self.user
        app.dependency_overrides[get_db] = lambda: self.db
        self.client = TestClient(app)
        self.login()
        self.form = {
            "host": "SMTP.example.org",
            "username": "demo",
            "password": uuid7().hex,
            "from_email": "demo@example.org",
            "port": 465,
            "security": "tls",
            "timeout_seconds": 13,
        }

    def login(self) -> None:
        tokens = issue_tokens(self.user, self.workspace_id)
        self.client.headers["Authorization"] = f"Bearer {tokens.access_token}"

    def save(self, **values: object) -> SimpleNamespace:
        record = SimpleNamespace(**values)
        self.repo.get.return_value = record
        return record

    def skip(self) -> SimpleNamespace:
        if self.repo.get.return_value is None:
            self.repo.get.return_value = SimpleNamespace(host="")
        return self.repo.get.return_value


def test_mail_permission_is_not_delegable() -> None:
    assert Permission.MAIL_MANAGE == "mail.manage"
    assert not next(item[-1] for item in PERMISSION_CATALOG if item[0] == Permission.MAIL_MANAGE)


@pytest.mark.parametrize("role", ["member", "platform_admin", "other_workspace_admin"])
def test_workspace_admin_required_for_all_mail_routes(
    monkeypatch: pytest.MonkeyPatch, role: str,
) -> None:
    mail = MailApi(monkeypatch)
    if role == "other_workspace_admin":
        path = f"/api/workspaces/{uuid7()}/mail"
    else:
        mail.user.is_platform_admin = role == "platform_admin"
        mail.admin_ids.return_value = []
        path = mail.path
    responses = [
        mail.client.get(path),
        mail.client.put(path, json=mail.form),
        mail.client.post(f"{path}/test", json=mail.form),
        mail.client.post(f"{path}/skip"),
    ]
    for response in responses:
        assert response.status_code == 403
        assert response.json()["data"] is None
        if role != "other_workspace_admin":
            assert response.json()["error"]["details"] == {"permission": "mail.manage"}
    assert mail.membership.await_args_list == [call(mail.workspace_id, mail.user.id)] * 4
    assert mail.admin_ids.await_args_list == [call(mail.workspace_id)] * 4
    mail.repository.assert_not_called()
    mail.connect.assert_not_called()


def test_skip_then_save_and_update_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    mail = MailApi(monkeypatch)
    assert not mail.user.is_platform_admin
    initial = mail.client.get(mail.path).json()["data"]
    assert not initial["configured"] and not initial["skipped"]
    assert initial["public_base_url"] == "https://app.example.org"
    skipped = mail.client.post(f"{mail.path}/skip").json()["data"]
    assert skipped["skipped"] and not skipped["configured"] and not skipped["enabled"]
    saved = mail.client.put(mail.path, json=mail.form).json()["data"]
    assert saved["configured"] and not saved["skipped"] and saved["has_password"]
    assert saved["host"] == "smtp.example.org"
    assert "password" not in saved and "encrypted_password" not in saved
    stored = mail.repo.get.return_value.encrypted_password
    assert stored and mail.form["password"] not in stored
    assert mail.client.get(mail.path).json()["data"] == saved
    assert mail.client.post(f"{mail.path}/skip").json()["data"] == saved
    mail.connect.assert_not_called()

    updated = dict(mail.form, from_email="other@example.org", password="")
    assert mail.client.put(mail.path, json=updated).status_code == 200
    mail.repo.get.assert_awaited_with(for_update=True)
    assert mail.client.post(f"{mail.path}/test", json=updated).json()["data"] == {"success": True}
    mail.repo.get.assert_awaited_with(for_update=False)
    mail.smtp.login.assert_awaited_once_with(mail.form["username"], mail.form["password"])
    mail.smtp.send_message.assert_not_awaited()
    mail.smtp.quit.assert_awaited_once()
    assert mail.repo.save.await_count == 2

    updated["username"] = ""
    relay = mail.client.put(mail.path, json=updated).json()["data"]
    assert not relay["has_password"] and not mail.repo.get.return_value.encrypted_password
    for invocation in mail.repository.call_args_list:
        assert invocation == call(mail.db, mail.workspace_id)


@pytest.mark.parametrize(
    ("field", "value"),
    [("host", "new.example.org"), ("port", 587), ("security", "starttls"), ("username", "other")],
)
def test_password_reuse_requires_same_connection(
    monkeypatch: pytest.MonkeyPatch, field: str, value: str | int,
) -> None:
    mail = MailApi(monkeypatch)
    assert mail.client.put(mail.path, json=mail.form).status_code == 200
    change = dict(mail.form)
    del change["password"]
    change[field] = value
    for result in (
        mail.client.put(mail.path, json=change),
        mail.client.post(f"{mail.path}/test", json=change),
    ):
        assert result.status_code == 400
        assert result.json()["error"]["details"]["field"] == "password"
    mail.connect.assert_not_called()
    mail.repo.save.assert_awaited_once()


def test_test_connection_sanitizes_smtp_failure(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    mail = MailApi(monkeypatch)
    mail.smtp.login.side_effect = OSError(mail.form["password"])
    response = mail.client.post(f"{mail.path}/test", json=mail.form)
    assert response.status_code == 400
    assert response.json()["error"]["error_code"] == "MAIL_CONNECTION_FAILED"
    assert mail.form["password"] not in response.text + caplog.text
    mail.repo.save.assert_not_awaited()
    mail.smtp.send_message.assert_not_awaited()


def test_invalid_config_and_key_rotation(monkeypatch: pytest.MonkeyPatch) -> None:
    mail = MailApi(monkeypatch)
    for change in (
        {"host": "smtp://example.org"},
        {"security": "plain"},
        {"timeout_seconds": 0},
        {"from_email": "bad"},
        {"port": 65536},
        {"username": ""},
        {"password": ""},
    ):
        response = mail.client.put(mail.path, json=mail.form | change)
        assert response.status_code in {400, 422}
        assert mail.form["password"] not in response.text
    mail.repo.save.assert_not_awaited()

    assert mail.client.put(mail.path, json=mail.form).status_code == 200
    monkeypatch.setattr(settings, "jwt_secret_key", uuid7().hex)
    mail.login()
    no_password = dict(mail.form, password="")
    result = mail.client.post(f"{mail.path}/test", json=no_password)
    assert result.status_code == 503
    assert result.json()["error"]["error_code"] == "MAIL_CREDENTIALS_UNAVAILABLE"
    mail.connect.assert_not_called()
    assert mail.client.put(mail.path, json=mail.form).status_code == 200
