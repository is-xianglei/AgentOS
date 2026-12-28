"""长期记忆设置只允许当前工作区的内置管理员读写。"""

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid7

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
from workspace.membership_service import MembershipService
from workspace.repository import WorkspaceRepository
from workspace.schemas import DEFAULT_MEMORY_SETTINGS


class MemorySettingsApi:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(settings, "jwt_secret_key", uuid7().hex)
        db = Mock(spec=AsyncSession)
        self.workspace_id = uuid7()
        self.path = f"/api/workspaces/{self.workspace_id}/memory-settings"
        self.user = UserInfo(
            id=uuid7(), username="member", email="member@example.org", created_at=datetime.now(UTC),
        )
        member = SimpleNamespace(id=uuid7())
        membership = AsyncMock(return_value=member)
        monkeypatch.setattr(MembershipService, "require_active_membership", membership)
        self.admin_ids = AsyncMock(return_value=[member.id])
        monkeypatch.setattr(AuthorizationRepository, "admin_member_ids", self.admin_ids)
        grants = AsyncMock(return_value=[(uuid7(), "memory.manage")])
        monkeypatch.setattr(AuthorizationRepository, "grants", grants)
        self.workspace = SimpleNamespace(is_deleted=False, suspended=False, settings={"lang": "zh"})
        self.lookup = AsyncMock(return_value={self.workspace_id: self.workspace.settings})
        self.lock = AsyncMock(return_value=self.workspace)
        self.update = AsyncMock()
        monkeypatch.setattr(WorkspaceRepository, "read_active_settings", self.lookup)
        monkeypatch.setattr(WorkspaceRepository, "lock", self.lock)
        monkeypatch.setattr(WorkspaceRepository, "update", self.update)

        app = FastAPI()
        app.add_exception_handler(AgentException, agent_error_handler)
        app.add_exception_handler(RequestValidationError, validation_error_handler)
        app.include_router(api_router)
        app.dependency_overrides[get_current_active_user] = lambda: self.user
        app.dependency_overrides[get_db] = lambda: db
        self.client = TestClient(app)
        token = issue_tokens(self.user, self.workspace_id)
        self.client.headers["Authorization"] = f"Bearer {token.access_token}"


@pytest.mark.parametrize("role", ["custom", "platform_admin", "other_workspace_admin"])
def test_only_current_workspace_admin_can_manage_memory(
    monkeypatch: pytest.MonkeyPatch, role: str,
) -> None:
    assert (Permission.MEMORY_MANAGE, "记忆", "管理工作区长期记忆", False) in PERMISSION_CATALOG
    api = MemorySettingsApi(monkeypatch)
    if role == "other_workspace_admin":
        path = f"/api/workspaces/{uuid7()}/memory-settings"
    else:
        path = api.path
        api.user.is_platform_admin = role == "platform_admin"
        api.admin_ids.return_value = []
    payload = DEFAULT_MEMORY_SETTINGS.model_dump()
    for response in (api.client.get(path), api.client.put(path, json=payload)):
        assert response.status_code == 403
        assert response.json()["data"] is None
        if role != "other_workspace_admin":
            assert response.json()["error"]["details"] == {"permission": "memory.manage"}
    api.lookup.assert_not_awaited()
    api.lock.assert_not_awaited()
    api.update.assert_not_awaited()


def test_memory_settings_defaults_and_dependency(monkeypatch: pytest.MonkeyPatch) -> None:
    api = MemorySettingsApi(monkeypatch)
    payload = api.client.get(api.path).json()["data"]
    assert payload == {
        "recall_enabled": True,
        "extraction_enabled": True,
        "dream_enabled": True,
        "retention_enabled": True,
        "archived_item_retention_days": 90,
        "terminal_job_retention_days": 30,
    }
    payload.update(extraction_enabled=False, archived_item_retention_days=0)
    response = api.client.put(api.path, json=payload)
    assert response.status_code == 200
    assert response.json()["data"] == dict(payload, dream_enabled=False)
    assert api.workspace.settings == {"lang": "zh", "memory": response.json()["data"]}
    api.lock.assert_awaited_once_with(api.workspace_id, refresh=True)
    api.update.assert_awaited_once_with(api.workspace)


def test_memory_settings_reject_invalid_payload(monkeypatch: pytest.MonkeyPatch) -> None:
    api = MemorySettingsApi(monkeypatch)
    payload = DEFAULT_MEMORY_SETTINGS.model_dump()
    invalid = [
        {"recall_enabled": False},
        dict(payload, recall_enabled="false"),
        dict(payload, dream_enabled=1),
        dict(payload, terminal_job_retention_days=True),
        dict(payload, archived_item_retention_days=-1),
        dict(payload, terminal_job_retention_days=36_501),
        dict(payload, workspace_id=str(uuid7())),
    ]
    for values in invalid:
        assert api.client.put(api.path, json=values).status_code == 422
    api.lock.assert_not_awaited()
    api.update.assert_not_awaited()
