from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import deps
from application import api
from application.repository import ApplicationRepository
from authorization.catalog import Permission
from authorization.endpoints import required_permission
from authorization.service import AuthorizationService
from core.error_handlers import agent_error_handler
from core.errors import AgentException
from session.models import APPLICATION_RUNTIME_KIND
from session.schemas import SessionResponse
from session.service import SessionService

USER_ID = uuid4()
WORKSPACE_ID = uuid4()
APPLICATION_ID = uuid4()
SESSIONS_URL = f"/api/applications/{APPLICATION_ID}/sessions"


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> TestClient:
    app = FastAPI()
    app.include_router(api.router, prefix="/api/applications")
    app.add_exception_handler(AgentException, agent_error_handler)
    app.dependency_overrides[deps.get_db] = object
    app.dependency_overrides[deps.get_current_active_user] = lambda: SimpleNamespace(id=USER_ID)
    app.dependency_overrides[deps.get_current_workspace_id] = lambda: WORKSPACE_ID
    monkeypatch.setattr(AuthorizationService, "require", AsyncMock())
    return TestClient(app)


@pytest.mark.parametrize("developer", [True, False])
def test_list_application_sessions_preserves_history_and_version_state(
    client: TestClient, monkeypatch: pytest.MonkeyPatch, developer: bool
) -> None:
    version_id = uuid4()
    visible = AsyncMock(
        return_value=SimpleNamespace(developer_user_id=USER_ID if developer else uuid4())
    )
    version_types = {version_id: "release"}
    list_versions = AsyncMock(return_value=version_types)
    mode = "development" if developer else "production"
    now = datetime.now(UTC)
    session_metadata = {"application_version_id": str(version_id), "mode": mode}
    session = SessionResponse(
        id=uuid4(),
        title="历史会话",
        status="idle",
        metadata=session_metadata,
        visibility="private",
        last_active_at=now,
        created_at=now,
        updated_at=now,
    )
    list_sessions = AsyncMock(return_value=[session])
    monkeypatch.setattr(ApplicationRepository, "get_visible", visible)
    monkeypatch.setattr(ApplicationRepository, "session_version_types", list_versions)
    monkeypatch.setattr(SessionService, "list_application_sessions", list_sessions)

    response = client.get(SESSIONS_URL)

    assert response.status_code == 200
    metadata = response.json()["data"][0]["metadata"]
    assert metadata == {
        "application_id": str(APPLICATION_ID),
        "application_version_id": str(version_id),
        "application_version_type": "release",
        "mode": mode,
    }
    visible.assert_awaited_once_with(WORKSPACE_ID, USER_ID, APPLICATION_ID)
    list_versions.assert_awaited_once_with(APPLICATION_ID, published_only=not developer)
    list_sessions.assert_awaited_once_with(
        USER_ID,
        WORKSPACE_ID,
        target_ids=version_types.keys(),
        context_kind=None if developer else APPLICATION_RUNTIME_KIND,
    )


def test_invisible_application_does_not_query_sessions(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ApplicationRepository, "get_visible", AsyncMock(return_value=None))
    list_sessions = AsyncMock()
    monkeypatch.setattr(SessionService, "list_application_sessions", list_sessions)

    response = client.get(SESSIONS_URL)

    assert response.status_code == 404
    assert response.json()["data"] is None
    list_sessions.assert_not_awaited()


def test_application_session_endpoint_requires_application_read() -> None:
    endpoint = api.list_application_sessions
    permission = required_permission(endpoint.__module__, endpoint.__name__)
    assert permission == Permission.APPLICATION_READ


def test_application_session_endpoint_also_requires_session_read(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    require = AsyncMock(side_effect=AgentException.message("缺少工作区业务权限", status_code=403))
    monkeypatch.setattr(AuthorizationService, "require", require)
    visible = AsyncMock()
    monkeypatch.setattr(ApplicationRepository, "get_visible", visible)

    response = client.get(SESSIONS_URL)

    assert response.status_code == 403
    require.assert_awaited_once_with(WORKSPACE_ID, USER_ID, Permission.SESSION_READ)
    visible.assert_not_awaited()
