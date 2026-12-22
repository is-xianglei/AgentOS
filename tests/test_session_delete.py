import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, call
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import deps
from authorization.catalog import Permission
from authorization.endpoints import required_permission
from core.error_handlers import agent_error_handler
from core.errors import AgentException
from sandbox.service import SandboxService
from session import api
from session.repository import SessionRepository
from session.service import SessionService

DELETE_URL = "/api/sessions/batch-delete"
USER_ID = uuid4()
WORKSPACE_ID = uuid4()


@pytest.fixture
def client() -> TestClient:
    app = FastAPI()
    app.include_router(api.router, prefix="/api/sessions")
    app.add_exception_handler(AgentException, agent_error_handler)
    app.dependency_overrides[deps.get_db] = object
    app.dependency_overrides[deps.get_current_active_user] = lambda: SimpleNamespace(id=USER_ID)
    app.dependency_overrides[deps.get_current_workspace_id] = lambda: WORKSPACE_ID
    return TestClient(app)


@pytest.fixture
def operations(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    operations = AsyncMock()
    monkeypatch.setattr(SessionService, "require_write_access", operations.check)
    monkeypatch.setattr(SandboxService, "release_session", operations.release)
    monkeypatch.setattr(SessionRepository, "delete_by_ids", operations.delete)
    return operations


def test_session_delete_route_and_permission(client: TestClient) -> None:
    paths = client.get("/openapi.json").json()["paths"]
    assert "delete" not in paths["/api/sessions/{session_id}"]
    assert "post" in paths[DELETE_URL]
    endpoint = api.batch_delete_sessions
    assert required_permission(endpoint.__module__, endpoint.__name__) == Permission.SESSION_WRITE


@pytest.mark.parametrize(("count", "deleted"), [(1, 1), (2, 2), (2, 1)])
def test_delete_sessions(
    client: TestClient,
    operations: AsyncMock,
    count: int,
    deleted: int,
) -> None:
    ids = [uuid4() for _ in range(count)]
    submitted = [str(item) for item in ids]
    if count > 1:
        submitted.append(submitted[0])
    operations.delete.return_value = deleted

    response = client.post(DELETE_URL, json={"ids": submitted})

    assert response.status_code == 200
    assert response.json() == {"data": {"deleted": deleted}, "error": None, "request_id": None}
    assert operations.check.await_args_list == [call(item, USER_ID, WORKSPACE_ID) for item in ids]
    assert operations.release.await_args_list == [call(item) for item in ids]
    operations.delete.assert_awaited_once_with(ids)


@pytest.mark.parametrize("ids", [[], ["invalid"]])
def test_delete_rejects_invalid_ids(
    client: TestClient,
    operations: AsyncMock,
    ids: list[str],
) -> None:
    response = client.post(DELETE_URL, json={"ids": ids})

    assert response.status_code == 422
    operations.check.assert_not_awaited()


def test_delete_checks_all_permissions_before_writes(
    client: TestClient,
    operations: AsyncMock,
) -> None:
    forbidden = AgentException.message("只有会话创建者可以执行该操作", status_code=403)
    operations.check.side_effect = [None, forbidden]
    ids = [str(uuid4()), str(uuid4())]

    response = client.post(DELETE_URL, json={"ids": ids})

    assert response.status_code == 403
    operations.release.assert_not_awaited()
    operations.delete.assert_not_awaited()


@pytest.mark.parametrize("count", [0, 2])
def test_delete_application_development_sessions(
    monkeypatch: pytest.MonkeyPatch, operations: AsyncMock, count: int
) -> None:
    version_id = uuid4()
    session_ids = [uuid4() for _ in range(count)]
    operations.find.return_value = session_ids
    operations.delete.return_value = count
    monkeypatch.setattr(
        SessionRepository, "list_application_development_session_ids", operations.find
    )

    service = SessionService(AsyncMock())
    deleted = asyncio.run(service.delete_application_development_sessions(WORKSPACE_ID, version_id))

    assert deleted == count
    operations.check.assert_not_awaited()
    expected = [call.find(WORKSPACE_ID, version_id)]
    if session_ids:
        expected.extend(call.release(session_id) for session_id in session_ids)
        expected.append(call.delete(session_ids))
    assert operations.mock_calls == expected
