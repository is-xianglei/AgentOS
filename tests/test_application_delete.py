import asyncio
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
from application.service import ApplicationService
from authorization.catalog import Permission
from authorization.endpoints import required_permission
from core.error_handlers import agent_error_handler
from core.errors import AgentException

USER_ID = uuid4()
WORKSPACE_ID = uuid4()
APPLICATION_ID = uuid4()
DELETE_URL = f"/api/applications/{APPLICATION_ID}"


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> TestClient:
    app = FastAPI()
    app.include_router(api.router, prefix="/api/applications")
    app.add_exception_handler(AgentException, agent_error_handler)
    app.dependency_overrides[deps.get_db] = object
    app.dependency_overrides[deps.get_current_active_user] = lambda: SimpleNamespace(id=USER_ID)
    app.dependency_overrides[deps.get_current_workspace_id] = lambda: WORKSPACE_ID
    delete = AsyncMock()
    app.state.delete_application = delete
    monkeypatch.setattr(ApplicationService, "delete_application", delete)
    return TestClient(app)


def test_delete_application_route_and_permission(client: TestClient) -> None:
    response = client.delete(DELETE_URL)

    assert response.status_code == 200
    assert response.json() == {
        "data": {"deleted": True},
        "error": None,
        "request_id": None,
    }
    client.app.state.delete_application.assert_awaited_once_with(
        WORKSPACE_ID, USER_ID, APPLICATION_ID
    )
    endpoint = api.delete_application
    assert (
        required_permission(endpoint.__module__, endpoint.__name__)
        == Permission.APPLICATION_WRITE
    )


def test_delete_application_soft_deletes_and_cancels_builds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run_test() -> None:
        service = ApplicationService(AsyncMock())
        application = SimpleNamespace(id=APPLICATION_ID, is_deleted=False, deleted_at=None)
        require_developer = AsyncMock(return_value=application)
        cancel_builds = AsyncMock()
        monkeypatch.setattr(service, "_require_developer", require_developer)
        monkeypatch.setattr(service.repo, "cancel_active_builds", cancel_builds)

        await service.delete_application(WORKSPACE_ID, USER_ID, APPLICATION_ID)

        require_developer.assert_awaited_once_with(
            WORKSPACE_ID, USER_ID, APPLICATION_ID, lock=True
        )
        assert application.is_deleted is True
        assert isinstance(application.deleted_at, datetime)
        assert application.deleted_at.tzinfo == UTC
        cancel_builds.assert_awaited_once_with(APPLICATION_ID, application.deleted_at)

    asyncio.run(run_test())


def test_cancel_active_application_builds_clears_leases_and_soft_deletes_runtime() -> None:
    async def run_test() -> None:
        version = SimpleNamespace(id=uuid4(), is_deleted=False, deleted_at=None)
        runtime = SimpleNamespace(
            is_deleted=False,
            deleted_at=None,
            status="candidate_ready",
            phase="uploading_preview",
            candidate_build_id=uuid4(),
            error_code=None,
            error_message=None,
        )
        queued_build = SimpleNamespace(
            status="queued",
            phase=None,
            error_code=None,
            error_message=None,
            started_at=None,
            finished_at=None,
            lease_owner=None,
            lease_token=None,
            lease_expires_at=None,
        )
        running_build = SimpleNamespace(
            status="running",
            phase="building_frontend",
            error_code=None,
            error_message=None,
            started_at=datetime.now(UTC),
            finished_at=None,
            lease_owner="worker-1",
            lease_token=uuid4(),
            lease_expires_at=datetime.now(UTC),
        )
        db = SimpleNamespace(
            execute=AsyncMock(),
            scalars=AsyncMock(side_effect=[[version], [runtime], [queued_build, running_build]]),
            flush=AsyncMock(),
        )
        repository = ApplicationRepository(db)
        deleted_at = datetime.now(UTC)

        await repository.cancel_active_builds(APPLICATION_ID, deleted_at)

        for build in (queued_build, running_build):
            assert build.status == "failed"
            assert build.error_code == "application_deleted"
            assert build.error_message == "应用已删除，构建已取消"
            assert build.phase is None
            assert build.finished_at == deleted_at
            assert build.lease_owner is None
            assert build.lease_token is None
            assert build.lease_expires_at is None
        assert queued_build.started_at == deleted_at
        for build in (queued_build, running_build):
            assert build.is_deleted is True
            assert build.deleted_at == deleted_at
        assert runtime.status == "failed"
        assert runtime.phase is None
        assert runtime.candidate_build_id is None
        assert runtime.error_code == "application_deleted"
        assert runtime.error_message == "应用已删除，预览运行已停用"
        assert runtime.is_deleted is True
        assert runtime.deleted_at == deleted_at
        assert version.is_deleted is True
        assert version.deleted_at == deleted_at
        db.execute.assert_awaited_once()
        assert db.scalars.await_count == 3
        db.flush.assert_awaited_once()

    asyncio.run(run_test())
