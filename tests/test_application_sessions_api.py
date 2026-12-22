import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import deps
from application import api, runtime_context
from application.repository import ApplicationRepository, ApplicationSessionVersion
from application.runtime_service import ApplicationRuntimeService
from application.schemas import ApplicationResponse
from application.service import ApplicationService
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
RUNTIME_SESSIONS_URL = f"/api/applications/{APPLICATION_ID}/runtime-sessions"
SESSION_GROUPS_URL = "/api/applications/session-groups"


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


def _application_projection(
    application_id: UUID, version_id: UUID, developer_id: UUID
) -> ApplicationResponse:
    now = datetime.now(UTC)
    return ApplicationResponse(
        id=application_id,
        workspace_id=WORKSPACE_ID,
        developer_user_id=developer_id,
        developer_user=None,
        name=f"应用 {application_id}",
        description="",
        visibility="workspace",
        current_version_id=version_id,
        current_version_number="2.0.0",
        created_at=now,
        updated_at=now,
        can_develop=developer_id == USER_ID,
        application_version_id=version_id,
        version_number="2.0.0",
        edit_sequence=0,
        version_type="release",
        build_id=uuid4(),
        ontology_bindings=[],
    )


def _group_session(
    title: str, version_id: UUID, *, mode: str, version_number: str | None = None
) -> SessionResponse:
    now = datetime.now(UTC)
    metadata = {"application_version_id": str(version_id), "mode": mode}
    if version_number is not None:
        metadata["application_version_number"] = version_number
    return SessionResponse(
        id=uuid4(),
        title=title,
        status="idle",
        metadata=metadata,
        visibility="private",
        last_active_at=now,
        created_at=now,
        updated_at=now,
    )


def test_list_application_session_groups_returns_nonempty_groups_with_all_sessions(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    shared_id, empty_id = uuid4(), uuid4()
    owned_draft, owned_release, shared_release, empty_release = (uuid4() for _ in range(4))
    versions = [
        ApplicationSessionVersion(APPLICATION_ID, owned_draft, "draft", True),
        ApplicationSessionVersion(APPLICATION_ID, owned_release, "release", True),
        ApplicationSessionVersion(shared_id, shared_release, "release", False),
        ApplicationSessionVersion(empty_id, empty_release, "release", False),
    ]
    draft = _group_session("开发会话", owned_draft, mode="development")
    history = _group_session(
        "历史会话", owned_release, mode="production", version_number="1.0.0"
    )
    shared = _group_session(
        "共享应用会话", shared_release, mode="production", version_number="2.0.0"
    )
    older_sessions = [
        _group_session(f"历史会话 {number}", owned_release, mode="production", version_number="1.0.0")
        for number in range(20)
    ]
    applications = [
        _application_projection(APPLICATION_ID, owned_release, USER_ID),
        _application_projection(shared_id, shared_release, uuid4()),
    ]
    rows = [(object(), object(), "2.0.0"), (object(), object(), "2.0.0")]
    visible_versions = AsyncMock(return_value=versions)
    list_sessions = AsyncMock(return_value=[draft, shared, history, *older_sessions])
    list_visible = AsyncMock(return_value=(rows, len(rows)))
    application_views = AsyncMock(return_value=applications)
    monkeypatch.setattr(ApplicationRepository, "list_visible_session_versions", visible_versions)
    monkeypatch.setattr(SessionService, "list_application_sessions", list_sessions)
    monkeypatch.setattr(ApplicationRepository, "list_visible", list_visible)
    monkeypatch.setattr(ApplicationService, "_application_views", application_views)

    response = client.get(SESSION_GROUPS_URL)

    assert response.status_code == 200
    payload = response.json()
    assert payload["error"] is None
    groups = {group["application"]["id"]: group for group in payload["data"]}
    assert len(payload["data"]) == len(groups) == 2
    assert set(groups) == {str(APPLICATION_ID), str(shared_id)}
    assert groups[str(APPLICATION_ID)]["session_count"] == 22
    assert groups[str(shared_id)]["session_count"] == 1
    assert groups[str(APPLICATION_ID)]["application"]["current_version_number"] == "2.0.0"
    assert groups[str(shared_id)]["application"]["can_develop"] is False
    owned_sessions = {item["id"]: item for item in groups[str(APPLICATION_ID)]["sessions"]}
    assert list(owned_sessions) == [str(item.id) for item in (draft, history, *older_sessions)]
    assert owned_sessions[str(draft.id)]["metadata"] == {
        "application_id": str(APPLICATION_ID),
        "application_version_id": str(owned_draft),
        "application_version_number": None,
        "application_version_type": "draft",
        "mode": "development",
    }
    assert owned_sessions[str(history.id)]["metadata"] == {
        "application_id": str(APPLICATION_ID),
        "application_version_id": str(owned_release),
        "application_version_number": "1.0.0",
        "application_version_type": "release",
        "mode": "production",
    }
    assert [item["id"] for item in groups[str(shared_id)]["sessions"]] == [str(shared.id)]
    visible_versions.assert_awaited_once_with(WORKSPACE_ID, USER_ID)
    list_sessions.assert_awaited_once_with(
        USER_ID,
        WORKSPACE_ID,
        target_ids={owned_draft, owned_release, shared_release, empty_release},
        development_target_ids={owned_draft, owned_release},
    )
    list_visible.assert_awaited_once_with(
        WORKSPACE_ID, USER_ID, None, offset=0, limit=2, application_ids={APPLICATION_ID, shared_id}
    )
    application_views.assert_awaited_once_with(WORKSPACE_ID, USER_ID, rows)


def test_list_application_session_groups_without_readable_sessions(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    version = ApplicationSessionVersion(APPLICATION_ID, uuid4(), "release", False)
    monkeypatch.setattr(
        ApplicationRepository, "list_visible_session_versions", AsyncMock(return_value=[version])
    )
    monkeypatch.setattr(SessionService, "list_application_sessions", AsyncMock(return_value=[]))
    list_visible = AsyncMock()
    monkeypatch.setattr(ApplicationRepository, "list_visible", list_visible)

    response = client.get(SESSION_GROUPS_URL)

    assert response.status_code == 200
    assert response.json()["data"] == []
    list_visible.assert_not_awaited()


def test_application_session_groups_endpoint_requires_application_read() -> None:
    endpoint = api.list_application_session_groups
    permission = required_permission(endpoint.__module__, endpoint.__name__)
    assert permission == Permission.APPLICATION_READ


def test_application_session_groups_endpoint_also_requires_session_read(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    denied = AgentException.message("缺少工作区业务权限", status_code=403)
    require = AsyncMock(side_effect=denied)
    monkeypatch.setattr(AuthorizationService, "require", require)
    visible_versions = AsyncMock()
    monkeypatch.setattr(ApplicationRepository, "list_visible_session_versions", visible_versions)

    response = client.get(SESSION_GROUPS_URL)

    assert response.status_code == 403
    require.assert_awaited_once_with(WORKSPACE_ID, USER_ID, Permission.SESSION_READ)
    visible_versions.assert_not_awaited()


@pytest.mark.parametrize("requested_version_id", [None, uuid4()])
def test_create_runtime_session_for_optional_version(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
    requested_version_id: UUID | None,
) -> None:
    now = datetime.now(UTC)
    session = SessionResponse(
        id=uuid4(),
        title="应用会话",
        status="idle",
        metadata={},
        visibility="private",
        last_active_at=now,
        created_at=now,
        updated_at=now,
    )
    create_session = AsyncMock(return_value=session)
    monkeypatch.setattr(runtime_context, "create_runtime_session", create_session)
    params = (
        {"version_id": str(requested_version_id)} if requested_version_id is not None else None
    )

    response = client.post(RUNTIME_SESSIONS_URL, params=params)

    assert response.status_code == 201
    assert create_session.await_args.args[1:] == (
        USER_ID,
        WORKSPACE_ID,
        APPLICATION_ID,
        requested_version_id,
    )


def test_production_target_defaults_to_current_release(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run_test() -> None:
        current_version_id = uuid4()
        application = SimpleNamespace(
            developer_user_id=USER_ID,
            current_version_id=current_version_id,
            name="应用",
        )
        service = ApplicationRuntimeService(AsyncMock())
        monkeypatch.setattr(service.auth, "require", AsyncMock())
        monkeypatch.setattr(service.repo, "get_visible", AsyncMock(return_value=application))
        get_version = AsyncMock(return_value=SimpleNamespace(version_type="release"))
        monkeypatch.setattr(service.repo, "get_version", get_version)

        result = await service.production_target(WORKSPACE_ID, USER_ID, APPLICATION_ID)

        assert result == (current_version_id, application.name)
        get_version.assert_awaited_once_with(APPLICATION_ID, current_version_id)

    asyncio.run(run_test())


def test_production_target_allows_developer_to_select_historical_release(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run_test() -> None:
        historical_version_id = uuid4()
        application = SimpleNamespace(
            developer_user_id=USER_ID,
            current_version_id=uuid4(),
            name="应用",
        )
        service = ApplicationRuntimeService(AsyncMock())
        get_visible = AsyncMock(return_value=application)
        get_version = AsyncMock(return_value=SimpleNamespace(version_type="release"))
        monkeypatch.setattr(service.auth, "require", AsyncMock())
        monkeypatch.setattr(service.repo, "get_visible", get_visible)
        monkeypatch.setattr(service.repo, "get_version", get_version)

        result = await service.production_target(
            WORKSPACE_ID, USER_ID, APPLICATION_ID, historical_version_id
        )

        assert result == (historical_version_id, application.name)
        get_visible.assert_awaited_once_with(WORKSPACE_ID, USER_ID, APPLICATION_ID, lock=True)
        get_version.assert_awaited_once_with(APPLICATION_ID, historical_version_id)

    asyncio.run(run_test())


def test_production_target_hides_historical_release_from_non_developer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run_test() -> None:
        current_version_id = uuid4()
        historical_version_id = uuid4()
        application = SimpleNamespace(
            developer_user_id=uuid4(),
            current_version_id=current_version_id,
            name="应用",
        )
        service = ApplicationRuntimeService(AsyncMock())
        monkeypatch.setattr(service.auth, "require", AsyncMock())
        get_version = AsyncMock()
        monkeypatch.setattr(service.repo, "get_visible", AsyncMock(return_value=application))
        monkeypatch.setattr(service.repo, "get_version", get_version)

        with pytest.raises(AgentException):
            await service.production_target(
                WORKSPACE_ID, USER_ID, APPLICATION_ID, historical_version_id
            )

        get_version.assert_not_awaited()

    asyncio.run(run_test())


def test_production_target_rejects_non_release_version(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run_test() -> None:
        version_id = uuid4()
        application = SimpleNamespace(
            developer_user_id=USER_ID,
            current_version_id=uuid4(),
            name="应用",
        )
        service = ApplicationRuntimeService(AsyncMock())
        monkeypatch.setattr(service.auth, "require", AsyncMock())
        monkeypatch.setattr(service.repo, "get_visible", AsyncMock(return_value=application))
        get_version = AsyncMock(return_value=SimpleNamespace(version_type="draft"))
        monkeypatch.setattr(service.repo, "get_version", get_version)

        with pytest.raises(AgentException):
            await service.production_target(WORKSPACE_ID, USER_ID, APPLICATION_ID, version_id)

        get_version.assert_awaited_once_with(APPLICATION_ID, version_id)

    asyncio.run(run_test())
