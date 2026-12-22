import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.schema import CreateTable

from api import deps
from api.router import api_router
from application.models import ApplicationRecord, ApplicationVersionRecord
from application.service import ApplicationService
from authorization.catalog import Permission
from authorization.models import RoleRecord
from authorization.repository import AuthorizationRepository
from authorization.service import AuthorizationService
from core.config import settings
from database.engine import connect_args
from mcp_server import api as mcp_api
from mcp_server.models import McpServerRecord
from mcp_server.repository import McpServerRepository
from user.service import UserService
from workspace.repository import WorkspaceMemberRepository


@pytest.fixture(scope="module")
def openapi() -> dict[str, Any]:
    app = FastAPI()
    app.include_router(api_router)
    return app.openapi()


@pytest.fixture(scope="module")
def postgres_test_url() -> URL:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")
    return url


@pytest.mark.parametrize(
    ("path", "default_limit", "max_limit"),
    [
        ("/api/agents", 20, 100),
        ("/api/skills", 50, 200),
        ("/api/mcp/servers", 50, 200),
        ("/api/workspaces/{workspace_id}/departments", 50, 200),
        ("/api/workspaces/{workspace_id}/groups", 50, 200),
        ("/api/workspaces/{workspace_id}/members", 50, 200),
        ("/api/workspaces/{workspace_id}/roles", 50, 200),
    ],
)
def test_resource_lists_share_page_contract(
    openapi: dict[str, Any], path: str, default_limit: int, max_limit: int
) -> None:
    operation = openapi["paths"][path]["get"]
    params = {param["name"]: param["schema"] for param in operation["parameters"]}
    assert params["limit"]["default"] == default_limit
    assert params["limit"]["minimum"] == 1
    assert params["limit"]["maximum"] == max_limit
    assert params["offset"]["default"] == 0
    assert params["offset"]["minimum"] == 0

    schemas = openapi["components"]["schemas"]
    response = operation["responses"]["200"]["content"]["application/json"]["schema"]
    envelope = schemas[response["$ref"].rsplit("/", 1)[-1]]["properties"]
    data_ref = envelope["data"]["anyOf"][0]["$ref"]
    page = schemas[data_ref.rsplit("/", 1)[-1]]
    assert set(page["required"]) == {"items", "total", "limit", "offset"}
    assert page["properties"]["items"]["type"] == "array"


def test_application_list_keeps_current_release_separate_from_draft(
    postgres_test_url: URL,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def verify() -> None:
        engine = create_async_engine(postgres_test_url, connect_args=connect_args(settings))
        try:
            async with engine.connect() as connection:
                await connection.execution_options(schema_translate_map={"application": "pg_temp"})
                # 只建列表查询涉及的临时表，省略指向其他业务表的外键。
                for table in (ApplicationRecord.__table__, ApplicationVersionRecord.__table__):
                    await connection.execute(CreateTable(table, include_foreign_key_constraints=[]))
                async with AsyncSession(bind=connection) as db:
                    await check_versions(db)
        finally:
            await engine.dispose()

    async def check_versions(db: AsyncSession) -> None:
        workspace_id, developer_id = uuid4(), uuid4()
        published_id, unpublished_id, release_id, historical_release_id = (
            uuid4() for _ in range(4)
        )
        draft_ids = {published_id: uuid4(), unpublished_id: uuid4()}
        for app_id, draft_id in draft_ids.items():
            application = ApplicationRecord(
                id=app_id,
                workspace_id=workspace_id,
                developer_user_id=developer_id,
                name="测试应用",
                visibility="workspace" if app_id == published_id else "private",
                current_version_id=release_id if app_id == published_id else None,
            )
            draft = ApplicationVersionRecord(
                id=draft_id,
                application_id=app_id,
                version_number="2.0.0" if app_id == published_id else None,
                template_release_id=uuid4(),
                source_artifact_id=uuid4(),
            )
            db.add_all([application, draft])
        for version_id, number in ((release_id, "1.0.0"), (historical_release_id, "1.1.0")):
            release = ApplicationVersionRecord(
                id=version_id,
                application_id=published_id,
                version_type="release",
                version_number=number,
                template_release_id=uuid4(),
                source_artifact_id=uuid4(),
                build_id=uuid4(),
                published_by_user_id=developer_id,
                published_at=datetime.now(UTC),
            )
            db.add(release)
        await db.flush()

        service = ApplicationService(db)
        bindings = {draft_id: [] for draft_id in draft_ids.values()}
        builds = {draft_id: uuid4() for draft_id in draft_ids.values()}
        monkeypatch.setattr(service.repo, "bindings", AsyncMock(return_value=bindings))
        monkeypatch.setattr(service.repo, "latest_builds", AsyncMock(return_value=builds))
        monkeypatch.setattr(service.ontology, "release_details", AsyncMock(return_value={}))
        monkeypatch.setattr(UserService, "list_user_briefs_by_ids", AsyncMock(return_value=[]))

        page = await service.list_applications(workspace_id, developer_id)
        assert page.total == len(page.items) == 2
        items = {item.id: item for item in page.items}
        assert items[published_id].current_version_number == "1.0.0"
        assert items[published_id].version_number == "2.0.0"
        assert items[unpublished_id].current_version_number is None
        assert items[unpublished_id].version_number is None
        for item in page.items:
            assert item.application_version_id == draft_ids[item.id]
            assert item.version_type == "draft"
        detail = await service.get_application(workspace_id, developer_id, published_id)
        assert detail == items[published_id]

        own_versions = await service.repo.list_visible_session_versions(workspace_id, developer_id)
        assert {item.version_id for item in own_versions} == {
            *draft_ids.values(), release_id, historical_release_id,
        }
        assert all(item.can_develop for item in own_versions)

        other_versions = await service.repo.list_visible_session_versions(workspace_id, uuid4())
        assert {item.version_id for item in other_versions} == {release_id, historical_release_id}
        assert all(item.application_id == published_id for item in other_versions)
        assert all(not item.can_develop for item in other_versions)
        assert await service.repo.list_visible_session_versions(uuid4(), developer_id) == []

        rows, total = await service.repo.list_visible(
            workspace_id, developer_id, None, offset=0, limit=2, application_ids={published_id}
        )
        assert total == 1
        assert [application.id for application, _, _ in rows] == [published_id]

    asyncio.run(verify())


def test_role_page_only_embellishes_current_page_and_supports_roles_without_members(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = AuthorizationService(object())
    workspace_id, actor_id, role_id = uuid4(), uuid4(), uuid4()
    now = datetime.now(UTC)
    role = RoleRecord(
        workspace_id=workspace_id,
        id=role_id,
        name="编辑者",
        code="editor",
        description="",
        is_system=False,
        created_at=now,
        updated_at=now,
    )
    service.require = AsyncMock()
    service.repo.count_roles = AsyncMock(return_value=7)
    service.repo.roles = AsyncMock(return_value=[role])
    service.repo.role_codes = AsyncMock(return_value={})
    service.repo.role_member_counts = AsyncMock(return_value={})
    service.repo.role_member_previews = AsyncMock(return_value={})
    monkeypatch.setattr(UserService, "list_users_by_ids", AsyncMock(return_value=[]))

    result = asyncio.run(service.list_roles(workspace_id, actor_id, limit=1, offset=4))

    assert (result.total, result.limit, result.offset) == (7, 1, 4)
    assert result.items[0].member_preview == []
    service.require.assert_awaited_once_with(workspace_id, actor_id, Permission.ROLE_MANAGE)
    service.repo.roles.assert_awaited_once_with(workspace_id, limit=1, offset=4)
    service.repo.role_codes.assert_awaited_once_with({role_id})
    service.repo.role_member_counts.assert_awaited_once_with({role_id})
    service.repo.role_member_previews.assert_awaited_once_with(workspace_id, {role_id}, limit=3)


def test_role_repository_paginates_visible_rows_on_postgresql(postgres_test_url: URL) -> None:
    async def verify() -> None:
        engine = create_async_engine(postgres_test_url, connect_args=connect_args(settings))
        workspace_id, other_workspace_id, actor_id = uuid4(), uuid4(), uuid4()
        try:
            async with engine.connect() as connection, connection.begin():
                await connection.execute(
                    text(
                        "CREATE TEMP TABLE roles (id uuid PRIMARY KEY, workspace_id uuid, "
                        "code text, name text, description text, is_system boolean, "
                        "created_by_user_id uuid, created_at timestamptz DEFAULT now(), "
                        "updated_at timestamptz DEFAULT now(), is_deleted boolean, "
                        "deleted_at timestamptz)"
                    )
                )
                schema_map = {RoleRecord.__table__.schema: "pg_temp"}
                await connection.execution_options(schema_translate_map=schema_map)
                async with AsyncSession(bind=connection) as db:
                    for name, scope, system, deleted in (
                        ("Z", workspace_id, True, False),
                        ("A", workspace_id, False, False),
                        ("B", workspace_id, False, True),
                        ("C", other_workspace_id, False, False),
                    ):
                        db.add(
                            RoleRecord(
                                workspace_id=scope,
                                name=name,
                                code=name.lower(),
                                description="",
                                is_system=system,
                                is_deleted=deleted,
                                created_by_user_id=actor_id,
                            )
                        )
                    await db.flush()
                    repo = AuthorizationRepository(db)

                    assert await repo.count_roles(workspace_id) == 2
                    first = await repo.roles(workspace_id, limit=1, offset=0)
                    second = await repo.roles(workspace_id, limit=1, offset=1)
                    assert [row.name for row in first + second] == ["Z", "A"]
                    assert await repo.roles(workspace_id, limit=1, offset=2) == []
        finally:
            await engine.dispose()

    asyncio.run(verify())


def test_mcp_list_passes_paging_to_management_service() -> None:
    app = FastAPI()
    app.include_router(mcp_api.router, prefix="/api/mcp")
    list_servers = AsyncMock(return_value=((), 2))
    app.dependency_overrides[deps.get_mcp_admin_service] = lambda: SimpleNamespace(
        list_servers=list_servers
    )
    with TestClient(app) as client:
        response = client.get("/api/mcp/servers", params={"limit": 1, "offset": 7})
        assert client.get("/api/mcp/servers", params={"offset": -1}).status_code == 422

    assert response.status_code == 200
    assert response.json()["data"] == {"items": [], "total": 2, "limit": 1, "offset": 7}
    list_servers.assert_awaited_once_with(limit=1, offset=7)


def test_mcp_repository_counts_only_visible_servers_on_postgresql(postgres_test_url: URL) -> None:
    async def verify() -> None:
        engine = create_async_engine(postgres_test_url, connect_args=connect_args(settings))
        workspace_id, other_workspace_id, actor_id, other_user_id = (uuid4() for _ in range(4))
        try:
            async with engine.connect() as connection, connection.begin():
                await connection.execute(
                    text(
                        "CREATE TEMP TABLE mcp_servers (id uuid PRIMARY KEY, workspace_id uuid, "
                        "owner_user_id uuid, server_key text, name text, description text, "
                        "url text, "
                        "auth_type text, approval_mode text, tool_allowlist jsonb, tool_denylist "
                        "jsonb, call_timeout_seconds integer, config_rev integer, is_enabled "
                        "boolean, last_probe_at timestamptz, last_probe_error text, tools_snapshot "
                        "jsonb, created_by uuid, created_at timestamptz DEFAULT now(), "
                        "updated_at timestamptz DEFAULT now(), is_deleted boolean, "
                        "deleted_at timestamptz)"
                    )
                )
                await connection.execution_options(schema_translate_map={"agent": "pg_temp"})
                async with AsyncSession(bind=connection) as db:
                    for key, scope, owner, enabled, deleted in (
                        ("shared", workspace_id, None, True, False),
                        ("shared_off", workspace_id, None, False, False),
                        ("own", workspace_id, actor_id, False, False),
                        ("other_owner", workspace_id, other_user_id, True, False),
                        ("other_workspace", other_workspace_id, None, True, False),
                        ("deleted", workspace_id, None, True, True),
                    ):
                        db.add(
                            McpServerRecord(
                                workspace_id=scope,
                                owner_user_id=owner,
                                server_key=key,
                                name=key,
                                url="https://mcp.example.test/",
                                is_enabled=enabled,
                                is_deleted=deleted,
                            )
                        )
                    await db.flush()
                    repo = McpServerRepository(db)

                    rows, total = await repo.list_visible(
                        workspace_id, actor_id, include_disabled_shared=False, limit=1, offset=1
                    )
                    assert [row.server_key for row in rows] == ["own"]
                    assert total == 2
                    rows, total = await repo.list_visible(
                        workspace_id, actor_id, include_disabled_shared=True, limit=2, offset=0
                    )
                    assert [row.server_key for row in rows] == ["shared", "shared_off"]
                    assert total == 3
        finally:
            await engine.dispose()

    asyncio.run(verify())


def test_member_repository_excludes_soft_deleted_accounts_before_paging(
    postgres_test_url: URL,
) -> None:
    async def verify() -> None:
        engine = create_async_engine(postgres_test_url, connect_args=connect_args(settings))
        workspace_id, other_workspace_id = uuid4(), uuid4()
        active_id, deleted_id, other_user_id = uuid4(), uuid4(), uuid4()
        try:
            async with engine.connect() as connection, connection.begin():
                await connection.execute(text("CREATE TEMP TABLE users (id uuid, is_deleted bool)"))
                await connection.execute(
                    text(
                        "CREATE TEMP TABLE workspace_members (id uuid PRIMARY KEY, "
                        "workspace_id uuid, user_id uuid, department_id uuid, job_title text, "
                        "invited_by uuid, invited_at timestamptz, joined_at timestamptz, "
                        "created_at timestamptz DEFAULT now(), "
                        "updated_at timestamptz DEFAULT now(), "
                        "is_deleted boolean DEFAULT false, deleted_at timestamptz)"
                    )
                )
                for user_id, scope, deleted in (
                    (active_id, workspace_id, False),
                    (deleted_id, workspace_id, True),
                    (other_user_id, other_workspace_id, False),
                ):
                    user_values = {"id": user_id, "deleted": deleted}
                    await connection.execute(
                        text("INSERT INTO users VALUES (:id, :deleted)"), user_values
                    )
                    member_values = {"id": uuid4(), "workspace_id": scope, "user_id": user_id}
                    await connection.execute(
                        text(
                            "INSERT INTO workspace_members (id, workspace_id, user_id, joined_at) "
                            "VALUES (:id, :workspace_id, :user_id, now())"
                        ),
                        member_values,
                    )
                await connection.execution_options(schema_translate_map={"organization": "pg_temp"})
                async with AsyncSession(bind=connection) as db:
                    repo = WorkspaceMemberRepository(db)
                    assert await repo.count_filtered(workspace_id, joined=True) == 1
                    members = await repo.list_filtered(workspace_id, joined=True, limit=1)
                    assert [member.user_id for member in members] == [active_id]
        finally:
            await engine.dispose()

    asyncio.run(verify())
