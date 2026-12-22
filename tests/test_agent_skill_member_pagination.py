import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import insert, text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from agent import api as agent_api
from agent.service import AgentDefinitionService, AgentPage
from api import deps
from core.config import settings
from core.responses import PageResponse
from database.engine import connect_args
from skill import api as skill_api
from skill.models import SkillRecord
from skill.repository import SkillRepository
from workspace import api as workspace_api
from workspace.schemas import WorkspaceMemberDetailResponse
from workspace.service import WorkspaceService

WORKSPACE_ID = uuid4()
USER_ID = uuid4()
SKILLS_PATH = "/api/skills"
MEMBERS_PATH = f"/api/workspaces/{WORKSPACE_ID}/members"


@pytest.fixture
def client() -> TestClient:
    app = FastAPI()
    app.include_router(agent_api.router, prefix="/api/agents")
    app.include_router(skill_api.router, prefix=SKILLS_PATH)
    app.include_router(workspace_api.router, prefix="/api/workspaces")
    app.dependency_overrides[deps.get_db] = object
    app.dependency_overrides[deps.get_current_active_user] = lambda: SimpleNamespace(id=USER_ID)
    app.dependency_overrides[deps.get_current_workspace_id] = lambda: WORKSPACE_ID
    return TestClient(app)


def test_management_pages_keep_their_default_limits_and_use_a_shared_shape(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agents = AsyncMock(return_value=AgentPage((), 4, 20, 0))
    skills = AsyncMock(return_value=([], 0))
    members = AsyncMock(
        return_value=PageResponse[WorkspaceMemberDetailResponse](
            items=[], total=0, limit=50, offset=0
        )
    )
    monkeypatch.setattr(AgentDefinitionService, "list_agents", agents)
    monkeypatch.setattr(SkillRepository, "list_and_count", skills)
    monkeypatch.setattr(WorkspaceService, "list_members_page", members)

    for path, total, limit in (("/api/agents", 4, 20), (SKILLS_PATH, 0, 50), (MEMBERS_PATH, 0, 50)):
        response = client.get(path)
        assert response.status_code == 200
        assert response.json()["data"] == {"items": [], "total": total, "limit": limit, "offset": 0}

    assert agents.await_args.kwargs["limit"] == 20
    assert skills.await_args.kwargs["limit"] == 50
    assert members.await_args.kwargs["limit"] == 50


@pytest.mark.parametrize(
    ("path", "params"),
    [
        ("/api/agents", {"limit": 101}),
        (SKILLS_PATH, {"limit": 201}),
        (MEMBERS_PATH, {"limit": 201}),
        (SKILLS_PATH, {"offset": -1}),
    ],
)
def test_management_pages_reject_out_of_range_parameters(
    client: TestClient,
    path: str,
    params: dict[str, int],
) -> None:
    assert client.get(path, params=params).status_code == 422


def test_skill_page_forwards_filters_and_retains_total_on_empty_page(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    query = AsyncMock(return_value=([], 7))
    monkeypatch.setattr(SkillRepository, "list_and_count", query)
    params = {"keyword": "订单", "is_enabled": "false", "limit": 2, "offset": 10}

    response = client.get(SKILLS_PATH, params=params)

    assert response.status_code == 200
    assert response.json()["data"] == {"items": [], "total": 7, "limit": 2, "offset": 10}
    query.assert_awaited_once_with(
        WORKSPACE_ID,
        keyword="订单",
        is_enabled=False,
        limit=2,
        offset=10,
    )


def test_skill_repository_filters_rows_and_totals_in_postgresql() -> None:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")

    async def check_page() -> None:
        engine = create_async_engine(
            settings.test_database_url, connect_args=connect_args(settings)
        )
        try:
            async with engine.connect() as connection:
                await connection.execute(
                    text(
                        "CREATE TEMP TABLE skills ("
                        "id uuid PRIMARY KEY, workspace_id uuid NOT NULL, name text NOT NULL, "
                        "description text NOT NULL, frontmatter jsonb, version text, "
                        "skill_hash text, scope text, content text, extra_files jsonb, "
                        "is_enabled boolean, "
                        "created_by_user_id uuid, created_at timestamptz DEFAULT now(), "
                        "updated_at timestamptz DEFAULT now(), is_deleted boolean, "
                        "deleted_at timestamptz)"
                    )
                )
                await connection.execution_options(schema_translate_map={"agent": "pg_temp"})
                async with AsyncSession(bind=connection) as session:
                    rows = [
                        (1, WORKSPACE_ID, "order-check", "校验订单", False, False),
                        (2, WORKSPACE_ID, "risk-check", "Order risk", False, False),
                        (3, WORKSPACE_ID, "order-archived", "归档订单", False, True),
                        (4, WORKSPACE_ID, "order-active", "处理订单", True, False),
                        (5, uuid4(), "order-secret", "其他工作区", False, False),
                        (6, WORKSPACE_ID, "inventory", "库存", False, False),
                    ]
                    values = [
                        {
                            "id": UUID(int=key),
                            "workspace_id": workspace_id,
                            "name": name,
                            "description": description,
                            "is_enabled": is_enabled,
                            "is_deleted": is_deleted,
                        }
                        for key, workspace_id, name, description, is_enabled, is_deleted in rows
                    ]
                    await session.execute(insert(SkillRecord), values)
                    repo = SkillRepository(session)
                    records, total = await repo.list_and_count(
                        WORKSPACE_ID, keyword=" Order ", is_enabled=False, limit=1, offset=0
                    )
                    assert total == 2
                    assert [row.name for row in records] == ["risk-check"]

                    records, total = await repo.list_and_count(
                        WORKSPACE_ID, keyword="order", is_enabled=False, limit=1, offset=1
                    )
                    assert total == 2
                    assert [row.name for row in records] == ["order-check"]
                    assert [row.name for row in await repo.list_enabled(WORKSPACE_ID)] == [
                        "order-active"
                    ]
        finally:
            await engine.dispose()

    asyncio.run(check_page())
