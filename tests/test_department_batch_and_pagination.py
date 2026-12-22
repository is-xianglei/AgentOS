import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from api import deps
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.config import settings
from core.error_handlers import agent_error_handler, validation_error_handler
from core.errors import AgentException
from core.responses import PageResponse
from department import api as department_api
from department.models import DepartmentRecord
from department.schemas import DepartmentResponse
from department.service import DepartmentService


def test_department_batch_and_list_http_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    actor_id = uuid4()
    workspace_id = uuid4()
    department_id = uuid4()
    app = FastAPI()
    app.include_router(department_api.router, prefix="/api/workspaces")
    app.add_exception_handler(AgentException, agent_error_handler)
    app.add_exception_handler(RequestValidationError, validation_error_handler)
    app.dependency_overrides[deps.get_db] = object
    app.dependency_overrides[deps.get_current_active_user] = lambda: SimpleNamespace(id=actor_id)
    app.dependency_overrides[deps.get_current_workspace_id] = lambda: workspace_id
    update = AsyncMock(return_value=1)
    list_page = AsyncMock(
        return_value=PageResponse[DepartmentResponse](items=[], total=3, limit=2, offset=4)
    )
    monkeypatch.setattr(department_api.department_scripts, "batch_update_status", update)
    monkeypatch.setattr(department_api.department_scripts, "list_departments", list_page)
    path = f"/api/workspaces/{workspace_id}/departments"

    with TestClient(app) as client:
        payload = {"ids": [str(department_id)], "is_active": False}
        changed = client.post(f"{path}/batch-status", json=payload)
        forbidden_path = f"/api/workspaces/{uuid4()}/departments/batch-status"
        mismatched_workspace = client.post(forbidden_path, json=payload)
        invalid = client.post(f"{path}/batch-status", json={"ids": [], "is_active": False})
        page = client.get(path, params={"limit": 2, "offset": 4})

    assert changed.status_code == 200
    assert changed.json()["data"] == {"updated_count": 1}
    assert mismatched_workspace.status_code == 403
    assert invalid.status_code == 422
    update.assert_awaited_once()
    assert update.await_args.args[1:] == (workspace_id, actor_id, [department_id], False)
    assert page.status_code == 200
    assert page.json()["data"] == {"items": [], "total": 3, "limit": 2, "offset": 4}
    list_page.assert_awaited_once()
    assert list_page.await_args.kwargs == {"limit": 2, "offset": 4}


def test_department_batch_and_page_on_postgresql(monkeypatch: pytest.MonkeyPatch) -> None:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    database_url = settings.test_database_url
    require = AsyncMock()
    monkeypatch.setattr(AuthorizationService, "require", require)
    workspace_id, other_workspace_id, actor_id = uuid4(), uuid4(), uuid4()
    parent_id, child_id, inactive_id, foreign_id, deleted_id = (uuid4() for _ in range(5))

    async def verify() -> None:
        engine = create_async_engine(database_url)
        try:
            async with engine.connect() as connection, connection.begin():
                await connection.execute(
                    text(
                        "CREATE TEMP TABLE departments ("
                        "id uuid PRIMARY KEY, workspace_id uuid NOT NULL, parent_id uuid, "
                        "name text NOT NULL, code text, description text, manager_id uuid, "
                        "sort_order integer NOT NULL, is_active boolean NOT NULL, "
                        "created_at timestamptz DEFAULT now(), "
                        "updated_at timestamptz DEFAULT now(), "
                        "is_deleted boolean NOT NULL DEFAULT false, deleted_at timestamptz)"
                    )
                )
                await connection.execution_options(schema_translate_map={"organization": "pg_temp"})
                async with AsyncSession(bind=connection) as db:
                    departments = [
                        DepartmentRecord(
                            id=parent_id,
                            workspace_id=workspace_id,
                            name="Parent",
                            sort_order=1,
                        ),
                        DepartmentRecord(
                            id=child_id,
                            workspace_id=workspace_id,
                            name="Child",
                            sort_order=2,
                            parent_id=parent_id,
                        ),
                        DepartmentRecord(
                            id=inactive_id,
                            workspace_id=workspace_id,
                            name="Inactive",
                            sort_order=3,
                            is_active=False,
                        ),
                        DepartmentRecord(
                            id=foreign_id,
                            workspace_id=other_workspace_id,
                            name="Other",
                        ),
                        DepartmentRecord(
                            id=deleted_id,
                            workspace_id=workspace_id,
                            name="Deleted",
                            is_deleted=True,
                        ),
                    ]
                    db.add_all(departments)
                    await db.flush()
                    service = DepartmentService(db)

                    with pytest.raises(AgentException) as raised:
                        await service.batch_update_status(
                            workspace_id, actor_id, [parent_id, foreign_id, deleted_id], False
                        )
                    assert raised.value.status_code == 404
                    assert raised.value.details["department_ids"] == [foreign_id, deleted_id]
                    assert await service.batch_update_status(
                        workspace_id, actor_id, [parent_id, parent_id, inactive_id], False
                    ) == 1
                    assert await service.batch_update_status(
                        workspace_id, actor_id, [parent_id], False
                    ) == 0
                    assert await service.repo.count_by_workspace(workspace_id) == 3
                    page = await service.repo.list_by_workspace(workspace_id, limit=1, offset=1)
                    assert [(row.id, row.is_active) for row in page] == [(child_id, True)]

                    require.assert_awaited_with(
                        workspace_id, actor_id, Permission.DEPARTMENT_MANAGE
                    )
        finally:
            await engine.dispose()

    asyncio.run(verify())
