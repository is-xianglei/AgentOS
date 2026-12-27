from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import deps
from api.router import api_router
from authorization.catalog import PERMISSION_CATALOG
from authorization.endpoints import required_permission
from authorization.schemas import PermissionResponse
from authorization.service import AuthorizationService
from core.error_handlers import agent_error_handler
from core.errors import AgentException


def test_role_permission_catalog_uses_registered_routes(monkeypatch: pytest.MonkeyPatch) -> None:
    workspace_id = uuid4()
    user_id = uuid4()
    app = FastAPI()
    app.include_router(api_router)
    app.add_exception_handler(AgentException, agent_error_handler)
    app.dependency_overrides[deps.get_db] = object
    app.dependency_overrides[deps.get_current_active_user] = lambda: SimpleNamespace(id=user_id)
    app.dependency_overrides[deps.get_current_workspace_id] = lambda: workspace_id

    catalog = [
        PermissionResponse(code=code, category=category, name=name, delegable=delegable)
        for code, category, name, delegable in PERMISSION_CATALOG
    ]
    load = AsyncMock(return_value=catalog)
    monkeypatch.setattr(AuthorizationService, "list_permissions", load)
    client = TestClient(app)
    url = f"/api/workspaces/{workspace_id}/permissions"
    response = client.get(url)
    assert response.status_code == 200
    load.assert_awaited_once_with(workspace_id, user_id)
    rows = {row["code"]: row["endpoints"] for row in response.json()["data"]}
    assert {"method": "GET", "path": "/api/agents"} in rows["agent.read"]
    assert {"method": "POST", "path": "/api/agents"} in rows["agent.write"]
    assert {"method": "POST", "path": "/api/agents"} not in rows["agent.read"]
    assert {"method": "GET", "path": "/api/workspaces/{workspace_id}/roles"} in rows["role.manage"]
    assert required_permission("authorization.api", "list_roles") is None
    assert rows["tool_rule.session"] == rows["tool_rule.manage"]
    assert len(rows["tool_rule.session"]) == 3
    assert all("/api/auth/" not in item["path"] for items in rows.values() for item in items)

    load.reset_mock()
    assert client.get(f"/api/workspaces/{uuid4()}/permissions").status_code == 403
    load.assert_not_awaited()
    load.side_effect = AgentException.message("缺少工作区业务权限", status_code=403)
    denied = client.get(url)
    assert denied.status_code == 403
    assert denied.json()["data"] is None
