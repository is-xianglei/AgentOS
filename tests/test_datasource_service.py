import asyncio
from types import SimpleNamespace
from uuid import uuid4

import pytest

from core.errors import AgentException
from datasource import service


def test_require_use_accepts_active_source_with_member_grant(monkeypatch) -> None:
    workspace_id = uuid4()
    user_id = uuid4()
    source_id = uuid4()
    member_id = uuid4()
    source = SimpleNamespace(status="active", id=source_id)

    class FakeAuthorizationService:
        def __init__(self, db):
            pass

        async def require(self, actual_workspace_id, actual_user_id, permission):
            assert actual_workspace_id == workspace_id
            assert actual_user_id == user_id
            assert permission.value == "datasource.use"

    class FakeWorkspaceService:
        def __init__(self, db):
            pass

        async def require_active_membership(self, actual_workspace_id, actual_user_id):
            assert actual_workspace_id == workspace_id
            assert actual_user_id == user_id
            return SimpleNamespace(id=member_id)

    class FakeDataSourceRepository:
        def __init__(self, db):
            pass

        async def get(self, actual_workspace_id, actual_source_id):
            assert actual_workspace_id == workspace_id
            assert actual_source_id == source_id
            return source

        async def grants(self, actual_source_id):
            return [SimpleNamespace(member_id=member_id, can_query=True)]

    monkeypatch.setattr(service, "AuthorizationService", FakeAuthorizationService)
    monkeypatch.setattr(service, "WorkspaceService", FakeWorkspaceService)
    monkeypatch.setattr(service, "DataSourceRepository", FakeDataSourceRepository)

    assert asyncio.run(service.require_use(object(), workspace_id, user_id, source_id)) is source


def test_require_use_rejects_member_without_source_grant(monkeypatch) -> None:
    workspace_id = uuid4()
    user_id = uuid4()
    source_id = uuid4()
    member_id = uuid4()

    class FakeAuthorizationService:
        def __init__(self, db):
            pass

        async def require(self, workspace_id, user_id, permission):
            return None

    class FakeWorkspaceService:
        def __init__(self, db):
            pass

        async def require_active_membership(self, workspace_id, user_id):
            return SimpleNamespace(id=member_id)

    class FakeDataSourceRepository:
        def __init__(self, db):
            pass

        async def get(self, workspace_id, source_id):
            return SimpleNamespace(status="active", id=source_id)

        async def grants(self, source_id):
            return []

    monkeypatch.setattr(service, "AuthorizationService", FakeAuthorizationService)
    monkeypatch.setattr(service, "WorkspaceService", FakeWorkspaceService)
    monkeypatch.setattr(service, "DataSourceRepository", FakeDataSourceRepository)

    with pytest.raises(AgentException):
        asyncio.run(service.require_use(object(), workspace_id, user_id, source_id))
