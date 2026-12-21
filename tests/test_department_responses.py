from collections.abc import Iterator
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import deps
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from department import api as department_api
from department.models import DepartmentRecord
from department.repository import DepartmentRepository
from user.models import UserRecord
from user.service import UserService
from workspace.models import WorkspaceMemberRecord
from workspace.service import WorkspaceService


@pytest.fixture
def department_client(
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[tuple[TestClient, UUID, UUID]]:
    workspace_id, actor_id = uuid4(), uuid4()
    app = FastAPI()
    app.include_router(department_api.router, prefix="/api/workspaces")
    app.dependency_overrides[deps.get_db] = object
    app.dependency_overrides[deps.get_current_active_user] = lambda: SimpleNamespace(id=actor_id)
    app.dependency_overrides[deps.get_current_workspace_id] = lambda: workspace_id

    def reject_manager_load(department: DepartmentRecord) -> None:
        raise AssertionError(f"序列化时读取了部门 {department.id} 的 ORM 负责人关系")

    monkeypatch.setattr(DepartmentRecord, "manager", property(reject_manager_load))
    with TestClient(app) as client:
        yield client, workspace_id, actor_id


@pytest.fixture
def manager() -> UserRecord:
    return UserRecord(
        id=uuid4(),
        username="department-manager",
        email="department-manager@example.test",
        full_name="部门负责人",
    )


def make_department(
    workspace_id: UUID,
    name: str,
    manager_id: UUID | None,
    parent_id: UUID | None = None,
) -> DepartmentRecord:
    now = datetime.now(UTC)
    return DepartmentRecord(
        id=uuid4(),
        workspace_id=workspace_id,
        parent_id=parent_id,
        name=name,
        manager_id=manager_id,
        sort_order=0,
        is_active=True,
        created_at=now,
        updated_at=now,
    )


@pytest.mark.parametrize("manager_input", ["explicit", "null", "omitted"])
def test_create_department_uses_selected_manager_or_defaults_to_creator(
    monkeypatch: pytest.MonkeyPatch,
    department_client: tuple[TestClient, UUID, UUID],
    manager: UserRecord,
    manager_input: str,
) -> None:
    client, workspace_id, actor_id = department_client
    creator = UserRecord(
        id=actor_id, username="creator", email="creator@example.test", full_name="部门创建人"
    )
    expected_manager = manager if manager_input == "explicit" else creator
    department = make_department(workspace_id, "新建部门", expected_manager.id)
    require = AsyncMock()
    validate_manager = AsyncMock()
    lock_tree = AsyncMock()
    create = AsyncMock(return_value=department)
    monkeypatch.setattr(AuthorizationService, "require", require)
    monkeypatch.setattr(WorkspaceService, "require_active_user_ids", validate_manager)
    monkeypatch.setattr(DepartmentRepository, "lock_tree", lock_tree)
    monkeypatch.setattr(DepartmentRepository, "create", create)
    monkeypatch.setattr(
        WorkspaceService, "list_members_by_department_ids", AsyncMock(return_value=[])
    )
    users = [expected_manager]
    monkeypatch.setattr(UserService, "list_users_by_ids", AsyncMock(return_value=users))
    payload = {
        "parent_id": None,
        "name": department.name,
        "code": None,
        "description": None,
        "is_active": True,
    }
    if manager_input == "explicit":
        payload["manager_id"] = str(manager.id)
    elif manager_input == "null":
        payload["manager_id"] = None

    response = client.post(f"/api/workspaces/{workspace_id}/departments", json=payload)

    assert response.status_code == 200
    require.assert_awaited_once_with(workspace_id, actor_id, Permission.DEPARTMENT_MANAGE)
    lock_tree.assert_awaited_once_with(workspace_id)
    validate_manager.assert_awaited_once_with(workspace_id, [expected_manager.id])
    create.assert_awaited_once_with(
        workspace_id=workspace_id,
        parent_id=None,
        name=department.name,
        code=None,
        description=None,
        manager_id=expected_manager.id,
        sort_order=0,
        is_active=True,
    )
    data = response.json()["data"]
    assert data["id"] == str(department.id)
    assert data["code"] is None
    assert data["member_count"] == data["total_member_count"] == 0
    assert data["manager_id"] == str(expected_manager.id)
    assert data["manager"] == {
        "id": str(expected_manager.id),
        "name": expected_manager.full_name,
        "email": expected_manager.email,
        "avatar_url": None,
    }


def test_list_and_hierarchy_responses_serialize_managers_and_member_counts(
    monkeypatch: pytest.MonkeyPatch,
    department_client: tuple[TestClient, UUID, UUID],
    manager: UserRecord,
) -> None:
    client, workspace_id, _ = department_client
    parent = make_department(workspace_id, "上级部门", manager.id)
    child = make_department(workspace_id, "下级部门", manager.id, parent.id)
    departments_by_id = {parent.id: parent, child.id: child}
    members = [(WorkspaceMemberRecord(department_id=child.id), {})]
    monkeypatch.setattr(WorkspaceService, "require_active_membership", AsyncMock())
    monkeypatch.setattr(
        WorkspaceService, "list_members_by_department_ids", AsyncMock(return_value=members)
    )
    monkeypatch.setattr(UserService, "list_users_by_ids", AsyncMock(return_value=[manager]))
    monkeypatch.setattr(DepartmentRepository, "count_by_workspace", AsyncMock(return_value=2))
    monkeypatch.setattr(
        DepartmentRepository, "list_by_workspace", AsyncMock(return_value=[parent, child])
    )
    get_by_id = AsyncMock(side_effect=lambda _, department_id: departments_by_id[department_id])
    monkeypatch.setattr(DepartmentRepository, "get_by_id", get_by_id)
    monkeypatch.setattr(DepartmentRepository, "list_ancestors", AsyncMock(return_value=[parent]))
    monkeypatch.setattr(DepartmentRepository, "list_descendants", AsyncMock(return_value=[child]))
    path = f"/api/workspaces/{workspace_id}/departments"

    page = client.get(path)
    tree = client.get(f"{path}/tree")
    ancestors = client.get(f"{path}/{child.id}/ancestors")
    descendants = client.get(f"{path}/{parent.id}/descendants")

    assert page.status_code == 200
    assert tree.status_code == 200
    assert ancestors.status_code == 200
    assert descendants.status_code == 200
    page_data = page.json()["data"]
    assert page_data["total"] == 2
    page_parent, page_child = page_data["items"]
    assert page_parent["manager"]["id"] == page_child["manager"]["id"] == str(manager.id)
    assert page_parent["member_count"] == page_parent["total_member_count"] == 0
    assert page_child["member_count"] == page_child["total_member_count"] == 1

    [tree_parent] = tree.json()["data"]
    [tree_child] = tree_parent["children"]
    assert tree_parent["id"] == str(parent.id)
    assert tree_parent["manager"] == page_parent["manager"]
    assert tree_parent["member_count"] == 0
    assert tree_parent["total_member_count"] == 1
    assert tree_child["id"] == str(child.id)
    assert tree_child["manager"] == page_child["manager"]
    assert tree_child["member_count"] == tree_child["total_member_count"] == 1

    assert [item["id"] for item in ancestors.json()["data"]] == [str(parent.id)]
    assert [item["id"] for item in descendants.json()["data"]] == [str(child.id)]
