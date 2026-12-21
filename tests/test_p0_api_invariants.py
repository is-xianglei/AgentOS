import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine

from api import deps
from core.error_handlers import agent_error_handler
from core.errors import AgentException
from core.responses import ErrorBody
from department.models import DepartmentRecord
from department.service import DepartmentService
from group.models import GroupMemberRecord
from group.service import GroupService
from skill.repository import SkillRepository
from skill.service import SkillService
from workspace import api as workspace_api
from workspace.schemas import WorkspaceMemberResponse
from workspace.service import WorkspaceService


def test_error_body_always_has_a_stable_error_code() -> None:
    conflict = AgentException.message("重复", status_code=409)
    specific = AgentException.message("重复", status_code=409, error_code="NAME_CONFLICT")

    assert conflict.error_code == "CONFLICT"
    assert specific.error_code == "NAME_CONFLICT"
    assert ErrorBody.model_validate(
        {"error_code": conflict.error_code, "message": conflict.message, "details": {}}
    )


def test_department_metadata_declares_unique_indexes() -> None:
    indexes = {index.name: index for index in DepartmentRecord.__table__.indexes}

    assert {
        "uq_departments_workspace_code",
        "uq_departments_workspace_root_name",
        "uq_departments_workspace_parent_name",
    } <= indexes.keys()


def test_department_tree_state_updates_take_the_tree_lock() -> None:
    service = DepartmentService(object())
    department = SimpleNamespace(id=uuid4(), is_active=True)
    calls: list[str] = []

    async def lock_tree(workspace_id) -> None:
        calls.append("lock")

    async def get_required(workspace_id, department_id):
        calls.append("read")
        return department

    async def require_manager_or_roles(workspace_id, actor_user_id, target):
        calls.append("authorize")

    async def update(target):
        calls.append("update")
        return target

    service.repo.lock_tree = lock_tree
    service.get_required = get_required
    service._require_manager_or_roles = require_manager_or_roles
    service.repo.update = update

    result = asyncio.run(
        service.update_department(
            uuid4(),
            department.id,
            uuid4(),
            {"is_active": False},
        )
    )

    assert result.is_active is False
    assert calls == ["lock", "read", "authorize", "update"]


def test_inactive_group_can_be_reactivated_by_a_group_manager() -> None:
    service = GroupService(object())
    group = SimpleNamespace(is_active=False)
    workspace_member = SimpleNamespace(id=uuid4())
    service.require_group = AsyncMock(return_value=group)
    service.workspace_service.require_active_membership = AsyncMock(return_value=workspace_member)
    service.authz.allows_member = AsyncMock(return_value=True)
    update = AsyncMock(return_value=group)
    service.repo.update = update

    result = asyncio.run(service.update_group(uuid4(), uuid4(), uuid4(), {"is_active": True}))

    assert result.is_active is True
    service.authz.allows_member.assert_awaited_once()
    update.assert_awaited_once_with(group)


def test_group_manager_list_includes_inactive_groups() -> None:
    service = GroupService(object())
    member = SimpleNamespace(id=uuid4())
    service.workspace_service.require_active_membership = AsyncMock(return_value=member)
    service.authz.allows_member = AsyncMock(return_value=True)
    service.repo.list_visible = AsyncMock(return_value=[])

    asyncio.run(service.list_groups(uuid4(), uuid4()))

    assert service.repo.list_visible.await_args.kwargs["include_inactive"] is True


def test_group_member_status_uses_joined_contract() -> None:
    member = GroupMemberRecord(joined_at=object())

    assert member.status == "joined"


def test_workspace_membership_rejects_a_suspended_user() -> None:
    service = WorkspaceService(object())
    service.repo.get_by_id = AsyncMock(
        return_value=SimpleNamespace(is_deleted=False, suspended=False)
    )
    service.member_repo.get_by_workspace_and_user = AsyncMock(
        return_value=SimpleNamespace(joined_at=object())
    )
    service.user_service.get_user = AsyncMock(return_value=SimpleNamespace(suspended=True))

    with pytest.raises(AgentException) as raised:
        asyncio.run(service.require_active_membership(uuid4(), uuid4()))

    assert raised.value.status_code == 403
    assert raised.value.error_code == "USER_SUSPENDED"


def test_workspace_member_cannot_remove_themselves() -> None:
    service = WorkspaceService(object())
    service.lock_for_authorization = AsyncMock()
    service.authz.require = AsyncMock()
    service.get_member = AsyncMock()
    user_id = uuid4()

    with pytest.raises(AgentException) as raised:
        asyncio.run(service.remove_member(uuid4(), user_id, user_id))

    assert raised.value.status_code == 409
    assert raised.value.error_code == "WORKSPACE_MEMBER_SELF_REMOVE_FORBIDDEN"
    service.get_member.assert_not_awaited()


def test_workspace_member_removal_clears_department_manager_reference(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from group.service import GroupService as GroupServiceClass

    service = WorkspaceService(object())
    member = SimpleNamespace(id=uuid4())
    service.lock_for_authorization = AsyncMock()
    service.authz.require = AsyncMock()
    service.authz.is_admin_member = AsyncMock(return_value=False)
    service.authz.clear_member_roles = AsyncMock()
    service.get_member = AsyncMock(return_value=member)
    service.member_repo.delete = AsyncMock()
    remove_from_groups = AsyncMock()
    clear_managers = AsyncMock()
    monkeypatch.setattr(GroupServiceClass, "remove_user_from_workspace_groups", remove_from_groups)
    monkeypatch.setattr(DepartmentService, "clear_manager_assignments", clear_managers)
    workspace_id = uuid4()
    user_id = uuid4()

    asyncio.run(service.remove_member(workspace_id, user_id, uuid4()))

    remove_from_groups.assert_awaited_once_with(workspace_id, user_id)
    clear_managers.assert_awaited_once_with(workspace_id, user_id)
    service.member_repo.delete.assert_awaited_once_with(member)


def test_accept_invite_does_not_require_active_workspace_membership(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    app.include_router(workspace_api.router, prefix="/api/workspaces")
    app.add_exception_handler(AgentException, agent_error_handler)
    app.dependency_overrides[deps.get_db] = object
    user_id = uuid4()
    app.dependency_overrides[deps.get_current_active_user] = lambda: SimpleNamespace(id=user_id)
    workspace_id = uuid4()
    member = WorkspaceMemberResponse(
        id=uuid4(),
        workspace_id=workspace_id,
        user_id=user_id,
        created_at=datetime.now(UTC),
        updated_at=datetime.now(UTC),
    )
    accept_invite = AsyncMock(return_value=member)
    monkeypatch.setattr(workspace_api.workspace_scripts, "accept_invite", accept_invite)

    response = TestClient(app).post(
        f"/api/workspaces/{workspace_id}/members/accept",
    )

    assert response.status_code == 200
    accept_invite.assert_awaited_once()
    assert accept_invite.await_args.args[1:] == (workspace_id, user_id)


def test_missing_skill_delete_returns_not_found(monkeypatch: pytest.MonkeyPatch) -> None:
    service = SkillService(object())
    service.require_write_access = AsyncMock()
    monkeypatch.setattr(SkillRepository, "get_by_id", AsyncMock(return_value=None))

    with pytest.raises(AgentException) as raised:
        asyncio.run(service.delete_skill(uuid4(), uuid4(), uuid4()))

    assert raised.value.status_code == 404
    assert raised.value.error_code == "SKILL_NOT_FOUND"


def test_department_partial_unique_indexes_on_postgresql() -> None:
    from core.config import settings

    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")

    async def verify_indexes() -> None:
        engine = create_async_engine(settings.test_database_url)
        table_name = f"p0_departments_{uuid4().hex}"
        try:
            async with engine.connect() as connection:
                transaction = await connection.begin()
                await connection.execute(
                    text(
                        f"CREATE TEMP TABLE {table_name} ("
                        "id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY, "
                        "workspace_id integer NOT NULL, parent_id integer, name text NOT NULL, "
                        "code text, is_deleted boolean NOT NULL DEFAULT false)"
                    )
                )
                await connection.execute(
                    text(
                        f"CREATE UNIQUE INDEX uq_{table_name}_code ON {table_name} "
                        "(workspace_id, code) WHERE NOT is_deleted AND code IS NOT NULL"
                    )
                )
                await connection.execute(
                    text(
                        f"CREATE UNIQUE INDEX uq_{table_name}_root_name ON {table_name} "
                        "(workspace_id, name) WHERE NOT is_deleted AND parent_id IS NULL"
                    )
                )
                await connection.execute(
                    text(
                        f"CREATE UNIQUE INDEX uq_{table_name}_parent_name ON {table_name} "
                        "(workspace_id, parent_id, name) "
                        "WHERE NOT is_deleted AND parent_id IS NOT NULL"
                    )
                )

                await connection.execute(
                    text(
                        f"INSERT INTO {table_name} (workspace_id, name, code) "
                        "VALUES (1, 'root', 'ROOT')"
                    )
                )
                await connection.execute(
                    text(
                        f"INSERT INTO {table_name} (workspace_id, name, code) "
                        "VALUES (1, 'root-two', NULL), (1, 'child', NULL)"
                    )
                )
                await connection.execute(
                    text(
                        f"INSERT INTO {table_name} (workspace_id, parent_id, name) "
                        "VALUES (1, 1, 'same-name'), (1, 2, 'same-name')"
                    )
                )
                await connection.execute(
                    text(
                        f"INSERT INTO {table_name} (workspace_id, name, code, is_deleted) "
                        "VALUES (1, 'root', 'ROOT', true)"
                    )
                )

                with pytest.raises(IntegrityError):
                    async with connection.begin_nested():
                        await connection.execute(
                            text(
                                f"INSERT INTO {table_name} (workspace_id, name, code) "
                                "VALUES (1, 'other', 'ROOT')"
                            )
                        )
                with pytest.raises(IntegrityError):
                    async with connection.begin_nested():
                        await connection.execute(
                            text(
                                f"INSERT INTO {table_name} (workspace_id, name) "
                                "VALUES (1, 'root')"
                            )
                        )
                with pytest.raises(IntegrityError):
                    async with connection.begin_nested():
                        await connection.execute(
                            text(
                                f"INSERT INTO {table_name} (workspace_id, parent_id, name) "
                                "VALUES (1, 1, 'same-name')"
                            )
                        )
                await transaction.rollback()
        finally:
            await engine.dispose()

    asyncio.run(verify_indexes())
