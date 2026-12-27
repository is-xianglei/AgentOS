"""通过专用 PostgreSQL 临时表验证新建角色与人员分配的事务边界。"""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.schema import CreateTable

from authorization.catalog import PERMISSION_CATALOG, Permission
from authorization.models import (
    PermissionRecord,
    RolePermissionRecord,
    RoleRecord,
    WorkspaceMemberRoleRecord,
)
from authorization.schemas import RoleCreateRequest, RoleUpdateRequest
from authorization.service import AuthorizationService
from core.config import settings
from core.errors import AgentException
from database.engine import connect_args
from user.models import UserRecord
from workspace.models import WorkspaceMemberRecord, WorkspaceRecord


@asynccontextmanager
async def _workspace() -> AsyncIterator[tuple[AuthorizationService, UUID, list[UUID]]]:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")
    engine = create_async_engine(url, connect_args=connect_args(settings))
    schemas = {"organization": "pg_temp", "permission": "pg_temp"}
    models = (
        UserRecord, WorkspaceRecord, WorkspaceMemberRecord, PermissionRecord,
        RoleRecord, RolePermissionRecord, WorkspaceMemberRoleRecord,
    )
    try:
        async with engine.connect() as connection:
            await connection.execution_options(schema_translate_map=schemas)
            for model in models:
                table = CreateTable(model.__table__, include_foreign_key_constraints=[])
                await connection.execute(table)
            async with AsyncSession(bind=connection, autoflush=False, expire_on_commit=False) as db:
                for code, category, name, delegable in PERMISSION_CATALOG:
                    permission = PermissionRecord(
                        code=code, category=category, name=name, delegable=delegable
                    )
                    db.add(permission)
                workspace_id, other_id = uuid4(), uuid4()
                db.add(WorkspaceRecord(id=workspace_id, name="主", slug="main", display_name="主"))
                db.add(WorkspaceRecord(id=other_id, name="另", slug="other", display_name="另"))
                ids = [uuid4() for _ in range(7)]
                admin_member_id = uuid4()
                for index, user_id in enumerate(ids):
                    user = UserRecord(
                        id=user_id,
                        username=f"user{index}",
                        email=f"user{index}@example.com",
                        password="",
                        suspended=index == 5,
                    )
                    member = WorkspaceMemberRecord(
                        id=admin_member_id if index == 0 else uuid4(),
                        workspace_id=other_id if index == 6 else workspace_id,
                        user_id=user_id,
                        joined_at=None if index == 4 else datetime.now(UTC),
                    )
                    db.add_all([user, member])
                await db.flush()
                service = AuthorizationService(db)
                await service.initialize_admin(workspace_id, admin_member_id, ids[0])
                yield service, workspace_id, ids
    finally:
        await engine.dispose()


def test_role_creation_members_are_optional_and_create_only() -> None:
    assert RoleCreateRequest(name="普通角色").user_ids == []
    with pytest.raises(ValidationError):
        RoleCreateRequest(name="超限", user_ids=[uuid4()] * 5001)
    with pytest.raises(ValidationError):
        RoleUpdateRequest.model_validate({"name": "编辑", "permission_codes": [], "user_ids": []})
    with pytest.raises(ValidationError):
        RoleUpdateRequest.model_validate({"name": "编辑"})


def test_create_role_assigns_members_and_returns_list_preview() -> None:
    async def run() -> None:
        async with _workspace() as (service, workspace_id, ids):
            admin = ids[0]
            empty = RoleCreateRequest(name="未分配")
            blank = await service.create_role(workspace_id, admin, empty)
            assert blank.member_count == 0 and blank.member_preview == []
            payload = RoleCreateRequest(
                name="观察员", permission_codes=["agent.read"], user_ids=[*ids[:4], ids[1]]
            )
            role = await service.create_role(workspace_id, admin, payload)
            assert role.member_count == 4
            assert len(role.member_preview) == 3
            members = await service.list_role_members(workspace_id, admin, role.id)
            assert {member.id for member in members} == set(ids[:4])
            assert [preview.id for preview in role.member_preview] == [m.id for m in members[:3]]
            page = await service.list_roles(workspace_id, admin, limit=10, offset=0)
            assert next(item for item in page.items if item.id == role.id) == role
            assert await service.allowed(workspace_id, ids[1], Permission.AGENT_READ)
            assert await service.allowed(workspace_id, admin, Permission.ROLE_MANAGE)

    asyncio.run(run())


def test_role_creation_rejects_invalid_targets_and_unauthorized_grants() -> None:
    async def run() -> None:
        async with _workspace() as (service, workspace_id, ids):
            admin = ids[0]
            for target in (ids[4], ids[5], ids[6], uuid4()):
                payload = RoleCreateRequest(name="观察员", user_ids=[ids[1], target])
                with pytest.raises(AgentException) as exc:
                    await service.create_role(workspace_id, admin, payload)
                assert exc.value.details["user_ids"] == [target]
            ordinary = RoleCreateRequest(name="无权限", user_ids=[ids[1]])
            with pytest.raises(AgentException, match="缺少工作区业务权限"):
                await service.create_role(workspace_id, ids[1], ordinary)
            protected = RoleCreateRequest(
                name="管理", user_ids=[ids[1]], permission_codes=["role.manage"]
            )
            with pytest.raises(AgentException, match="只能由系统 Admin 持有"):
                await service.create_role(workspace_id, admin, protected)
            assert await service.repo.count_roles(workspace_id) == 1

    asyncio.run(run())


def test_member_write_failure_rolls_back_new_role() -> None:
    async def run() -> None:
        async with _workspace() as (service, workspace_id, ids):
            payload = RoleCreateRequest(
                name="观察员", permission_codes=["agent.read"], user_ids=[ids[1]]
            )
            service.repo.replace_role_members = AsyncMock(side_effect=RuntimeError("分配写入失败"))
            with pytest.raises(RuntimeError, match="分配写入失败"):
                async with service.db.begin_nested():
                    await service.create_role(workspace_id, ids[0], payload)
            assert await service.repo.count_roles(workspace_id) == 1
            assert not await service.allowed(workspace_id, ids[1], Permission.AGENT_READ)

    asyncio.run(run())
