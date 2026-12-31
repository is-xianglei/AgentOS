"""在专用 PostgreSQL 库验证首次安装、管理员建区和再次登录。"""

import asyncio
from uuid import uuid7

import pytest
import sqlalchemy as sa
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from auth.schemas import LoginRequest
from auth.service import login_account, refresh_account, switch_account_workspace
from authorization.catalog import ADMIN_ROLE_CODE, PERMISSION_CATALOG, Permission
from authorization.models import (
    PermissionRecord,
    RolePermissionRecord,
    RoleRecord,
    WorkspaceMemberRoleRecord,
)
from core.config import settings
from core.errors import AgentException
from database.engine import build_engine
from department.models import DepartmentRecord
from installation.service import InstallationService
from user.models import UserRecord
from workspace.models import WorkspaceMemberRecord, WorkspaceRecord
from workspace.schemas import WorkspaceCreateRequest
from workspace.service import create_workspace, list_my_workspaces


async def _verify_installation(sessions: async_sessionmaker[AsyncSession]) -> None:
    async with sessions.begin() as db:
        installed = await InstallationService(db).ensure_initial_installation()
        if not installed.created or not installed.initial_password or not installed.admin_email:
            pytest.fail("首次安装没有返回管理员登录信息")
        login = LoginRequest(email=installed.admin_email, password=installed.initial_password)
        assert await db.scalar(sa.select(WorkspaceRecord.id)) is None

    # 管理员尚未打开向导时重启，也应保留原账号且不创建工作区。
    async with sessions.begin() as db:
        restarted = await InstallationService(db).ensure_initial_installation()
        if restarted.created or restarted.initial_password is not None:
            pytest.fail("再次启动不应重复创建管理员或签发初始密码")
        account = await login_account(db, login)
        assert account.user.is_platform_admin
        assert account.workspace_id is None
        admin_id = account.user.id
        assert await list_my_workspaces(db, admin_id) == []

    payload = WorkspaceCreateRequest(
        name="研发中心",
        slug="research",
        display_name="研发协作空间",
        description="跨团队项目协作",
    )
    async with sessions.begin() as db:
        workspace = await create_workspace(db, admin_id, payload)

    conflicts = (
        ({"slug": "another"}, "WORKSPACE_NAME_CONFLICT"),
        ({"name": "新名称"}, "WORKSPACE_SLUG_CONFLICT"),
    )
    for changes, code in conflicts:
        with pytest.raises(AgentException) as caught:
            async with sessions.begin() as db:
                await create_workspace(db, admin_id, payload.model_copy(update=changes))
        assert caught.value.status_code == 409
        assert caught.value.error_code == code

    async with sessions.begin() as db:
        switched = await switch_account_workspace(db, admin_id, workspace.id)
        assert switched.workspace_id == workspace.id
        refreshed = await refresh_account(db, admin_id, None)
        assert refreshed.workspace_id == workspace.id
        restarted = await InstallationService(db).ensure_initial_installation()
        if restarted.created or restarted.initial_password is not None:
            pytest.fail("已有工作区时不应重复初始化")
        signed_in = await login_account(db, login)
        assert signed_in.workspace_id == workspace.id
        (saved,) = await list_my_workspaces(db, admin_id)
        assert saved.id == workspace.id
        assert saved.name == payload.name
        assert saved.slug == payload.slug
        assert saved.display_name == payload.display_name
        assert saved.settings["description"] == payload.description
        assert [role.code for role in saved.roles] == [ADMIN_ROLE_CODE]
        assert Permission.MODEL_MANAGE in saved.permission_codes
        assert Permission.MAIL_MANAGE in saved.permission_codes


async def _run_postgres() -> None:
    if not settings.test_database_url:
        pytest.skip("未配置 AGENTOS_TEST_DATABASE_URL")
    test = make_url(settings.test_database_url)
    main = make_url(settings.database_url or "")
    assert test.get_backend_name() == "postgresql"
    assert (test.host, test.port, test.database) != (main.host, main.port, main.database)
    config = settings.model_copy(update={"database_url": settings.test_database_url})
    schema = f"test_installation_{uuid7().hex}"
    schemas = {"organization": schema, "permission": schema}
    engine = build_engine(config).execution_options(schema_translate_map=schemas)
    records = (
        UserRecord,
        WorkspaceRecord,
        DepartmentRecord,
        WorkspaceMemberRecord,
        PermissionRecord,
        RoleRecord,
        RolePermissionRecord,
        WorkspaceMemberRoleRecord,
    )
    permissions = [
        {"code": code.value, "category": category, "name": name, "delegable": delegable}
        for code, category, name, delegable in PERMISSION_CATALOG
    ]
    try:
        # 每次请求独立提交或回滚保存点，最后由外层事务回滚整个测试 schema。
        async with engine.connect() as conn:
            await conn.execute(sa.schema.CreateSchema(schema))
            for record in records:
                await conn.run_sync(record.__table__.create)
            await conn.execute(sa.insert(PermissionRecord), permissions)
            sessions = async_sessionmaker(
                conn,
                autoflush=False,
                join_transaction_mode="create_savepoint",
            )
            await _verify_installation(sessions)
            await conn.rollback()
    finally:
        await engine.dispose()


def test_initial_admin_creates_first_workspace_postgres() -> None:
    asyncio.run(_run_postgres())
