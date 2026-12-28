"""独立应用窗口按用户和版本复用活跃绑定，预览不能切换成正式运行。"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
import sqlalchemy as sa
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession

from application.context import open_application_window
from application.runtime_service import ApplicationRuntimeService, RuntimeMode
from application.service import ApplicationService
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.config import settings
from core.errors import AgentException
from database.engine import build_engine
from session.models import (
    APPLICATION_DEVELOPMENT_KIND,
    APPLICATION_RUNTIME_KIND,
    APPLICATION_TARGET_KIND,
    SessionContextRecord,
    SessionRecord,
)
from session.service import SessionService


@pytest.mark.parametrize("mode", ["development", "production"])
@pytest.mark.parametrize("reuse", [True, False])
def test_open_window(
    monkeypatch: pytest.MonkeyPatch, mode: RuntimeMode, reuse: bool
) -> None:
    workspace, user, app, version, session_id = uuid7(), uuid7(), uuid7(), uuid7(), uuid7()
    session = SimpleNamespace(id=session_id)
    draft = SimpleNamespace(
        application_id=app, application_version_id=version, name="客户管理", edit_sequence=3
    )
    require = AsyncMock()
    development = AsyncMock(return_value=draft)
    production = AsyncMock(return_value=(version, draft.name))
    active = AsyncMock(return_value=session_id if reuse else None)
    create = AsyncMock(return_value=session)
    bind = AsyncMock()
    monkeypatch.setattr(AuthorizationService, "require", require)
    monkeypatch.setattr(ApplicationService, "get_development_context", development)
    monkeypatch.setattr(ApplicationRuntimeService, "production_target", production)
    monkeypatch.setattr(SessionService, "active_application_session_id", active)
    monkeypatch.setattr(SessionService, "create", create)
    monkeypatch.setattr(SessionService, "bind_context", bind)
    monkeypatch.setattr(SessionService, "response", AsyncMock(return_value=session))
    args = AsyncSession(), workspace, user, app, version, mode
    result = asyncio.run(open_application_window(*args))
    assert result.session_id == session_id
    assert result.application_name == draft.name
    active.assert_awaited_once_with(workspace, user, version, development=mode == "development")
    if mode == "development":
        require.assert_awaited_once_with(workspace, user, Permission.APPLICATION_WRITE)
        development.assert_awaited_once_with(workspace, user, app, version, lock=True)
        production.assert_not_awaited()
        kind = APPLICATION_DEVELOPMENT_KIND
    else:
        production.assert_awaited_once_with(workspace, user, app, version)
        development.assert_not_awaited()
        kind = APPLICATION_RUNTIME_KIND
    if reuse:
        create.assert_not_awaited()
        bind.assert_not_awaited()
    else:
        create.assert_awaited_once()
        bind.assert_awaited_once()
        assert bind.await_args.kwargs["target_id"] == version
        assert bind.await_args.kwargs["kind"] == kind


def test_window_rejects_forbidden_or_frozen_draft(monkeypatch: pytest.MonkeyPatch) -> None:
    args = AsyncSession(), uuid7(), uuid7(), uuid7(), uuid7(), "development"
    active = AsyncMock()
    monkeypatch.setattr(SessionService, "active_application_session_id", active)
    require = AsyncMock(side_effect=AgentException.message("缺少权限", status_code=403))
    monkeypatch.setattr(AuthorizationService, "require", require)
    frozen = AsyncMock(side_effect=AgentException.message("已冻结", status_code=409))
    monkeypatch.setattr(ApplicationService, "get_development_context", frozen)
    with pytest.raises(AgentException, match="缺少权限"):
        asyncio.run(open_application_window(*args))
    frozen.assert_not_awaited()
    require.side_effect = None
    with pytest.raises(AgentException, match="已冻结"):
        asyncio.run(open_application_window(*args))
    active.assert_not_awaited()


async def _check_active_sessions(db: AsyncSession) -> None:
    user, workspace, version = uuid7(), uuid7(), uuid7()
    service = SessionService(db)
    own = SessionRecord(user_id=user, workspace_id=workspace)
    other_user = SessionRecord(user_id=uuid7(), workspace_id=workspace)
    other_workspace = SessionRecord(user_id=user, workspace_id=uuid7())
    archived = SessionRecord(user_id=user, workspace_id=workspace, lifecycle="archived")
    sessions = [own, other_user, other_workspace, archived]
    db.add_all(sessions)
    await db.flush()
    contexts = []
    for session in sessions:
        context = SessionContextRecord(
            session_id=session.id,
            kind=APPLICATION_DEVELOPMENT_KIND,
            target_kind=APPLICATION_TARGET_KIND,
            target_id=version,
            status="active",
        )
        db.add(context)
        contexts.append(context)
    await db.flush()
    args = workspace, user, version
    assert await service.active_application_session_id(*args, development=True) == own.id
    assert await service.active_application_session_id(*args, development=False) is None
    contexts[0].status = "suspended"
    await db.flush()
    assert await service.active_application_session_id(*args, development=True) is None
    contexts[0].status = "active"
    own.is_deleted = True
    await db.flush()
    assert await service.active_application_session_id(*args, development=True) is None


async def _run_postgres() -> None:
    if not settings.test_database_url:
        pytest.skip("未配置 AGENTOS_TEST_DATABASE_URL")
    test = make_url(settings.test_database_url)
    main = make_url(settings.database_url or "")
    assert test.get_backend_name() == "postgresql"
    assert (test.host, test.port, test.database) != (main.host, main.port, main.database)
    config = settings.model_copy(update={"database_url": settings.test_database_url})
    schema = f"test_window_{uuid7().hex}"
    engine = build_engine(config).execution_options(schema_translate_map={"runtime": schema})
    try:
        async with engine.connect() as conn:
            await conn.execute(sa.schema.CreateSchema(schema))
            for model in (SessionRecord, SessionContextRecord):
                create = sa.schema.CreateTable(model.__table__, include_foreign_key_constraints=[])
                await conn.execute(create)
            async with AsyncSession(conn, autoflush=False, expire_on_commit=False) as db:
                await _check_active_sessions(db)
            await conn.rollback()
    finally:
        await engine.dispose()


def test_window_session_scope_postgres() -> None:
    asyncio.run(_run_postgres())
