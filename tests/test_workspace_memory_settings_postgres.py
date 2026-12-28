"""用专用 PostgreSQL 库验证工作区记忆设置与通用设置的并发保护、隔离和损坏处理。"""

import asyncio
from unittest.mock import patch
from uuid import UUID, uuid7

import pytest
import sqlalchemy as sa
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from authorization.catalog import Permission
from core.config import settings
from core.errors import AgentException
from database.engine import build_engine
from workspace.models import WorkspaceRecord
from workspace.schemas import DEFAULT_MEMORY_SETTINGS, WorkspaceResponse
from workspace.service import WorkspaceService


async def _verify_settings(
    sessions: async_sessionmaker[AsyncSession], owner: UUID, other: UUID,
) -> None:
    actor = uuid7()
    policy = DEFAULT_MEMORY_SETTINGS.model_copy(update={"recall_enabled": False})
    async with sessions.begin() as db:
        service = WorkspaceService(db)
        assert await service.get_memory_settings(owner) == DEFAULT_MEMORY_SETTINGS
        # 模拟先完成鉴权再等待另一请求保存记忆策略，通用更新不能拿旧 JSONB 覆盖新设置。
        stale = await service.get_workspace(owner)
        async with sessions.begin() as writer:
            await WorkspaceService(writer).save_memory_settings(owner, policy)
        assert stale.settings == {"lang": "zh"}
        assert await service.get_memory_settings(owner) == policy
        with patch.object(service.authz, "require") as require:
            row = await service.update_workspace(owner, actor, settings={"layout": "compact"})
            require.assert_awaited_once_with(owner, actor, Permission.WORKSPACE_UPDATE)
            assert row.settings == {"memory": policy.model_dump(), "layout": "compact"}
            assert WorkspaceResponse.model_validate(row).settings == {"layout": "compact"}
            with pytest.raises(AgentException, match="长期记忆设置"):
                await service.update_workspace(owner, actor, settings={"memory": None})
            row = await service.update_workspace(owner, actor, settings=None)
        assert row.settings == {"memory": policy.model_dump()}
        assert WorkspaceResponse.model_validate(row).settings == {}

    async with sessions.begin() as db:
        service = WorkspaceService(db)
        # 反方向更新同样不能覆盖通用设置。
        stale = await service.get_workspace(owner)
        async with sessions.begin() as writer:
            editor = WorkspaceService(writer)
            with patch.object(editor.authz, "require"):
                await editor.update_workspace(owner, actor, settings={"lang": "en"})
        assert "lang" not in stale.settings
        await service.save_memory_settings(owner, policy)
        assert stale.settings == {"lang": "en", "memory": policy.model_dump()}
        shape = sa.select(sa.func.jsonb_typeof(WorkspaceRecord.settings["memory"])).where(
            WorkspaceRecord.id == owner,
        )
        assert await db.scalar(shape) == "object"
        assert await service.get_memory_settings(other) == DEFAULT_MEMORY_SETTINGS

    async with sessions.begin() as db:
        service = WorkspaceService(db)
        rows = await service.get_memory_settings_by_ids({owner, other, uuid7()})
        assert rows == {owner: policy, other: DEFAULT_MEMORY_SETTINGS}
        await service.get_memory_settings_by_ids({owner}, lock=True)
        async with sessions.begin() as writer:
            available = sa.select(WorkspaceRecord.id).with_for_update(skip_locked=True)
            assert list(await writer.scalars(available)) == [other]
            assert await WorkspaceService(writer).get_memory_settings(owner, lock=True) == policy

    async with sessions.begin() as db:
        service = WorkspaceService(db)
        workspace = await service.get_workspace(owner)
        for bad in (None, {}, {"retention_enabled": True}, "invalid"):
            workspace.settings = {"memory": bad}
            await db.flush()
            rows = await service.get_memory_settings_by_ids({owner, other})
            assert rows == {other: DEFAULT_MEMORY_SETTINGS}
            with pytest.raises(AgentException) as caught:
                await service.get_memory_settings(owner)
            assert caught.value.error_code == "MEMORY_SETTINGS_INVALID"
        workspace.settings = {}
        workspace.suspended = True
        await db.flush()
        assert await service.get_memory_settings_by_ids({owner}) == {}
        workspace.suspended = False
        workspace.is_deleted = True
        await db.flush()
        assert await service.get_memory_settings_by_ids({owner}) == {}
        with pytest.raises(AgentException) as missing:
            await service.get_memory_settings(owner)
        assert missing.value.status_code == 404


async def _run_postgres() -> None:
    if not settings.test_database_url:
        pytest.skip("未配置 AGENTOS_TEST_DATABASE_URL")
    test = make_url(settings.test_database_url)
    main = make_url(settings.database_url or "")
    assert test.get_backend_name() == "postgresql"
    assert (test.host, test.port, test.database) != (main.host, main.port, main.database)
    config = settings.model_copy(update={"database_url": settings.test_database_url})
    schema = f"test_workspace_memory_{uuid7().hex}"
    engine = build_engine(config).execution_options(schema_translate_map={"organization": schema})
    try:
        owner, other = uuid7(), uuid7()
        async with engine.begin() as conn:
            await conn.execute(sa.schema.CreateSchema(schema))
            await conn.run_sync(WorkspaceRecord.__table__.create)
            for key, name in ((owner, "owner"), (other, "other")):
                values = {
                    "id": key, "name": name, "display_name": name, "slug": name,
                    "settings": {"lang": "zh"},
                }
                await conn.execute(sa.insert(WorkspaceRecord), values)
        try:
            await _verify_settings(async_sessionmaker(engine, autoflush=False), owner, other)
        finally:
            async with engine.begin() as conn:
                await conn.execute(sa.schema.DropSchema(schema, cascade=True))
    finally:
        await engine.dispose()


def test_workspace_memory_settings_postgres() -> None:
    asyncio.run(_run_postgres())
