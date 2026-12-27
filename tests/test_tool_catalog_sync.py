"""在 PostgreSQL 临时表验证内置工具下架时的绑定和权限清理。"""

import asyncio
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.schema import CreateIndex, CreateTable

from agent.models import AgentToolRecord
from core.config import settings
from database.engine import connect_args
from harness.bootstrap import platform_tool_set
from permission.models import PermissionRuleRecord
from tools.models import ToolRecord
from tools.service import ToolCatalogService, sync_builtin_tools


def test_builtin_removal_cleans_bindings_and_rules_in_one_transaction() -> None:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")

    async def run() -> None:
        engine = create_async_engine(url, connect_args=connect_args(settings))
        try:
            async with engine.connect() as connection:
                schemas = {"agent": "pg_temp", "permission": "pg_temp"}
                await connection.execution_options(schema_translate_map=schemas)
                for model in (ToolRecord, AgentToolRecord, PermissionRuleRecord):
                    table = model.__table__
                    await connection.execute(CreateTable(table, include_foreign_key_constraints=[]))
                    for index in table.indexes:
                        if index.unique:
                            await connection.execute(CreateIndex(index))
                async with AsyncSession(bind=connection) as db:
                    await _check_removal(db)
        finally:
            await engine.dispose()

    asyncio.run(run())


async def _check_removal(db: AsyncSession) -> None:
    original = platform_tool_set().only("Read", "Glob", "Grep")
    await sync_builtin_tools(db, original)
    rows = await db.execute(select(ToolRecord.runtime_name, ToolRecord.id))
    tool_ids = {name: tool_id for name, tool_id in rows}
    agent_id, workspace_id = uuid4(), uuid4()
    for name, tool_id in tool_ids.items():
        db.add(AgentToolRecord(agent_id=agent_id, tool_id=tool_id))
        session_id = uuid4() if name == "Glob" else None
        rule = PermissionRuleRecord(
            workspace_id=workspace_id,
            session_id=session_id,
            scope="session" if session_id else "global",
            tool_name=name,
            behavior="ask",
        )
        db.add(rule)
    await db.flush()

    remaining = original.only("Read")
    catalog = select(ToolRecord.runtime_name)
    bindings = select(AgentToolRecord.tool_id)
    rules = select(PermissionRuleRecord.tool_name)
    # 同步完成后回滚调用方的事务，目录、绑定和权限必须一起恢复。
    async with db.begin_nested() as transaction:
        await sync_builtin_tools(db, remaining)
        assert set(await db.scalars(catalog)) == {"Read"}
        assert set(await db.scalars(bindings)) == {tool_ids["Read"]}
        assert set(await db.scalars(rules)) == {"Read"}
        await transaction.rollback()
    assert set(await db.scalars(catalog)) == original.names
    assert set(await db.scalars(bindings)) == set(tool_ids.values())
    assert set(await db.scalars(rules)) == original.names

    await sync_builtin_tools(db, remaining)
    await sync_builtin_tools(db, remaining)
    active_ids = list(await db.scalars(bindings))
    assert await ToolCatalogService(db).get_runtime_names(active_ids, profile="user_agent") == (
        "Read",
    )
    assert set(await db.scalars(rules)) == {"Read"}
