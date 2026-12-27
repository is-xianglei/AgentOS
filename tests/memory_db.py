"""记忆集成测试共用的 PostgreSQL 临时表，外层连接关闭后全部回滚。"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import pytest
from sqlalchemy import Table
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.schema import CreateIndex, CreateTable

from core.config import settings
from database.base import Base
from database.engine import connect_args


@asynccontextmanager
async def memory_db(*models: type[Base]) -> AsyncIterator[AsyncSession]:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if settings.database_url and url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")

    schemas = {"memory": "pg_temp", "runtime": "pg_temp", "application": "pg_temp"}
    engine = create_async_engine(url, connect_args=connect_args(settings))
    try:
        async with engine.connect() as connection:
            await connection.execution_options(schema_translate_map=schemas)
            for model in models:
                table = model.__table__
                assert isinstance(table, Table) and table.schema in schemas
                await connection.execute(CreateTable(table, include_foreign_key_constraints=[]))
                for index in table.indexes:
                    if index.unique:
                        await connection.execute(CreateIndex(index))
            async with AsyncSession(
                bind=connection,
                autoflush=False,
                expire_on_commit=False,
                join_transaction_mode="create_savepoint",
            ) as db:
                yield db
    finally:
        await engine.dispose()
