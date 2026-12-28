"""验证数据源更新后能直接构造包含数据库更新时间的响应。"""

import asyncio
from datetime import UTC, datetime
from uuid import uuid7

import pytest
import sqlalchemy as sa
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from core.errors import AgentException
from database.engine import build_engine
from datasource.models import DataSourceRecord
from datasource.schemas import DataSourceUpdate
from datasource.service import update_source
from workspace.models import WorkspaceRecord


async def _verify_update(db: AsyncSession) -> None:
    workspace = WorkspaceRecord(name="demo", slug="demo", display_name="示例")
    db.add(workspace)
    await db.flush()
    # PostgreSQL 的 now() 在同一事务中固定，显式写入旧时间以验证更新。
    previous = datetime(2020, 1, 1, tzinfo=UTC)
    source = DataSourceRecord(
        workspace_id=workspace.id,
        name="销售数据",
        source_type="postgresql",
        host="db.example.invalid",
        port=5432,
        database_name="sales",
        username="reader",
        password="unused",
        status="active",
        updated_at=previous,
    )
    db.add(source)
    await db.flush()

    payload = DataSourceUpdate(port=5433)
    with pytest.raises(AgentException, match="数据源不存在"):
        await update_source(db, uuid7(), source.id, payload)
    result = await update_source(db, workspace.id, source.id, payload)
    assert result.port == 5433
    assert result.status == "pending"
    assert result.connection_version == 2
    assert result.updated_at is not None and result.updated_at > previous
    query = sa.select(DataSourceRecord.updated_at).where(DataSourceRecord.id == source.id)
    assert result.updated_at == await db.scalar(query)


async def _run_postgres() -> None:
    if not settings.test_database_url:
        pytest.skip("未配置 AGENTOS_TEST_DATABASE_URL")
    test = make_url(settings.test_database_url)
    main = make_url(settings.database_url or "")
    assert test.get_backend_name() == "postgresql"
    assert (test.host, test.port, test.database) != (main.host, main.port, main.database)
    config = settings.model_copy(update={"database_url": settings.test_database_url})
    schema = f"test_datasource_{uuid7().hex}"
    mapping = {"organization": schema, "pipeline": schema}
    engine = build_engine(config).execution_options(schema_translate_map=mapping)
    try:
        async with engine.connect() as conn:
            await conn.execute(sa.schema.CreateSchema(schema))
            await conn.run_sync(WorkspaceRecord.__table__.create)
            await conn.run_sync(DataSourceRecord.__table__.create)
            async with AsyncSession(conn, autoflush=False, expire_on_commit=False) as db:
                await _verify_update(db)
            await conn.rollback()
    finally:
        await engine.dispose()


def test_update_source_response_postgres() -> None:
    asyncio.run(_run_postgres())
