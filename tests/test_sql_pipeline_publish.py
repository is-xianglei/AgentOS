"""数据库取数发布向导与任务池的 PostgreSQL 集成测试。"""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.schema import CreateTable

from core.config import settings
from core.errors import AgentException
from database.engine import connect_args
from dataset.models import (
    DatasetRecord,
    PipelineRecord,
    PipelineRunRecord,
    PipelineTaskRecord,
    PipelineVersionRecord,
)
from dataset.pipeline import actions, service
from dataset.pipeline.schemas import PipelineCreate, PipelineUpdate
from dataset.tasks.service import read_selectable_pipelines
from datasource.models import DataSourceRecord

ORDER_COLUMNS: list[dict[str, Any]] = [
    {
        "source_key": "raw_id",
        "field_key": "order_id",
        "field_name": "订单编号",
        "field_type": "integer",
        "is_primary_key": True,
        "nullable": False,
    },
    {
        "source_key": "amount",
        "field_key": "amount",
        "field_name": "金额",
        "field_type": "float",
        "is_primary_key": False,
        "nullable": True,
    },
]


@asynccontextmanager
async def _pipeline_db() -> AsyncIterator[AsyncSession]:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")
    models = (
        DatasetRecord,
        PipelineRecord,
        PipelineRunRecord,
        PipelineTaskRecord,
        PipelineVersionRecord,
    )
    engine = create_async_engine(url, connect_args=connect_args(settings))
    try:
        async with engine.connect() as connection:
            schemas = {"pipeline": "pg_temp", "dataset": "pg_temp"}
            await connection.execution_options(schema_translate_map=schemas)
            for model in models:
                table = CreateTable(model.__table__, include_foreign_key_constraints=[])
                await connection.execute(table)
            # 请求间提交会话，连接关闭时回滚外层事务和全部临时表。
            async with AsyncSession(bind=connection, autoflush=False) as db:
                yield db
    finally:
        await engine.dispose()


async def _preview(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, monkeypatch: pytest.MonkeyPatch
) -> tuple[UUID, str, PipelineUpdate, DataSourceRecord]:
    source = DataSourceRecord(id=uuid4(), source_type="postgresql", connection_version=2)
    monkeypatch.setattr(actions.datasource_service, "require_use", AsyncMock(return_value=source))
    rows = [{"raw_id": 1, "amount": 3.5}]
    monkeypatch.setattr(actions, "read_rows", AsyncMock(return_value=rows))
    storage = AsyncMock()
    monkeypatch.setattr(actions, "object_storage", storage)
    create = PipelineCreate(name="订单取数", definition={"engine": "sql", "sql": {}})
    draft = await service.create_pipeline(db, workspace_id, user_id, create)
    sql = {
        "data_source_id": str(source.id),
        "provider": source.source_type,
        "mode": "query",
        "query": "SELECT 1 AS raw_id, 3.5 AS amount",
    }
    update = PipelineUpdate(definition={"engine": "sql", "sql": sql})
    await service.update_pipeline(db, workspace_id, user_id, draft.id, update)
    await db.commit()
    preview = await actions.dry_run(db, workspace_id, user_id, draft.id, max_rows=1)
    assert preview.outputs[0].raw_columns == ["raw_id", "amount"]
    storage.get_object.return_value = storage.put_object.await_args.args[1]
    return draft.id, preview.dry_run_id, update, source


@pytest.mark.parametrize("enable", [False, True])
def test_sql_publish_and_enable_for_task_pool(
    monkeypatch: pytest.MonkeyPatch, enable: bool
) -> None:
    async def run() -> None:
        workspace_id, user_id = uuid4(), uuid4()
        async with _pipeline_db() as db:
            pipeline_id, run_id, update, _ = await _preview(db, workspace_id, user_id, monkeypatch)
            checked = await actions.validate_definitions(
                db, workspace_id, user_id, pipeline_id, run_id, ORDER_COLUMNS
            )
            assert checked.valid
            await db.commit()
            update.column_definitions = ORDER_COLUMNS
            saved = await service.update_pipeline(db, workspace_id, user_id, pipeline_id, update)
            await db.commit()
            published = await actions.publish(db, workspace_id, user_id, pipeline_id, enable)
            assert published.status == "published"
            assert published.enabled is enable
            await db.commit()
            snapshot = (await db.scalars(select(PipelineVersionRecord))).one()
            assert snapshot.pipeline_id == pipeline_id
            assert snapshot.version == published.version
            assert snapshot.definition == saved.definition
            assert snapshot.definition["sql"]["connection_version"] == 2
            assert snapshot.column_definitions == ORDER_COLUMNS
            if not enable:
                assert (await read_selectable_pipelines(db, workspace_id)).total == 0
                await actions.set_enabled(db, workspace_id, user_id, pipeline_id, True)
            (selected,) = (await read_selectable_pipelines(db, workspace_id)).items
            assert selected.id == pipeline_id
            assert selected.contract is not None
            assert selected.contract.primary_key == "order_id"
            assert not selected.curated_datasets

    asyncio.run(run())


@pytest.mark.parametrize(("count", "message"), [(0, "至少一个输出字段"), (1, "amount")])
def test_sql_rejects_incomplete_contract(
    monkeypatch: pytest.MonkeyPatch, count: int, message: str
) -> None:
    async def run() -> None:
        workspace_id, user_id = uuid4(), uuid4()
        async with _pipeline_db() as db:
            pipeline_id, run_id, _, _ = await _preview(db, workspace_id, user_id, monkeypatch)
            checked = await actions.validate_definitions(
                db, workspace_id, user_id, pipeline_id, run_id, ORDER_COLUMNS[:count]
            )
            assert not checked.valid
            assert any(message in issue.message for issue in checked.errors)
            await db.commit()
            with pytest.raises(AgentException, match="校验"):
                await actions.publish(db, workspace_id, user_id, pipeline_id, True)

    asyncio.run(run())


def test_sql_rejects_stale_preview(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        workspace_id, user_id = uuid4(), uuid4()
        async with _pipeline_db() as db:
            pipeline_id, run_id, update, _ = await _preview(db, workspace_id, user_id, monkeypatch)
            assert update.definition is not None
            update.definition["sql"]["query"] = "SELECT 2 AS raw_id, 4.5 AS amount"
            await service.update_pipeline(db, workspace_id, user_id, pipeline_id, update)
            await db.commit()
            with pytest.raises(AgentException, match="重新试运行"):
                await actions.validate_definitions(
                    db, workspace_id, user_id, pipeline_id, run_id, ORDER_COLUMNS
                )
            await db.commit()
            context = await service.read_pipeline_context(db, workspace_id, user_id, pipeline_id)
            assert context.attestation is None

    asyncio.run(run())


@pytest.mark.parametrize("after_validation", [False, True])
def test_sql_rechecks_connection_version(
    monkeypatch: pytest.MonkeyPatch, after_validation: bool
) -> None:
    async def run() -> None:
        workspace_id, user_id = uuid4(), uuid4()
        async with _pipeline_db() as db:
            pipeline_id, run_id, update, source = await _preview(
                db, workspace_id, user_id, monkeypatch
            )
            if after_validation:
                checked = await actions.validate_definitions(
                    db, workspace_id, user_id, pipeline_id, run_id, ORDER_COLUMNS
                )
                assert checked.valid
                await db.commit()
                update.column_definitions = ORDER_COLUMNS
                await service.update_pipeline(db, workspace_id, user_id, pipeline_id, update)
                await db.commit()
            source.connection_version += 1
            with pytest.raises(AgentException, match="连接配置已变更"):
                if after_validation:
                    await actions.publish(db, workspace_id, user_id, pipeline_id, True)
                else:
                    await actions.validate_definitions(
                        db, workspace_id, user_id, pipeline_id, run_id, ORDER_COLUMNS
                    )
            assert await db.scalar(select(PipelineVersionRecord)) is None
            assert (await read_selectable_pipelines(db, workspace_id)).total == 0

    asyncio.run(run())
