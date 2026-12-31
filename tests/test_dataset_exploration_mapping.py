"""对话映射的数据源权限、工作区边界与试跑版本。"""

import asyncio
from unittest.mock import AsyncMock, Mock, call
from uuid import uuid7

import pytest
import sqlalchemy as sa
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.config import settings
from core.errors import AgentException
from database.engine import build_engine
from dataset.catalog_service import DatasetCatalogService
from dataset.models import DatasetRecord, DatasetVersionRecord, PipelineRecord


@pytest.mark.parametrize("request_type", ["dataset", "pipeline", "details"])
def test_authorization_precedes_mapping_source_queries(
    monkeypatch: pytest.MonkeyPatch, request_type: str,
) -> None:
    db = Mock(spec=AsyncSession)
    service = DatasetCatalogService(db)
    workspace, user = uuid7(), uuid7()
    denied = AgentException.message("无权限", status_code=403)
    permissions = [call(workspace, user, Permission.DATASET_READ)]
    if request_type == "pipeline":
        permissions.append(call(workspace, user, Permission.PIPELINE_READ))
    require = AsyncMock(side_effect=[None] * (len(permissions) - 1) + [denied])
    monkeypatch.setattr(AuthorizationService, "require", require)
    with pytest.raises(AgentException, match="无权限"):
        if request_type == "details":
            asyncio.run(service.mapping_datasets(workspace, user, [uuid7()]))
        elif request_type == "pipeline":
            asyncio.run(service.mapping_sources(workspace, user, kind="pipeline"))
        else:
            asyncio.run(service.mapping_sources(workspace, user, kind="dataset"))
    assert require.await_args_list == permissions
    assert not db.method_calls


async def _verify_catalog(db: AsyncSession) -> None:
    workspace, other, user = uuid7(), uuid7(), uuid7()
    producer = PipelineRecord(
        id=uuid7(), name="贸易_入湖", workspace_id=workspace, engine="sql", status="published",
        definition={"sql": "内部脚本"}, last_run_error="内部错误",
    )
    draft = PipelineRecord(name="贸易_草稿", workspace_id=workspace, engine="python")
    records = [
        producer, draft,
        PipelineRecord(name="贸易A", workspace_id=workspace, engine="sql"),
        PipelineRecord(name="贸易_归档", workspace_id=workspace, engine="sql", status="archived"),
        PipelineRecord(name="贸易_已删除", workspace_id=workspace, engine="sql", is_deleted=True),
        PipelineRecord(name="贸易_另一工作区", workspace_id=other, engine="sql"),
    ]
    db.add_all(records)
    latest_columns = [
        {"name": "p", "display_name": "仓库", "type": "string", "sample_values": ["保密样本"]},
        {"name": "q", "type": "integer", "nullable": False},
    ]
    previous_columns = [{"name": "r", "is_primary_key": True}]
    output = DatasetRecord(
        id=uuid7(), workspace_id=workspace, name="库存%汇总", kind="curated", source="pipeline",
        producer_pipeline_id=producer.id, output_key="rows", columns=latest_columns,
        primary_key="p, q", latest_version_id=uuid7(),
    )
    extra = DatasetRecord(
        workspace_id=workspace, name="库存变化", kind="curated", source="pipeline",
        producer_pipeline_id=producer.id, output_key="delta",
    )
    foreign = DatasetRecord(
        workspace_id=other, name="库存%不可见", kind="curated", source="pipeline",
        producer_pipeline_id=producer.id,
    )
    raw = DatasetRecord(
        id=uuid7(), workspace_id=workspace, name="商品", kind="raw", source="upload",
        latest_version_id=uuid7(), columns=latest_columns,
    )
    approved = DatasetVersionRecord(
        dataset_id=output.id, version_no=1, review_status="approved", checksum="1",
        columns=previous_columns,
    )
    pending = DatasetVersionRecord(
        id=output.latest_version_id, dataset_id=output.id, version_no=3,
        review_status="pending_review", checksum="3", columns=latest_columns,
    )
    assets = [
        output, extra, foreign, raw, approved, pending,
        DatasetVersionRecord(
            dataset_id=output.id, version_no=2, review_status="approved", checksum="2",
            is_deleted=True,
        ),
        DatasetVersionRecord(
            id=raw.latest_version_id, dataset_id=raw.id, version_no=1, checksum="4",
            columns=latest_columns, data_blob=b"internal", storage_uri="内部地址",
        ),
    ]
    db.add_all(assets)
    await db.flush()
    service = DatasetCatalogService(db)
    first = await service.mapping_sources(workspace, user, kind="pipeline", search="贸易_", limit=1)
    second = await service.mapping_sources(
        workspace, user, kind="pipeline", search="贸易_", offset=1, limit=1,
    )
    assert first.total == second.total == 2
    items = {item.id: item for item in first.items + second.items}
    assert not items[draft.id].datasets
    assert {item.id for item in items[producer.id].datasets} == {output.id, extra.id}
    assert "内部" not in first.model_dump_json() + second.model_dump_json()
    matches = await service.mapping_sources(workspace, user, kind="dataset", search="库存%")
    assert matches.total == 1 and matches.items[0].id == output.id
    assert matches.items[0].datasets[0].output_key == "rows"
    assert "保密样本" not in matches.model_dump_json()

    requested = [output.id, raw.id, foreign.id, extra.id, uuid7()]
    details = await service.mapping_datasets(workspace, user, requested)
    assert set(details) == {raw.id, output.id, extra.id}
    assert not details[extra.id].has_approved_version
    assert details[raw.id].approved_version_id == raw.latest_version_id
    assert details[raw.id].approved_columns is None
    assert "内部" not in details[raw.id].model_dump_json()
    item = details[output.id]
    assert item.review_status == "pending_review" and item.has_approved_version
    assert item.version_id == pending.id and item.version_no == 3
    assert item.approved_version_id == approved.id and item.approved_version_no == 1
    assert item.primary_key == ["p", "q"] and item.approved_primary_key == ["r"]
    assert item.approved_columns and item.approved_columns[0].name == "r"
    assert item.columns[0].display_name == "仓库"
    assert item.columns[1].type == "integer" and not item.columns[1].nullable
    assert all(column.is_primary_key for column in item.columns)
    assert "保密样本" not in item.model_dump_json()

    # 模拟已有 ORM 缓存时字段契约发生变化，写入前的共享锁必须读到更新结果。
    updated = sa.update(DatasetRecord).where(DatasetRecord.id == output.id).values(primary_key="q")
    await db.execute(updated.execution_options(synchronize_session=False))
    assert output.primary_key == "p, q"
    locked = await service.mapping_datasets(workspace, user, requested, for_share=True)
    assert locked[output.id].primary_key == ["q"]
    assert not locked[output.id].columns[0].is_primary_key


async def _run_postgres() -> None:
    if not settings.test_database_url:
        pytest.skip("未配置 AGENTOS_TEST_DATABASE_URL")
    test = make_url(settings.test_database_url)
    main = make_url(settings.database_url or "")
    assert test.get_backend_name() == "postgresql"
    assert (test.host, test.port, test.database) != (main.host, main.port, main.database)
    config = settings.model_copy(update={"database_url": settings.test_database_url})
    schema = f"test_mapping_catalog_{uuid7().hex}"
    schemas = {"dataset": schema, "pipeline": schema}
    engine = build_engine(config).execution_options(schema_translate_map=schemas)
    try:
        # 测试表和数据位于独立事务，连接关闭时统一回滚。
        async with engine.connect() as conn:
            await conn.execute(sa.schema.CreateSchema(schema))
            for model in (PipelineRecord, DatasetRecord, DatasetVersionRecord):
                definition = model.__table__
                assert isinstance(definition, sa.Table)
                table = sa.schema.CreateTable(definition, include_foreign_key_constraints=[])
                await conn.execute(table)
            async with AsyncSession(conn, autoflush=False) as db:
                await _verify_catalog(db)
    finally:
        await engine.dispose()


def test_mapping_catalog_workspace_and_versions(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(AuthorizationService, "require", AsyncMock())
    asyncio.run(_run_postgres())
