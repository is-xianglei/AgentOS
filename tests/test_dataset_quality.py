import asyncio
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.schema import CreateTable

from authorization.catalog import Permission
from authorization.endpoints import required_permission
from core.config import settings
from core.errors import AgentException
from database.engine import connect_args
from dataset import lake
from dataset.api import get_curated_quality
from dataset.models import DatasetRecord, DatasetVersionRecord, PipelineRecord, PipelineRunRecord
from dataset.quality import QUALITY_SAMPLE_LIMIT, build_quality_report
from dataset.service import DatasetService


def test_curated_quality_route_requires_dataset_read() -> None:
    assert required_permission(
        get_curated_quality.__module__, get_curated_quality.__name__
    ) is Permission.DATASET_READ


def test_quality_report_matches_reference_metrics_and_sample_contract() -> None:
    rows = [
        {"id": "1", "name": "a", "score": "1"},
        {"score": "1", "name": "a", "id": "1"},
        {"id": "2", "name": "", "score": "mixed"},
        {"id": "3", "name": "c", "score": "3"},
    ]
    report = build_quality_report(
        uuid4(),
        rows,
        total_rows=10,
        sample_size=4,
        primary_key=(),
        version_no=2,
        review_status="pending_review",
    )

    assert report.row_count == report.sampled_rows == report.sample_size == 4
    assert report.total_rows == 10
    assert report.sampled is True
    assert report.sampling_method == "first_rows_by_all_columns"
    assert report.version_no == 2
    assert report.review_status == "pending_review"
    assert report.duplicate_count == 1
    assert report.completeness_score == 0.917
    assert report.uniqueness_score == 0.75
    assert report.validity_score == 0.667
    assert report.overall_score == 0.8
    assert report.columns[1].null_pct == 25.0
    assert report.columns[1].distinct_count == 2
    assert report.columns[2].inferred_type == "mixed"
    assert report.columns[2].sample_values == ["1", "1", "mixed"]
    assert report.issues == ["发现 1 行重复数据"]


def test_quality_report_preserves_types_in_whole_row_deduplication() -> None:
    rows = [{"id": 1, "label": None}, {"id": "1", "label": None}, {"id": 1, "label": None}]
    report = build_quality_report(
        uuid4(),
        rows,
        total_rows=3,
        sample_size=QUALITY_SAMPLE_LIMIT,
        primary_key=(),
        version_no=1,
        review_status="approved",
    )

    assert report.duplicate_count == 1
    assert report.sampled is False
    assert report.columns[1].null_pct == 100.0
    assert report.columns[1].inferred_type == "null"
    assert report.columns[1].sample_values == []
    assert "空值率过高" in report.issues[0]


def test_quality_report_empty_dataset_has_reference_empty_shape() -> None:
    report = build_quality_report(
        uuid4(),
        [],
        total_rows=0,
        sample_size=QUALITY_SAMPLE_LIMIT,
        primary_key=(),
        version_no=0,
        review_status="not_required",
    )

    assert report.row_count == report.total_rows == report.sampled_rows == report.column_count == 0
    assert report.sampled is False
    assert report.columns == []
    assert report.completeness_score == 1.0
    assert report.uniqueness_score == 1.0
    assert report.validity_score == 1.0
    assert report.overall_score == 1.0
    assert report.issues == ["数据集为空"]


def test_quality_and_version_provenance_use_latest_lake_data_and_successful_local_runs() -> None:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")

    async def verify(db: AsyncSession) -> None:
        workspace_id, another_workspace_id = uuid4(), uuid4()
        pipeline = PipelineRecord(
            id=uuid4(), workspace_id=workspace_id, name="质检测试", engine="python"
        )
        foreign_pipeline = PipelineRecord(
            id=uuid4(), workspace_id=another_workspace_id, name="其他工作区", engine="python"
        )
        columns = [{"name": "id"}, {"name": "value"}]
        dataset = DatasetRecord(
            id=uuid4(),
            workspace_id=workspace_id,
            name="质检成品",
            kind="curated",
            source="pipeline",
            primary_key="id",
            lake_columns={"id": "c0", "value": "c1"},
            columns=columns,
        )
        manual_dataset = DatasetRecord(
            id=uuid4(), workspace_id=workspace_id, name="人工", kind="raw", source="manual"
        )
        db.add_all([pipeline, foreign_pipeline, dataset, manual_dataset])
        await db.flush()

        no_lineage = DatasetVersionRecord(
            id=uuid4(), dataset_id=dataset.id, version_no=1, checksum="old", review_status="approved"
        )
        older = DatasetVersionRecord(
            id=uuid4(), dataset_id=dataset.id, version_no=2, checksum="older",
            review_status="approved",
        )
        latest = DatasetVersionRecord(
            id=uuid4(), dataset_id=dataset.id, version_no=3, checksum="latest",
            columns=columns, review_status="pending_review", rowcount=3,
        )
        db.add_all([no_lineage, older, latest])
        await db.flush()
        dataset.latest_version_id = latest.id

        now = datetime(2026, 12, 22, tzinfo=UTC)
        task_id = uuid4()
        produced = PipelineRunRecord(
            id=uuid4(), pipeline_id=pipeline.id, task_id=task_id, status="success",
            dataset_version_id=latest.id, created_at=now,
        )
        detached = PipelineRunRecord(
            id=uuid4(), pipeline_id=pipeline.id, task_id=None, status="success",
            dataset_version_id=older.id, created_at=now,
        )
        other_runs = [
            PipelineRunRecord(
                pipeline_id=pipeline.id, task_id=uuid4(), status="success",
                dataset_version_id=latest.id, created_at=now - timedelta(minutes=1),
            ),
            PipelineRunRecord(
                pipeline_id=pipeline.id, task_id=task_id, status="failed",
                dataset_version_id=latest.id, created_at=now + timedelta(minutes=1),
            ),
            PipelineRunRecord(
                pipeline_id=foreign_pipeline.id, task_id=uuid4(), status="success",
                dataset_version_id=latest.id, created_at=now + timedelta(minutes=1),
            ),
            PipelineRunRecord(
                pipeline_id=pipeline.id, task_id=task_id, status="success", is_deleted=True,
                dataset_version_id=latest.id, created_at=now + timedelta(minutes=1),
            ),
        ]
        db.add_all([produced, detached, *other_runs])
        await db.flush()

        keys = ("id",)
        rows = [
            {"id": "3", "value": "false"},
            {"id": "1", "value": None},
            {"id": "2", "value": "true"},
        ]
        await lake.create_table(db, dataset.id, dataset.lake_columns, keys)
        await lake.insert_rows(db, dataset.id, dataset.lake_columns, keys, rows)

        service = DatasetService(db)
        report = await service.quality_report(workspace_id, dataset.id, sample_size=2)
        assert report.row_count == report.sampled_rows == report.sample_size == 2
        assert report.total_rows == 3
        assert report.sampled
        assert report.sampling_method == "first_rows_by_primary_key"
        assert report.version_no == 3
        assert report.review_status == "pending_review"
        assert report.columns[0].sample_values == ["1", "2"]
        assert report.columns[1].sample_values == ["true"]
        assert report.columns[1].inferred_type == "boolean"
        assert report.columns[1].null_pct == 50.0
        edited_rows = [{"id": "3", "value": "true"}]
        await lake.upsert_rows(db, dataset.id, dataset.lake_columns, keys, edited_rows)
        latest.review_status = "approved"
        await db.flush()
        approved = await service.quality_report(workspace_id, dataset.id)
        assert approved.review_status == "approved"
        assert approved.columns[1].sample_values == ["true", "true"]

        with pytest.raises(AgentException, match="数据集不存在"):
            await service.quality_report(another_workspace_id, dataset.id)
        with pytest.raises(AgentException, match="只有成品数据集支持质量报告"):
            await service.quality_report(workspace_id, manual_dataset.id)

        versions = await service.version_items(workspace_id, dataset.id)
        assert [item.id for item in versions] == [latest.id, older.id, no_lineage.id]
        assert versions[0].producer_run_id == produced.id
        assert versions[0].producer_task_id == task_id
        assert versions[1].producer_run_id == detached.id
        assert versions[1].producer_task_id is None
        assert versions[2].producer_run_id is None
        assert versions[2].producer_task_id is None

    async def run() -> None:
        engine = create_async_engine(url, connect_args=connect_args(settings))
        namespaces = {"dataset": "pg_temp", "pipeline": "pg_temp", "lake": "pg_temp"}
        try:
            async with engine.connect() as connection:
                await connection.execution_options(schema_translate_map=namespaces)
                for model in (DatasetRecord, DatasetVersionRecord, PipelineRecord, PipelineRunRecord):
                    table = CreateTable(model.__table__, include_foreign_key_constraints=[])
                    await connection.execute(table)
                async with AsyncSession(bind=connection) as db:
                    await verify(db)
        finally:
            await engine.dispose()

    asyncio.run(run())
