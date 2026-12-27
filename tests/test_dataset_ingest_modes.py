"""四种入湖策略的物理表、版本与变更集在同一 PostgreSQL 事务中验证。"""

import asyncio
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import replace
from unittest.mock import Mock
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.schema import CreateTable

from core.config import settings
from core.errors import AgentException
from database.engine import connect_args
from dataset import lake
from dataset.curated import CuratedService
from dataset.models import (
    DatasetChangesetRecord,
    DatasetChangesetRowRecord,
    DatasetRecord,
    DatasetVersionRecord,
    PipelineRecord,
)
from dataset.pipeline import batches
from dataset.rows import Row
from dataset.service import DatasetService
from dataset.tasks.ingest import DELETED_AT, DELETED_FLAG, IngestRequest, LakeIngest


@asynccontextmanager
async def _ingest_db(
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[tuple[LakeIngest, PipelineRecord]]:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")
    # 原生 DROP/ALTER 也只操作当前连接的临时表。退出时外层事务连同建表一起回滚。
    monkeypatch.setattr(lake, "LAKE_SCHEMA", "pg_temp")
    models = (
        PipelineRecord,
        DatasetRecord,
        DatasetVersionRecord,
        DatasetChangesetRecord,
        DatasetChangesetRowRecord,
    )
    engine = create_async_engine(url, connect_args=connect_args(settings))
    try:
        async with engine.connect() as connection:
            schemas = {"pipeline": "pg_temp", "dataset": "pg_temp"}
            await connection.execution_options(schema_translate_map=schemas)
            for model in models:
                table = CreateTable(model.__table__, include_foreign_key_constraints=[])
                await connection.execute(table)
            async with AsyncSession(bind=connection, autoflush=False) as db:
                pipeline = PipelineRecord(workspace_id=uuid4(), name="员工", engine="python")
                db.add(pipeline)
                await db.flush()
                yield LakeIngest(db), pipeline
    finally:
        await engine.dispose()


def _request(
    pipeline: PipelineRecord,
    mode: str,
    rows: Sequence[Row],
    *,
    key: str | None = "id",
    soft: str = "",
) -> IngestRequest:
    columns = tuple(rows[0])
    definitions = tuple(
        {
            "source_key": name,
            "field_key": name,
            "field_name": name,
            "field_type": "string",
            "is_primary_key": name == key,
            "nullable": name != key,
        }
        for name in columns
    )
    return IngestRequest(
        workspace_id=pipeline.workspace_id,
        write_mode=mode,
        skip_empty=True,
        soft_delete_column=soft,
        cursor_column="",
        definitions=definitions,
        engine_columns=columns,
        rows=tuple(rows),
    )


def test_append_dedup_keeps_only_new_distinct_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        async with _ingest_db(monkeypatch) as (ingest, pipeline):
            first = {"id": "1", "name": "甲"}
            second = {"id": "2", "name": "乙"}
            await ingest.ingest(pipeline, _request(pipeline, "append", [first]))
            incoming = [second, first, {**second, "id": " 2 "}, first]
            request = _request(pipeline, "append_dedup", incoming)
            monkeypatch.setattr(batches, "_BUFFER_KEYS", 1)
            with monkeypatch.context() as patch:
                for method in ("stream_batches", "read_rows", "count_rows"):
                    patch.setattr(lake, method, Mock(side_effect=AssertionError("不应扫描全表")))
                outcome = await ingest.ingest(pipeline, request)

            assert outcome.output["rows_in"] == 4
            assert outcome.rows_out == 1
            assert outcome.lake_rows == 2
            assert outcome.impact_summary == {"added": 1, "updated": 0, "deleted": 0}
            assert outcome.dataset_version_id is not None
            audit = await ingest.repo.changeset_for_version(outcome.dataset_version_id)
            assert audit is not None
            (change,) = await ingest.repo.changeset_rows(audit.id)
            assert change.change_type == "added"
            assert change.old_row is None and change.new_row == second
            dataset, _ = await ingest.target(pipeline)
            assert dataset is not None
            content = await DatasetService(ingest.db).read_content(dataset)
            assert content.rows == (first, second)
            assert content.checksum == audit.checksum

    asyncio.run(run())


@pytest.mark.parametrize("mode", ["append", "append_dedup", "upsert", "overwrite"])
def test_same_batch_key_conflict_rolls_back(monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    async def run() -> None:
        async with _ingest_db(monkeypatch) as (ingest, pipeline):
            first = {"id": "1", "name": "甲"}
            initial = await ingest.ingest(pipeline, _request(pipeline, "overwrite", [first]))
            other = {"id": "2", "name": "乙"}
            conflict = other if mode == "append" else {**other, "name": "丙"}
            with pytest.raises(AgentException, match="主键重复"):
                async with ingest.db.begin_nested():
                    await ingest.ingest(pipeline, _request(pipeline, mode, [other, conflict]))
            dataset, _ = await ingest.target(pipeline)
            assert dataset is not None and dataset.latest_version_id == initial.dataset_version_id
            assert await ingest.repo.max_version_no(dataset.id) == 1
            content = await DatasetService(ingest.db).read_content(dataset)
            assert content.rows == (first,)

    asyncio.run(run())


@pytest.mark.parametrize("mode", ["append", "append_dedup"])
def test_historical_key_conflict_rejects_entire_append(
    monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    async def run() -> None:
        async with _ingest_db(monkeypatch) as (ingest, pipeline):
            first = {"id": "9", "name": "甲"}
            initial = await ingest.ingest(pipeline, _request(pipeline, "append", [first]))
            conflict = first if mode == "append" else {**first, "name": "乙"}
            # 冲突在第二批，首批已写入的行、版本和明细必须跟随事务一起回滚。
            incoming = [{"id": f"{index:04}", "name": "丙"} for index in range(1000)]
            incoming.append(conflict)
            with pytest.raises(AgentException, match="主键重复"):
                async with ingest.db.begin_nested():
                    await ingest.ingest(pipeline, _request(pipeline, mode, incoming))
            dataset, _ = await ingest.target(pipeline)
            assert dataset is not None and dataset.latest_version_id == initial.dataset_version_id
            assert await ingest.repo.max_version_no(dataset.id) == 1
            (audit,) = await ingest.db.scalars(select(DatasetChangesetRecord))
            (change,) = await ingest.db.scalars(select(DatasetChangesetRowRecord))
            assert audit.dataset_version_id == initial.dataset_version_id
            assert change.changeset_id == audit.id and change.new_row == first
            content = await DatasetService(ingest.db).read_content(dataset)
            assert content.rows == (first,)

    asyncio.run(run())


def test_upsert_only_changes_touched_soft_delete_markers(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        async with _ingest_db(monkeypatch) as (ingest, pipeline):
            untouched = {"id": "1", "deleted": "1"}
            active = {"id": "2", "deleted": "0"}
            initial = _request(pipeline, "overwrite", [untouched, active])
            await ingest.ingest(pipeline, initial)
            deleted = {"id": "2", "deleted": "1"}
            new = {"id": "3", "deleted": "0"}
            request = _request(pipeline, "upsert", [deleted, new], soft="deleted")
            outcome = await ingest.ingest(pipeline, request)
            assert outcome.impact_summary == {"added": 1, "updated": 1, "deleted": 0}
            dataset, _ = await ingest.target(pipeline)
            assert dataset is not None
            service = DatasetService(ingest.db)
            current = await service.read_content(dataset)
            assert current.rows is not None
            first, second, third = current.rows
            assert first == {**untouched, DELETED_FLAG: None, DELETED_AT: None}
            assert second[DELETED_FLAG] == "True" and second[DELETED_AT]
            assert third == {**new, DELETED_FLAG: None, DELETED_AT: None}
            repeated = await ingest.ingest(pipeline, request)
            assert repeated.rows_out == 0
            assert (await service.read_content(dataset)).rows == current.rows
            restored = await ingest.ingest(pipeline, replace(request, rows=(active,)))
            assert restored.impact_summary == {"added": 0, "updated": 1, "deleted": 0}
            content = await service.read_content(dataset)
            assert content.rows == (first, {**active, DELETED_FLAG: None, DELETED_AT: None}, third)

    asyncio.run(run())


def test_overwrite_rebuild_keeps_historical_columns_and_keys(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _ingest_db(monkeypatch) as (ingest, pipeline):
            first = [{"id": "1", "dept": None}, {"id": "2", "dept": "人事"}]
            second = [{"id": "1", "team": "开发"}, {"id": "3", "team": "设计"}]
            third = [{"employee_id": "1", "team": "开发"}]
            v1 = await ingest.ingest(pipeline, _request(pipeline, "overwrite", first))
            v2 = await ingest.ingest(pipeline, _request(pipeline, "overwrite", second))
            assert v2.impact_summary == {"added": 1, "updated": 1, "deleted": 1}
            request = _request(pipeline, "overwrite", third, key="employee_id")
            v3 = await ingest.ingest(pipeline, request)
            assert v3.impact_summary == {"added": 1, "updated": 0, "deleted": 2}
            assert v3.output["merge"]["rows_before"] == 2
            assert v3.dataset_version_id is not None
            audit = await ingest.repo.changeset_for_version(v3.dataset_version_id)
            assert audit is not None
            editable = await ingest.repo.changeset_rows_by_pk(audit.id, ["1", "3"])
            assert list(editable) == ["1"]
            assert editable["1"].change_type == "added"
            assert editable["1"].new_row == third[0]
            dataset, _ = await ingest.target(pipeline)
            assert dataset is not None
            service = DatasetService(ingest.db)
            for version, rows in ((v1, first), (v2, second), (v3, third)):
                assert version.dataset_version_id is not None
                content = await service.read_content(dataset, version_id=version.dataset_version_id)
                assert content.rows == tuple(rows)
                assert content.primary_key == (("employee_id",) if version is v3 else ("id",))
                assert content.total_rows == content.row_count == len(rows)

    asyncio.run(run())


def test_keyless_overwrite_and_append_preserve_duplicate_counts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _ingest_db(monkeypatch) as (ingest, pipeline):
            a, b, c = {"name": "a"}, {"name": "b"}, {"name": "c"}
            first = _request(pipeline, "overwrite", [a, a, b], key=None)
            v1 = await ingest.ingest(pipeline, first)
            assert v1.impact_summary == {"added": 3, "updated": 0, "deleted": 0}
            appended = replace(first, write_mode="append", rows=(a,))
            v2 = await ingest.ingest(pipeline, appended)
            deduped = replace(first, write_mode="append_dedup", rows=(b, c, c))
            v3 = await ingest.ingest(pipeline, deduped)
            assert v3.impact_summary == {"added": 1, "updated": 0, "deleted": 0}
            v4 = await ingest.ingest(pipeline, replace(first, rows=(b, b, c)))
            assert v4.impact_summary == {"added": 1, "updated": 0, "deleted": 3}
            with pytest.raises(AgentException, match="主键"):
                await ingest.ingest(pipeline, replace(first, write_mode="upsert"))
            dataset, _ = await ingest.target(pipeline)
            assert dataset is not None
            service = DatasetService(ingest.db)
            expected = [(v1, (a, a, b)), (v2, (a, a, a, b)), (v3, (a, a, a, b, c)), (v4, (b, b, c))]
            for version, rows in expected:
                assert version.dataset_version_id is not None
                content = await service.read_content(dataset, version_id=version.dataset_version_id)
                assert content.primary_key == ()
                assert content.rows == rows
                assert content.total_rows == content.row_count == len(rows)

    asyncio.run(run())


def test_empty_overwrite_respects_skip_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        async with _ingest_db(monkeypatch) as (ingest, pipeline):
            first = {"id": "1", "name": "甲"}
            request = _request(pipeline, "overwrite", [first])
            initial = await ingest.ingest(pipeline, request)
            empty = replace(request, rows=())
            skipped = await ingest.ingest(pipeline, empty)
            assert skipped.skipped and skipped.dataset_version_id is None
            dataset, _ = await ingest.target(pipeline)
            assert dataset is not None and dataset.latest_version_id == initial.dataset_version_id
            service = DatasetService(ingest.db)
            assert (await service.read_content(dataset)).rows == (first,)
            cleared = await ingest.ingest(pipeline, replace(empty, skip_empty=False))
            assert cleared.lake_rows == 0
            assert cleared.impact_summary == {"added": 0, "updated": 0, "deleted": 1}
            assert (await service.read_content(dataset)).rows == ()

    asyncio.run(run())


@pytest.mark.parametrize("existing", [False, True])
def test_stale_output_cannot_replace_newly_created_or_advanced_target(
    monkeypatch: pytest.MonkeyPatch, existing: bool
) -> None:
    async def run() -> None:
        async with _ingest_db(monkeypatch) as (ingest, pipeline):
            old = {"id": "1", "name": "旧结果"}
            new = {"id": "1", "name": "新结果"}
            request = _request(pipeline, "overwrite", [old])
            if existing:
                await ingest.ingest(pipeline, request)
            baseline = await ingest.baseline(pipeline)
            async with ingest.stage(baseline, request) as staged:
                # 模拟另一任务在本次取数期间先完成了入湖。
                newer = await ingest.ingest(pipeline, replace(request, rows=(new,)))
                with pytest.raises(AgentException, match="目标数据集已变更"):
                    await ingest.ingest(pipeline, staged)
            dataset, _ = await ingest.target(pipeline)
            assert dataset is not None
            assert dataset.latest_version_id == newer.dataset_version_id
            assert await ingest.repo.max_version_no(dataset.id) == (2 if existing else 1)
            content = await DatasetService(ingest.db).read_content(dataset)
            assert content.rows == (new,)

    asyncio.run(run())


def test_stale_output_cannot_undo_in_place_review(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        async with _ingest_db(monkeypatch) as (ingest, pipeline):
            old = {"id": "1", "name": "旧结果"}
            request = _request(pipeline, "overwrite", [old])
            initial = await ingest.ingest(pipeline, request)
            assert initial.dataset_version_id is not None
            baseline = await ingest.baseline(pipeline)
            async with ingest.stage(baseline, request) as staged:
                # 模拟取数期间审核批准，修正值写回当前版本，版本号和行数都不变。
                service = CuratedService(ingest.db)
                dataset, version = await service._review(
                    pipeline.workspace_id, initial.dataset_version_id, for_update=True
                )
                await service._materialize(dataset, version, {"1": {"name": "审核修正"}})
                await ingest.db.flush()
                assert version.id == baseline.version_id
                assert version.rowcount == baseline.row_count
                assert version.checksum != baseline.version_checksum
                with monkeypatch.context() as patch:
                    for method in ("stream_batches", "read_rows", "count_rows"):
                        patch.setattr(
                            lake, method, Mock(side_effect=AssertionError("不应扫描全表"))
                        )
                    with pytest.raises(AgentException, match="目标数据集已变更"):
                        await ingest.ingest(pipeline, staged)

            assert dataset.latest_version_id == initial.dataset_version_id
            assert await ingest.repo.max_version_no(dataset.id) == 1
            content = await DatasetService(ingest.db).read_content(dataset)
            assert content.rows == ({"id": "1", "name": "审核修正"},)

    asyncio.run(run())
