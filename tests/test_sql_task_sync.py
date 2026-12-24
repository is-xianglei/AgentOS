"""用专用 PostgreSQL 的两个会话验证源端游标、任务运行和成品版本的事务语义。"""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import psycopg
import pytest
from pymysql.converters import convert_timedelta
from sqlalchemy import func, select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.schema import CreateTable

from core.config import settings
from core.errors import AgentException
from database.engine import connect_args
from dataset import lake
from dataset.models import (
    DatasetChangesetRecord,
    DatasetChangesetRowRecord,
    DatasetRecord,
    DatasetVersionRecord,
    PipelineRecord,
    PipelineRunRecord,
    PipelineTaskRecord,
    PipelineVersionRecord,
)
from dataset.pipeline import batches
from dataset.rows import RowChange, changes_checksum
from dataset.tasks import actions
from dataset.tasks.ingest import max_watermark, slim_row
from dataset.tasks.schemas import PipelineTaskUpdate, TaskTrigger
from dataset.tasks.service import TaskService
from datasource import actions as source_actions
from datasource import service as datasource_service
from datasource.models import DataSourceRecord


@dataclass
class _Source:
    count: int = 2000
    duplicate_last: bool = False
    update_first: bool = False


@asynccontextmanager
async def _database(
    monkeypatch: pytest.MonkeyPatch,
    origin: _Source,
    *,
    cursor: str = "id",
    mode: str = "append",
    legacy_limit: bool = False,
    max_rows_per_run: int | None = None,
    query: str = "SELECT raw_id, name, stamp FROM employees",
) -> AsyncIterator[tuple[AsyncSession, PipelineTaskRecord]]:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")

    async def connect(self: source_actions.PostgreSQLAdapter) -> psycopg.AsyncConnection:
        options = url.translate_connect_args(username="user", database="dbname")
        options.update(url.query)
        options.update(connect_args(settings))
        connection = await psycopg.AsyncConnection.connect(autocommit=True, **options)
        try:
            await connection.execute(
                "CREATE TEMP TABLE employees AS "
                "SELECT n AS raw_id, '员工' || n AS name, timestamp '2026-12-24' AS stamp "
                "FROM generate_series(%s, 1, -1) n",
                (origin.count,),
            )
            if origin.duplicate_last:
                await connection.execute(
                    "INSERT INTO employees SELECT * FROM employees WHERE raw_id = %s",
                    (origin.count,),
                )
            if origin.update_first:
                await connection.execute("UPDATE employees SET name = '改名' WHERE raw_id = 1")
            return connection
        except BaseException:
            await connection.close()
            raise

    source = DataSourceRecord(id=uuid4(), source_type="postgresql", connection_version=1)
    monkeypatch.setattr(datasource_service, "require_use", AsyncMock(return_value=source))
    monkeypatch.setattr(source_actions.SourceConnection, "from_record", lambda record: record)
    monkeypatch.setattr(source_actions.PostgreSQLAdapter, "_connect", connect)
    monkeypatch.setattr(lake, "LAKE_SCHEMA", "pg_temp")
    monkeypatch.setattr(batches, "_BUFFER_KEYS", 128)
    models = (
        PipelineRecord,
        PipelineTaskRecord,
        PipelineRunRecord,
        PipelineVersionRecord,
        DatasetRecord,
        DatasetVersionRecord,
        DatasetChangesetRecord,
        DatasetChangesetRowRecord,
    )
    if legacy_limit:
        query += " LIMIT 100"
    sql = {"data_source_id": str(source.id), "connection_version": 1, "query": query}
    definitions = [
        {
            "field_key": "id",
            "field_name": "员工编号",
            "field_type": "integer",
            "source_key": "raw_id",
            "is_primary_key": True,
        },
        {"field_key": "name", "field_name": "员工", "field_type": "string"},
        {"field_key": "stamp", "field_name": "更新时间", "field_type": "timestamp"},
    ]
    pipeline = PipelineRecord(
        id=uuid4(),
        name="HR-员工",
        workspace_id=uuid4(),
        engine="sql",
        enabled=True,
        status="published",
        version=1,
        definition={"engine": "sql", "sql": sql},
        column_definitions=definitions,
    )
    snapshot = PipelineVersionRecord(
        pipeline_id=pipeline.id,
        version=1,
        definition=pipeline.definition,
        column_definitions=pipeline.column_definitions,
    )
    task = PipelineTaskRecord(
        id=uuid4(),
        workspace_id=pipeline.workspace_id,
        pipeline_id=pipeline.id,
        name="员工同步",
        write_mode=mode,
        cursor_column=cursor,
        max_rows_per_run=max_rows_per_run,
        created_by_user_id=uuid4(),
    )
    engine = create_async_engine(url, connect_args=connect_args(settings))
    try:
        async with engine.connect() as connection:
            schemas = {"pipeline": "pg_temp", "dataset": "pg_temp"}
            await connection.execution_options(schema_translate_map=schemas)
            for model in models:
                table = CreateTable(model.__table__, include_foreign_key_constraints=[])
                await connection.execute(table)
            # pg_temp 只在本连接可见。各阶段用独立会话和保存点，外层事务负责清理。
            sessions = async_sessionmaker(
                connection,
                autoflush=False,
                expire_on_commit=False,
                join_transaction_mode="create_savepoint",
            )
            monkeypatch.setattr(actions, "AsyncSessionLocal", sessions)
            async with sessions() as db:
                db.add_all([pipeline, snapshot, task])
                await db.flush()
                yield db, task
    finally:
        await engine.dispose()


async def _sync(
    db: AsyncSession, task: PipelineTaskRecord, *, full_refresh: bool = False
) -> PipelineRunRecord:
    trigger = TaskTrigger(
        workspace_id=task.workspace_id,
        task_id=task.id,
        trigger_type="manual",
        trigger_id=str(uuid4()),
        schedule_version=task.schedule_version,
        triggered_by_user_id=task.created_by_user_id,
        full_refresh=full_refresh,
        dispatched_at=datetime.now(UTC),
    )
    await actions.process_task_message(trigger.model_dump(mode="json"))
    await db.refresh(task)
    stmt = select(PipelineRunRecord).order_by(PipelineRunRecord.id.desc()).limit(1)
    run = (await db.scalars(stmt)).one()
    assert task.execution_token is None
    assert run.status == task.status
    return run


@pytest.mark.parametrize("legacy_limit", [True, False])
def test_initial_load_then_incremental_append(
    monkeypatch: pytest.MonkeyPatch, legacy_limit: bool
) -> None:
    async def run() -> None:
        source = _Source()
        async with _database(monkeypatch, source, legacy_limit=legacy_limit) as (db, task):
            initial = await _sync(db, task)
            assert initial.status == "success", initial.error_log
            assert initial.stats["rows_in"] == initial.stats["rows_out"] == 2000
            assert initial.stats["sql_execution"]["batch_count"] == (20 if legacy_limit else 2)
            assert task.last_cursor_value == "2000"
            version = (await db.scalars(select(DatasetVersionRecord))).one()
            assert version.rowcount == 2000
            assert version.id == initial.dataset_version_id
            details = (await db.scalars(select(DatasetChangesetRowRecord))).all()
            assert len(details) == 2000
            changes = [RowChange(row.row_pk, "added", None, row.new_row) for row in details]
            assert version.checksum == changes_checksum(changes)

            # 下一次只按入湖字段反查源字段取增量，湖表也只按主键查相关行。
            monkeypatch.setattr(lake, "stream_batches", lambda *_: pytest.fail("增量不应扫描整表"))
            monkeypatch.setattr(lake, "read_rows", AsyncMock(side_effect=AssertionError))
            monkeypatch.setattr(lake, "count_rows", AsyncMock(side_effect=AssertionError))
            source.count = 2003
            delta = await _sync(db, task)
            assert delta.status == "success", delta.error_log
            assert delta.stats["run_params"]["cursor_since"] == "2000"
            assert delta.stats["rows_in"] == delta.stats["rows_out"] == 3
            assert task.last_cursor_value == "2003"
            assert delta.stats["lake_rows"] == 2003
            assert delta.stats["lake_impact"] == {"added": 3, "updated": 0, "deleted": 0}

            empty = await _sync(db, task)
            assert empty.status == "success"
            assert empty.stats["rows_in"] == empty.stats["rows_out"] == 0
            assert empty.stats["lake_rows"] == 2003
            assert empty.dataset_version_id is None
            assert task.last_cursor_value == "2003"
            assert await db.scalar(select(func.count()).select_from(DatasetVersionRecord)) == 2

    asyncio.run(run())


@pytest.mark.parametrize(("limit", "legacy_limit"), [(1000, False), (105, True), (1, False)])
def test_run_limit_resumes_at_last_written_id(
    monkeypatch: pytest.MonkeyPatch, limit: int, legacy_limit: bool
) -> None:
    async def run() -> None:
        source = _Source(count=2 * limit)
        async with _database(
            monkeypatch, source, legacy_limit=legacy_limit, max_rows_per_run=limit
        ) as (db, task):
            service = TaskService(db)
            for page in (1, 2):
                result = await _sync(db, task)
                assert result.status == "success", result.error_log
                assert result.stats["rows_in"] == result.stats["rows_out"] == limit
                assert result.stats["config_snapshot"]["max_rows_per_run"] == limit
                assert result.stats["sql_execution"]["batch_count"] == (2 if legacy_limit else 1)
                assert result.stats["sql_execution"]["has_more"] is (page == 1)
                assert task.last_cursor_value == str(page * limit)
                assert task.cursor_key is None
                audit = await service.audit(task.workspace_id, task.id, result.id)
                assert audit.has_more is (page == 1)
                assert audit.watermark_after == str(page * limit)
                assert audit.lake_rows == page * limit
            empty = await _sync(db, task)
            assert empty.stats["rows_in"] == 0
            assert not empty.stats["sql_execution"]["has_more"]
            assert empty.dataset_version_id is None
            assert await db.scalar(select(func.count()).select_from(DatasetVersionRecord)) == 2
            source.count += limit + 1
            delta = await _sync(db, task)
            assert delta.stats["rows_in"] == limit
            assert delta.stats["sql_execution"]["has_more"] is True
            assert task.last_cursor_value == str(3 * limit)
            tail = await _sync(db, task)
            assert tail.stats["rows_in"] == 1
            assert task.last_cursor_value == str(source.count)
            dataset = (await db.scalars(select(DatasetRecord))).one()
            assert (
                await lake.count_rows(db, dataset.id, dataset.lake_columns, ["id"]) == source.count
            )

    asyncio.run(run())


@pytest.mark.parametrize("mode", ["append", "upsert", "append_dedup"])
def test_limited_timestamp_pages_resume_even_when_a_page_has_no_changes(
    monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    async def run() -> None:
        source = _Source(count=5)
        async with _database(
            monkeypatch, source, mode=mode, cursor="stamp", max_rows_per_run=2
        ) as (db, task):
            for count, key in [(2, ["2"]), (4, ["4"]), (5, None)]:
                result = await _sync(db, task)
                assert result.status == "success", result.error_log
                assert result.stats["lake_rows"] == count
                assert task.last_cursor_value == "2026-12-24T00:00:00"
                assert task.cursor_key == key
            # 到达末页后重读时间边界。即便全是旧行，也能越过整页而无需重复出版本。
            source.count = 6
            for key in (["2"], ["4"]):
                same = await _sync(db, task)
                assert same.status == "success", same.error_log
                assert same.stats["rows_out"] == 0
                assert same.dataset_version_id is None
                assert task.cursor_key == key
            tail = await _sync(db, task)
            assert tail.stats["rows_out"] == 1
            assert tail.stats["lake_rows"] == 6
            assert task.cursor_key is None
            assert await db.scalar(select(func.count()).select_from(DatasetVersionRecord)) == 4

    asyncio.run(run())


def test_run_limit_protects_full_refresh_and_cursor_on_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        source = _Source(count=4)
        async with _database(
            monkeypatch, source, cursor="stamp", mode="upsert", max_rows_per_run=2
        ) as (db, task):
            initial = await _sync(db, task)
            assert initial.status == "success"
            assert task.cursor_key == ["2"]
            source.update_first = True
            refresh = await _sync(db, task, full_refresh=True)
            assert refresh.status == "failed"
            assert "全量刷新超过" in refresh.error_log
            assert task.cursor_key == ["2"]
            source.duplicate_last = True
            conflict = await _sync(db, task)
            assert conflict.status == "failed"
            assert "重复主键" in conflict.error_log
            assert task.cursor_key == ["2"]
            assert await db.scalar(select(func.count()).select_from(DatasetVersionRecord)) == 1
            assert task.last_cursor_value == initial.stats["watermark_after"]
            source.duplicate_last = False
            retry = await _sync(db, task)
            assert retry.stats["rows_out"] == 2
            assert retry.stats["lake_rows"] == 4
            assert task.cursor_key is None
            change = PipelineTaskUpdate(max_rows_per_run=4)
            await TaskService(db).update(task.workspace_id, task.id, change)
            refreshed = await _sync(db, task, full_refresh=True)
            assert refreshed.status == "success", refreshed.error_log
            assert refreshed.stats["lake_impact"]["updated"] == 1
            assert refreshed.stats["rows_in"] == 4

    asyncio.run(run())


def test_limit_reconciles_legacy_append_across_pages(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        source = _Source(count=7)
        async with _database(monkeypatch, source) as (db, task):
            initial = await _sync(db, task)
            initial.stats = {**initial.stats, "sql_execution": {}}
            task.max_rows_per_run = 3
            await db.flush()
            source.count = 9
            for watermark in ("3", "6", "9"):
                result = await _sync(db, task)
                assert result.status == "success", result.error_log
                assert result.stats["run_params"]["recover_legacy_cursor"]
                assert task.last_cursor_value == watermark
            source.count += 1
            delta = await _sync(db, task)
            assert "recover_legacy_cursor" not in delta.stats["run_params"]
            assert delta.stats["lake_rows"] == 10
            assert delta.stats["rows_in"] == 1

    asyncio.run(run())


def test_legacy_recovery_ends_on_unchanged_timestamp_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        source = _Source(count=3)
        async with _database(monkeypatch, source, cursor="stamp") as (db, task):
            initial = await _sync(db, task)
            initial.stats = {**initial.stats, "sql_execution": {}}
            task.max_rows_per_run = 2
            await db.flush()
            first = await _sync(db, task)
            assert first.stats["run_params"]["recover_legacy_cursor"]
            assert task.cursor_key == ["2"]
            tail = await _sync(db, task)
            assert tail.dataset_version_id is None
            assert tail.stats["watermark_after"] == task.last_cursor_value
            assert not tail.stats["sql_execution"]["has_more"]
            assert task.cursor_key is None
            normal = await _sync(db, task)
            assert "recover_legacy_cursor" not in normal.stats["run_params"]

    asyncio.run(run())


def test_recover_legacy_watermark_and_do_not_overwrite_changes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        source = _Source(count=100)
        async with _database(monkeypatch, source, legacy_limit=True) as (db, task):
            first = await _sync(db, task)
            assert first.status == "success", first.error_log
            assert task.last_cursor_value == "100"
            first.stats = {**first.stats, "watermark_after": "99", "sql_execution": {}}
            task.last_cursor_value = "99"
            await db.flush()

            source.count = 2000
            source.update_first = True
            conflict = await _sync(db, task)
            assert conflict.status == "failed"
            assert "主键重复" in conflict.error_log
            assert task.last_cursor_value == "99"
            source.update_first = False
            repaired = await _sync(db, task)
            assert repaired.status == "success", repaired.error_log
            assert repaired.stats["run_params"]["recover_legacy_cursor"]
            assert repaired.stats["rows_in"] == 2000
            assert repaired.stats["rows_out"] == 1900
            assert repaired.stats["lake_rows"] == 2000
            assert task.last_cursor_value == "2000"
            source.count += 1
            delta = await _sync(db, task)
            assert delta.stats["rows_in"] == 1
            assert task.last_cursor_value == "2001"

    asyncio.run(run())


def test_invalid_timestamp_in_second_sql_batch_preserves_previous_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        source = _Source(count=1)
        # 已同步编号 1，增量首批全合法，第二批第一行的文本无法按时间类型解析。
        invalid_id = source_actions.SOURCE_BATCH_ROWS + 2
        query = (
            f"SELECT raw_id, name, CASE WHEN raw_id = {invalid_id} THEN '无效时间' "
            "ELSE stamp::text END AS stamp FROM employees"
        )
        async with _database(monkeypatch, source, query=query) as (db, task):
            first = await _sync(db, task)
            assert first.status == "success", first.error_log
            previous = first.dataset_version_id
            source.count = invalid_id
            writes = AsyncMock(wraps=lake.insert_rows)
            monkeypatch.setattr(lake, "insert_rows", writes)
            failed = await _sync(db, task)
            assert failed.status == "failed"
            assert "列「stamp」的值「无效时间」不符合声明类型 timestamp" in failed.error_log
            writes.assert_not_awaited()
            assert task.last_cursor_value == "1"
            assert failed.dataset_version_id is None
            assert await db.scalar(select(func.count()).select_from(DatasetVersionRecord)) == 1
            assert await db.scalar(select(func.count()).select_from(DatasetChangesetRowRecord)) == 1
            dataset = (await db.scalars(select(DatasetRecord))).one()
            assert dataset.latest_version_id == previous
            assert await lake.count_rows(db, dataset.id, dataset.lake_columns, ["id"]) == 1

    asyncio.run(run())


def test_failure_after_first_write_batch_rolls_back_version_rows_and_watermark(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        source = _Source(count=1)
        async with _database(monkeypatch, source) as (db, task):
            first = await _sync(db, task)
            assert first.status == "success", first.error_log
            previous = first.dataset_version_id
            # 让相同主键分别落在增量第三批末尾和第四批开头。
            source.count = 3 * source_actions.SOURCE_BATCH_ROWS + 1
            source.duplicate_last = True
            original = lake.insert_rows
            writes = AsyncMock(wraps=original)
            monkeypatch.setattr(lake, "insert_rows", writes)
            failed = await _sync(db, task)
            assert failed.status == "failed"
            assert writes.await_count >= 1
            assert "主键重复" in failed.error_log
            assert task.last_cursor_value == "1"
            assert failed.dataset_version_id is None
            assert await db.scalar(select(func.count()).select_from(DatasetVersionRecord)) == 1
            assert await db.scalar(select(func.count()).select_from(DatasetChangesetRowRecord)) == 1
            dataset = (await db.scalars(select(DatasetRecord))).one()
            assert dataset.latest_version_id == previous
            assert await lake.count_rows(db, dataset.id, dataset.lake_columns, ["id"]) == 1
            source.duplicate_last = False
            retry = await _sync(db, task)
            assert retry.status == "success", retry.error_log
            assert retry.stats["rows_out"] == source.count - 1
            assert task.last_cursor_value == str(source.count)

    asyncio.run(run())


@pytest.mark.parametrize("mode", ["upsert", "append", "append_dedup"])
def test_equal_timestamp_boundary_and_late_rows(monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    async def run() -> None:
        source = _Source(count=1001)
        async with _database(monkeypatch, source, mode=mode, cursor="stamp") as (db, task):
            initial = await _sync(db, task)
            assert initial.status == "success", initial.error_log
            assert task.last_cursor_value == "2026-12-24T00:00:00"
            source.count += 1
            source.update_first = mode == "upsert"
            delta = await _sync(db, task)
            assert delta.status == "success", delta.error_log
            assert delta.stats["lake_rows"] == 1002
            assert delta.stats["lake_impact"]["added"] == 1
            assert delta.stats["lake_impact"]["updated"] == int(mode == "upsert")
            same = await _sync(db, task)
            assert same.status == "success"
            assert same.stats["rows_out"] == 0
            assert same.dataset_version_id is None
            assert task.last_cursor_value == "2026-12-24T00:00:00"

    asyncio.run(run())


def test_overwrite_keeps_all_batches_and_removes_only_absent_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        source = _Source(count=2001)
        async with _database(monkeypatch, source, mode="overwrite", cursor="") as (db, task):
            first = await _sync(db, task)
            assert first.status == "success", first.error_log
            assert first.stats["lake_rows"] == 2001
            source.count = 1001
            source.update_first = True
            replacement = await _sync(db, task)
            assert replacement.status == "success", replacement.error_log
            assert replacement.stats["lake_impact"] == {"added": 0, "updated": 1, "deleted": 1000}
            assert replacement.stats["lake_rows"] == 1001
            assert await db.scalar(select(func.count()).select_from(DatasetVersionRecord)) == 2

    asyncio.run(run())


def test_typed_watermark_and_json_safe_preview() -> None:
    assert max_watermark("99", "100", "integer") == "100"
    assert max_watermark("99", "100", "string") == "99"
    assert max_watermark("0.10000000000000000001", "0.1", "float") == "0.10000000000000000001"
    old = "2026-12-24T02:00:00+03:00"
    new = "2026-12-24T01:00:00+00:00"
    assert max_watermark(old, new, "timestamp") == new
    with pytest.raises(AgentException, match="增量水位"):
        max_watermark(old, "2026-12-24", "timestamp")
    with pytest.raises(AgentException, match="增量水位"):
        max_watermark(None, "NaN", "float")
    sample = {"amount": Decimal("0.1000"), "at": datetime(2026, 12, 24).time()}
    assert slim_row(sample) == {"amount": "0.1000", "at": "00:00:00"}


def test_mysql_time_values_survive_lake_write_and_run_audit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PyMySQL 的 TIME 可为负值或超过 24 小时，审计样本与湖表都要保留完整时长。"""

    async def run() -> None:
        async with _database(monkeypatch, _Source()) as (db, task):
            source = datasource_service.require_use.return_value
            source.source_type = "mysql"
            connection = Mock()
            cursor = connection.cursor.return_value
            cursor.description = [("raw_id",), ("name",), ("stamp",)]
            durations = [
                convert_timedelta("00:00:00"),
                convert_timedelta("-01:02:03.123456"),
                convert_timedelta("27:04:05.000001"),
            ]
            stamp = datetime(2026, 12, 24)
            rows = [(index, value, stamp) for index, value in enumerate(durations, start=1)]
            cursor.fetchmany.side_effect = [rows[:1], rows[1:], []]
            connect = AsyncMock(return_value=connection)
            monkeypatch.setattr(source_actions.MySQLProtocolAdapter, "_connect", connect)
            finished = await _sync(db, task)
            assert finished.status == "success", finished.error_log
            assert task.last_cursor_value == "3"
            sample = finished.stats["meta"]["outputs"][0]["output_sample"]
            expected = [str(value) for value in durations]
            assert [row["name"] for row in sample] == expected
            dataset = (await db.scalars(select(DatasetRecord))).one()
            stored = await lake.read_rows(db, dataset.id, dataset.lake_columns, ["id"])
            assert [row["name"] for row in stored] == expected
            cursor.close.assert_called_once()
            connection.close.assert_called_once()

    asyncio.run(run())


def test_explicit_full_refresh_preserves_upsert_and_old_ids(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        source = _Source(count=25)
        async with _database(monkeypatch, source, mode="upsert") as (db, task):
            initial = await _sync(db, task)
            assert initial.status == "success", initial.error_log
            source.count = 26
            source.update_first = True
            delta = await _sync(db, task)
            assert delta.stats["lake_impact"] == {"added": 1, "updated": 0, "deleted": 0}
            assert delta.stats["rows_in"] == 1
            refreshed = await _sync(db, task, full_refresh=True)
            assert refreshed.status == "success", refreshed.error_log
            assert refreshed.stats["rows_in"] == 26
            assert refreshed.stats["lake_impact"] == {"added": 0, "updated": 1, "deleted": 0}
            assert refreshed.stats["write_mode"] == "upsert"
            assert task.last_cursor_value == "26"

    asyncio.run(run())


def test_source_change_during_read_preserves_successful_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        origin = _Source(count=10)
        async with _database(monkeypatch, origin) as (db, task):
            first = await _sync(db, task)
            assert first.status == "success"
            source = datasource_service.require_use.return_value
            changed = DataSourceRecord(id=source.id, source_type="postgresql", connection_version=2)
            datasource_service.require_use.side_effect = [source, changed]
            origin.count = 1200
            failed = await _sync(db, task)
            assert failed.status == "failed"
            assert "连接配置已变更" in failed.error_log
            assert task.last_cursor_value == "10"
            assert await db.scalar(select(func.count()).select_from(DatasetVersionRecord)) == 1
            assert (
                await db.scalar(select(func.count()).select_from(DatasetChangesetRowRecord)) == 10
            )

    asyncio.run(run())
