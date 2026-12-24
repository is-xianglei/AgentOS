"""SQL 预览和任务分批读取，覆盖驱动绑定、旧查询兼容和游标释放。"""

import asyncio
import threading
from collections.abc import AsyncIterator, Sequence
from contextlib import aclosing
from datetime import date, datetime
from decimal import Decimal
from typing import Any
from unittest.mock import DEFAULT, AsyncMock, Mock

import psycopg
import pymysql
import pytest
from pymysql.constants import FIELD_TYPE
from sqlalchemy.engine import make_url

from core.config import settings
from core.errors import AgentException
from database.engine import connect_args
from datasource import actions
from datasource.actions import SourceCursor, read_batches, read_rows
from datasource.models import DataSourceRecord


class RecordingSource:
    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []
        self.calls: list[tuple[str, Sequence[Any]]] = []
        self.consumed = 0
        self.closed = False

    async def query(
        self,
        statement: str,
        parameters: Sequence[Any],
        *,
        column_types: dict[str, str] | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        self.calls.append((statement, parameters))
        try:
            for row in self.rows:
                self.consumed += 1
                yield row
        finally:
            self.closed = True


@pytest.fixture
def source(monkeypatch: pytest.MonkeyPatch) -> RecordingSource:
    adapter = RecordingSource()
    monkeypatch.setattr(actions.SourceConnection, "from_record", Mock())
    monkeypatch.setattr(actions, "adapter_for", Mock(return_value=adapter))
    return adapter


def _batches(
    statement: str, cursor: SourceCursor | None = None, source_type: str = "postgresql"
) -> list[list[dict[str, Any]]]:
    async def collect() -> list[list[dict[str, Any]]]:
        record = DataSourceRecord(source_type=source_type)
        return [batch async for batch in read_batches(record, statement, cursor=cursor)]

    return asyncio.run(collect())


@pytest.mark.parametrize("source_type", ["postgresql", "mysql", "starrocks"])
def test_preview_limits_source_rows_without_changing_business_sql(
    source: RecordingSource, source_type: str
) -> None:
    source.rows = [{"id": i} for i in range(10)]
    statement = "SELECT id FROM t WHERE name LIKE '%王%' ORDER BY id DESC LIMIT 7"
    record = DataSourceRecord(source_type=source_type)
    rows = asyncio.run(read_rows(record, statement + ";", preview_rows=3))
    assert source.calls == [(f"SELECT * FROM (\n{statement}\n) AS agentos_preview LIMIT 3", ())]
    assert rows == source.rows[:3]
    assert source.consumed == 3
    assert source.closed


@pytest.mark.parametrize("size", [0, -1, True, 0.5, "10"])
def test_preview_rejects_invalid_limit(source: RecordingSource, size: Any) -> None:
    record = DataSourceRecord(source_type="postgresql")
    with pytest.raises(AgentException, match="正整数"):
        asyncio.run(read_rows(record, "SELECT id FROM t", preview_rows=size))
    assert not source.calls


def test_preview_and_batches_validate_original_statement(source: RecordingSource) -> None:
    record = DataSourceRecord(source_type="postgresql")
    query = "SELECT id FROM t; DELETE FROM t"
    with pytest.raises(AgentException, match="只读"):
        asyncio.run(read_rows(record, query, preview_rows=100))
    with pytest.raises(AgentException, match="只读"):
        _batches(query, SourceCursor("id", "integer", "2", ()))
    with pytest.raises(AgentException, match="语法无效"):
        _batches("SELECT 'unclosed")
    assert not source.calls


def test_normal_read_keeps_row_limit_error(source: RecordingSource) -> None:
    record = DataSourceRecord(source_type="mysql")
    source.rows = [{"id": 1}, {"id": 2}]
    with pytest.raises(AgentException, match="平台上限"):
        asyncio.run(read_rows(record, "SELECT id FROM t", max_rows=2))
    assert source.closed


def test_whole_query_keeps_limit_and_streams_one_snapshot(source: RecordingSource) -> None:
    statement = "SELECT id FROM t ORDER BY id LIMIT 2001"
    source.rows = [{"id": i} for i in range(2001)]
    batches = _batches(statement + ";")
    assert source.calls == [(statement, ())]
    assert [len(batch) for batch in batches] == [1000, 1000, 1]
    assert [row for batch in batches for row in batch] == source.rows
    assert source.closed


def test_consumer_can_stop_without_reading_or_leaking_remaining_rows(
    source: RecordingSource,
) -> None:
    source.rows = [{"id": i} for i in range(2000)]

    async def consume_first_batch() -> None:
        record = DataSourceRecord(source_type="postgresql")
        async with aclosing(read_batches(record, "SELECT id FROM t")) as batches:
            assert len(await anext(batches)) == 1000
            assert source.consumed == 1000
            assert not source.closed

    asyncio.run(consume_first_batch())
    assert source.closed
    assert source.consumed == 1000


def test_batch_size_counts_utf8_bytes(
    source: RecordingSource, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(actions, "SOURCE_BATCH_BYTES", 25)
    source.rows = [{"id": "王"}, {"id": "李"}, {"id": 3}]
    assert _batches("SELECT id FROM t") == [source.rows[:1], source.rows[1:]]


def test_overlarge_row_closes_stream(
    source: RecordingSource, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(actions, "SOURCE_BATCH_BYTES", 20)
    source.rows = [{"id": "很长的一行文本"}]
    with pytest.raises(AgentException, match="单行") as error:
        _batches("SELECT id FROM t")
    assert error.value.status_code == 413
    assert source.closed


@pytest.mark.parametrize("source_type", ["postgresql", "mysql", "starrocks"])
def test_first_sync_moves_legacy_preview_limit_to_batch_size(
    source: RecordingSource, source_type: str
) -> None:
    source.rows = [{"id": i} for i in range(2000)]
    statement = "SELECT e.id FROM hr.employees e WHERE e.name LIKE '%王%' AND e.id % 2 = 0"
    cursor = SourceCursor("id", "integer", None, ("id",))
    batches = _batches(statement + " limit /* 预览 */ 100;", cursor, source_type)
    assert len(batches) == 20
    assert all(len(batch) == 100 for batch in batches)
    assert [row for batch in batches for row in batch] == source.rows
    column = '"id"' if source_type == "postgresql" else "`id`"
    expected = f"SELECT * FROM (\n{statement}\n) AS agentos_source ORDER BY {column}"
    assert source.calls == [(expected, ())]


def test_legacy_limit_only_changes_on_incremental_tasks(source: RecordingSource) -> None:
    statement = "SELECT * FROM t LIMIT 100"
    _batches(statement)
    _batches(statement, SourceCursor("id", "integer", "9", ("id",)))
    full, incremental = source.calls
    assert full == (statement, ())
    assert "LIMIT" not in incremental[0]
    assert incremental[0].endswith('WHERE ("id" > %s OR "id" IS NULL) ORDER BY "id"')
    assert incremental[1] == (9,)


@pytest.mark.parametrize("size", [0, -1, True, 1.5, "100", 2_147_483_648])
def test_invalid_run_limit_stops_before_query(source: RecordingSource, size: Any) -> None:
    cursor = SourceCursor("id", "integer", None, ("id",), max_rows_per_run=size)
    with pytest.raises(AgentException, match="同步行数"):
        _batches("SELECT id FROM t", cursor)
    assert not source.calls


@pytest.mark.parametrize("size", [1, 99, 100, 201])
def test_run_limit_returns_one_probe_and_closes_source(source: RecordingSource, size: int) -> None:
    source.rows = [{"id": i} for i in range(500)]
    cursor = SourceCursor("id", "integer", None, ("id",), max_rows_per_run=size)
    batches = _batches("SELECT id FROM t LIMIT 100", cursor)
    statement, parameters = source.calls[0]
    assert statement.count("LIMIT") == 1
    assert statement.endswith(f'ORDER BY "id" LIMIT {size + 1}')
    assert not parameters
    assert [row for batch in batches for row in batch] == source.rows[: size + 1]
    assert all(0 < len(batch) <= 100 for batch in batches)
    assert source.consumed == size + 1
    assert source.closed


@pytest.mark.parametrize(
    ("since", "keys", "types"),
    [
        (None, ("1", "2"), ()),
        ("10", ("1",), ()),
        ("10", ("1", ""), ()),
        ("10", ("1", "2"), ("integer",)),
        ("10", ("x", "2"), ("integer", "integer")),
    ],
)
def test_invalid_page_boundary_stops_before_query(
    source: RecordingSource,
    since: str | None,
    keys: tuple[str, ...],
    types: tuple[str, ...],
) -> None:
    cursor = SourceCursor(
        column="stamp",
        field_type="integer",
        since=since,
        primary_key=("a", "b"),
        inclusive=True,
        after_key=keys,
        primary_key_types=types,
    )
    with pytest.raises(AgentException, match="增量"):
        _batches("SELECT * FROM t", cursor)
    assert not source.calls


@pytest.mark.parametrize("source_type", ["mysql", "starrocks"])
def test_mysql_keyset_binds_typed_keys_and_escapes_percent(
    source: RecordingSource, source_type: str
) -> None:
    stamp = "2026-12-24T12:34:56.123456"
    code = "O'Reilly 50%s"
    identifier = 9_007_199_254_740_993
    cursor = SourceCursor(
        column="更新时间",
        field_type="timestamp",
        since=stamp,
        primary_key=("code%", "更新时间", "id"),
        inclusive=True,
        max_rows_per_run=5,
        after_key=(code, stamp, str(identifier)),
        primary_key_types=("string", "timestamp", "integer"),
    )
    _batches("SELECT * FROM t WHERE name LIKE '%王%' AND id % 2 = 1", cursor, source_type)
    query, parameters = source.calls[0]
    assert "LIKE '%%王%%' AND id %% 2" in query
    assert query.endswith(
        "WHERE (`更新时间` > %s OR (`更新时间` = %s AND "
        "(`code%%` > %s OR (`code%%` = %s AND (`id` > %s)))) "
        "OR `更新时间` IS NULL OR `code%%` IS NULL OR `id` IS NULL) "
        "ORDER BY `更新时间`, `code%%`, `id` LIMIT 6"
    )
    assert code not in query and str(identifier) not in query and stamp not in query
    instant = datetime.fromisoformat(stamp)
    assert parameters == (instant, instant, code, code, identifier)


def test_non_inclusive_cursor_only_compares_the_watermark(source: RecordingSource) -> None:
    cursor = SourceCursor("id", "integer", "99", ("id",), max_rows_per_run=2, after_key=("99",))
    _batches("SELECT id FROM t", cursor)
    query, parameters = source.calls[0]
    assert query.endswith('WHERE ("id" > %s OR "id" IS NULL) ORDER BY "id" LIMIT 3')
    assert parameters == (99,)


def test_first_page_checks_primary_key_type_without_changing_source_order(
    source: RecordingSource,
) -> None:
    cursor = SourceCursor(
        column="stamp",
        field_type="integer",
        since=None,
        primary_key=("id",),
        inclusive=True,
        max_rows_per_run=2,
        primary_key_types=("integer",),
    )
    source.rows = [{"stamp": 1, "id": "20"}]
    with pytest.raises(AgentException, match="id.*文本.*整数.*CAST"):
        _batches("SELECT * FROM t", cursor)
    assert "CAST" not in source.calls[0][0]
    assert source.closed


@pytest.mark.parametrize(
    "query",
    [
        "SELECT * FROM t LIMIT 10",
        "SELECT * FROM t ORDER BY id LIMIT 100",
        "SELECT * FROM t LIMIT 100 OFFSET 0",
        "SELECT * FROM t OFFSET 10",
        "SELECT * FROM t FETCH FIRST 100 ROWS ONLY",
        "SELECT DISTINCT id FROM t LIMIT 100",
        "SELECT * FROM t JOIN u ON t.id = u.id LIMIT 100",
        "SELECT id, count(*) FROM t GROUP BY id LIMIT 100",
        "SELECT * FROM (SELECT id FROM t LIMIT 1) x LIMIT 100",
        "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u) LIMIT 100",
        "WITH x AS (SELECT * FROM t) SELECT * FROM x LIMIT 100",
        "SELECT id FROM t UNION SELECT id FROM u LIMIT 100",
        "(SELECT id FROM t LIMIT 100)",
    ],
)
def test_incremental_rejects_ambiguous_top_level_pagination(
    source: RecordingSource, query: str
) -> None:
    with pytest.raises(AgentException, match="顶层 LIMIT"):
        _batches(query, SourceCursor("id", "integer", None, ()))
    assert not source.calls


@pytest.mark.parametrize(
    ("source_type", "column", "quoted", "key"),
    [
        ("postgresql", '号."码%', '"号.""码%%"', '"主键"'),
        ("mysql", "号.`码%", "`号.``码%%`", "`主键`"),
        ("starrocks", "编号", "`编号`", "`主键`"),
    ],
)
def test_incremental_binds_watermark_and_preserves_nested_query(
    source: RecordingSource, source_type: str, column: str, quoted: str, key: str
) -> None:
    inner = "SELECT * FROM t WHERE name LIKE '%s%' AND id % 2 = 0 LIMIT 7"
    statement = f"SELECT * FROM ({inner}) AS chosen -- 业务限量"
    cursor = SourceCursor(column, "integer", "100", (column, "主键"))
    assert _batches(statement, cursor, source_type) == []
    query, parameters = source.calls[0]
    assert parameters == (100,)
    assert statement.replace("%", "%%") + "\n)" in query
    assert query.endswith(f"WHERE ({quoted} > %s OR {quoted} IS NULL) ORDER BY {quoted}, {key}")
    assert source.closed


@pytest.mark.parametrize(
    ("field_type", "since", "bound"),
    [
        ("timestamp", "2026-10-01T00:00+08:00", datetime.fromisoformat("2026-10-01T00:00+08:00")),
        ("float", "1.234567890123456789", Decimal("1.234567890123456789")),
        ("string", "O'Reilly", "O'Reilly"),
    ],
)
def test_inclusive_watermark_type_and_primary_key_order(
    source: RecordingSource, field_type: str, since: str, bound: Any
) -> None:
    cursor = SourceCursor("updated", field_type, since, ("id", "code"), inclusive=True)
    _batches("SELECT * FROM t", cursor)
    statement, parameters = source.calls[0]
    assert statement.endswith(
        'WHERE ("updated" >= %s OR "updated" IS NULL) ORDER BY "updated", "id", "code"'
    )
    assert since not in statement
    assert parameters == (bound,)


@pytest.mark.parametrize(
    ("field_type", "since"),
    [
        ("integer", "1.5"),
        ("timestamp", "yesterday"),
        ("float", "NaN"),
        ("string", ""),
        ("json", None),
    ],
)
def test_invalid_watermark_does_not_open_connection(
    source: RecordingSource, field_type: str, since: str | None
) -> None:
    with pytest.raises(AgentException, match="增量"):
        _batches("SELECT * FROM t", SourceCursor("id", field_type, since, ()))
    assert not source.calls


@pytest.mark.parametrize("row", [{}, {"id": None}, {"id": " "}])
def test_missing_cursor_closes_source(source: RecordingSource, row: dict[str, Any]) -> None:
    source.rows = [row]
    with pytest.raises(AgentException, match="缺失或为空"):
        _batches("SELECT * FROM t", SourceCursor("id", "integer", None, ()))
    assert source.closed


@pytest.mark.parametrize(
    ("field_type", "value", "source_type", "cast"),
    [
        ("integer", "100", "mysql", "SIGNED"),
        ("integer", True, "postgresql", "BIGINT"),
        ("integer", Decimal("1.2"), "starrocks", "BIGINT"),
        ("float", "1.23", "mysql", "DECIMAL"),
        ("timestamp", "2026-12-24", "starrocks", "DATETIME"),
        ("timestamp", 20261224, "postgresql", "TIMESTAMP"),
    ],
)
def test_mismatched_source_type_suggests_dialect_cast_before_sync(
    source: RecordingSource, field_type: str, value: Any, source_type: str, cast: str
) -> None:
    source.rows = [{"id": value}]
    with pytest.raises(AgentException, match="增量游标列") as error:
        _batches("SELECT id FROM t", SourceCursor("id", field_type, None, ()), source_type)
    assert "CAST" in error.value.message and cast in error.value.message
    assert "CAST" not in source.calls[0][0]
    assert source.closed


def test_changed_source_type_after_first_batch_stops_stream(
    source: RecordingSource, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(actions, "SOURCE_BATCH_ROWS", 2)
    source.rows = [{"id": 11}, {"id": 12}, {"id": "13"}]
    with pytest.raises(AgentException, match="文本"):
        _batches("SELECT id FROM t", SourceCursor("id", "integer", "10", ()))
    assert source.consumed == 3
    assert source.closed


@pytest.mark.parametrize("column", ["", " ", "a\x00b"])
def test_invalid_column_rejected_before_query(source: RecordingSource, column: str) -> None:
    with pytest.raises(AgentException, match="列名无效"):
        _batches("SELECT * FROM t", SourceCursor(column, "integer", None, ()))
    assert not source.calls


def test_mysql_literal_percent_without_bound_parameters(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = Mock()
    cursor = connection.cursor.return_value
    cursor.description = [("id",)]
    cursor.fetchmany.side_effect = [[(1,)], []]
    monkeypatch.setattr(actions.SourceConnection, "from_record", lambda record: record)
    connect = AsyncMock(return_value=connection)
    monkeypatch.setattr(actions.MySQLProtocolAdapter, "_connect", connect)
    statement = "SELECT id FROM t WHERE name LIKE '%王%' AND id % 2 = 0"
    assert _batches(statement, source_type="mysql") == [[{"id": 1}]]
    cursor.execute.assert_called_once_with(statement, None)
    cursor.fetchmany.assert_called_with(1000)
    cursor.close.assert_called_once()
    connection.close.assert_called_once()


@pytest.mark.parametrize("source_type", ["mysql", "starrocks"])
def test_mysql_preview_uses_same_cursor_for_result_types(
    monkeypatch: pytest.MonkeyPatch, source_type: str
) -> None:
    record = DataSourceRecord(source_type=source_type)
    connection = Mock()
    cursor = connection.cursor.return_value
    cursor.description = [
        ("ID", FIELD_TYPE.LONGLONG, None, 20, 20, 0, False),
        ("amount", FIELD_TYPE.NEWDECIMAL, None, 12, 12, 2, True),
        ("qty", FIELD_TYPE.NEWDECIMAL, None, 12, 12, 0, True),
        ("work_date", FIELD_TYPE.DATE, None, 10, 10, 0, True),
        ("clock_in", FIELD_TYPE.TIME, None, 8, 8, 0, True),
        ("data", FIELD_TYPE.JSON, None, None, None, None, True),
        ("unknown", FIELD_TYPE.NULL, None, None, None, None, True),
    ]
    cursor.fetchmany.side_effect = [[(1, None, None, None, None, None, None)], []]
    monkeypatch.setattr(actions.SourceConnection, "from_record", lambda record: record)
    connect = AsyncMock(return_value=connection)
    monkeypatch.setattr(actions.MySQLProtocolAdapter, "_connect", connect)
    query = "SELECT id AS ID, amount, qty, work_date, clock_in, data, NULL AS unknown FROM t"
    types: dict[str, str] = {}
    rows = asyncio.run(read_rows(record, query, preview_rows=101, column_types=types))
    assert len(rows) == 1 and rows[0]["ID"] == 1 and rows[0]["unknown"] is None
    assert types == {
        "ID": "integer",
        "amount": "float",
        "qty": "integer",
        "work_date": "timestamp",
        "clock_in": "string",
        "data": "json",
    }
    connect.assert_awaited_once()
    cursor.execute.assert_called_once_with(
        f"SELECT * FROM (\n{query}\n) AS agentos_preview LIMIT 101", None
    )
    cursor.close.assert_called_once()
    connection.close.assert_called_once()


@pytest.mark.parametrize("failure", ["open", "execute", "close"])
def test_mysql_cursor_failure_always_closes_connection(
    monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    connection = Mock()
    cursor = connection.cursor.return_value
    cursor.description = [("id",)]
    cursor.fetchmany.return_value = []
    failures = {"open": connection.cursor, "execute": cursor.execute, "close": cursor.close}
    failures[failure].side_effect = RuntimeError(failure)
    monkeypatch.setattr(actions.SourceConnection, "from_record", lambda record: record)
    connect = AsyncMock(return_value=connection)
    monkeypatch.setattr(actions.MySQLProtocolAdapter, "_connect", connect)
    with pytest.raises(RuntimeError, match=failure):
        _batches("SELECT id FROM t", source_type="starrocks")
    connection.close.assert_called_once()
    if failure != "open":
        cursor.close.assert_called_once()


@pytest.mark.parametrize("source_type", ["mysql", "starrocks"])
@pytest.mark.parametrize("phase", ["connect", "open", "execute", "fetch", "fetch_error", "close"])
def test_mysql_cancellation_waits_for_driver_before_cleanup(
    monkeypatch: pytest.MonkeyPatch, source_type: str, phase: str
) -> None:
    source = actions.SourceConnection(
        source_type=source_type,
        host="db.invalid",
        port=3306,
        database_name="warehouse",
        username="reader",
        password="",
        ssl_config={},
        extra_config={},
    )
    connect = Mock()
    monkeypatch.setattr(pymysql, "connect", connect)
    connection = connect.return_value
    cursor = connection.cursor.return_value
    cursor.description = [("id",)]
    cursor.fetchmany.return_value = []
    operations = {
        "connect": connect,
        "open": connection.cursor,
        "execute": cursor.execute,
        "fetch": cursor.fetchmany,
        "fetch_error": cursor.fetchmany,
        "close": cursor.close,
    }

    async def run() -> None:
        loop = asyncio.get_running_loop()
        blocked = asyncio.Event()
        release = threading.Event()

        def pause(*args: object, **kwargs: object) -> object:
            loop.call_soon_threadsafe(blocked.set)
            assert release.wait(timeout=5)
            if phase == "fetch_error":
                raise RuntimeError("读取中断")
            return DEFAULT

        operations[phase].side_effect = pause
        async with aclosing(read_batches(source, "SELECT id FROM t")) as batches:
            task = asyncio.create_task(anext(batches))
            try:
                await asyncio.wait_for(blocked.wait(), timeout=3)
                for _ in range(2):
                    task.cancel()
                    await asyncio.sleep(0)
                    assert not task.done()
                    if phase != "close":
                        cursor.close.assert_not_called()
                    connection.close.assert_not_called()
            finally:
                release.set()
            with pytest.raises(asyncio.CancelledError) as cancelled:
                await task
            if phase == "fetch_error":
                assert isinstance(cancelled.value.__cause__, RuntimeError)

    asyncio.run(run())
    connection.close.assert_called_once()
    if phase == "connect":
        connection.cursor.assert_not_called()
    else:
        cursor.close.assert_called_once()


@pytest.fixture
def postgresql(monkeypatch: pytest.MonkeyPatch) -> DataSourceRecord:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")

    async def connect(self: actions.PostgreSQLAdapter) -> psycopg.AsyncConnection:
        options = url.translate_connect_args(username="user", database="dbname")
        options.update(url.query)
        options.update(connect_args(settings))
        return await psycopg.AsyncConnection.connect(autocommit=True, **options)

    monkeypatch.setattr(actions.SourceConnection, "from_record", lambda record: record)
    monkeypatch.setattr(actions.PostgreSQLAdapter, "_connect", connect)
    return DataSourceRecord(source_type="postgresql")


@pytest.mark.parametrize("empty", [False, True])
def test_postgresql_preview_types_follow_expressions_even_without_values(
    postgresql: DataSourceRecord, empty: bool
) -> None:
    query = (
        'SELECT 1 + 2 AS "编号", NULL::numeric(12, 2) AS amount, NULL::numeric(12, 0) AS qty, '
        "NULL::bool AS enabled, NULL::date AS work_date, NULL::time AS clock_in, "
        "NULL::timestamptz(3) AS updated_at, NULL::varchar(35) AS note, "
        "NULL::jsonb AS details, NULL::int[] AS ids"
    )
    if empty:
        query += " WHERE FALSE"
    types: dict[str, str] = {}
    rows = asyncio.run(read_rows(postgresql, query, preview_rows=101, column_types=types))
    assert len(rows) == (0 if empty else 1)
    assert types == {
        "编号": "integer",
        "amount": "float",
        "qty": "integer",
        "enabled": "boolean",
        "work_date": "timestamp",
        "clock_in": "string",
        "updated_at": "timestamp",
        "note": "string",
        "details": "json",
        "ids": "json",
    }


def test_postgresql_preview_then_incremental_from_last_id(postgresql: DataSourceRecord) -> None:
    statement = (
        'SELECT n AS "ID", n % 2 AS parity FROM generate_series(2000, 1, -1) n '
        "WHERE '员工' LIKE '%工%'"
    )
    preview = asyncio.run(read_rows(postgresql, statement + " ORDER BY n DESC", preview_rows=3))
    assert [row["ID"] for row in preview] == [2000, 1999, 1998]
    batches = _batches(statement, SourceCursor("ID", "integer", None, ("ID",)))
    assert [len(batch) for batch in batches] == [1000, 1000]
    assert [row["ID"] for batch in batches for row in batch] == list(range(1, 2001))
    for field_type in ("integer", "string"):
        later = _batches(statement, SourceCursor("ID", field_type, "1998", ("ID",)))
        assert later == [[{"ID": 1999, "parity": 1}, {"ID": 2000, "parity": 0}]]
    assert not _batches(statement, SourceCursor("ID", "integer", "2000", ("ID",)))


@pytest.mark.parametrize("inclusive", [False, True])
def test_postgresql_null_cursor_after_watermark_fails(
    postgresql: DataSourceRecord, inclusive: bool
) -> None:
    statement = "SELECT id FROM (VALUES (1), (NULL)) AS t(id)"
    with pytest.raises(AgentException, match="缺失或为空"):
        _batches(statement, SourceCursor("id", "integer", "99", (), inclusive=inclusive))


def test_postgresql_text_numeric_cursor_requires_explicit_cast(
    postgresql: DataSourceRecord,
) -> None:
    statement = "SELECT n::text AS code FROM generate_series(1, 10) n"
    with pytest.raises(AgentException, match="文本.*CAST.*BIGINT"):
        _batches(statement, SourceCursor("code", "integer", None, ()))
    cast = f"SELECT CAST(code AS BIGINT) AS code FROM ({statement}) AS t"
    assert _batches(cast, SourceCursor("code", "integer", "9", ())) == [[{"code": 10}]]


@pytest.mark.parametrize(
    ("field_type", "expression", "native"),
    [
        ("timestamp", "date '2026-12-24' + n", date),
        ("timestamp", "timestamp '2026-12-24' + n * interval '1 microsecond'", datetime),
        ("timestamp", "timestamptz '2026-12-24 00:00+08' + n * interval '1 second'", datetime),
        ("integer", "n::numeric(30, 0)", Decimal),
        ("float", "100000000000.000000000000000001::numeric * n", Decimal),
        ("float", "n::double precision / 10", float),
        ("string", "n * 10000000000000000::bigint", int),
    ],
)
def test_postgresql_preserves_native_cursor_order_and_precision(
    postgresql: DataSourceRecord, field_type: str, expression: str, native: type
) -> None:
    statement = f"SELECT {expression} AS code FROM generate_series(2, 1, -1) n"
    (batch,) = _batches(statement, SourceCursor("code", field_type, None, ()))
    first, second = batch
    value = first["code"]
    assert type(value) is native
    if isinstance(value, datetime):
        assert (value.utcoffset() is not None) == expression.startswith("timestamptz")
    assert value < second["code"]
    since = value.isoformat() if isinstance(value, date) else str(value)
    assert _batches(statement, SourceCursor("code", field_type, since, ())) == [[second]]


def test_postgresql_run_limit_keeps_high_integer_id_precision(postgresql: DataSourceRecord) -> None:
    statement = "SELECT n + 9007199254740992::bigint AS id FROM generate_series(10, 0, -1) n"
    cursor = SourceCursor("id", "integer", "9007199254740993", ("id",), max_rows_per_run=2)
    (batch,) = _batches(statement, cursor)
    assert [row["id"] for row in batch] == [
        9_007_199_254_740_994,
        9_007_199_254_740_995,
        9_007_199_254_740_996,
    ]


def test_postgresql_paging_across_equal_timestamps_and_composite_keys(
    postgresql: DataSourceRecord, monkeypatch: pytest.MonkeyPatch
) -> None:
    original_connect = actions.PostgreSQLAdapter._connect

    async def connect(self: actions.PostgreSQLAdapter) -> psycopg.AsyncConnection:
        connection = await original_connect(self)
        try:
            await connection.execute(
                "CREATE TEMP TABLE page_source AS SELECT "
                "timestamp '2026-12-24' + (n / 10) * interval '1 second' AS stamp, "
                "CASE WHEN n % 10 < 5 THEN '002' ELSE '11' END AS code, "
                "9007199254740992::bigint + n % 5 AS id, n "
                "FROM generate_series(209, 0, -1) n"
            )
            return connection
        except BaseException:
            await connection.close()
            raise

    monkeypatch.setattr(actions.PostgreSQLAdapter, "_connect", connect)
    query = "SELECT stamp, code, id, n FROM pg_temp.page_source LIMIT 100"
    since = None
    after = None
    numbers: list[int] = []
    for expected in ([100, 4], [100, 4], [4]):
        cursor = SourceCursor(
            column="stamp",
            field_type="timestamp",
            since=since,
            primary_key=("code", "stamp", "id"),
            inclusive=True,
            max_rows_per_run=103,
            after_key=after,
            primary_key_types=("string", "timestamp", "integer"),
        )
        batches = _batches(query, cursor)
        assert [len(batch) for batch in batches] == expected
        page = [row for batch in batches for row in batch][:103]
        numbers.extend(row["n"] for row in page)
        last = page[-1]
        since = last["stamp"].isoformat()
        after = (last["code"], since, str(last["id"]))
    assert numbers == list(range(210))


@pytest.mark.parametrize("row", ["(NULL, 2)", "(1, NULL)"])
def test_postgresql_after_key_does_not_hide_null_cursor_or_key(
    postgresql: DataSourceRecord, row: str
) -> None:
    query = f"SELECT * FROM (VALUES (1, 1), {row}) AS t(stamp, id)"
    cursor = SourceCursor(
        "stamp", "integer", "1", ("id",), inclusive=True, max_rows_per_run=1, after_key=("1",)
    )
    with pytest.raises(AgentException, match="缺失或为空"):
        _batches(query, cursor)
