import asyncio
import ssl
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock

import psycopg
import pymysql
import pytest

from core.errors import AgentException
from datasource.actions import (
    PostgreSQLAdapter,
    SourceConnection,
    _row_mapping,
    adapter_for,
    validate_read_only_sql,
)
from datasource.schemas import _validate_ssl_config


@pytest.mark.parametrize(
    "query",
    [
        "SELECT 1",
        "WITH rows AS (SELECT 1 AS value) SELECT value FROM rows",
    ],
)
def test_validate_read_only_sql_accepts_queries(query: str) -> None:
    assert validate_read_only_sql(query, "postgresql").lower().startswith(("select", "with"))


@pytest.mark.parametrize(
    "query",
    [
        "DELETE FROM users",
        "SELECT * FROM users FOR UPDATE",
        "SELECT 1; SELECT 2",
        "WITH removed AS (DELETE FROM users RETURNING id) SELECT * FROM removed",
    ],
)
def test_validate_read_only_sql_rejects_writes_and_multi_statements(query: str) -> None:
    with pytest.raises(AgentException):
        validate_read_only_sql(query, "mysql")


def test_row_mapping_rejects_duplicate_column_names() -> None:
    with pytest.raises(AgentException):
        _row_mapping(["id", "id"], (1, 2))


def test_ssl_config_only_accepts_optional_ca_path() -> None:
    assert _validate_ssl_config({}) == {}
    assert _validate_ssl_config({"ca_file": "/etc/ssl/source-ca.pem"}) == {
        "ca_file": "/etc/ssl/source-ca.pem"
    }
    with pytest.raises(ValueError):
        _validate_ssl_config({"sslmode": "disable"})


def _source_connection(source_type: str, ssl_config: dict[str, str]) -> SourceConnection:
    ports = {"mysql": 3306, "starrocks": 9030, "postgresql": 5432}
    return SourceConnection(
        source_type=source_type,
        host="db.internal",
        port=ports[source_type],
        database_name="warehouse",
        username="reader",
        password="",
        ssl_config=ssl_config,
        extra_config={},
    )


@pytest.mark.parametrize("source_type", ["mysql", "starrocks"])
def test_mysql_protocol_disables_tls_without_ca(
    monkeypatch: pytest.MonkeyPatch,
    source_type: str,
) -> None:
    connect = Mock()
    monkeypatch.setattr(pymysql, "connect", connect)
    adapter = adapter_for(_source_connection(source_type, {}))

    asyncio.run(adapter.test())

    connect.assert_called_once()
    assert connect.call_args.kwargs["ssl_disabled"] is True
    assert "ssl" not in connect.call_args.kwargs


@pytest.mark.parametrize("source_type", ["mysql", "starrocks"])
def test_mysql_protocol_verifies_ca_without_plaintext_retry(
    monkeypatch: pytest.MonkeyPatch,
    source_type: str,
) -> None:
    ca_file = "/etc/ssl/source-ca.pem"
    context = ssl.create_default_context()
    create_context = Mock(return_value=context)
    monkeypatch.setattr(ssl, "create_default_context", create_context)
    connect = Mock(side_effect=pymysql.OperationalError(2003, "certificate verify failed"))
    monkeypatch.setattr(pymysql, "connect", connect)
    adapter = adapter_for(_source_connection(source_type, {"ca_file": ca_file}))

    with pytest.raises(pymysql.OperationalError, match="certificate verify failed"):
        asyncio.run(adapter.test())

    create_context.assert_called_once_with(cafile=ca_file)
    connect.assert_called_once()
    assert connect.call_args.kwargs["ssl"] is context
    assert not connect.call_args.kwargs.get("ssl_disabled")
    assert context.verify_mode == ssl.CERT_REQUIRED
    assert context.check_hostname is True


def test_postgresql_disables_tls_without_ca(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = MagicMock()
    connection.cursor.return_value.__aenter__.return_value = AsyncMock()
    connection.close = AsyncMock()
    connect = AsyncMock(return_value=connection)
    monkeypatch.setattr(psycopg.AsyncConnection, "connect", connect)
    adapter = adapter_for(_source_connection("postgresql", {}))

    asyncio.run(adapter.test())

    connect.assert_awaited_once()
    assert connect.call_args.kwargs["sslmode"] == "disable"
    assert "sslrootcert" not in connect.call_args.kwargs


def test_postgresql_verifies_ca_without_plaintext_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    ca_file = "/etc/ssl/source-ca.pem"
    connect = AsyncMock(side_effect=psycopg.OperationalError("certificate verify failed"))
    monkeypatch.setattr(psycopg.AsyncConnection, "connect", connect)
    adapter = adapter_for(_source_connection("postgresql", {"ca_file": ca_file}))

    with pytest.raises(psycopg.OperationalError, match="certificate verify failed"):
        asyncio.run(adapter.test())

    connect.assert_awaited_once()
    assert connect.call_args.kwargs["sslmode"] == "verify-full"
    assert connect.call_args.kwargs["sslrootcert"] == ca_file


def test_postgresql_query_uses_named_cursor_and_read_only_transaction(monkeypatch) -> None:
    async def run() -> None:
        cursor = FakePostgreSQLCursor([(1,), (2,)])
        connection = FakePostgreSQLConnection(cursor)
        adapter = PostgreSQLAdapter(
            SourceConnection(
                source_type="postgresql",
                host="db.internal",
                port=5432,
                database_name="warehouse",
                username="reader",
                password="password",
                ssl_config={},
                extra_config={},
            )
        )

        async def connect():
            return connection

        monkeypatch.setattr(adapter, "_connect", connect)
        rows = [
            row
            async for row in adapter.query("SELECT id FROM records", ())
        ]

        assert rows == [{"id": 1}, {"id": 2}]
        assert connection.statements == ["BEGIN READ ONLY"]
        assert cursor.name.startswith("agentos_")
        assert cursor.statement == "SELECT id FROM records"
        assert connection.rolled_back is True
        assert connection.closed is True

    asyncio.run(run())


def test_postgresql_query_rolls_back_and_closes_after_query_failure(monkeypatch) -> None:
    async def run() -> None:
        cursor = FakePostgreSQLCursor([], fail_execute=True)
        connection = FakePostgreSQLConnection(cursor)
        adapter = PostgreSQLAdapter(
            SourceConnection(
                source_type="postgresql",
                host="db.internal",
                port=5432,
                database_name="warehouse",
                username="reader",
                password="password",
                ssl_config={},
                extra_config={},
            )
        )

        async def connect():
            return connection

        monkeypatch.setattr(adapter, "_connect", connect)

        with pytest.raises(RuntimeError, match="query failed"):
            async for _ in adapter.query("SELECT id FROM records", ()):
                pass

        assert connection.rolled_back is True
        assert connection.closed is True

    asyncio.run(run())


class FakePostgreSQLCursor:
    def __init__(self, rows, *, fail_execute: bool = False) -> None:
        self.rows = list(rows)
        self.fail_execute = fail_execute
        self.description = [SimpleNamespace(name="id")]
        self.name = ""
        self.statement = ""

    async def __aenter__(self):
        return self

    async def __aexit__(self, exception_type, exception, traceback):
        return False

    async def execute(self, statement, parameters):
        self.statement = statement
        if self.fail_execute:
            raise RuntimeError("query failed")

    async def fetchmany(self, count):
        rows = self.rows[:count]
        self.rows = self.rows[count:]
        return rows


class FakePostgreSQLConnection:
    def __init__(self, cursor: FakePostgreSQLCursor) -> None:
        self.fake_cursor = cursor
        self.statements = []
        self.rolled_back = False
        self.closed = False

    async def execute(self, statement):
        self.statements.append(statement)

    def cursor(self, *, name: str):
        self.fake_cursor.name = name
        return self.fake_cursor

    async def rollback(self):
        self.rolled_back = True

    async def close(self):
        self.closed = True
