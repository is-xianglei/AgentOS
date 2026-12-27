"""外部数据库连接与只读查询动作。

动作层不接收 API 请求对象，只使用数据源不可变连接参数。正式流水线执行器可复用这些适配器。
"""

from __future__ import annotations

import asyncio
import json
import math
import ssl
import time
from collections.abc import AsyncGenerator, Callable, Sequence
from contextlib import aclosing, asynccontextmanager
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from functools import partial
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from core.errors import AgentException
from datasource.models import DataSourceRecord
from datasource.service import SourceConnection

if TYPE_CHECKING:
    from psycopg import Column
    from pymysql.connections import Connection as MySQLConnection
    from pymysql.cursors import Cursor
    from sqlglot import exp

SOURCE_CONNECT_TIMEOUT_SECONDS = 10
SOURCE_QUERY_TIMEOUT_SECONDS = 60
SOURCE_BATCH_ROWS = 1_000
SOURCE_BATCH_BYTES = 32 * 1024 * 1024


def validate_read_only_sql(statement: str, source_type: str) -> str:
    """限制为单条只读查询，参数值必须通过驱动绑定。"""
    query, _ = _parse_read_only_sql(statement, source_type)
    return query


def _parse_read_only_sql(statement: str, source_type: str) -> tuple[str, exp.Query]:
    query = statement.strip()
    if not query:
        raise AgentException.message("SQL 查询不能为空", status_code=400)
    try:
        import sqlglot
        from sqlglot import exp
    except ImportError as exc:
        raise AgentException.message("SQL 解析器未安装", status_code=503) from exc
    try:
        dialect = "postgres" if source_type == "postgresql" else "mysql"
        parsed = sqlglot.parse(query, read=dialect)
    except (sqlglot.ParseError, sqlglot.TokenError) as exc:
        raise AgentException.message("SQL 语法无效或解析器不可用", status_code=400) from exc
    statements = [item for item in parsed if item is not None]
    if len(statements) != 1 or not isinstance(statements[0], exp.Query):
        raise AgentException.message("只允许执行只读 SELECT 查询", status_code=400)
    write_nodes = (
        exp.Alter,
        exp.Command,
        exp.Copy,
        exp.Create,
        exp.Delete,
        exp.Drop,
        exp.Insert,
        exp.Into,
        exp.Merge,
        exp.Lock,
        exp.Update,
    )
    if any(isinstance(node, write_nodes) for node in statements[0].walk()):
        raise AgentException.message("SQL 不允许写入或锁定源库数据", status_code=400)
    return query.removesuffix(";").strip(), statements[0]


async def read_rows(
    record: DataSourceRecord,
    statement: str,
    parameters: Sequence[Any] = (),
    *,
    max_rows: int = 50_001,
    max_bytes: int = SOURCE_BATCH_BYTES,
    preview_rows: int | None = None,
    column_types: dict[str, str] | None = None,
) -> list[dict[str, Any]]:
    """预览在源端限量，可从同一游标回填查询输出列的建议类型。"""
    query = validate_read_only_sql(statement, record.source_type)
    if preview_rows is not None:
        if type(preview_rows) is not int or preview_rows <= 0:
            raise AgentException.message("预览行数必须是正整数", status_code=400)
        # 换行隔开末尾的单行注释，内层保留用户的排序、分页和筛选范围。
        query = f"SELECT * FROM (\n{query}\n) AS agentos_preview LIMIT {preview_rows}"
    rows: list[dict[str, Any]] = []
    total_bytes = 0
    adapter = adapter_for(SourceConnection.from_record(record))
    async with aclosing(adapter.query(query, parameters, column_types=column_types)) as source_rows:
        async for row in source_rows:
            rows.append(row)
            total_bytes += len(json.dumps(row, ensure_ascii=False, default=str).encode("utf-8"))
            if total_bytes > max_bytes:
                raise AgentException.message(
                    f"查询结果超过平台上限 {max_bytes // (1024 * 1024)} MiB，请在源端减少输出",
                    status_code=413,
                )
            if len(rows) >= max_rows:
                raise AgentException.message(
                    f"查询结果超过平台上限 {max_rows - 1:,} 行，请在源端增加筛选条件",
                    status_code=413,
                )
            if len(rows) == preview_rows:
                break
    return rows


@dataclass(frozen=True)
class SourceCursor:
    """列名均为原查询的输出名，水位由驱动按契约类型绑定。"""

    column: str
    field_type: str
    since: str | None
    primary_key: tuple[str, ...]
    inclusive: bool = False
    max_rows_per_run: int | None = None
    after_key: tuple[str, ...] | None = None
    primary_key_types: tuple[str, ...] = ()

    def ordered_columns(self) -> tuple[_CursorColumn, ...]:
        """分页主键按发布顺序排列，游标同时属于联合主键时只比较一次。"""
        limit = self.max_rows_per_run
        if limit is not None and (type(limit) is not int or not 0 < limit <= 2_147_483_647):
            raise AgentException.message("单次同步行数必须是有效的正整数", status_code=400)
        if self.field_type not in {"integer", "float", "timestamp", "string"}:
            raise AgentException.message("增量游标必须是文本、数值或时间", status_code=400)
        after = self.after_key if self.inclusive else None
        if after is not None and (
            self.since is None
            or not self.primary_key
            or len(after) != len(self.primary_key)
            or any(not isinstance(value, str) or not value.strip() for value in after)
        ):
            raise AgentException.message("增量续页缺少有效水位或完整主键", status_code=400)
        types = self.primary_key_types or ("string",) * len(self.primary_key)
        if len(types) != len(self.primary_key):
            raise AgentException.message("增量续页主键类型与列数不一致", status_code=400)
        columns = {self.column: _CursorColumn(self.column, self.field_type, self.since)}
        for index, key in enumerate(self.primary_key):
            if key not in columns:
                value = after[index] if after is not None else None
                columns[key] = _CursorColumn(key, types[index], value)
        return tuple(columns.values())


@dataclass(frozen=True)
class _CursorColumn:
    """参与水位过滤或续页的源列。"""

    column: str
    field_type: str
    since: str | None

    def check_value(self, value: object, source_type: str) -> None:
        """水位筛选和排序必须使用相同的源列类型，避免把文本顺序当作数值顺序。"""
        if value is None or (isinstance(value, str) and not value.strip()):
            raise AgentException.message(
                f"增量游标列「{self.column}」缺失或为空，请检查源查询。", status_code=400
            )
        if self.field_type == "string":
            return
        if self.field_type == "integer":
            # NUMERIC(p, 0) 会以 Decimal 返回，带小数位的文本无法作为整数水位续读。
            if type(value) is int:
                return
            if isinstance(value, Decimal) and value.as_tuple().exponent == 0:
                return
            expected = "整数"
            cast = "SIGNED" if source_type == "mysql" else "BIGINT"
        elif self.field_type == "float":
            if type(value) is int or (isinstance(value, float) and math.isfinite(value)):
                return
            if isinstance(value, Decimal) and value.is_finite():
                return
            expected = "有限数值"
            cast = "DECIMAL" if source_type == "postgresql" else "DECIMAL(精度, 小数位数)"
        elif self.field_type == "timestamp":
            if isinstance(value, date):
                return
            expected = "日期或时间戳"
            cast = "TIMESTAMP" if source_type == "postgresql" else "DATETIME"
        elif self.field_type == "boolean":
            if isinstance(value, bool) or (type(value) is int and value in (0, 1)):
                return
            expected = "布尔值"
            cast = "BOOLEAN" if source_type == "postgresql" else "SIGNED"
        else:
            raise AgentException.message("增量续页不支持该主键类型，请检查契约。", status_code=400)
        labels: dict[type[object], str] = {
            str: "文本",
            bool: "布尔值",
            int: "整数",
            float: "浮点数",
            Decimal: "十进制数",
            date: "日期",
            datetime: "时间戳",
        }
        actual = labels.get(type(value), type(value).__name__)
        raise AgentException.message(
            f"增量游标列「{self.column}」实际返回{actual}，契约要求{expected}。"
            f"请在源查询中使用 CAST(原列 AS {cast}) 并保留输出列名，或修改游标字段契约。",
            status_code=400,
        )

    def parameter(self) -> str | int | Decimal | datetime:
        try:
            if not self.since or not self.since.strip():
                raise ValueError("空水位")
            if self.field_type == "integer":
                return int(self.since.replace(",", ""))
            if self.field_type == "float":
                value = Decimal(self.since.replace(",", ""))
                if not value.is_finite():
                    raise ValueError("水位必须是有限数值")
                return value
            if self.field_type == "timestamp":
                return datetime.fromisoformat(self.since.strip().replace("/", "-"))
            if self.field_type == "boolean":
                if self.since.lower() not in {"true", "false", "1", "0"}:
                    raise ValueError("无效的布尔主键")
                return self.since.lower() in {"true", "1"}
            if self.field_type == "string":
                return self.since
            raise ValueError("主键类型不支持续页")
        except (ValueError, InvalidOperation) as exc:
            raise AgentException.message(
                "增量水位无效，请检查游标字段类型和上次同步的水位。", status_code=400
            ) from exc


def _incremental_range(query: str, parsed: exp.Query, dialect: str) -> tuple[str, int]:
    """仅将历史简单单表查询末尾的 LIMIT 100 视为预览批大小。"""
    import sqlglot
    from sqlglot import TokenType, exp

    top = parsed
    while isinstance(top, exp.Subquery) and not (top.args.get("limit") or top.args.get("offset")):
        top = top.this
    if not top.args.get("limit") and not top.args.get("offset"):
        return query, SOURCE_BATCH_ROWS

    allowed = {"expressions", "from_", "where", "limit"}
    excluded = (exp.Query, exp.AggFunc, exp.Window, exp.TableSample)
    source = parsed.args.get("from_")
    limit = parsed.args.get("limit")
    if (
        isinstance(parsed, exp.Select)
        and all(key in allowed or value is None for key, value in parsed.args.items())
        and source is not None
        and isinstance(source.this, exp.Table)
        and isinstance(source.this.this, exp.Identifier)
        and not any(isinstance(node, excluded) for node in parsed.walk() if node is not parsed)
        and isinstance(limit, exp.Limit)
        and limit.expression == exp.Literal.number(100)
    ):
        # 只移除已核实的尾部标记，避免重新生成整段 SQL 改变方言表达式或注释。
        tokens = sqlglot.tokenize(query, read=dialect)
        if tokens[-2].token_type == TokenType.LIMIT and tokens[-1].text == "100":
            return query[: tokens[-2].start].rstrip(), 100
    raise AgentException.message(
        "增量查询不能使用顶层 LIMIT、OFFSET 或 FETCH，请移除分页限制。"
        "如需保留业务范围，请将限量查询放入子查询。",
        status_code=400,
    )


def _page_filter(
    order: list[str], columns: tuple[_CursorColumn, ...], source_type: str
) -> tuple[str, tuple[Any, ...]]:
    """按 (游标, 主键...) 严格续页。MySQL 协议源展开等值前缀，兼容 StarRocks。"""
    values = tuple(column.parameter() for column in columns)
    if source_type == "postgresql":
        placeholders = ", ".join(["%s"] * len(order))
        return f"({', '.join(order)}) > ({placeholders})", values
    predicate = f"{order[-1]} > %s"
    for name in reversed(order[:-1]):
        predicate = f"{name} > %s OR ({name} = %s AND ({predicate}))"
    parameters: list[Any] = []
    for value in values[:-1]:
        parameters.extend((value, value))
    parameters.append(values[-1])
    return predicate, tuple(parameters)


def _incremental_sql(
    query: str,
    parsed: exp.Query,
    source_type: str,
    cursor: SourceCursor,
    columns: tuple[_CursorColumn, ...],
) -> tuple[str, tuple[Any, ...], int]:
    from sqlglot import exp

    dialect = "postgres" if source_type == "postgresql" else "mysql"
    query, batch_rows = _incremental_range(query, parsed, dialect)
    parameters: tuple[Any, ...] = ()
    order: list[str] = []
    for item in columns:
        column = item.column
        if not column.strip() or "\x00" in column:
            raise AgentException.message("增量游标列或主键列名无效", status_code=400)
        order.append(exp.to_identifier(column, quoted=True).sql(dialect=dialect))
    statement = f"SELECT * FROM (\n{query}\n) AS agentos_source"
    if cursor.since is not None:
        # 两种驱动在绑定参数时都解析百分号，原 SQL 中的 LIKE、取模及列名要原样传递。
        statement = statement.replace("%", "%%")
        order = [column.replace("%", "%%") for column in order]
        if cursor.inclusive and cursor.after_key is not None and len(order) > 1:
            predicate, parameters = _page_filter(order, columns, source_type)
            compared = order
        else:
            operator = ">=" if cursor.inclusive and cursor.after_key is None else ">"
            predicate = f"{order[0]} {operator} %s"
            parameters = (columns[0].parameter(),)
            compared = order[:1]
        # 普通比较会跳过 NULL，续页时也要让空水位和空主键触发校验，避免静默漏行。
        missing = " OR ".join(f"{column} IS NULL" for column in compared)
        statement += f" WHERE ({predicate} OR {missing})"
    statement += " ORDER BY " + ", ".join(order)
    if cursor.max_rows_per_run is not None:
        # 多读一行供任务执行器判断本轮是否尚未读完当前水位。
        statement += f" LIMIT {cursor.max_rows_per_run + 1}"
    return statement, parameters, batch_rows


async def read_batches(
    record: DataSourceRecord | SourceConnection,
    statement: str,
    *,
    cursor: SourceCursor | None = None,
) -> AsyncGenerator[list[dict[str, Any]]]:
    """一次只读查询按行数、字节数分批消费，避免翻页时跨快照重读或漏读。"""
    source_type = record.source_type
    query, parsed = _parse_read_only_sql(statement, source_type)
    parameters: tuple[Any, ...] = ()
    batch_rows = SOURCE_BATCH_ROWS
    remaining = None
    checks: tuple[_CursorColumn, ...] = ()
    if cursor is not None:
        columns = cursor.ordered_columns()
        query, parameters, batch_rows = _incremental_sql(
            query, parsed, source_type, cursor, columns
        )
        if cursor.max_rows_per_run is not None:
            remaining = cursor.max_rows_per_run + 1
        # 仅在分页会用到主键时检查其原生类型，避免下一次续读时才发现类型不匹配。
        checks = columns[:1]
        if cursor.inclusive and (remaining is not None or cursor.after_key is not None):
            checks = columns
    connection = (
        record if isinstance(record, SourceConnection) else SourceConnection.from_record(record)
    )
    adapter = adapter_for(connection)
    batch: list[dict[str, Any]] = []
    batch_bytes = 0
    async with aclosing(adapter.query(query, parameters)) as rows:
        async for row in rows:
            for item in checks:
                item.check_value(row.get(item.column), source_type)
            size = len(json.dumps(row, ensure_ascii=False, default=str).encode("utf-8"))
            if size > SOURCE_BATCH_BYTES:
                raise AgentException.message(
                    "查询结果单行超过批次大小上限，请在源端减少输出列。", status_code=413
                )
            if batch and batch_bytes + size > SOURCE_BATCH_BYTES:
                yield batch
                batch = []
                batch_bytes = 0
            batch.append(row)
            batch_bytes += size
            if remaining is not None:
                remaining -= 1
                if remaining == 0:
                    break
            if len(batch) >= batch_rows:
                yield batch
                batch = []
                batch_bytes = 0
        if batch:
            yield batch


def _row_mapping(columns: list[str], values: Sequence[Any]) -> dict[str, Any]:
    if len(set(columns)) != len(columns):
        raise AgentException.message(
            "查询结果包含重复列名，请为重复字段设置唯一别名", status_code=400
        )
    return dict(zip(columns, values, strict=True))


def _postgresql_column_type(column: Column) -> str | None:
    """使用 psycopg 已解析的结果类型，保留别名和表达式的语义。"""
    display = column.type_display
    if display.endswith("[]"):
        return "json"
    name = display.partition("(")[0]
    if name in {"int2", "int4", "int8"} or (name == "numeric" and column.scale == 0):
        return "integer"
    if name in {"numeric", "float4", "float8"}:
        return "float"
    if name == "bool":
        return "boolean"
    if name in {"date", "timestamp", "timestamptz"}:
        return "timestamp"
    if name in {"json", "jsonb"}:
        return "json"
    if name in {"text", "varchar", "char", "bpchar", "uuid", "time", "timetz"}:
        return "string"
    return None


def _mysql_column_type(column: Sequence[Any]) -> str | None:
    """MySQL 与 StarRocks 共用协议。TIME 不含日期，按文本展示。"""
    from pymysql.constants import FIELD_TYPE

    code = column[1]
    if code in (FIELD_TYPE.DECIMAL, FIELD_TYPE.NEWDECIMAL):
        return "integer" if column[5] == 0 else "float"
    if code in (
        FIELD_TYPE.TINY,
        FIELD_TYPE.SHORT,
        FIELD_TYPE.INT24,
        FIELD_TYPE.LONG,
        FIELD_TYPE.LONGLONG,
        FIELD_TYPE.YEAR,
    ):
        return "integer"
    if code in (FIELD_TYPE.FLOAT, FIELD_TYPE.DOUBLE):
        return "float"
    if code in (FIELD_TYPE.DATE, FIELD_TYPE.NEWDATE, FIELD_TYPE.TIMESTAMP, FIELD_TYPE.DATETIME):
        return "timestamp"
    if code == FIELD_TYPE.JSON:
        return "json"
    if code in (
        FIELD_TYPE.VARCHAR,
        FIELD_TYPE.VAR_STRING,
        FIELD_TYPE.STRING,
        FIELD_TYPE.TIME,
        FIELD_TYPE.ENUM,
        FIELD_TYPE.SET,
        FIELD_TYPE.BLOB,
        FIELD_TYPE.TINY_BLOB,
        FIELD_TYPE.MEDIUM_BLOB,
        FIELD_TYPE.LONG_BLOB,
    ):
        return "string"
    return None


def _metadata_query(source_type: str) -> str:
    if source_type == "postgresql":
        # 仍以 information_schema 的可见对象为准，按 schema 和表名定位注释所属的关系。
        comments = (
            "pg_catalog.obj_description(rel.oid, 'pg_class') AS table_comment, "
            "pg_catalog.col_description(rel.oid, c.ordinal_position) AS column_comment"
        )
        catalog_joins = (
            "LEFT JOIN pg_catalog.pg_namespace ns ON ns.nspname = c.table_schema "
            "LEFT JOIN pg_catalog.pg_class rel ON rel.relnamespace = ns.oid "
            "AND rel.relname = c.table_name "
        )
        database_filter = "c.table_catalog = %s"
    else:
        comments = "t.table_comment AS table_comment, c.column_comment AS column_comment"
        catalog_joins = ""
        database_filter = "c.table_schema = %s"
    return (
        "SELECT c.table_schema AS schema_name, c.table_name AS name, "
        "t.table_type AS kind, c.column_name AS column_name, c.data_type AS source_type, "
        f"(c.is_nullable = 'YES') AS nullable, {comments} "
        "FROM information_schema.columns c "
        "JOIN information_schema.tables t ON t.table_schema = c.table_schema "
        "AND t.table_name = c.table_name "
        f"{catalog_joins}"
        f"WHERE {database_filter} ORDER BY c.table_schema, c.table_name, c.ordinal_position"
    )


async def read_metadata(record: DataSourceRecord) -> list[dict[str, Any]]:
    """读取当前数据库的表、视图、列及其注释。"""
    adapter = adapter_for(SourceConnection.from_record(record))
    query = _metadata_query(record.source_type)
    rows: list[dict[str, Any]] = []
    async with aclosing(adapter.query(query, (record.database_name,))) as source_rows:
        async for row in source_rows:
            # 部分驱动会把系统视图的列标签转成大写，只统一结果键，保留实际表名和字段名。
            metadata = {key.lower(): value for key, value in row.items()}
            for key in ("name", "column_name"):
                name = metadata.get(key)
                if not isinstance(name, str) or not name.strip():
                    raise AgentException.message(
                        "数据源元数据缺少有效的表名或字段名", status_code=502
                    )
            for key in ("table_comment", "column_comment"):
                comment = metadata.get(key)
                if isinstance(comment, str):
                    metadata[key] = comment.strip() or None
            # MySQL 视图的 TABLE_COMMENT 默认是对象类型标记。
            if (
                record.source_type == "mysql"
                and metadata.get("kind") == "VIEW"
                and metadata.get("table_comment") == "VIEW"
            ):
                metadata["table_comment"] = None
            rows.append(metadata)
            if len(rows) > 10_000:
                raise AgentException.message(
                    "数据源元数据超过平台上限，请缩小数据库范围", status_code=413
                )
    return rows


class SQLSourceAdapter:
    """数据库只读适配器端口。"""

    def __init__(self, connection: SourceConnection):
        self.connection = connection

    async def test(self) -> int:
        raise NotImplementedError

    def query(
        self,
        statement: str,
        parameters: Sequence[Any] = (),
        *,
        column_types: dict[str, str] | None = None,
    ) -> AsyncGenerator[dict[str, Any]]:
        raise NotImplementedError


def adapter_for(connection: SourceConnection) -> SQLSourceAdapter:
    if connection.source_type == "postgresql":
        return PostgreSQLAdapter(connection)
    if connection.source_type in {"mysql", "starrocks"}:
        return MySQLProtocolAdapter(connection)
    raise AgentException.message(
        "不支持的数据源类型", {"source_type": connection.source_type}, status_code=400
    )


class PostgreSQLAdapter(SQLSourceAdapter):
    async def _connect(self) -> Any:
        try:
            import psycopg
        except ImportError as exc:
            raise AgentException.message("PostgreSQL 驱动未安装", status_code=503) from exc
        kwargs: dict[str, Any] = {
            "host": self.connection.host,
            "port": self.connection.port,
            "dbname": self.connection.database_name,
            "user": self.connection.username,
            "password": self.connection.password,
            "autocommit": True,
            "connect_timeout": SOURCE_CONNECT_TIMEOUT_SECONDS,
            "options": f"-c statement_timeout={SOURCE_QUERY_TIMEOUT_SECONDS * 1000}",
        }
        ca_file = self.connection.ssl_config.get("ca_file")
        if ca_file:
            kwargs["sslmode"] = "verify-full"
            kwargs["sslrootcert"] = ca_file
        else:
            kwargs["sslmode"] = "disable"
        return await psycopg.AsyncConnection.connect(**kwargs)

    async def test(self) -> int:
        started = time.monotonic()
        connection = await self._connect()
        try:
            async with connection.cursor() as cursor:
                await cursor.execute("SELECT 1")
                await cursor.fetchone()
        finally:
            await connection.close()
        return int((time.monotonic() - started) * 1000)

    async def query(
        self,
        statement: str,
        parameters: Sequence[Any] = (),
        *,
        column_types: dict[str, str] | None = None,
    ) -> AsyncGenerator[dict[str, Any]]:
        connection = await self._connect()
        try:
            await connection.execute("BEGIN READ ONLY")
            cursor_name = f"agentos_{uuid4().hex}"
            async with connection.cursor(name=cursor_name) as cursor:
                await cursor.execute(statement, parameters or None)
                description = cursor.description
                columns = [item.name for item in description]
                if column_types is not None:
                    for item in description:
                        if field_type := _postgresql_column_type(item):
                            column_types[item.name] = field_type
                while rows := await cursor.fetchmany(SOURCE_BATCH_ROWS):
                    for row in rows:
                        yield _row_mapping(columns, row)
        finally:
            try:
                if not connection.closed:
                    await connection.rollback()
            finally:
                await connection.close()


async def _mysql_call[T](
    operation: Callable[[], T], *, on_cancel: Callable[[T], None] | None = None
) -> T:
    """等待驱动线程退出后再传递取消，避免读写和关闭同一连接并发发生。"""
    worker = asyncio.get_running_loop().run_in_executor(None, operation)
    cancellation = None
    while not worker.done():
        try:
            # wait 被取消时不会取消底层 Future，重复取消也不能跳过资源清理。
            await asyncio.wait((worker,))
        except asyncio.CancelledError as exc:
            cancellation = exc
    if cancellation is None:
        return worker.result()
    try:
        result = worker.result()
        if on_cancel is not None:
            # 建连或打开游标期间取消，调用方还没有取得资源，必须在这里关闭。
            await _mysql_call(partial(on_cancel, result))
    except Exception as exc:
        raise cancellation from exc
    raise cancellation


class MySQLProtocolAdapter(SQLSourceAdapter):
    """MySQL 协议适配器，兼容 StarRocks FE 查询端口。"""

    async def _connect(self) -> MySQLConnection:
        try:
            import pymysql
        except ImportError as exc:
            raise AgentException.message(
                "MySQL 驱动未安装，请安装 PyMySQL", status_code=503
            ) from exc
        kwargs: dict[str, Any] = {
            "host": self.connection.host,
            "port": self.connection.port,
            "database": self.connection.database_name,
            "user": self.connection.username,
            "password": self.connection.password,
            "cursorclass": pymysql.cursors.SSCursor,
            "autocommit": True,
            "connect_timeout": SOURCE_CONNECT_TIMEOUT_SECONDS,
            "read_timeout": SOURCE_QUERY_TIMEOUT_SECONDS,
            "write_timeout": SOURCE_CONNECT_TIMEOUT_SECONDS,
        }
        ca_file = self.connection.ssl_config.get("ca_file")
        if ca_file:
            kwargs["ssl"] = ssl.create_default_context(cafile=ca_file)
        else:
            # 省略 ssl 参数时，PyMySQL 仍可能主动发起 TLS 握手。
            kwargs["ssl_disabled"] = True
        connect = partial(pymysql.connect, **kwargs)
        return await _mysql_call(connect, on_cancel=lambda connection: connection.close())

    @asynccontextmanager
    async def _cursor(self) -> AsyncGenerator[Cursor]:
        connection = await self._connect()
        try:
            cursor = await _mysql_call(connection.cursor, on_cancel=lambda item: item.close())
            try:
                yield cursor
            finally:
                await _mysql_call(cursor.close)
        finally:
            await _mysql_call(connection.close)

    async def test(self) -> int:
        started = time.monotonic()
        async with self._cursor() as cursor:
            await _mysql_call(partial(cursor.execute, "SELECT 1"))
        return int((time.monotonic() - started) * 1000)

    async def query(
        self,
        statement: str,
        parameters: Sequence[Any] = (),
        *,
        column_types: dict[str, str] | None = None,
    ) -> AsyncGenerator[dict[str, Any]]:
        async with self._cursor() as cursor:
            await _mysql_call(partial(cursor.execute, statement, parameters or None))
            columns = [item[0] for item in cursor.description]
            if column_types is not None:
                for item in cursor.description:
                    if field_type := _mysql_column_type(item):
                        column_types[item[0]] = field_type
            fetch = partial(cursor.fetchmany, SOURCE_BATCH_ROWS)
            while rows := await _mysql_call(fetch):
                for row in rows:
                    yield _row_mapping(columns, row)
