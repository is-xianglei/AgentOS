"""在 AGENTOS_TEST_DATABASE_URL 的独立事务中验证十万条模型用量的查询和写入性能。"""

import argparse
import asyncio
import sys
from datetime import UTC, date, datetime, timedelta
from statistics import median, quantiles
from time import perf_counter
from typing import Any
from uuid import UUID, uuid7

import sqlalchemy as sa
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

from database.base import Base
from harness.domain.model_usage import ModelCall
from model_usage.models import ModelCallRecord, ModelUsageStartRecord
from model_usage.schemas import ModelUsageCallsQuery, ModelUsageQuery
from model_usage.service import ModelUsageService

_START = datetime(2026, 11, 1, tzinfo=UTC)
_WORKSPACE = UUID(int=1)
_USER = UUID(int=1)
_MONTH = ModelUsageQuery(start_date=_START.date(), end_date=date(2026, 11, 30), timezone="UTC")

# 两个工作区各有同一组五名用户。每人每区一万次请求，每一百次为一个会话，每四次为一轮。
_SEED = """
    INSERT INTO {schema}.model_calls (
        id, logical_call_id, attempt_no, workspace_id, user_id, session_id, turn_id,
        source, scenario, provider, model, is_streaming, started_at, finished_at,
        duration_ms, ttft_ms, first_text_ms, decode_duration_ms, status, usage_status,
        input_tokens, cache_read_tokens, uncached_input_tokens, output_tokens, total_tokens,
        provider_usage
    )
    SELECT id, id, 1,
        lpad(to_hex(1 + n % 10 / 5), 32, '0')::uuid,
        lpad(to_hex(1 + n % 5), 32, '0')::uuid,
        lpad(to_hex(1 + n % 10 + n / 1000 * 10), 32, '0')::uuid,
        lpad(to_hex(1 + n % 10 + n / 40 * 10), 32, '0')::uuid,
        source, source, 'openai', 'model-' || j % 4, true, started,
        started + interval '2 seconds', 2000, 100 + j % 500, 300 + j % 500, 1900 - j % 500,
        CASE WHEN j % 23 = 0 THEN 'failed' ELSE 'success' END, 'complete',
        1000, 400, 600, 100, 1100,
        jsonb_build_object('input_tokens', 1000, 'output_tokens', 100,
                           'input_tokens_details', jsonb_build_object('cached_tokens', 400))
    FROM (
        SELECT n, n / 10 AS j, gen_random_uuid() AS id,
            (ARRAY['agent', 'subagent', 'compact'])[1 + n / 10 % 3] AS source,
            :start + n * interval '25.92 seconds' AS started
        FROM generate_series(0, 99999) AS n
    ) AS calls
"""


def _plan_summary(plan: dict[str, Any]) -> str:
    nodes = [plan]
    parts = []
    while nodes:
        node = nodes.pop()
        nodes.extend(node.get("Plans", []))
        if "Scan" in node["Node Type"]:
            scan = node["Node Type"]
            if "Index Name" in node:
                scan += f" {node['Index Name']}"
            parts.append(
                f"{scan} 返回 {node['Actual Rows']} 行，"
                f"过滤 {node.get('Rows Removed by Filter', 0)} 行"
            )
    parts.append(f"临时写入 {plan['Temp Written Blocks']} 块")
    return "，".join(parts)


async def _measure(
    conn: AsyncConnection,
    service: ModelUsageService,
    name: str,
    query: ModelUsageQuery,
    expected: int,
    samples: int,
) -> None:
    # 用预热时实际发送的 SQL 和参数生成执行计划，保留自动软删除过滤和游标条件。
    captured: list[tuple[str, Any]] = []

    def capture(
        connection: sa.Connection,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: sa.ExecutionContext,
        executemany: bool,
    ) -> None:
        if statement.startswith("SELECT") and "model_calls" in statement:
            captured.append((statement, parameters))

    async def execute() -> None:
        if isinstance(query, ModelUsageCallsQuery):
            page = await service.calls(_WORKSPACE, _USER, query)
            count = len(page.items)
            if (page.next_cursor is None) != (query.cursor is not None):
                raise SystemExit(f"{name}游标异常")
        else:
            report = await service.summary(_WORKSPACE, _USER, query)
            count = report.overview.requests
            if report.overview.total_tokens != expected * 1100:
                raise SystemExit(f"{name}合成用量总数不符")
        if count != expected:
            raise SystemExit(f"{name}预期 {expected} 条，实际 {count} 条")

    sa.event.listen(conn.sync_connection, "before_cursor_execute", capture)
    try:
        await execute()
    finally:
        sa.event.remove(conn.sync_connection, "before_cursor_execute", capture)
    timings = []
    for _ in range(samples):
        start = perf_counter()
        await execute()
        timings.append((perf_counter() - start) * 1000)

    sql, parameters = captured[-1]
    result = await conn.exec_driver_sql(
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, parameters
    )
    plan = result.scalar_one()[0]["Plan"]
    p95 = quantiles(timings, n=100, method="inclusive")[94]
    sys.stdout.write(
        f"{name} {expected} 条，中位 {median(timings):.2f} ms，P95 {p95:.2f} ms，"
        f"{_plan_summary(plan)}。\n"
    )


async def _profile(conn: AsyncConnection, db: AsyncSession, samples: int) -> None:
    service = ModelUsageService(db)
    day = _MONTH.model_copy(update={"end_date": _START.date()})
    week = _MONTH.model_copy(
        update={"start_date": date(2026, 11, 2), "end_date": date(2026, 11, 8)}
    )
    session = _MONTH.model_copy(update={"session_id": UUID(int=1)})
    turn = _MONTH.model_copy(update={"turn_id": UUID(int=1)})
    first = ModelUsageCallsQuery(**_MONTH.model_dump(), limit=20)
    # 取最早四十条的前一页游标，再对整月查询末页，不把生成游标的耗时计入末页。
    before = _START + timedelta(days=30) * 40 / 10000
    page = await service.calls(
        _WORKSPACE, _USER, first.model_copy(update={"started_before": before})
    )
    if not page.next_cursor:
        raise SystemExit("未取得末页游标")
    last = first.model_copy(update={"cursor": page.next_cursor})
    for name, query, count in (
        ("单日", day, 334),
        ("自然周", week, 2333),
        ("自然月", _MONTH, 10000),
        ("会话", session, 100),
        ("单轮", turn, 4),
        ("明细首页", first, 20),
        ("明细末页", last, 20),
    ):
        await _measure(conn, service, name, query, count, samples)

    timings = []
    for index in range(samples + 1):
        call = ModelCall(
            id=uuid7(),
            logical_call_id=uuid7(),
            attempt_no=1,
            workspace_id=_WORKSPACE,
            user_id=_USER,
            session_id=uuid7(),
            turn_id=uuid7(),
            source="agent",
            scenario="agent",
            provider="openai",
            model="model-0",
            is_streaming=True,
            started_at=_START,
            finished_at=_START + timedelta(seconds=2),
            duration_ms=2000,
            status="success",
            usage_status="complete",
            input_tokens=1000,
            output_tokens=100,
            total_tokens=1100,
            provider_usage={"input_tokens": 1000, "output_tokens": 100},
        )
        start = perf_counter()
        await service.record(call)
        if index > 0:
            timings.append((perf_counter() - start) * 1000)
    rows = await db.scalar(sa.select(sa.func.count()).select_from(ModelCallRecord))
    if rows != 100000 + samples + 1:
        raise SystemExit("写入数量不符")
    p95 = quantiles(timings, n=100, method="inclusive")[94]
    sys.stdout.write(f"单条写入（不含提交）中位 {median(timings):.2f} ms，P95 {p95:.2f} ms。\n")


async def _run(samples: int) -> int:
    from core.config import settings
    from database.engine import build_engine

    if not settings.test_database_url:
        sys.stderr.write("未配置 AGENTOS_TEST_DATABASE_URL，未执行。\n")
        return 1
    test = make_url(settings.test_database_url)
    main = make_url(settings.database_url or "")
    if (
        test.get_backend_name() != "postgresql"
        or not test.database
        or (test.host, test.port or 5432, test.database)
        == (main.host, main.port or 5432, main.database)
    ):
        sys.stderr.write("请使用独立的 PostgreSQL 专用测试库，未执行。\n")
        return 1
    config = settings.model_copy(update={"database_url": settings.test_database_url})
    engine = build_engine(config)
    schema = f"test_usage_{uuid7().hex}"
    try:
        async with engine.connect() as conn:
            try:
                await conn.execute(sa.schema.CreateSchema(schema))
                await conn.execution_options(schema_translate_map={"runtime": schema})
                tables = [
                    Base.metadata.tables["runtime.model_usage_start"],
                    Base.metadata.tables["runtime.model_calls"],
                ]
                await conn.run_sync(Base.metadata.create_all, tables=tables, checkfirst=False)
                await conn.execute(sa.insert(ModelUsageStartRecord).values(id=1, started_at=_START))
                await conn.execute(sa.text(_SEED.format(schema=schema)), {"start": _START})
                await conn.exec_driver_sql(f"ANALYZE {schema}.model_calls")
                sys.stdout.write(f"合成 100000 条，每项预热 1 次，串行测量 {samples} 次。\n")
                async with AsyncSession(conn, join_transaction_mode="create_savepoint") as db:
                    await _profile(conn, db, samples)
            finally:
                await conn.rollback()
            if await conn.scalar(sa.select(sa.func.to_regnamespace(schema))):
                raise SystemExit("隔离 schema 未回滚")
            sys.stdout.write("已确认专用测试库的隔离 schema 回滚。\n")
    finally:
        await engine.dispose()
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=int, default=20, help="每项测量次数，默认 20")
    args = parser.parse_args()
    if args.samples < 2:
        parser.error("每项至少测量两次")
    try:
        return asyncio.run(_run(args.samples))
    except Exception as exc:  # noqa: BLE001
        # SQL 参数和驱动异常可能包含敏感数据，命令行仅报告异常类别和 SQLSTATE。
        code = getattr(getattr(exc, "orig", None), "sqlstate", None)
        sys.stderr.write(
            f"AGENTOS_TEST_DATABASE_URL 性能验证失败（{type(exc).__name__}，SQLSTATE {code}）。\n"
        )
        return 1


if __name__ == "__main__":
    sys.exit(main())
