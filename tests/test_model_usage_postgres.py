"""在专用 PostgreSQL 库的独立事务内执行新迁移，不改变原有结构、数据或版本号。"""

import asyncio
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid7

import httpx
import httpx2
import pytest
import sqlalchemy as sa
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from fastapi import FastAPI
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from api.deps import get_current_active_user, get_current_workspace_id, get_db
from api.router import api_router
from core.config import settings
from database.engine import build_engine
from harness.adapters.models import openai_client, resolver
from harness.app.ports import ModelEventKind
from harness.bootstrap import default_harness
from harness.domain.context import Context
from harness.domain.model_usage import ModelCall
from model_service.service import ProviderEndpoint
from model_usage import actions
from model_usage.models import ModelCallRecord, ModelUsageStartRecord
from model_usage.schemas import ModelUsageCallsQuery, ModelUsageQuery
from model_usage.service import ModelUsageService


def _migrate(connection: sa.Connection, *, upgrade: bool) -> None:
    config = Config()
    config.set_main_option("script_location", str(Path(__file__).resolve().parents[1] / "alembic"))
    script = ScriptDirectory.from_config(config)
    revisions = ("0023_model_usage", "0026_workspace_model_policy")
    if not upgrade:
        revisions = tuple(reversed(revisions))
    with Operations.context(MigrationContext.configure(connection)):
        for revision_id in revisions:
            revision = script.get_revision(revision_id)
            assert revision is not None
            if upgrade:
                revision.module.upgrade()
            else:
                revision.module.downgrade()


async def _verify_stream_report(db: AsyncSession, monkeypatch: pytest.MonkeyPatch) -> None:
    """从模拟的供应商 SSE 走到实际个人路由，仅替换端点选择、上游传输和登录身份。"""
    workspace, user, turn = uuid7(), uuid7(), uuid7()
    endpoint = ProviderEndpoint(
        provider_id=uuid7(),
        workspace_id=workspace,
        provider="openai",
        provider_type="chat",
        base_url="https://model.invalid/v1",
        api_key="fake",
        model_name="sample",
        extra_config={},
    )
    monkeypatch.setattr(resolver, "select_model_endpoint", AsyncMock(return_value=endpoint))
    stream = (
        'data: {"type":"response.output_text.delta","delta":"private text"}\n\n'
        'data: {"type":"response.completed","response":{"output":[],"usage":'
        '{"input_tokens":100,"input_tokens_details":{"cached_tokens":70},"output_tokens":5}}}\n\n'
    )

    def respond(request: httpx2.Request) -> httpx2.Response:
        assert request.url.path == "/v1/responses"
        headers = {"content-type": "text/event-stream", "x-request-id": "private-id"}
        return httpx2.Response(200, headers=headers, content=stream.encode())

    http = httpx2.AsyncClient(transport=httpx2.MockTransport(respond))
    sdk = partial(openai_client.AsyncOpenAI, http_client=http)
    monkeypatch.setattr(openai_client, "AsyncOpenAI", sdk)
    models = default_harness().model_resolver()
    model = await models.resolve(db, workspace, user, "agent")
    context: Context[None] = Context(instruction=None, messages=())
    options = model.settings.for_usage("agent", session_id=uuid7(), turn_id=turn)
    start = datetime.now(UTC).date()
    events = [event async for event in model.client.stream(context, options)]
    assert events[-1].kind == ModelEventKind.TURN_RESULT
    assert events[-1].result and events[-1].result.text == "private text"
    end = datetime.now(UTC).date()
    app = FastAPI()
    app.include_router(api_router)
    app.dependency_overrides[get_current_active_user] = lambda: SimpleNamespace(id=user)
    app.dependency_overrides[get_current_workspace_id] = lambda: workspace
    app.dependency_overrides[get_db] = lambda: db
    params = {
        "start_date": str(start),
        "end_date": str(end),
        "timezone": "UTC",
        "turn_id": str(turn),
    }
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as api:
        report = await api.get("/api/me/model-usage", params=params)
        details = await api.get("/api/me/model-usage/calls", params=params)
    assert report.status_code == details.status_code == 200
    data = report.json()["data"]
    assert data["overview"]["requests"] == 1 and data["overview"]["total_tokens"] == 105
    assert data["models"][0]["cache_hit_rate"] == pytest.approx(0.7)
    assert data["sources"][0]["source"] == "agent" and data["trend"][0]["total_tokens"] == 105
    (item,) = details.json()["data"]["items"]
    assert item["model_provider_id"] == str(endpoint.provider_id)
    assert item["usage_status"] == "complete" and item["uncached_input_tokens"] == 30
    assert "private" not in report.text and "private" not in details.text
    row = (
        await db.scalars(sa.select(ModelCallRecord).where(ModelCallRecord.turn_id == turn))
    ).one()
    assert row.provider_request_id == "private-id"
    assert row.provider_usage == {
        "input_tokens": 100,
        "input_tokens_details": {"cached_tokens": 70},
        "output_tokens": 5,
    }


async def _verify_queries(db: AsyncSession, engine: AsyncEngine) -> None:
    service = ModelUsageService(db)
    workspace, user, turn = uuid7(), uuid7(), uuid7()
    # 同一当地日期的两个 01:30，UTC 偏移不同。
    start = datetime(2026, 11, 1, 5, 30, tzinfo=UTC)
    second_hour = start + timedelta(hours=1)
    await db.execute(sa.update(ModelUsageStartRecord).values(started_at=start - timedelta(days=1)))
    day = date(2026, 11, 1)
    query = ModelUsageQuery(start_date=day, end_date=day, timezone="America/New_York")
    initial = await service.summary(workspace, user, query)
    assert initial.coverage == "full" and initial.overview.requests == 0
    assert initial.overview.total_tokens is None and initial.models == []
    assert initial.overview.success_rate is None and initial.overview.cache_hit_rate is None

    first = ModelCall(
        id=uuid7(),
        logical_call_id=uuid7(),
        attempt_no=1,
        workspace_id=workspace,
        user_id=user,
        turn_id=turn,
        source="agent",
        scenario="agent",
        provider="openai",
        model="A",
        is_streaming=True,
        started_at=start,
        finished_at=start + timedelta(seconds=10),
        duration_ms=10000,
        ttft_ms=2000,
        first_text_ms=4000,
        decode_duration_ms=8000,
        status="success",
        usage_status="complete",
        provider_usage={"input_tokens": 1000, "input_tokens_details": {"cached_tokens": 700}},
        provider_request_id="upstream",
        input_tokens=1000,
        cache_read_tokens=700,
        uncached_input_tokens=300,
        output_tokens=500,
        reasoning_tokens=150,
        total_tokens=1500,
    )
    # 在另一条连接上模拟尚未提交的业务回合，业务回滚不撤销已写入的用量。
    async with engine.connect() as business:
        await business.execute(sa.text("CREATE TEMP TABLE usage_turn (id uuid PRIMARY KEY)"))
        await business.execute(sa.text("INSERT INTO pg_temp.usage_turn VALUES (:id)"), {"id": turn})
        await actions.record_model_call(first)
        await business.rollback()
        assert await business.scalar(sa.text("SELECT to_regclass('pg_temp.usage_turn')")) is None
    assert (
        await db.scalar(
            sa.select(ModelCallRecord.total_tokens).where(ModelCallRecord.id == first.id)
        )
        == 1500
    )
    await actions.record_model_call(replace(first, total_tokens=99999))
    second = replace(
        first,
        id=uuid7(),
        logical_call_id=uuid7(),
        started_at=second_hour,
        finished_at=second_hour + timedelta(seconds=2),
        duration_ms=2000,
        ttft_ms=1000,
        decode_duration_ms=1000,
        first_text_ms=None,
        output_tokens=100,
        reasoning_tokens=None,
        total_tokens=1100,
        cache_read_tokens=None,
        uncached_input_tokens=None,
        provider_usage={"input_tokens": 1000, "output_tokens": 100},
    )
    await service.record(second)
    failure = replace(
        first,
        id=uuid7(),
        logical_call_id=uuid7(),
        status="timeout",
        source="subagent",
        model="B",
        usage_status="missing",
        input_tokens=None,
        output_tokens=None,
        cache_read_tokens=None,
        uncached_input_tokens=None,
        reasoning_tokens=None,
        total_tokens=None,
        provider_usage=None,
        provider_request_id=None,
    )
    await service.record(failure)
    await service.record(replace(failure, id=uuid7(), status="cancelled"))
    for call in (
        replace(first, id=uuid7(), user_id=uuid7()),
        replace(first, id=uuid7(), workspace_id=uuid7()),
        replace(first, id=uuid7(), source="probe"),
        replace(first, id=uuid7(), started_at=datetime(2026, 11, 2, 5, tzinfo=UTC)),
    ):
        await service.record(call)
    deleted = replace(first, id=uuid7())
    await service.record(deleted)
    await db.execute(
        sa.update(ModelCallRecord).where(ModelCallRecord.id == deleted.id).values(is_deleted=True)
    )

    summary = await service.summary(workspace, user, query)
    metrics = summary.overview
    assert (metrics.requests, metrics.succeeded, metrics.timed_out, metrics.cancelled) == (
        4,
        2,
        1,
        1,
    )
    assert (metrics.complete, metrics.partial, metrics.missing) == (2, 0, 2)
    assert metrics.total_tokens == 2600 and metrics.reasoning_tokens == 150
    assert metrics.success_rate == pytest.approx(2 / 3)
    assert metrics.cache_hit_rate == pytest.approx(0.7) and metrics.cache_samples == 1
    assert metrics.throughput_tps == 50 and metrics.decode_tps == pytest.approx(600 / 9)
    assert metrics.p95_ttft_ms == 1950 and metrics.avg_first_text_ms == 4000
    assert metrics.ttft_samples == 2 and metrics.first_text_samples == 1
    assert len(summary.models) == len(summary.sources) == 2
    hours = [row.bucket_start.isoformat() for row in summary.trend if row.model == "A"]
    assert hours == ["2026-11-01T01:00:00-04:00", "2026-11-01T01:00:00-05:00"]
    assert sum(row.requests for row in summary.trend) == metrics.requests
    call_query = ModelUsageCallsQuery(**query.model_dump(exclude_none=True), limit=2, turn_id=turn)
    page = await service.calls(workspace, user, call_query)
    assert page.next_cursor and page.items[0].id == second.id
    next_query = call_query.model_copy(update={"cursor": page.next_cursor})
    last = await service.calls(workspace, user, next_query)
    assert last.next_cursor is None and len(last.items) == 2
    assert len({item.id for item in [*page.items, *last.items]}) == 4
    assert (
        "provider_usage" not in page.model_dump_json() and "upstream" not in last.model_dump_json()
    )
    filtered = query.model_copy(update={"source": "subagent", "model": "B", "status": "timeout"})
    assert (await service.summary(workspace, user, filtered)).overview.requests == 1
    month = query.model_copy(update={"start_date": date(2026, 10, 30)})
    assert (await service.summary(workspace, user, month)).coverage == "partial"
    old = month.model_copy(update={"end_date": date(2026, 10, 30)})
    assert (await service.summary(workspace, user, old)).coverage == "none"
    column = ModelCallRecord.provider_usage
    assert (
        await db.scalar(
            sa.select(sa.func.jsonb_typeof(column)).where(ModelCallRecord.id == first.id)
        )
        == "object"
    )
    assert await db.scalar(sa.select(column.is_(None)).where(ModelCallRecord.id == failure.id))


async def _verify_filtered_totals(db: AsyncSession) -> None:
    """同一回合跨周、跨月，筛选小计与跨页明细使用相同的个人范围和日期边界。"""
    workspace, user, session, turn = uuid7(), uuid7(), uuid7(), uuid7()
    # 上海时间 2027-02-01 周一零点。首个请求在上月发起、本月结束。
    midnight = datetime(2027, 1, 31, 16, tzinfo=UTC)
    first = ModelCall(
        id=uuid7(),
        logical_call_id=uuid7(),
        attempt_no=1,
        workspace_id=workspace,
        user_id=user,
        session_id=session,
        turn_id=turn,
        source="agent",
        scenario="agent",
        provider="openai",
        model="A",
        is_streaming=True,
        started_at=midnight - timedelta(milliseconds=500),
        finished_at=midnight + timedelta(milliseconds=500),
        duration_ms=1000,
        status="success",
        usage_status="complete",
        input_tokens=12000,
        cache_read_tokens=8000,
        output_tokens=600,
        total_tokens=12600,
    )
    # 其余请求的开始时间恰好相同，分页需按 ID 区分。
    final = replace(
        first,
        id=uuid7(),
        logical_call_id=uuid7(),
        started_at=midnight,
        finished_at=midnight + timedelta(seconds=1),
        input_tokens=14000,
        cache_read_tokens=10000,
        output_tokens=1000,
        total_tokens=15000,
    )
    retry = replace(
        final,
        id=uuid7(),
        logical_call_id=uuid7(),
        attempt_no=2,
        source="subagent",
        scenario="subagent",
        model="B",
        input_tokens=4000,
        cache_read_tokens=2000,
        output_tokens=400,
        total_tokens=4400,
    )
    timeout = replace(
        retry,
        id=uuid7(),
        attempt_no=1,
        status="timeout",
        usage_status="missing",
        input_tokens=None,
        cache_read_tokens=None,
        output_tokens=None,
        total_tokens=None,
    )
    service = ModelUsageService(db)
    for call in (
        first,
        final,
        retry,
        timeout,
        replace(final, id=uuid7(), logical_call_id=uuid7(), turn_id=uuid7()),
        replace(final, id=uuid7(), logical_call_id=uuid7(), session_id=uuid7(), turn_id=uuid7()),
        replace(retry, id=uuid7(), user_id=uuid7()),
        replace(retry, id=uuid7(), workspace_id=uuid7()),
        replace(retry, id=uuid7(), source="probe"),
    ):
        await service.record(call)

    app = FastAPI()
    app.include_router(api_router)
    app.dependency_overrides[get_current_active_user] = lambda: SimpleNamespace(id=user)
    app.dependency_overrides[get_current_workspace_id] = lambda: workspace
    app.dependency_overrides[get_db] = lambda: db
    params = {
        "start_date": "2027-01-31",
        "end_date": "2027-02-01",
        "timezone": "Asia/Shanghai",
        "session_id": str(session),
    }
    path = "/api/me/model-usage"
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as api:
        summary = (await api.get(path, params=params)).json()["data"]["overview"]
        assert (summary["requests"], summary["total_tokens"]) == (5, 47000)
        params["turn_id"] = str(turn)
        result = (await api.get(path, params=params)).json()["data"]
        overview = result["overview"]
        assert (overview["requests"], overview["total_tokens"]) == (4, 32000)
        assert overview["success_rate"] == 0.75 and overview["missing"] == 1
        assert overview["cache_hit_rate"] == pytest.approx(2 / 3)
        sources = {row["source"]: row["total_tokens"] for row in result["sources"]}
        assert sources == {"agent": 27600, "subagent": 4400}

        query = {**params, "limit": "2"}
        page = (await api.get(path + "/calls", params=query)).json()["data"]
        assert page["next_cursor"] and len(page["items"]) == 2
        query["cursor"] = page["next_cursor"]
        last = (await api.get(path + "/calls", params=query)).json()["data"]
        assert last["next_cursor"] is None and len(last["items"]) == 2
        items = page["items"] + last["items"]
        assert {row["id"] for row in items} == {str(c.id) for c in (first, final, retry, timeout)}
        assert sum(row["total_tokens"] or 0 for row in items) == overview["total_tokens"]

        for start, end, requests, total in (
            ("2027-01-01", "2027-01-31", 1, 12600),
            ("2027-02-01", "2027-02-07", 3, 19400),
        ):
            interval = {**params, "start_date": start, "end_date": end}
            data = (await api.get(path, params=interval)).json()["data"]["overview"]
            assert (data["requests"], data["total_tokens"]) == (requests, total)
        filtered = {**params, "model": "B", "source": "subagent", "status": "success"}
        data = (await api.get(path, params=filtered)).json()["data"]["overview"]
        assert (data["requests"], data["total_tokens"]) == (1, 4400)
        details = (await api.get(path + "/calls", params=filtered)).json()["data"]
        assert [item["id"] for item in details["items"]] == [str(retry.id)]


async def _run_postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    if not settings.test_database_url:
        pytest.skip("未配置 AGENTOS_TEST_DATABASE_URL")
    test = make_url(settings.test_database_url)
    main = make_url(settings.database_url or "")
    assert test.get_backend_name() == "postgresql"
    assert (test.host, test.port, test.database) != (main.host, main.port, main.database)
    config = settings.model_copy(update={"database_url": settings.test_database_url})
    engine = build_engine(config)
    schema = f"test_usage_{uuid7().hex}"
    try:
        async with engine.connect() as connection:
            await connection.execute(sa.schema.CreateSchema(schema))
            await connection.execution_options(
                schema_translate_map={"runtime": schema, "agent": schema}
            )
            await connection.run_sync(_migrate, upgrade=True)
            sessions = async_sessionmaker(connection, join_transaction_mode="create_savepoint")
            monkeypatch.setattr(actions, "AsyncSessionLocal", sessions)
            async with sessions() as db:
                await _verify_stream_report(db, monkeypatch)
            async with sessions() as db:
                await _verify_queries(db, engine)
            async with sessions() as db:
                await _verify_filtered_totals(db)
            await connection.run_sync(_migrate, upgrade=False)
            tables = await connection.run_sync(
                lambda conn: sa.inspect(conn).get_table_names(schema)
            )
            assert tables == []
            await connection.rollback()
    finally:
        await engine.dispose()


def test_model_usage_postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    asyncio.run(_run_postgres(monkeypatch))
