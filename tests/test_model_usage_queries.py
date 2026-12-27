"""用量查询的日期、翻页和个人接口边界。数据库统计口径另由 PostgreSQL 集成测试覆盖。"""

import asyncio
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from api.deps import get_current_active_user, get_current_workspace_id, get_db
from authorization.endpoints import required_permission
from core.errors import AgentException
from harness.domain.model_usage import ModelCall
from model_usage.api import get_model_usage, list_model_calls, router
from model_usage.repository import ModelUsageRepository
from model_usage.schemas import ModelUsageCallsQuery, ModelUsageQuery
from model_usage.service import ModelUsageService, _cursor, _window


@pytest.mark.parametrize(
    ("day", "hours"),
    [(date(2026, 3, 8), 23), (date(2026, 11, 1), 25)],
)
def test_local_day_duration(day: date, hours: int) -> None:
    query = ModelUsageQuery(start_date=day, end_date=day, timezone="America/New_York")
    window = _window(query)
    assert window.granularity == "hour"
    assert window.start.tzinfo is UTC
    assert window.end - window.start == timedelta(hours=hours)


def test_interval_uses_local_dates_and_intersects_drilldown() -> None:
    query = ModelUsageQuery(
        start_date=date(2026, 12, 31),
        end_date=date(2027, 1, 1),
        timezone="Asia/Shanghai",
        started_from=datetime(2026, 12, 1, tzinfo=UTC),
        started_before=datetime(2027, 1, 1, 5, tzinfo=UTC),
    )
    window = _window(query)
    assert window.granularity == "day"
    assert window.start == datetime(2026, 12, 30, 16, tzinfo=UTC)
    assert window.end == datetime(2027, 1, 1, 5, tzinfo=UTC)


@pytest.mark.parametrize(
    "changes",
    [
        {"timezone": "Not/AZone"},
        {"timezone": "../UTC"},
        {"end_date": date(2025, 12, 31)},
        {"end_date": date.max},
        {"started_from": datetime(2026, 1, 2, tzinfo=UTC)},
    ],
)
def test_invalid_window_rejected(changes: dict[str, object]) -> None:
    day = date(2026, 1, 1)
    query = ModelUsageQuery(start_date=day, end_date=day, timezone="UTC")
    with pytest.raises(AgentException) as error:
        _window(query.model_copy(update=changes))
    assert error.value.status_code == 400


@pytest.mark.parametrize("value", ["bad", "2026-01-01~bad", f"2026-01-01~{uuid7()}"])
def test_invalid_page_cursor_rejected(value: str) -> None:
    with pytest.raises(AgentException) as error:
        _cursor(value)
    assert error.value.status_code == 400


def test_naive_timestamp_is_not_a_drilldown_interval() -> None:
    params = {
        "start_date": "2026-01-01",
        "end_date": "2026-01-01",
        "timezone": "UTC",
        "started_before": "2026-01-01T12:00:00",
    }
    with pytest.raises(ValidationError):
        ModelUsageQuery.model_validate(params)


def test_personal_api_scope_cursor_and_private_fields(monkeypatch: pytest.MonkeyPatch) -> None:
    workspace_id, user_id = uuid7(), uuid7()
    started = datetime(2026, 11, 1, 5, 30, 1, 123456, tzinfo=UTC)
    call = ModelCall(
        id=uuid7(),
        logical_call_id=uuid7(),
        attempt_no=1,
        workspace_id=workspace_id,
        user_id=user_id,
        source="agent",
        scenario="agent",
        provider="openai",
        model="sample",
        is_streaming=True,
        started_at=started,
        finished_at=started + timedelta(seconds=1),
        duration_ms=1000,
        status="success",
        usage_status="partial",
        total_tokens=0,
        provider_usage={"output_tokens": 0},
        provider_request_id="private",
    )
    second = replace(call, id=uuid7())
    rows = AsyncMock(side_effect=[[second, call], [call]])
    monkeypatch.setattr(ModelUsageRepository, "list_calls", rows)
    app = FastAPI()
    app.include_router(router, prefix="/api/me/model-usage")
    app.dependency_overrides[get_current_active_user] = lambda: SimpleNamespace(id=user_id)
    app.dependency_overrides[get_current_workspace_id] = lambda: workspace_id
    app.dependency_overrides[get_db] = lambda: AsyncSession()
    for endpoint in (get_model_usage, list_model_calls):
        assert required_permission(endpoint.__module__, endpoint.__name__) is None

    path = "/api/me/model-usage/calls"
    params = {
        "start_date": "2026-11-01",
        "end_date": "2026-11-01",
        "timezone": "UTC",
        "limit": "1",
    }
    with TestClient(app) as client:
        for field in ("user_id", "workspace_id"):
            spoofed = {**params, field: str(uuid7())}
            assert client.get(path, params=spoofed).status_code == 422
        response = client.get(path, params=params)
        assert response.status_code == 200
        body = response.json()
        assert body["error"] is None
        (item,) = body["data"]["items"]
        assert item["id"] == str(second.id)
        assert item["total_tokens"] == 0 and item["input_tokens"] is None
        assert "provider_request_id" not in item and "provider_usage" not in item
        cursor = body["data"]["next_cursor"]
        assert _cursor(cursor) == (started, second.id)
        params["cursor"] = cursor
        page = client.get(path, params=params).json()["data"]
        assert page["next_cursor"] is None
        assert page["items"][0]["id"] == str(call.id)
    assert rows.await_count == 2
    assert rows.await_args is not None
    assert rows.await_args.args[:2] == (workspace_id, user_id)
    assert rows.await_args.args[-2:] == ((started, second.id), 2)


def test_invalid_cursor_precedes_read(monkeypatch: pytest.MonkeyPatch) -> None:
    query = ModelUsageCallsQuery(
        start_date=date(2026, 1, 1),
        end_date=date(2026, 1, 1),
        timezone="UTC",
        cursor="not-a-cursor",
    )
    rows = AsyncMock()
    monkeypatch.setattr(ModelUsageRepository, "list_calls", rows)
    service = ModelUsageService(AsyncSession())
    with pytest.raises(AgentException, match="游标"):
        asyncio.run(service.calls(uuid7(), uuid7(), query))
    rows.assert_not_awaited()
