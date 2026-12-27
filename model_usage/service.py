"""模型用量入账与当前成员的用量查询。"""

from datetime import UTC, datetime, time, timedelta
from typing import Literal
from uuid import UUID
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from harness.domain.model_usage import ModelCall
from model_usage.repository import ModelUsageRepository
from model_usage.schemas import (
    ModelCallResponse,
    ModelMetrics,
    ModelUsageCallsQuery,
    ModelUsageCallsResponse,
    ModelUsageQuery,
    ModelUsageResponse,
    SourceMetrics,
    TrendMetrics,
    UsageMetrics,
    UsageWindow,
)


def _window(query: ModelUsageQuery) -> UsageWindow:
    if query.end_date < query.start_date:
        raise AgentException.message("结束日期不能早于开始日期", status_code=400)
    try:
        zone = ZoneInfo(query.timezone)
    except (ZoneInfoNotFoundError, ValueError, OSError) as exc:
        raise AgentException.message("请指定有效的 IANA 时区", status_code=400) from exc
    # 在当地日期上先加一天再转 UTC，允许夏令时切换日只有 23 小时或有 25 小时。
    try:
        stop_date = query.end_date + timedelta(days=1)
        start = datetime.combine(query.start_date, time.min, zone).astimezone(UTC)
        end = datetime.combine(stop_date, time.min, zone).astimezone(UTC)
        if query.started_from is not None:
            start = max(start, query.started_from.astimezone(UTC))
        if query.started_before is not None:
            end = min(end, query.started_before.astimezone(UTC))
    except OverflowError as exc:
        raise AgentException.message("日期超出可查询范围", status_code=400) from exc
    if end <= start:
        raise AgentException.message("查询时间段与所选日期没有交集", status_code=400)
    return UsageWindow(
        start=start,
        end=end,
        zone=zone,
        granularity="hour" if query.start_date == query.end_date else "day",
    )


def _cursor(value: str) -> tuple[datetime, UUID]:
    try:
        timestamp, call_id = value.split("~")
        started_at = datetime.fromisoformat(timestamp)
        if started_at.tzinfo is None:
            raise ValueError("游标时间缺少时区")
        return started_at.astimezone(UTC), UUID(call_id)
    except (ValueError, OverflowError) as exc:
        raise AgentException.message("模型调用分页游标无效", status_code=400) from exc


class ModelUsageService:
    def __init__(self, db: AsyncSession) -> None:
        self.repository = ModelUsageRepository(db)

    async def record(self, call: ModelCall) -> None:
        """同一次 SDK 生成只接受首次入账，事务由采集方管理。"""
        await self.repository.insert(call)

    async def summary(
        self,
        workspace_id: UUID,
        user_id: UUID,
        query: ModelUsageQuery,
    ) -> ModelUsageResponse:
        window = _window(query)
        started_at = await self.repository.collection_started_at()
        coverage: Literal["none", "partial", "full"]
        if started_at is None or started_at >= window.end:
            coverage = "none"
        elif started_at > window.start:
            coverage = "partial"
        else:
            coverage = "full"

        rows = await self.repository.aggregate(workspace_id, user_id, query, window)
        models: list[ModelMetrics] = []
        sources: list[SourceMetrics] = []
        trend: list[TrendMetrics] = []
        # GROUPING SETS 的空分组即使没有匹配请求也会返回一条总计行。
        overview: UsageMetrics
        for row in rows:
            if row["bucket_start"] is not None:
                local_time = row["bucket_start"].astimezone(window.zone)
                trend.append(TrendMetrics.model_validate(dict(row, bucket_start=local_time)))
            elif row["model"] is not None:
                models.append(ModelMetrics.model_validate(row))
            elif row["source"] is not None:
                sources.append(SourceMetrics.model_validate(row))
            else:
                overview = UsageMetrics.model_validate(row)
        return ModelUsageResponse(
            collection_started_at=started_at,
            coverage=coverage,
            granularity=window.granularity,
            overview=overview,
            models=models,
            sources=sources,
            trend=trend,
        )

    async def calls(
        self,
        workspace_id: UUID,
        user_id: UUID,
        query: ModelUsageCallsQuery,
    ) -> ModelUsageCallsResponse:
        window = _window(query)
        cursor = _cursor(query.cursor) if query.cursor is not None else None
        rows = await self.repository.list_calls(
            workspace_id, user_id, query, window, cursor, query.limit + 1
        )
        items = [ModelCallResponse.model_validate(row) for row in rows[: query.limit]]
        next_cursor = None
        if len(rows) > query.limit:
            last = items[-1]
            next_cursor = f"{last.started_at.astimezone(UTC).isoformat()}~{last.id}"
        return ModelUsageCallsResponse(items=items, next_cursor=next_cursor)
