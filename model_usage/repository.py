"""按用户和工作区查询模型调用，聚合与分页都在数据库内完成。"""

from dataclasses import asdict
from datetime import datetime
from decimal import Decimal
from uuid import UUID

from sqlalchemy import ColumnElement, DateTime, Float, RowMapping, and_, func, select, tuple_
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import defer

from harness.domain.model_usage import ModelCall
from model_usage.models import ModelCallRecord as Call
from model_usage.models import ModelUsageStartRecord
from model_usage.schemas import ModelUsageQuery, UsageWindow

type MetricColumn = ColumnElement[int] | ColumnElement[int | None] | ColumnElement[float | Decimal]


def _filters(
    workspace_id: UUID,
    user_id: UUID,
    query: ModelUsageQuery,
    window: UsageWindow,
) -> list[ColumnElement[bool]]:
    conditions = [
        Call.workspace_id == workspace_id,
        Call.user_id == user_id,
        Call.started_at >= window.start,
        Call.started_at < window.end,
        Call.source != "probe",
    ]
    for column, value in (
        (Call.provider, query.provider),
        (Call.model, query.model),
        (Call.source, query.source),
        (Call.status, query.status),
        (Call.session_id, query.session_id),
        (Call.turn_id, query.turn_id),
    ):
        if value is not None:
            conditions.append(column == value)
    return conditions


def _metrics() -> list[MetricColumn]:
    success = Call.status == "success"
    succeeded = func.count().filter(success)
    failed = func.count().filter(Call.status == "failed")
    timed_out = func.count().filter(Call.status == "timeout")
    # 只在已知命中数及其对应输入的同一批请求上计算比例，避免未知命中数稀释指标。
    cache = and_(
        Call.input_tokens > 0,
        Call.cache_read_tokens >= 0,
        Call.cache_read_tokens <= Call.input_tokens,
    )
    hit_rate = func.sum(Call.cache_read_tokens).filter(cache).cast(Float) / func.sum(
        Call.input_tokens
    ).filter(cache)
    measures: list[MetricColumn] = [
        func.count().label("requests"),
        succeeded.label("succeeded"),
        failed.label("failed"),
        timed_out.label("timed_out"),
        func.count().filter(Call.status == "cancelled").label("cancelled"),
        func.count().filter(Call.status == "unknown").label("unknown"),
        func.count().filter(Call.usage_status == "complete").label("complete"),
        func.count().filter(Call.usage_status == "partial").label("partial"),
        func.count().filter(Call.usage_status == "missing").label("missing"),
        (succeeded.cast(Float) / func.nullif(succeeded + failed + timed_out, 0)).label(
            "success_rate"
        ),
        func.sum(Call.total_tokens).label("total_tokens"),
        func.sum(Call.input_tokens).label("input_tokens"),
        func.sum(Call.output_tokens).label("output_tokens"),
        func.sum(Call.uncached_input_tokens).label("uncached_input_tokens"),
        func.sum(Call.cache_read_tokens).label("cache_read_tokens"),
        func.sum(Call.cache_creation_tokens).label("cache_creation_tokens"),
        func.sum(Call.reasoning_tokens).label("reasoning_tokens"),
        hit_rate.label("cache_hit_rate"),
        func.count().filter(cache).label("cache_samples"),
        func.count(Call.uncached_input_tokens).label("uncached_samples"),
        func.count(Call.reasoning_tokens).label("reasoning_samples"),
    ]
    # 各分组用同一套筛选条件。全局速度以时长加权，P95 直接基于原始样本。
    for name, duration in (("throughput", Call.duration_ms), ("decode", Call.decode_duration_ms)):
        valid = and_(success, Call.output_tokens.is_not(None), duration > 0)
        if name == "decode":
            valid = and_(valid, Call.is_streaming)
        output = func.sum(Call.output_tokens).filter(valid)
        elapsed = func.sum(duration).filter(valid)
        measures.append((output * 1000.0 / elapsed).label(f"{name}_tps"))
        measures.append(func.count().filter(valid).label(f"{name}_samples"))
    for name, latency in (("ttft", Call.ttft_ms), ("first_text", Call.first_text_ms)):
        valid = and_(success, Call.is_streaming, latency.is_not(None))
        p95 = func.percentile_cont(0.95).within_group(latency).filter(valid)
        measures.append(func.avg(latency).filter(valid).label(f"avg_{name}_ms"))
        measures.append(p95.label(f"p95_{name}_ms"))
        measures.append(func.count().filter(valid).label(f"{name}_samples"))
    return measures


class ModelUsageRepository:
    def __init__(self, db: AsyncSession) -> None:
        self.db = db

    async def insert(self, call: ModelCall) -> None:
        statement = (
            insert(Call).values(**asdict(call)).on_conflict_do_nothing(index_elements=[Call.id])
        )
        await self.db.execute(statement)

    async def collection_started_at(self) -> datetime | None:
        statement = select(func.min(ModelUsageStartRecord.started_at))
        return await self.db.scalar(statement)

    async def aggregate(
        self,
        workspace_id: UUID,
        user_id: UUID,
        query: ModelUsageQuery,
        window: UsageWindow,
    ) -> list[RowMapping]:
        # 使用带时区的分桶结果保留夏令时回拨的两个同名小时。四种分组共享同一查询快照。
        bucket = func.date_trunc(
            window.granularity, Call.started_at, query.timezone, type_=DateTime(timezone=True)
        )
        groups = func.grouping_sets(
            tuple_(),
            tuple_(Call.provider, Call.model),
            tuple_(Call.source),
            tuple_(bucket, Call.provider, Call.model),
        )
        statement = (
            select(
                Call.provider,
                Call.model,
                Call.source,
                bucket.label("bucket_start"),
                *_metrics(),
            )
            .where(*_filters(workspace_id, user_id, query, window))
            .group_by(groups)
            .order_by(
                bucket,
                func.sum(Call.total_tokens).desc().nulls_last(),
                Call.provider,
                Call.model,
                Call.source,
            )
        )
        rows = await self.db.execute(statement)
        return list(rows.mappings())

    async def list_calls(
        self,
        workspace_id: UUID,
        user_id: UUID,
        query: ModelUsageQuery,
        window: UsageWindow,
        cursor: tuple[datetime, UUID] | None,
        limit: int,
    ) -> list[Call]:
        statement = (
            select(Call)
            .options(defer(Call.provider_usage), defer(Call.provider_request_id))
            .where(*_filters(workspace_id, user_id, query, window))
        )
        if cursor is not None:
            statement = statement.where(tuple_(Call.started_at, Call.id) < cursor)
        statement = statement.order_by(Call.started_at.desc(), Call.id.desc()).limit(limit)
        return list(await self.db.scalars(statement))
