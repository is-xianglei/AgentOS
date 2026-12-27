"""有整体时限的生成任务。用量落库不占用模型的调用预算。"""

import asyncio
import logging
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import replace

from core.errors import safe_exception_info
from harness.app.ports import ModelSettings, ModelUsageRecorder
from harness.domain.model_usage import ModelCall

logger = logging.getLogger(__name__)


@asynccontextmanager
async def model_timeout(
    seconds: float | None,
) -> AsyncIterator[Callable[[ModelSettings], ModelSettings]]:
    """在业务时限内区分超时与取消，退出时按调用顺序写入已收到的计量值。"""
    pending: list[tuple[ModelUsageRecorder, ModelCall]] = []
    deadline = asyncio.timeout(seconds)

    def bind(settings: ModelSettings) -> ModelSettings:
        usage = settings.usage
        if usage is None:
            return settings

        async def collect(call: ModelCall) -> None:
            pending.append((usage.recorder, call))

        timed = replace(usage, deadline_expired=deadline.expired, recorder=collect)
        return replace(settings, usage=timed)

    try:
        async with deadline:
            yield bind
    finally:
        for record, call in pending:
            try:
                await record(call)
            except Exception as exc:
                logger.error(
                    "记录限时模型调用用量失败，调用 ID=%s",
                    call.id,
                    exc_info=safe_exception_info(exc),
                    extra={"model_call_id": str(call.id), "error_type": type(exc).__name__},
                )
