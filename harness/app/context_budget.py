"""对实际组装的单次模型输入做预算，主调用、压缩模型和手动预览共用。"""

import asyncio
import logging
from dataclasses import replace

from core.config import settings as app_settings
from core.context_usage import ContextBudget, compact_threshold
from core.errors import AgentException
from harness.app.ports import ModelSettings, ResolvedModel
from harness.domain.context import Context, estimate_context_input

logger = logging.getLogger(__name__)
_COUNT_TIMEOUT_SECONDS = 1.0


async def assess_context(
    context: Context[None],
    model: ResolvedModel,
    settings: ModelSettings,
    *,
    preview: bool = False,
    compare_measured: bool = False,
) -> ContextBudget:
    """查询本次实际模型的窗口，靠近压缩阈值或有图片时先尝试校准完整输入。"""
    capacity = None
    if model.fetch_capacity is not None:
        capacity = await model.fetch_capacity(settings.model_id)

    breakdown, has_images = estimate_context_input(context)
    budget = ContextBudget(
        capacity=capacity,
        breakdown=breakdown,
        has_images=has_images,
        # 独立注入客户端没有容量端口时，仍允许适配器在生成期间补充。
        capacity_checked=model.fetch_capacity is not None,
    )
    # 低于阈值的八成时，纯文本请求不等计数，随生成流异步校准。
    near_threshold = budget.input_tokens * 5 >= compact_threshold(capacity) * 4
    if model.count_input is None or not (has_images or near_threshold or compare_measured):
        return budget
    measured = None
    try:
        async with asyncio.timeout(_COUNT_TIMEOUT_SECONDS):
            measured = await model.count_input(context, settings)
    except Exception as exc:
        # 多模态预览不能给出缺少图片的估算，由调用方处理预览不可用。
        if preview and has_images:
            raise
        logger.debug(
            "输入计数暂不可用，沿用本地估算",
            extra={
                "model_id": settings.model_id,
                "error_type": type(exc).__name__,
                "status_code": getattr(exc, "status_code", None),
            },
        )
    if type(measured) is not int or measured <= 0:
        measured = None
    return replace(budget, measured_input_tokens=measured, count_attempted=True)


def fit_output(settings: ModelSettings, budget: ContextBudget) -> ModelSettings:
    """不改变端点默认值。只有已知容量允许收紧这一次请求的最大输出。"""
    if budget.capacity is None:
        return replace(settings, budget=budget)
    if budget.exhausted:
        details = {
            "model_id": settings.model_id,
            "capacity_tokens": budget.capacity.tokens,
            "input_tokens": budget.input_tokens,
            "is_estimated": budget.measured_input_tokens is None,
        }
        raise AgentException.message(
            "本次输入已占满模型上下文窗口，请减少输入或切换更大窗口的模型",
            details,
            status_code=422,
            error_code="context_window_exhausted",
        )
    limit = settings.max_tokens or app_settings.llm_default_max_tokens
    remaining = budget.capacity.tokens - budget.input_tokens
    return replace(settings, max_tokens=min(limit, remaining), budget=budget)
