"""模型用量的持久化边界，生命周期独立于运行任务和请求事务。"""

import logging

from core.errors import safe_exception_info
from database.engine import AsyncSessionLocal
from harness.domain.model_usage import ModelCall
from model_usage.service import ModelUsageService

logger = logging.getLogger(__name__)


async def record_model_call(call: ModelCall) -> None:
    """生成完成后独立提交。写库失败不能覆盖原始生成结果或触发模型重试。"""
    try:
        async with AsyncSessionLocal.begin() as db:
            await ModelUsageService(db).record(call)
    except Exception as exc:
        logger.error(
            "记录模型用量失败，调用 ID=%s",
            call.id,
            exc_info=safe_exception_info(exc),
            extra={"model_call_id": str(call.id), "error_type": type(exc).__name__},
        )
