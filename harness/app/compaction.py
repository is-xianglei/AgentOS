"""对已微压缩的历史生成摘要，校验模型终局和实际收益。调用方负责按原基线提交快照。"""

import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from core.context_usage import ContextBudget, compact_threshold
from core.errors import AgentException
from harness.app.context_budget import assess_context, fit_output
from harness.app.ports import (
    ModelCallError,
    ModelClient,
    ModelEventKind,
    ModelTurnResult,
    ResolvedModel,
)
from harness.domain.context import Context
from harness.domain.messages import UserMessage
from harness.domain.prompts.compaction import COMPRESSED_MARKER, COMPRESSED_PREFIX
from harness.domain.roles.compactor import Compactor

type ContextPreparer = Callable[[Context[None]], Awaitable[Context[None]]]

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class CompactedHistory:
    """摘要消息保留本次已加载的图片。快照只写中立引用。"""

    message: UserMessage
    tokens_before: int
    tokens_after: int

    def rows(self) -> list[dict[str, Any]]:
        return [{"role": "user", "content": self.message.to_content()}]


class ContextCompaction:
    """同一执行中，每个历史水位最多尝试生成一次摘要，工具迭代只增长本轮输入。"""

    def __init__(
        self,
        llm: ModelClient | None = None,
        *,
        default_model: Callable[[], ResolvedModel] | None = None,
    ) -> None:
        self.model: ResolvedModel | None = None
        if llm is not None:
            self.model = ResolvedModel.from_client(llm)
        self._default_model = default_model
        self._compactor = Compactor()
        self._attempted_through: UUID | None = None

    async def maybe_compact(
        self,
        session_id: UUID,
        history: list[dict[str, Any]],
        through_message_id: UUID | None,
        *,
        budget: ContextBudget,
        prepare_context: ContextPreparer,
    ) -> CompactedHistory | None:
        """以完整请求判断是否压缩，只把本回合之前且尚未被快照覆盖的历史交给摘要模型。"""
        if not history or through_message_id is None or through_message_id == self._attempted_through:
            return None
        threshold = compact_threshold(budget.capacity)
        if budget.input_tokens <= threshold:
            return None
        self._attempted_through = through_message_id
        logger.info(
            "完整输入超过阈值，尝试压缩历史",
            extra={
                "session_id": session_id,
                "input_tokens": budget.input_tokens,
                "threshold": threshold,
            },
        )
        return await self.summarize(history, prepare_context=prepare_context, automatic=True)

    async def summarize(
        self,
        history: list[dict[str, Any]],
        *,
        prepare_context: ContextPreparer,
        automatic: bool = False,
    ) -> CompactedHistory | None:
        """手动与自动压缩共用终局校验和收益基线。没有缩短历史时不产生候选快照。"""
        context = await prepare_context(self._compactor.context(history))
        model = self._resolve_model()
        budget = await assess_context(context, model, model.settings)
        if budget.exhausted:
            if automatic:
                logger.warning(
                    "摘要请求超出压缩模型窗口，保留原历史",
                    extra={"model_id": model.settings.model_id, "input_tokens": budget.input_tokens},
                )
                return None
            raise AgentException.message(
                "历史超出压缩模型的上下文窗口，请配置更大窗口的压缩模型",
                status_code=422,
                error_code="compact_context_exhausted",
            )
        settings = fit_output(model.settings, budget)
        result: ModelTurnResult | None = None
        try:
            async for event in model.client.stream(context, settings):
                if event.kind is ModelEventKind.TURN_RESULT:
                    result = event.result
        except ModelCallError as exc:
            # 不记录上游响应正文，防止把原始历史和端点凭据带进日志或响应。
            logger.warning(
                "压缩模型调用失败，保留原历史",
                extra={
                    "model_id": settings.model_id,
                    "automatic": automatic,
                    "error_type": exc.sdk_error_type,
                    "status_code": exc.status_code,
                },
            )
            if automatic:
                return None
            raise AgentException.message(
                "压缩模型调用失败，请稍后重试", status_code=502, error_code="compact_model_failed",
            ) from exc

        reason = None
        summary = ""
        if result is None:
            reason = "模型流未产出终局结果"
        elif result.tool_calls or result.stop_reason not in {"stop", "end_turn"}:
            reason = "摘要被截断或模型未正常结束"
        else:
            # 旧快照只有英文标记。模型复述新旧标记时都不能把标记本身当成有效摘要。
            summary = result.text.strip().removeprefix(COMPRESSED_PREFIX.rstrip()).strip()
            summary = summary.removeprefix(COMPRESSED_MARKER).strip()
            if not summary:
                reason = "模型返回空摘要"
        if reason is not None:
            if automatic:
                logger.warning(
                    "自动压缩失败，保留原历史",
                    extra={"model_id": model.settings.model_id, "reason": reason},
                )
                return None
            raise AgentException.message(f"上下文压缩失败：{reason}", status_code=502)

        request = context.messages[0]
        assert isinstance(request, UserMessage)
        message = self._compactor.summary_message(summary, request.artifacts)
        tokens_before = self._compactor.estimate_tokens(history)
        rows = [{"role": "user", "content": message.to_content()}]
        tokens_after = self._compactor.estimate_tokens(rows)
        if tokens_after >= tokens_before:
            return None
        return CompactedHistory(message, tokens_before, tokens_after)

    def _resolve_model(self) -> ResolvedModel:
        if self.model is not None:
            return self.model
        if self._default_model is None:
            raise AgentException.message("自动压缩失败：未配置压缩模型")
        return self._default_model()
