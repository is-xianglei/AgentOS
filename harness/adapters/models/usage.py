"""在 SDK 原始事件被适配之前采集用量。每个计量器只跟随一次生成请求。"""

import asyncio
import logging
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from time import monotonic
from types import TracebackType
from typing import Any, Literal, Self
from uuid import UUID, uuid7

import anthropic
import httpx
import httpx2
import openai

from core.errors import safe_exception_info
from harness.app.ports import ModelSettings, ModelTurnResult
from harness.domain.model_usage import ModelCall
from harness.domain.usage_counts import UsageCounts

logger = logging.getLogger(__name__)

_COUNTERS = (
    "input_tokens",
    "output_tokens",
    "total_tokens",
    "prompt_tokens",
    "completion_tokens",
    "cache_read_input_tokens",
    "cache_creation_input_tokens",
    "reasoning_tokens",
)
_DETAILS = {
    "cache_creation": ("ephemeral_5m_input_tokens", "ephemeral_1h_input_tokens"),
    "input_tokens_details": ("cached_tokens", "cache_write_tokens"),
    "output_tokens_details": ("reasoning_tokens",),
    "prompt_tokens_details": ("cached_tokens", "cache_write_tokens"),
    "completion_tokens_details": ("reasoning_tokens",),
}


def _identifier(value: object) -> str | None:
    """排除空值、控制字符和异常长的网关元数据。"""
    if isinstance(value, str) and value.isprintable() and 0 < len(value) <= 255:
        return value
    return None


def _merge_counts(target: dict[str, Any], source: dict[str, Any], keys: tuple[str, ...]) -> None:
    """累计快照覆盖已有计数。为多项求和预留 BIGINT 空间。"""
    for key in keys:
        count = source.get(key)
        if type(count) is int and 0 <= count <= 2**60:
            target[key] = count


class GenerationMeter:
    """记录请求的计时和允许保存的上游计数，退出作用域时仅写入一次。"""

    def __init__(
        self,
        settings: ModelSettings,
        provider: str,
        *,
        streaming: bool,
        logical_call_id: UUID | None = None,
        retry: int = 0,
    ) -> None:
        self.settings = settings
        self.provider = provider
        self.streaming = streaming
        self.id = uuid7()
        context = settings.usage
        self.logical_call_id = logical_call_id or (context and context.logical_call_id) or self.id
        self.attempt_no = (context.attempt_no if context else 1) + retry
        self.request_id: str | None = None
        self.response_model: str | None = None
        self.stop_reason: str | None = None
        self.error_type: str | None = None
        self.usage: dict[str, Any] = {}
        self._has_output = False
        self._terminal: float | None = None
        self._confirmed = False
        self._first_output: float | None = None
        self._first_text: float | None = None
        self._output_events = 0

    async def __aenter__(self) -> Self:
        self.started_at = datetime.now(UTC)
        self._start = monotonic()
        return self

    def _merge(self, usage: object, *, initial: bool = False) -> None:
        if not isinstance(usage, dict):
            return
        _merge_counts(self.usage, usage, _COUNTERS)
        for key, fields in _DETAILS.items():
            details = usage.get(key)
            if isinstance(details, dict):
                counters = self.usage.get(key, {})
                _merge_counts(counters, details, fields)
                if counters:
                    self.usage[key] = counters
        # Anthropic 首帧的输出只是初始值，缺少有效更新时不可计入已知总量。
        count = usage.get("output_tokens")
        if not initial and type(count) is int and count == self.usage.get("output_tokens"):
            self._has_output = True

    def _output(self, value: object, *, visible: bool = False) -> None:
        if self._terminal is not None or not isinstance(value, str) or not value:
            return
        self._output_events += 1
        if self._first_output is None:
            self._first_output = monotonic()
        if visible and self._first_text is None:
            self._first_text = self._first_output if self._output_events == 1 else monotonic()

    def observe_openai(self, event: dict[str, Any]) -> None:
        """只用真实增量计时，适配器从终局补齐的正文不产生首字。"""
        kind = event.get("type")
        if kind in ("response.output_text.delta", "response.refusal.delta"):
            self._output(event.get("delta"), visible=True)
        elif kind in (
            "response.reasoning_text.delta",
            "response.reasoning_summary_text.delta",
            "response.function_call_arguments.delta",
        ):
            self._output(event.get("delta"))
        elif kind == "response.output_item.added":
            item = event.get("item")
            if isinstance(item, dict) and item.get("type") == "function_call":
                self._output(item.get("name"))
        elif kind in (
            "response.created",
            "response.in_progress",
            "response.completed",
            "response.incomplete",
            "response.failed",
            "error",
        ):
            if kind not in ("response.created", "response.in_progress") and self._terminal is None:
                self._terminal = monotonic()
            response = event.get("response", event)
            if isinstance(response, dict):
                self._merge(response.get("usage"))
                self.response_model = _identifier(response.get("model")) or self.response_model
                details = response.get("incomplete_details")
                if isinstance(details, dict):
                    self.stop_reason = _identifier(details.get("reason"))

    def observe_anthropic(self, event: dict[str, Any]) -> None:
        """只消费原始 block 事件，忽略 SDK 派生的 text、thinking 等快照。"""
        kind = event.get("type")
        if kind == "message_start":
            message = event.get("message")
            if isinstance(message, dict):
                self.response_model = _identifier(message.get("model"))
                self._merge(message.get("usage"), initial=True)
        elif kind == "message_delta":
            self._merge(event.get("usage"))
            delta = event.get("delta")
            if isinstance(delta, dict):
                self.stop_reason = _identifier(delta.get("stop_reason")) or self.stop_reason
        elif kind == "message_stop":
            if self._terminal is None:
                self._terminal = monotonic()
        elif kind == "content_block_start":
            block = event.get("content_block")
            if isinstance(block, dict) and block.get("type") == "tool_use":
                self._output(block.get("name"))
        elif kind == "content_block_delta":
            delta = event.get("delta")
            if not isinstance(delta, dict):
                return
            if delta.get("type") == "text_delta":
                self._output(delta.get("text"), visible=True)
            elif delta.get("type") == "thinking_delta":
                self._output(delta.get("thinking"))
            elif delta.get("type") == "input_json_delta":
                self._output(delta.get("partial_json"))

    def confirm_stream_result(self, result: ModelTurnResult | None) -> None:
        """终局解析成功后，消费方关闭待发布的事件不能改变本次生成的结果。"""
        if result is not None:
            self._confirmed = self._terminal is not None
            self.stop_reason = result.stop_reason or self.stop_reason

    def observe_chat_parse_error(self, response: httpx2.Response) -> None:
        """结构化回复校验或过滤失败时，SDK 抛出的异常可能不附带原调用的用量。"""
        self._terminal = monotonic()
        try:
            body = response.json()
        except ValueError, RecursionError:
            # 不能用无效响应的二次解析错误覆盖原有 SDK 异常。
            return
        if not isinstance(body, dict):
            return
        self.response_model = _identifier(body.get("model"))
        self._merge(body.get("usage"))
        choices = body.get("choices")
        if isinstance(choices, list) and choices and isinstance(choices[0], dict):
            self.stop_reason = _identifier(choices[0].get("finish_reason"))

    def observe_response(self, response: Any) -> None:
        """非流式响应在业务校验前提取用量，跳过回复与工具参数。"""
        self._terminal = monotonic()
        self.response_model = _identifier(getattr(response, "model", None))
        self.request_id = _identifier(getattr(response, "_request_id", None)) or self.request_id
        self.stop_reason = _identifier(getattr(response, "stop_reason", None))
        usage = getattr(response, "usage", None)
        if usage is not None and not isinstance(usage, dict):
            # 个别兼容端点会夹带自定义对象，只读取已知字段，不序列化无关数据。
            source = usage
            usage = {key: getattr(source, key, None) for key in _COUNTERS}
            for key, fields in _DETAILS.items():
                detail = getattr(source, key, None)
                if isinstance(detail, dict):
                    usage[key] = detail
                elif detail is not None:
                    usage[key] = {field: getattr(detail, field, None) for field in fields}
        self._merge(usage)

    def _counts(self) -> UsageCounts:
        usage = self.usage
        includes_cache = self.provider == "openai"
        if includes_cache:
            # OpenAI 的流式路径使用 Responses，结构化路径使用 Chat Completions。
            input_key = "input_tokens" if self.streaming else "prompt_tokens"
            output_key = "output_tokens" if self.streaming else "completion_tokens"
            details = usage.get(f"{input_key}_details", {})
            read = details.get("cached_tokens")
            created = details.get("cache_write_tokens")
            output = usage.get(output_key)
            reasoning = usage.get(f"{output_key}_details", {}).get("reasoning_tokens")
        else:
            input_key = "input_tokens"
            read = usage.get("cache_read_input_tokens")
            created = usage.get("cache_creation_input_tokens")
            breakdown = usage.get("cache_creation", {})
            if created is None and len(breakdown) == 2:
                created = sum(breakdown.values())
            output = usage.get("output_tokens") if self._has_output else None
            reasoning = usage.get("reasoning_tokens")
        return UsageCounts.from_counts(
            input_count=usage.get(input_key),
            includes_cache=includes_cache,
            cache_read=read,
            cache_creation=created,
            output=output,
            reasoning=reasoning,
            reported_total=usage.get("total_tokens"),
        )

    def _result(
        self, exc: BaseException | None
    ) -> Literal["success", "failed", "timeout", "cancelled", "unknown"]:
        if exc is None:
            if self.error_type:
                return "failed"
            return "success" if self._terminal is not None else "unknown"
        if isinstance(exc, (asyncio.CancelledError, GeneratorExit)):
            if self._confirmed:
                return "success"
            context = self.settings.usage
            if (
                isinstance(exc, asyncio.CancelledError)
                and context is not None
                and context.deadline_expired is not None
                and context.deadline_expired()
            ):
                self.error_type = "TimeoutError"
                return "timeout"
            return "cancelled"

        self.error_type = type(exc).__name__
        self.request_id = _identifier(getattr(exc, "request_id", None)) or self.request_id
        body = getattr(exc, "body", None)
        if isinstance(body, dict) and "usage" in body:
            self._merge(body["usage"])
            self._terminal = monotonic()

        timeouts = (
            TimeoutError,
            httpx.TimeoutException,
            httpx2.TimeoutException,
            anthropic.APITimeoutError,
            openai.APITimeoutError,
        )
        return "timeout" if isinstance(exc, timeouts) else "failed"

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        context = self.settings.usage
        if context is None:
            return
        try:
            status = self._result(exc)
            counts = self._counts()
            usage_status: Literal["complete", "partial", "missing"]
            usage_status = "partial" if self.usage else "missing"
            if (
                self._terminal is not None
                and counts.input_tokens is not None
                and counts.output_tokens is not None
            ):
                usage_status = "complete"

            elapsed = (self._terminal if self._terminal is not None else monotonic()) - self._start
            duration_ms = round(elapsed * 1000)
            ttft_ms = first_text_ms = decode_ms = None
            if self._first_output is not None:
                ttft_ms = round((self._first_output - self._start) * 1000)
                if self._output_events >= 2 and self._terminal is not None:
                    decode_ms = duration_ms - ttft_ms
            if self._first_text is not None:
                first_text_ms = round((self._first_text - self._start) * 1000)

            call = ModelCall(
                **asdict(context.owner),
                **asdict(counts),
                id=self.id,
                logical_call_id=self.logical_call_id,
                attempt_no=self.attempt_no,
                provider=self.provider,
                provider_request_id=_identifier(self.request_id),
                model=self.settings.model_id,
                response_model=self.response_model,
                effort=self.settings.effort.value if self.settings.effort else None,
                is_streaming=self.streaming,
                provider_usage=self.usage or None,
                usage_status=usage_status,
                status=status,
                error_type=self.error_type,
                stop_reason=_identifier(self.stop_reason),
                started_at=self.started_at,
                finished_at=self.started_at + timedelta(seconds=elapsed),
                duration_ms=duration_ms,
                ttft_ms=ttft_ms,
                first_text_ms=first_text_ms,
                decode_duration_ms=decode_ms,
            )
            await context.recorder(call)
        except Exception as error:
            # 计量失败不能触发模型重试，也不能将上游响应或 SQL 参数带入日志。
            logger.error(
                "记录模型用量失败",
                exc_info=safe_exception_info(error),
                extra={"model_call_id": str(self.id), "error_type": type(error).__name__},
            )
