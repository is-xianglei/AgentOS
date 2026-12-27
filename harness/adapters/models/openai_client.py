"""OpenAI 客户端实现:中立消息出站编码、Responses 流式适配与结构化输出。"""

import base64
import json
from collections.abc import AsyncGenerator, Sequence
from contextlib import aclosing
from dataclasses import dataclass, field
from functools import partial
from math import isfinite
from typing import Any, cast

from openai import NOT_GIVEN, APIConnectionError, APIStatusError, AsyncOpenAI, OpenAIError
from openai.types.chat import ChatCompletionMessageParam
from pydantic import BaseModel

from core.config import settings as app_settings
from core.context_usage import ContextMeasurement
from core.errors import AgentException
from core.events import BlockType, ToolInfo, Usage
from harness.adapters.models.context_capacity import ModelCapacityReader
from harness.adapters.models.context_usage import (
    CountEndpointUnsupported,
    MeasureContext,
    RequestBody,
    count_with_capability_cache,
    stream_with_measurements,
)
from harness.adapters.models.reasoning import ReasoningLevels, resolve_level
from harness.adapters.models.usage import GenerationMeter
from harness.app.ports import (
    STRUCTURED_DEFAULT_MAX_TOKENS,
    Effort,
    ModelCallError,
    ModelClient,
    ModelConnectionError,
    ModelEventKind,
    ModelOutputLimitError,
    ModelSettings,
    ModelStatusError,
    ModelStreamEvent,
    ModelToolArgumentsError,
    ModelTurnResult,
)
from harness.domain.context import Context, PromptBlock, ToolSpec
from harness.domain.messages import (
    AssistantMessage,
    Message,
    TextBlock,
    ThinkingBlock,
    ToolCall,
    ToolResult,
    UserMessage,
)
from harness.domain.prompts.artifacts import DOCUMENT_ATTACHMENT, IMAGE_ATTACHMENT

# OpenAI 的 role="tool" 消息没有 is_error 字段(Anthropic 的 tool_result 有)。
# 该信号不能静默丢弃——否则模型分不清工具返回的是结果还是失败原因,故编成
# 内容前缀显式下发。前缀刻意用方括号中文标记而非裸 "error:",避免与工具自身
# 输出的 "error: ..." 文本(如 subagent 的权限拒绝语)混淆。
_TOOL_ERROR_PREFIX = "[工具执行失败] "
_MISSING_TOOL_ARGUMENTS = object()


def _encode_tool_calls(blocks: Sequence[ToolCall]) -> list[dict[str, Any]]:
    """把中立工具调用块编成 OpenAI 的 tool_calls 数组。

    OpenAI 的入参是 JSON 字符串(Anthropic 是原生对象),故此处需序列化。
    """
    return [
        {
            "id": block.id,
            "type": "function",
            "function": {
                "name": block.tool_name,
                "arguments": json.dumps(block.arguments, ensure_ascii=False),
            },
        }
        for block in blocks
    ]


def _encode_tool_result(tool_result: ToolResult) -> dict[str, Any]:
    """把中立工具结果编成 OpenAI 独立的 role="tool" 消息。

    与 Anthropic 的结构性差异:OpenAI 每个工具结果是一条独立消息并以
    tool_call_id 与调用配对,不合并、也不塞进 user 消息。
    """
    content = tool_result.content
    if tool_result.is_error:
        content = f"{_TOOL_ERROR_PREFIX}{content}"
    return {
        "role": "tool",
        "tool_call_id": tool_result.tool_call_id,
        "content": content,
    }


def _to_model_error(exc: OpenAIError) -> ModelCallError:
    """把 OpenAI SDK 异常转成中立异常,消息与 SDK 类名原样保留。

    OpenAI 异常与 Anthropic 的没有继承关系,不在此转换就会让调用方的分类全部落空。
    APITimeoutError 是 APIConnectionError 的子类,一并归为连接失败;流中途的错误事件
    是不带状态码的裸 APIError,与 LengthFinishReasonError 等其余异常一样归入 ModelCallError。
    APIResponseValidationError 带 status_code 但不是状态错误,原样带上供诊断展示。
    """
    sdk_error_type = type(exc).__name__
    if isinstance(exc, APIConnectionError):
        return ModelConnectionError(str(exc), sdk_error_type=sdk_error_type)
    if isinstance(exc, APIStatusError):
        return ModelStatusError(
            str(exc), sdk_error_type=sdk_error_type, status_code=exc.status_code
        )
    return ModelCallError(
        str(exc),
        sdk_error_type=sdk_error_type,
        status_code=getattr(exc, "status_code", None),
    )


def _map_usage(usage: dict[str, Any]) -> Usage | None:
    """把 OpenAI Responses 的 usage 字段映射成中立 Usage。"""
    details = usage.get("input_tokens_details")
    cached = details.get("cached_tokens") if isinstance(details, dict) else None
    return Usage.from_counts(
        input_tokens=usage.get("input_tokens"),
        output_tokens=usage.get("output_tokens"),
        cache_read_input_tokens=cached,
    )


def _parse_tool_json_number(number: str) -> float:
    """拒绝非标准常量和超出浮点范围的值，避免无穷值进入消息持久化。"""
    value = float(number)
    if not isfinite(value):
        raise ValueError("工具参数中的 JSON 数值超出有效范围")
    return value


def _normalize_tool_argument_value(value: Any) -> Any:
    """校验兼容层直接返回的对象，并复制为中立 JSON 值。"""
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        if not isfinite(value):
            raise ValueError("工具参数中的 JSON 数值超出有效范围")
        return value
    if isinstance(value, list):
        return [_normalize_tool_argument_value(item) for item in value]
    if isinstance(value, dict):
        normalized: dict[str, Any] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise TypeError("工具参数对象的键必须是字符串")
            normalized[key] = _normalize_tool_argument_value(item)
        return normalized
    raise TypeError(f"工具参数包含不支持的 JSON 类型: {type(value).__name__}")


@dataclass
class _PendingToolCall:
    """Responses 流中正在累积的工具调用状态。"""

    output_index: int
    ref: int
    tool_id: str
    tool_name: str
    initial_arguments: object = _MISSING_TOOL_ARGUMENTS
    delta_arguments: list[str] = field(default_factory=list)
    invalid_delta: bool = False
    arguments_done: object = _MISSING_TOOL_ARGUMENTS
    output_item_arguments: object = _MISSING_TOOL_ARGUMENTS
    terminal_arguments: object = _MISSING_TOOL_ARGUMENTS
    status: str | None = None


@dataclass
class _PendingThinking:
    """Responses 流中正在累积的 reasoning 项。"""

    output_index: int
    ref: int
    item_id: str | None = None
    encrypted_content: str | None = None
    parts: list[str] = field(default_factory=list)
    opened: bool = False


class _OpenAIResponsesAdapter:
    """把 OpenAI Responses 事件适配成中立 ModelStreamEvent 序列(模块私有)。

    生命周期为单次 stream() 调用:流开始时创建,结束即弃。
    block_ref 按块首次出现的顺序分配,保证思考、文本和工具块引用互不冲突。
    Responses 的终局事件携带完整 response 和 usage,工具参数在 function_call_arguments
    事件中累积,流耗尽后统一产出 TOOL_USE 与 TURN_RESULT。
    """

    def __init__(
        self, *, reasoning_source: str, no_argument_tools: frozenset[str] = frozenset(),
    ) -> None:
        self._reasoning_source = reasoning_source
        self._no_argument_tools = no_argument_tools
        self._thinking: dict[int, _PendingThinking] = {}
        self._text_open = False
        self._text_parts: list[str] = []
        self._text_ref: int | None = None
        self._tool_calls: dict[int, _PendingToolCall] = {}
        self._next_block_ref = 0
        self._usage: Usage | None = None
        self._stop_reason: str | None = None
        self._finished = False
        self._finished_tool_calls: list[ToolCall] = []

    def adapt(self, event: dict[str, Any]) -> list[ModelStreamEvent]:
        """适配单个 Responses 事件为零或多个中立事件。"""
        event_type = event.get("type")
        if event_type == "response.output_item.added":
            return self._on_output_item_added(event)
        if event_type == "response.output_item.done":
            return self._on_output_item_done(event)
        if event_type == "response.function_call_arguments.delta":
            return self._on_tool_arguments_delta(event)
        if event_type == "response.function_call_arguments.done":
            return self._on_tool_arguments_done(event)
        if event_type in {
            "response.reasoning_text.delta",
            "response.reasoning_summary_text.delta",
        }:
            return self._on_thinking_delta(event)
        if event_type in {
            "response.reasoning_text.done",
            "response.reasoning_summary_text.done",
        }:
            return self._on_thinking_done(event)
        if event_type == "response.output_text.delta":
            return self._on_text_delta(event.get("delta"))
        if event_type == "response.refusal.delta":
            return self._on_text_delta(event.get("delta"))
        if event_type in {"response.output_text.done", "response.refusal.done"}:
            return self._on_text_done(event.get("text") or event.get("refusal"))
        if event_type == "response.completed":
            return self._on_terminal(event.get("response") or {}, incomplete=False)
        if event_type == "response.incomplete":
            return self._on_terminal(event.get("response") or {}, incomplete=True)
        if event_type == "response.failed":
            self._raise_response_failure(event.get("response") or {})
        if event_type == "error":
            self._raise_response_failure(event)
        return []

    def finalize(self) -> list[ModelStreamEvent]:
        """流耗尽后产出 TURN_RESULT 终结事件。"""
        if not self._finished:
            return []
        thinking = [
            ThinkingBlock(
                text="".join(pending.parts),
                signature=pending.item_id,
                redacted_data=pending.encrypted_content,
                source=self._reasoning_source,
            )
            for _, pending in sorted(self._thinking.items())
            if pending.parts or pending.item_id or pending.encrypted_content
        ]
        result = ModelTurnResult(
            text="".join(self._text_parts),
            tool_calls=self._finished_tool_calls,
            thinking=thinking,
            usage=self._usage,
            stop_reason=self._stop_reason,
        )
        return [ModelStreamEvent(kind=ModelEventKind.TURN_RESULT, result=result)]

    def _register_thinking(
        self,
        output_index: Any,
        item_id: Any = None,
    ) -> _PendingThinking:
        """登记 Responses reasoning 项并保留其顺序标识。"""
        if type(output_index) is not int:
            output_index = len(self._thinking)
        pending = self._thinking.get(output_index)
        if pending is None:
            pending = _PendingThinking(
                output_index=output_index,
                ref=self._next_block_ref,
            )
            self._next_block_ref += 1
            self._thinking[output_index] = pending
        if isinstance(item_id, str) and item_id:
            if pending.item_id is not None and pending.item_id != item_id:
                raise AgentException.message(
                    "Responses reasoning 项 ID 不一致",
                    {"output_index": output_index, "item_id": item_id},
                )
            pending.item_id = item_id
        return pending

    def _on_thinking_delta(self, event: dict[str, Any]) -> list[ModelStreamEvent]:
        """处理思考增量:首个非空增量开块,空串与非字符串视为噪声。"""
        content = event.get("delta")
        if not isinstance(content, str) or not content:
            return []
        pending = self._register_thinking(event.get("output_index"), event.get("item_id"))
        events: list[ModelStreamEvent] = []
        if not pending.opened:
            pending.opened = True
            events.append(
                ModelStreamEvent(
                    kind=ModelEventKind.BLOCK_START,
                    block_ref=pending.ref,
                    block_type=BlockType.THINKING,
                )
            )
        pending.parts.append(content)
        events.append(
            ModelStreamEvent(
                kind=ModelEventKind.THINKING_DELTA,
                block_ref=pending.ref,
                text=content,
            )
        )
        return events

    def _on_thinking_done(self, event: dict[str, Any]) -> list[ModelStreamEvent]:
        """在 provider 只发 done 事件时补收完整思考文本。"""
        content = event.get("text")
        if not isinstance(content, str):
            return []
        pending = self._register_thinking(event.get("output_index"), event.get("item_id"))
        if pending.parts:
            return []
        return self._on_thinking_delta(event | {"delta": content})

    def _close_thinking(self) -> list[ModelStreamEvent]:
        """收束思考块。"""
        events: list[ModelStreamEvent] = []
        for _, pending in sorted(self._thinking.items()):
            if pending.opened:
                pending.opened = False
                events.append(
                    ModelStreamEvent(kind=ModelEventKind.BLOCK_STOP, block_ref=pending.ref)
                )
        return events

    def _on_text_delta(self, content: Any) -> list[ModelStreamEvent]:
        """处理文本增量:首个非空增量开块,空串与非字符串视为噪声。"""
        if not isinstance(content, str) or not content:
            return []
        events = self._close_thinking()
        if not self._text_open:
            self._text_open = True
            self._text_ref = self._next_block_ref
            self._next_block_ref += 1
            events.append(
                ModelStreamEvent(
                    kind=ModelEventKind.BLOCK_START,
                    block_ref=self._text_ref,
                    block_type=BlockType.TEXT,
                )
            )
        self._text_parts.append(content)
        events.append(
            ModelStreamEvent(kind=ModelEventKind.TEXT_DELTA, block_ref=self._text_ref, text=content)
        )
        return events

    def _on_text_done(self, content: Any) -> list[ModelStreamEvent]:
        """在 provider 只发 done 事件时补收完整文本。"""
        if self._text_parts or not isinstance(content, str):
            return []
        return self._on_text_delta(content)

    def _on_output_item_added(self, event: dict[str, Any]) -> list[ModelStreamEvent]:
        """登记工具块并在工具开始生成时开块。"""
        item = event.get("item") or {}
        if item.get("type") == "reasoning":
            thinking = self._register_thinking(event.get("output_index"), item.get("id"))
            self._remember_thinking_encrypted_content(
                thinking,
                item.get("encrypted_content"),
            )
            return []
        if item.get("type") != "function_call":
            return []
        pending, created = self._register_tool_call(item, event.get("output_index"))
        if not created:
            return []
        pending.initial_arguments = item.get("arguments", _MISSING_TOOL_ARGUMENTS)
        return [
            ModelStreamEvent(
                kind=ModelEventKind.BLOCK_START,
                block_ref=pending.ref,
                block_type=BlockType.TOOL_USE,
            )
        ]

    def _on_output_item_done(self, event: dict[str, Any]) -> list[ModelStreamEvent]:
        """接收完整工具项,兼容只发 item done 而未发 arguments done 的端点。"""
        item = event.get("item") or {}
        if item.get("type") != "function_call":
            return []
        pending, created = self._register_tool_call(item, event.get("output_index"))
        pending.output_item_arguments = item.get("arguments", _MISSING_TOOL_ARGUMENTS)
        status = item.get("status")
        if isinstance(status, str):
            pending.status = status
        if not created:
            return []
        return [
            ModelStreamEvent(
                kind=ModelEventKind.BLOCK_START,
                block_ref=pending.ref,
                block_type=BlockType.TOOL_USE,
            )
        ]

    def _register_tool_call(
        self,
        item: dict[str, Any],
        output_index: Any,
    ) -> tuple[_PendingToolCall, bool]:
        """校验并登记 function_call 输出项。"""
        if type(output_index) is not int:
            raise AgentException.message(
                "Responses 工具调用缺少 output_index",
                {"tool_call_id": item.get("call_id")},
            )
        tool_id = item.get("call_id") or ""
        tool_name = item.get("name") or ""
        if not tool_id or not tool_name:
            raise AgentException.message(
                "Responses 工具调用缺少 call_id 或 name",
                {"tool_name": tool_name, "tool_call_id": tool_id},
            )
        pending = self._tool_calls.get(output_index)
        if pending is None:
            pending = next(
                (
                    candidate
                    for candidate in self._tool_calls.values()
                    if candidate.tool_id == tool_id
                ),
                None,
            )
        if pending is not None:
            if pending.tool_id != tool_id or pending.tool_name != tool_name:
                raise AgentException.message(
                    "Responses 工具调用标识不一致",
                    {"tool_name": tool_name, "tool_call_id": tool_id},
                )
            return pending, False
        pending = _PendingToolCall(
            output_index=output_index,
            ref=self._next_block_ref,
            tool_id=tool_id,
            tool_name=tool_name,
        )
        self._next_block_ref += 1
        self._tool_calls[output_index] = pending
        return pending, True

    def _on_tool_arguments_delta(self, event: dict[str, Any]) -> list[ModelStreamEvent]:
        """累积工具参数增量,等终局后统一解析。"""
        output_index = event.get("output_index")
        pending = self._tool_calls.get(output_index) if type(output_index) is int else None
        if pending is None:
            raise AgentException.message(
                "Responses 工具参数增量无法匹配已登记的工具调用",
                {"output_index": output_index, "item_id": event.get("item_id")},
            )
        delta = event.get("delta")
        if isinstance(delta, str):
            pending.delta_arguments.append(delta)
        else:
            pending.invalid_delta = True
        return []

    def _on_tool_arguments_done(self, event: dict[str, Any]) -> list[ModelStreamEvent]:
        """单独保留参数终结事件，供终局缺少工具项时使用。"""
        output_index = event.get("output_index")
        pending = self._tool_calls.get(output_index) if type(output_index) is int else None
        if pending is None:
            raise AgentException.message(
                "Responses 工具参数终结事件无法匹配已登记的工具调用",
                {"output_index": output_index, "item_id": event.get("item_id")},
            )
        pending.arguments_done = event.get("arguments", _MISSING_TOOL_ARGUMENTS)
        return []

    def _on_terminal(
        self,
        response: dict[str, Any],
        *,
        incomplete: bool,
    ) -> list[ModelStreamEvent]:
        """读取终局对象补齐增量遗漏,并收束文本、思考和工具调用。"""
        output = response.get("output") or []
        details = response.get("incomplete_details") or {}
        reason = details.get("reason") if incomplete else None
        if reason == "content_filter":
            has_terminal_tool = any(
                isinstance(item, dict) and item.get("type") == "function_call"
                for item in output
            )
            if self._tool_calls or has_terminal_tool:
                raise AgentException.message("模型响应被内容过滤，工具调用未执行")

        events: list[ModelStreamEvent] = []
        for output_index, item in enumerate(output):
            if not isinstance(item, dict):
                continue
            if item.get("type") == "reasoning":
                pending_thinking = self._register_thinking(output_index, item.get("id"))
                self._remember_thinking_encrypted_content(
                    pending_thinking,
                    item.get("encrypted_content"),
                )
                reasoning = self._output_reasoning(item)
                if reasoning and not pending_thinking.parts:
                    delta = {
                        "output_index": output_index,
                        "item_id": item.get("id"),
                        "delta": reasoning,
                    }
                    events.extend(self._on_thinking_delta(delta))
            elif item.get("type") == "message" and not self._text_parts:
                text = self._output_text(item)
                if text:
                    events.extend(self._on_text_delta(text))
            elif item.get("type") == "function_call":
                pending, created = self._register_tool_call(item, output_index)
                pending.terminal_arguments = item.get("arguments", _MISSING_TOOL_ARGUMENTS)
                status = item.get("status")
                if isinstance(status, str):
                    pending.status = status
                if created:
                    events.append(
                        ModelStreamEvent(
                            kind=ModelEventKind.BLOCK_START,
                            block_ref=pending.ref,
                            block_type=BlockType.TOOL_USE,
                        )
                    )

        usage = response.get("usage")
        if isinstance(usage, dict):
            self._usage = _map_usage(usage)
        if incomplete:
            self._stop_reason = {
                "max_output_tokens": "length",
                "content_filter": "content_filter",
            }.get(reason or "", reason or "incomplete")
        else:
            self._stop_reason = "tool_calls" if self._tool_calls else "stop"
        # 整批工具参数解析成功后再产出调用事件，失败的批次没有可执行工具。
        tool_calls: list[tuple[_PendingToolCall, ToolCall]] = []
        for output_index in sorted(self._tool_calls):
            pending = self._tool_calls[output_index]
            try:
                tool_input = self._parse_tool_input(pending, incomplete=incomplete)
            except ModelToolArgumentsError as exc:
                if not incomplete:
                    raise
                if reason == "max_output_tokens":
                    raise ModelOutputLimitError(
                        reason=reason,
                        tool_name=pending.tool_name,
                        tool_call_id=pending.tool_id,
                        arguments_source=exc.arguments_source,
                        argument_length=exc.argument_length,
                        argument_type=exc.argument_type,
                        status=pending.status,
                    ) from exc
                message = "模型响应未完整生成，工具调用未执行"
                raise AgentException.message(message) from exc
            call = ToolCall(id=pending.tool_id, tool_name=pending.tool_name, arguments=tool_input)
            tool_calls.append((pending, call))

        self._finished = True
        events.extend(self._close_thinking())
        if self._text_open:
            self._text_open = False
            events.append(
                ModelStreamEvent(kind=ModelEventKind.BLOCK_STOP, block_ref=self._text_ref)
            )
        for pending, call in tool_calls:
            self._finished_tool_calls.append(call)
            events.append(
                ModelStreamEvent(
                    kind=ModelEventKind.TOOL_USE,
                    block_ref=pending.ref,
                    tool=ToolInfo(id=call.id, name=call.tool_name, input=call.arguments),
                )
            )
        return events

    def _remember_thinking_encrypted_content(
        self,
        pending: _PendingThinking,
        content: Any,
    ) -> None:
        """保存 Responses 返回的加密思考载荷。"""
        if isinstance(content, str) and content:
            pending.encrypted_content = content

    @staticmethod
    def _output_text(item: dict[str, Any]) -> str:
        """从终局 message 中提取普通文本与拒答文本。"""
        parts: list[str] = []
        for part in item.get("content") or []:
            if not isinstance(part, dict):
                continue
            if part.get("type") == "output_text":
                parts.append(part.get("text") or "")
            elif part.get("type") == "refusal":
                parts.append(part.get("refusal") or "")
        return "".join(parts)

    @staticmethod
    def _output_reasoning(item: dict[str, Any]) -> str:
        """从终局 reasoning 项提取可回放的文本。"""
        parts: list[str] = []
        for part in item.get("content") or []:
            if isinstance(part, dict) and part.get("type") == "reasoning_text":
                parts.append(part.get("text") or "")
        if parts:
            return "".join(parts)
        return "".join(
            part.get("text") or ""
            for part in item.get("summary") or []
            if isinstance(part, dict) and part.get("type") == "summary_text"
        )

    @staticmethod
    def _raise_response_failure(response: dict[str, Any]) -> None:
        """把 Responses 终局错误转换成中立模型调用异常。"""
        error = response.get("error") or response
        message = error.get("message") or "OpenAI Responses API 调用失败"
        code = error.get("code")
        if code:
            message = f"{message} ({code})"
        raise ModelCallError(
            message,
            sdk_error_type="ResponseFailedError",
            status_code=response.get("status_code"),
        )

    def _parse_tool_input(self, pending: _PendingToolCall, *, incomplete: bool) -> dict[str, Any]:
        """优先采用终局的完整参数，只有来源缺失时才采用较早的事件。"""
        terminal_source = "response.incomplete" if incomplete else "response.completed"
        candidates = (
            (terminal_source, pending.terminal_arguments),
            ("response.output_item.done", pending.output_item_arguments),
            ("response.function_call_arguments.done", pending.arguments_done),
        )
        for source, arguments in candidates:
            if arguments is not _MISSING_TOOL_ARGUMENTS:
                break
        else:
            arguments = pending.initial_arguments
            if pending.invalid_delta:
                source = "response.function_call_arguments.delta"
                arguments = _MISSING_TOOL_ARGUMENTS
            elif pending.delta_arguments:
                source = "response.function_call_arguments.delta"
                if arguments is _MISSING_TOOL_ARGUMENTS:
                    arguments = ""
                if isinstance(arguments, str):
                    arguments += "".join(pending.delta_arguments)
            elif arguments is not _MISSING_TOOL_ARGUMENTS:
                source = "response.output_item.added"
            else:
                source = "missing"

        if incomplete:
            complete_item = pending.status == "completed"
        else:
            complete_item = pending.status not in {"in_progress", "incomplete"}
        parse_error: TypeError | ValueError | RecursionError | None = None
        if complete_item and isinstance(arguments, str):
            # 兼容无参数工具的空串，仍要求明确完成且各事件都没有参数内容。
            if (
                arguments == ""
                and pending.tool_name in self._no_argument_tools
                and source != "response.output_item.added"
                and source != "response.function_call_arguments.delta"
                and pending.initial_arguments in (_MISSING_TOOL_ARGUMENTS, "")
                and not pending.invalid_delta
                and not any(pending.delta_arguments)
                and all(previous in (_MISSING_TOOL_ARGUMENTS, "") for _, previous in candidates)
            ):
                return {}
            try:
                value = json.loads(
                    arguments,
                    parse_constant=_parse_tool_json_number,
                    parse_float=_parse_tool_json_number,
                )
            except (ValueError, RecursionError) as exc:
                parse_error = exc
            else:
                if isinstance(value, dict):
                    return value
        elif complete_item and isinstance(arguments, dict):
            try:
                value = _normalize_tool_argument_value(arguments)
            except (TypeError, ValueError, RecursionError) as exc:
                parse_error = exc
            else:
                if isinstance(value, dict):
                    return value

        error_position = parse_error.pos if isinstance(parse_error, json.JSONDecodeError) else None
        argument_type = (
            "missing"
            if arguments is _MISSING_TOOL_ARGUMENTS
            else type(arguments).__name__
        )
        raise ModelToolArgumentsError(
            tool_name=pending.tool_name,
            tool_call_id=pending.tool_id,
            arguments_source=source,
            error_position=error_position,
            argument_length=len(arguments) if isinstance(arguments, str) else 0,
            argument_type=argument_type,
        ) from parse_error


class OpenAIClient(ModelClient):
    def __init__(
        self,
        model: str,
        api_key: str | None = None,
        base_url: str | None = None,
        max_retries: int = 2,
        timeout: float | None = None,
        thinking_protocol: str = "deepseek",
        reasoning_source: str | None = None,
        fast_reasoning_effort: str | None = None,
        reasoning_levels: ReasoningLevels | None = None,
    ) -> None:
        """只接收端点配置；思考强度与输出上限经 ModelSettings 按调用传入。

        reasoning_levels 为 None 表示 .env 端点：未指定思考强度时沿用 openai_thinking_* 与
        openai_reasoning_effort。.env 端点没有声明兼容协议或 none 映射，fast 只保留模型默认行为。
        """
        self.model = model
        self.api_key = api_key or app_settings.openai_api_key
        self.base_url = base_url or app_settings.openai_base_url
        self.capacity = ModelCapacityReader("openai", (self.base_url, self.api_key))
        self.max_retries = max_retries
        self.timeout = timeout
        self.thinking_protocol = thinking_protocol
        self.reasoning_source = reasoning_source or thinking_protocol
        self.fast_reasoning_effort = fast_reasoning_effort
        self.reasoning_levels = reasoning_levels

    def _thinking_kwargs(self, effort: Effort | None) -> dict[str, Any]:
        """按本次思考强度产出 Chat Completions 的结构化调用参数。"""
        level = resolve_level(self.reasoning_levels, effort)
        # .env 端点未指定思考强度时沿用环境配置(DeepSeek 的 extra_body.thinking 扩展)。
        if level is None:
            if not app_settings.openai_thinking_enabled:
                return {}
            result: dict[str, Any] = {"extra_body": {"thinking": {"type": "enabled"}}}
            if app_settings.openai_reasoning_effort:
                result["reasoning_effort"] = app_settings.openai_reasoning_effort
            return result

        protocol = self.thinking_protocol
        # .env 端点没有声明兼容协议,fast 只保留模型默认行为,不下发未经确认的私有开关。
        if self.reasoning_levels is None and not level.enabled:
            protocol = "openai"
        # 按网关协议决定思考开关的下发位置:deepseek 用 extra_body.thinking,
        # chat_template 用 extra_body.chat_template_kwargs,openai 原生协议没有开关字段。
        result = {}
        if protocol == "deepseek":
            if level.enabled:
                thinking_type = "enabled"
            else:
                thinking_type = "disabled"
            result["extra_body"] = {"thinking": {"type": thinking_type}}
        elif protocol == "chat_template":
            template: dict[str, Any] = {"enable_thinking": level.enabled}
            if level.enabled and level.value is not None:
                template = {"thinking": True, "reasoning_effort": level.value}
            result["extra_body"] = {"chat_template_kwargs": template}

        # reasoning_effort 是顶层参数:思考开启时只有 openai 与 deepseek 协议支持;
        # 思考关闭时只有 openai 原生协议可下发配置好的快速档位。
        if level.enabled:
            supports_effort = protocol in {"openai", "deepseek"}
            if level.value is not None and supports_effort:
                result["reasoning_effort"] = level.value
        elif protocol == "openai" and self.fast_reasoning_effort is not None:
            # 原生协议必须由管理员确认支持 none，不能按模型名猜测禁用能力。
            result["reasoning_effort"] = self.fast_reasoning_effort
        return result

    def _responses_reasoning_kwargs(self, effort: Effort | None) -> dict[str, Any]:
        """把思考配置映射为 Responses API 的 reasoning 参数。"""
        level = resolve_level(self.reasoning_levels, effort)
        if level is None:
            if not app_settings.openai_thinking_enabled:
                return {}
            configured_effort = app_settings.openai_reasoning_effort
            if self.thinking_protocol in {"openai", "deepseek"}:
                return {"reasoning": {"effort": configured_effort or "high"}}
            return {
                "extra_body": {
                    "chat_template_kwargs": {
                        "thinking": True,
                        **({"reasoning_effort": configured_effort} if configured_effort else {}),
                    }
                }
            }

        if not level.enabled:
            if self.thinking_protocol == "openai":
                if self.fast_reasoning_effort is None:
                    return {}
                return {"reasoning": {"effort": self.fast_reasoning_effort}}
            if self.thinking_protocol == "deepseek":
                return {"reasoning": {"effort": "none"}}
            return {"extra_body": {"chat_template_kwargs": {"enable_thinking": False}}}
        if level.value is None:
            if self.thinking_protocol == "openai":
                return {}
            if self.thinking_protocol == "deepseek":
                return {"reasoning": {"effort": "high"}}
            return {"extra_body": {"chat_template_kwargs": {"thinking": True}}}
        if self.thinking_protocol in {"openai", "deepseek"}:
            if not isinstance(level.value, str):
                raise AgentException.message(
                    "Responses API 的思考档位必须是字符串",
                    {"value_type": type(level.value).__name__},
                )
            return {"reasoning": {"effort": level.value}}
        return {
            "extra_body": {
                "chat_template_kwargs": {
                    "thinking": True,
                    "reasoning_effort": level.value,
                }
            }
        }

    @property
    def provider(self) -> str:
        return "openai"

    @staticmethod
    def _encode_system(system_prompt: str | Sequence[PromptBlock] | None) -> str:
        """把中立 system 描述编成 OpenAI 的纯文本 system 消息内容。

        OpenAI 无 prompt cache 断点概念,cache_breakpoint 标志直接忽略,
        多块按块间空行拼接成纯文本(与 Anthropic 侧块拼接语义一致)。
        """
        if system_prompt is None:
            return ""
        if isinstance(system_prompt, str):
            return system_prompt
        return "\n\n".join(block.text for block in system_prompt)

    @staticmethod
    def _encode_response_tools(tools: Sequence[ToolSpec]) -> list[dict[str, Any]]:
        """把中立工具描述编成 Responses API 的 function tool 形状。"""
        return [
            {
                "type": "function",
                "name": spec.name,
                "description": spec.description,
                "parameters": spec.input_schema,
                "strict": False,
            }
            for spec in tools
        ]

    def _encode_response_input(self, messages: Sequence[Message]) -> list[dict[str, Any]]:
        """把中立消息编成 Responses API 的 input 项。"""
        encoded: list[dict[str, Any]] = []
        for domain_message in messages:
            if isinstance(domain_message, UserMessage):
                if not domain_message.artifacts:
                    encoded.append({"role": "user", "content": domain_message.text})
                    continue
                content: list[dict[str, Any]] = []
                if domain_message.text:
                    content.append({"type": "input_text", "text": domain_message.text})
                for artifact in domain_message.artifacts:
                    template = DOCUMENT_ATTACHMENT
                    if (
                        artifact.data is not None
                        or artifact.content_type.startswith("image/")
                    ):
                        template = IMAGE_ATTACHMENT
                    label = template.format(
                        filename=artifact.filename,
                        artifact_id=artifact.artifact_id,
                    )
                    content.append({"type": "input_text", "text": label})
                    if artifact.data is None:
                        continue
                    media_type = artifact.content_type.lower()
                    if media_type not in {"image/gif", "image/jpeg", "image/png", "image/webp"}:
                        raise AgentException.message(
                            "模型不支持该图片格式",
                            {
                                "artifact_id": artifact.artifact_id,
                                "content_type": media_type,
                            },
                        )
                    encoded_image = base64.b64encode(artifact.data).decode("ascii")
                    content.append(
                        {
                            "type": "input_image",
                            "image_url": f"data:{media_type};base64,{encoded_image}",
                        }
                    )
                encoded.append({"role": "user", "content": content})
            elif isinstance(domain_message, AssistantMessage):
                for block in domain_message.blocks:
                    if isinstance(block, ThinkingBlock):
                        if block.source != self.reasoning_source:
                            continue
                        if self.thinking_protocol == "deepseek":
                            # DeepSeek 回放完整的 reasoning_text，无须依赖服务端存储的项 ID。
                            if block.text:
                                parts = [{"type": "reasoning_text", "text": block.text}]
                                encoded.append({"type": "reasoning", "content": parts})
                            continue
                        if block.signature:
                            reasoning_item: dict[str, Any] = {
                                "type": "reasoning",
                                "id": block.signature,
                                "summary": (
                                    [{"type": "summary_text", "text": block.text}]
                                    if block.text
                                    else []
                                ),
                                "content": (
                                    [{"type": "reasoning_text", "text": block.text}]
                                    if block.text
                                    else []
                                ),
                            }
                            if block.redacted_data:
                                reasoning_item["encrypted_content"] = block.redacted_data
                            encoded.append(reasoning_item)
                        elif block.text:
                            # 旧 Chat Completions 历史没有 Responses reasoning item ID,
                            # 以 assistant 文本回放,保留上下文且不伪造 provider ID。
                            encoded.append({"role": "assistant", "content": block.text})
                    elif isinstance(block, TextBlock):
                        encoded.append(
                            {
                                "role": "assistant",
                                "content": block.text,
                            }
                        )
                    else:
                        encoded.append(
                            {
                                "type": "function_call",
                                "call_id": block.id,
                                "name": block.tool_name,
                                "arguments": json.dumps(block.arguments, ensure_ascii=False),
                            }
                        )
            else:
                output = domain_message.content
                if domain_message.is_error:
                    output = f"{_TOOL_ERROR_PREFIX}{output}"
                encoded.append(
                    {
                        "type": "function_call_output",
                        "call_id": domain_message.tool_call_id,
                        "output": output,
                    }
                )
        return encoded

    def _encode_messages(self, messages: Sequence[Message]) -> list[ChatCompletionMessageParam]:
        """把中立消息编成 OpenAI wire 形状(出站翻译,Client 私有)。

        三类中立角色的映射:
        - user:纯文本,原样成为 user 消息;
        - assistant:文本进 content,工具调用块进 tool_calls 数组(与 Anthropic
          「工具调用是 content 里的一个块」形状不同);仅有工具调用而无文本时
          content 置 None(OpenAI 允许 null,且不能省略该键);思考块拼成
          reasoning_content——DeepSeek 要求:回合内发生过工具调用时,该回合的
          reasoning_content 必须在后续请求中原样回传,否则返回 400;
        - tool:每个工具结果一条独立的 role="tool" 消息,以 tool_call_id 与调用
          配对——**不像** Anthropic 那样合并成块塞进 user 消息。

        多个文本块拼接成单段:OpenAI 的 assistant content 是单一字符串,
        无多块概念(AssistantMessage.from_turn 本就最多产一个文本块)。
        ToolResult 的 tool_name / arguments 是 AgentOS 自有排障字段,
        OpenAI 协议无对应位置,不发给模型。签名与 redacted_data 同理:
        属 Anthropic 专有,OpenAI 侧无处安放,不下发。
        """
        encoded: list[dict[str, Any]] = []
        # 角色分派与形状校验已在还原领域消息时完成(harness.domain.context.messages_from_rows)。
        for domain_message in messages:
            if isinstance(domain_message, UserMessage):
                if not domain_message.artifacts:
                    encoded.append({"role": "user", "content": domain_message.text})
                    continue
                content: list[dict[str, Any]] = []
                if domain_message.text:
                    content.append({"type": "text", "text": domain_message.text})
                for artifact in domain_message.artifacts:
                    template = DOCUMENT_ATTACHMENT
                    if (
                        artifact.data is not None
                        or artifact.content_type.startswith("image/")
                    ):
                        template = IMAGE_ATTACHMENT
                    label = template.format(
                        filename=artifact.filename,
                        artifact_id=artifact.artifact_id,
                    )
                    content.append({"type": "text", "text": label})
                    if artifact.data is None:
                        continue
                    media_type = artifact.content_type.lower()
                    if media_type not in {"image/gif", "image/jpeg", "image/png", "image/webp"}:
                        raise AgentException.message(
                            "模型不支持该图片格式",
                            {
                                "artifact_id": artifact.artifact_id,
                                "content_type": media_type,
                            },
                        )
                    encoded_image = base64.b64encode(artifact.data).decode("ascii")
                    content.append(
                        {
                            "type": "image_url",
                            "image_url": {
                                "url": f"data:{media_type};base64,{encoded_image}"
                            },
                        }
                    )
                encoded.append({"role": "user", "content": content})
            elif isinstance(domain_message, AssistantMessage):
                text = domain_message.text
                tool_calls = _encode_tool_calls(domain_message.tool_calls)
                reasoning = "".join(
                    block.text for block in domain_message.thinking
                    if block.source == self.reasoning_source
                )
                # 只有工具调用、没有文本时 content 必须显式为 None。
                if text or not tool_calls:
                    assistant_content: str | None = text
                else:
                    assistant_content = None
                assistant: dict[str, Any] = {"role": "assistant", "content": assistant_content}
                if reasoning:
                    # 该键不在 SDK 的 TypedDict 内,依赖末尾的 cast 收窄。
                    assistant["reasoning_content"] = reasoning
                if tool_calls:
                    assistant["tool_calls"] = tool_calls
                encoded.append(assistant)
            else:
                encoded.append(_encode_tool_result(domain_message))
        # 接口层用 dict[str, Any] 承载动态 JSON,此处收窄为 SDK 的 TypedDict。
        return cast("list[ChatCompletionMessageParam]", encoded)

    async def complete_structured[O: BaseModel](
        self,
        context: Context[O],
        settings: ModelSettings,
    ) -> O:
        """使用 OpenAI Structured Outputs API。settings.timeout 优先于端点超时作用于本次客户端。"""
        output_format = context.require_output_type()
        system_prompt = context.text_instruction()
        model = settings.require_model_id()
        max_tokens = settings.max_tokens or STRUCTURED_DEFAULT_MAX_TOKENS
        effective_timeout = settings.timeout if settings.timeout is not None else self.timeout
        client = AsyncOpenAI(
            api_key=self.api_key,
            base_url=self.base_url,
            max_retries=self.max_retries,
            # 显式 None 会被 SDK 视为「禁用超时」,转 NOT_GIVEN 保留 SDK 默认超时。
            timeout=effective_timeout if effective_timeout is not None else NOT_GIVEN,
        )

        # 构造消息（OpenAI 要求 system 是首条消息）
        openai_messages: list[Any] = []
        if system_prompt:
            openai_messages.append({"role": "system", "content": system_prompt})
        openai_messages.extend(self._encode_messages(context.messages))

        thinking_kwargs = self._thinking_kwargs(settings.effort)
        # 推理模型经常不接受 temperature=0；由上游默认温度决定采样。
        level = resolve_level(self.reasoning_levels, settings.effort)
        thinking_on = level is not None and level.enabled
        sampling: dict[str, Any]
        if thinking_on or thinking_kwargs.get("reasoning_effort"):
            sampling = {}
        else:
            sampling = {"temperature": 0}
        try:
            async with GenerationMeter(settings, self.provider, streaming=False) as meter:
                raw = await client.chat.completions.with_raw_response.parse(
                    model=model,
                    # 接口层统一用 dict[str, Any] 承载动态 JSON，此处收窄为 SDK 的 TypedDict。
                    messages=cast("list[ChatCompletionMessageParam]", openai_messages),
                    response_format=output_format,
                    max_completion_tokens=max_tokens,
                    **sampling,
                    **thinking_kwargs,
                )
                meter.request_id = raw.request_id
                try:
                    response = raw.parse()
                except (ValueError, OpenAIError):
                    # SDK 在结构化校验期间可能丢弃已收到的用量，仅失败时读取原响应。
                    meter.observe_chat_parse_error(raw.http_response)
                    raise
                meter.observe_response(response)
                choice = response.choices[0]
                meter.stop_reason = getattr(choice, "finish_reason", None)
                parsed = choice.message.parsed
                if parsed is None:
                    raise ValueError(f"结构化输出缺失，finish_reason={choice.finish_reason}")
                return parsed
        except OpenAIError as exc:
            raise _to_model_error(exc) from exc

    def _encode_response_context(self, context: Context[None]) -> RequestBody:
        """生成和计数共用 Responses API 的输入编码。"""
        request: RequestBody = {"input": self._encode_response_input(context.messages) or ""}
        system_text = self._encode_system(context.instruction)
        if system_text:
            request["instructions"] = system_text
        if context.tools:
            request["tools"] = self._encode_response_tools(context.tools)
        return request

    @staticmethod
    async def _count_response_input(client: AsyncOpenAI, body: RequestBody) -> int | None:
        try:
            result = await client.responses.input_tokens.count(**body)
        except APIStatusError as exc:
            if exc.status_code in {404, 405, 501}:
                raise CountEndpointUnsupported() from exc
            raise
        return getattr(result, "input_tokens", None)

    async def count_context_input(
        self, context: Context[None], settings: ModelSettings,
    ) -> int | None:
        """独立统计完整的 Responses 输入，供生成预算和多模态预览复用。"""
        model_id = settings.require_model_id()
        effective_timeout = settings.timeout if settings.timeout is not None else self.timeout
        reasoning = self._responses_reasoning_kwargs(settings.effort)
        request = {"model": model_id, **reasoning, **self._encode_response_context(context)}

        async def count(body: RequestBody) -> int | None:
            async with AsyncOpenAI(
                base_url=self.base_url,
                api_key=self.api_key,
                max_retries=0,
                timeout=effective_timeout if effective_timeout is not None else NOT_GIVEN,
            ) as client:
                return await self._count_response_input(client, body)

        endpoint = (self.base_url, self.api_key)
        return await count_with_capability_cache(endpoint, model_id, request, count)

    async def stream(
        self,
        context: Context[None],
        settings: ModelSettings,
    ) -> AsyncGenerator[ModelStreamEvent]:
        """通过 Responses API 流式调用，产出中立 ModelStreamEvent。"""
        effective_timeout = settings.timeout if settings.timeout is not None else self.timeout
        model_id = settings.require_model_id()
        model_input = self._encode_response_context(context)
        reasoning = self._responses_reasoning_kwargs(settings.effort)
        max_tokens = settings.max_tokens or app_settings.llm_default_max_tokens
        request_kwargs: RequestBody = {
            "model": model_id,
            **model_input,
            **reasoning,
            "max_output_tokens": max_tokens,
            # AgentOS 自己保存中立历史并在下一轮回放,不依赖服务端 response state。
            "store": False,
        }
        if self.thinking_protocol == "openai":
            request_kwargs["include"] = ["reasoning.encrypted_content"]
        async with AsyncOpenAI(
            base_url=self.base_url,
            api_key=self.api_key,
            max_retries=self.max_retries,
            timeout=effective_timeout if effective_timeout is not None else NOT_GIVEN,
        ) as client:
            stream = self._stream_response(client, request_kwargs, settings)
            if settings.report_context_usage:
                measurements: list[MeasureContext] = []
                endpoint = (self.base_url, self.api_key)
                count_client = client.with_options(max_retries=0)
                if not settings.input_count_checked:
                    count_request = {"model": model_id, **reasoning, **model_input}
                    count = partial(self._count_response_input, count_client)

                    async def measure_input() -> ContextMeasurement | None:
                        tokens = await count_with_capability_cache(
                            endpoint, model_id, count_request, count,
                        )
                        if tokens is None:
                            return None
                        return ContextMeasurement(input_tokens=tokens, input_is_estimated=False)

                    measurements.append(measure_input)
                if not settings.capacity_checked:
                    capacity = self.capacity.cached(model_id)
                    if capacity is not None:
                        yield ModelStreamEvent(
                            kind=ModelEventKind.CONTEXT_MEASUREMENT,
                            context_measurement=ContextMeasurement(capacity=capacity),
                        )
                    else:
                        measurements.append(partial(self.capacity.measure, model_id, count_client))
                if measurements:
                    stream = stream_with_measurements(stream, measurements)
            async with aclosing(stream):
                async for event in stream:
                    yield event

    async def _stream_response(
        self, client: AsyncOpenAI, request_kwargs: RequestBody, settings: ModelSettings
    ) -> AsyncGenerator[ModelStreamEvent]:
        no_argument_tools: set[str] = set()
        for tool in request_kwargs.get("tools", ()):
            schema = tool["parameters"]
            if (
                schema.get("type") == "object"
                and schema.get("properties") == {}
                and schema.get("additionalProperties") in (None, False)
                and not schema.get("required")
                and not schema.keys() & {"$ref", "allOf", "anyOf", "oneOf"}
            ):
                no_argument_tools.add(tool["name"])
        adapter = _OpenAIResponsesAdapter(
            reasoning_source=self.reasoning_source, no_argument_tools=frozenset(no_argument_tools),
        )
        terminal: list[ModelStreamEvent] = []
        try:
            async with GenerationMeter(settings, self.provider, streaming=True) as meter:
                raw_stream = await client.responses.create(stream=True, **request_kwargs)
                async with raw_stream:
                    headers = getattr(getattr(raw_stream, "response", None), "headers", {})
                    meter.request_id = headers.get("x-request-id")
                    async for event in raw_stream:
                        event_dict = (
                            event
                            if isinstance(event, dict)
                            else event.model_dump(mode="json", warnings=False, exclude_unset=True)
                        )
                        meter.observe_openai(event_dict)
                        events = adapter.adapt(event_dict)
                        if event_dict.get("type") in ("response.completed", "response.incomplete"):
                            # 终局可能还会补出正文和工具事件，交给消费方前先确认解析结果。
                            terminal = adapter.finalize()
                            if terminal:
                                meter.confirm_stream_result(terminal[0].result)
                        for neutral_event in events:
                            yield neutral_event
        except OpenAIError as exc:
            raise _to_model_error(exc) from exc
        # 交付终局前结束计量，消费方随即关闭迭代器也不会被误判为取消。
        for neutral_event in terminal:
            yield neutral_event
