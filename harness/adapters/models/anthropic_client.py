"""Anthropic 客户端实现:中立消息出站编码、流式事件适配与结构化输出。"""

import base64
import json
import logging
from collections.abc import AsyncGenerator, Sequence
from contextlib import aclosing
from dataclasses import dataclass
from functools import partial
from typing import Any, cast
from uuid import uuid7

from anthropic import (
    NOT_GIVEN,
    AnthropicError,
    APIConnectionError,
    APIStatusError,
    AsyncAnthropic,
    NotGiven,
)
from anthropic.types import MessageParam, TextBlockParam, ToolChoiceToolParam, ToolParam
from pydantic import BaseModel, ValidationError

from core.config import settings as app_settings
from core.context_usage import ContextMeasurement
from core.errors import AgentException
from core.events import BlockType, ToolInfo, Usage
from harness.adapters.models.context_capacity import ModelCapacityReader
from harness.adapters.models.context_usage import (
    CountEndpointUnsupported,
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
    ModelSettings,
    ModelStatusError,
    ModelStreamEvent,
    ModelTurnResult,
)
from harness.domain.context import Context, PromptBlock, ToolSpec
from harness.domain.messages import (
    AssistantBlock,
    AssistantMessage,
    Message,
    TextBlock,
    ThinkingBlock,
    ToolCall,
    ToolResult,
    UserMessage,
)
from harness.domain.prompts.artifacts import DOCUMENT_ATTACHMENT, IMAGE_ATTACHMENT

logger = logging.getLogger(__name__)

# 承载 schema 的工具名，语义中立，避免模型将其误解为业务动作。
_STRUCTURED_TOOL_NAME = "emit_structured_output"

# Anthropic 对思考预算的硬下限,低于此值 API 直接报错。
_MIN_THINKING_BUDGET = 1024


def _thinking_param() -> dict[str, Any] | NotGiven:
    """按配置产出 messages.stream() 的 thinking 参数,关闭时返回 NOT_GIVEN。

    显式传 None 会被 SDK 当作有效取值下发,故沿用超时处的 NOT_GIVEN 写法。
    预算越界当场抛中文异常而不夹取:静默夹取会让实际思考深度与配置不符,
    成本与效果都对不上账。
    """
    if not app_settings.anthropic_thinking_enabled:
        return NOT_GIVEN
    budget = app_settings.anthropic_thinking_budget_tokens
    if not _MIN_THINKING_BUDGET <= budget < app_settings.llm_default_max_tokens:
        raise AgentException.message(
            "思考预算配置越界",
            {
                "budget_tokens": budget,
                "min": _MIN_THINKING_BUDGET,
                "max_tokens": app_settings.llm_default_max_tokens,
            },
        )
    return {"type": "enabled", "budget_tokens": budget}


# redacted_thinking 归到 THINKING:它是被加密的思考块,对外协议语义与思考一致,
# 只是无可读文本。漏登记会走静默兜底当成文本块,终局提取时被丢掉,
# 回传给 Anthropic 时思考块缺失直接 400。
_BLOCK_TYPE_MAP = {
    "text": BlockType.TEXT,
    "thinking": BlockType.THINKING,
    "redacted_thinking": BlockType.THINKING,
    "tool_use": BlockType.TOOL_USE,
}


def _to_model_error(exc: AnthropicError) -> ModelCallError:
    """把 Anthropic SDK 异常转成中立异常,消息与 SDK 类名原样保留。

    APITimeoutError 是 APIConnectionError 的子类,一并归为连接失败;
    429 仍按状态码归入 ModelStatusError,是否视为「不可用」由调用方决定。
    APIResponseValidationError、WorkloadIdentityError 等非状态错误也可能带
    status_code,原样带上供诊断展示,但不归为 ModelStatusError。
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


def _chunk_type(chunk: dict[str, Any]) -> str | None:
    """读取 Anthropic 原始事件的顶层类型。"""
    value = chunk.get("type")
    return value if isinstance(value, str) else None


def _chunk_dict(event: Any) -> dict[str, Any]:
    """普通与结构化流共用 SDK 事件的读取方式。"""
    if isinstance(event, dict):
        return event
    # SDK 还会伴发含累计正文的快照。重复序列化这些快照会让长回答的开销呈平方增长。
    kind = getattr(event, "type", None)
    if kind in ("message_stop", "thinking", "text", "input_json", "content_block_stop"):
        return {"type": kind, "index": getattr(event, "index", 0)}
    if hasattr(event, "model_dump"):
        return event.model_dump(mode="json", warnings=False)
    return {"type": str(event)}


def _extract_tool_calls(content: list[dict[str, Any]] | None) -> list[ToolCall]:
    """从完整消息内容中提取 tool_use 块,返回类型化的 ToolCall 列表。"""
    tool_calls: list[ToolCall] = []
    for block in content or []:
        if not isinstance(block, dict) or block.get("type") != "tool_use":
            continue
        tool_calls.append(
            ToolCall(id=block["id"], tool_name=block["name"], arguments=block.get("input") or {})
        )
    return tool_calls


def _extract_thinking(content: list[dict[str, Any]] | None) -> list[ThinkingBlock]:
    """从完整消息内容中按序提取思考段(含 redacted_thinking)。

    保序是硬约束:Anthropic 要求带签名的思考块原样回传,不得修改、重排或过滤,
    同一回合的多段思考签名互不相同,合并成一段即签名失效。
    """
    segments: list[ThinkingBlock] = []
    for block in content or []:
        if not isinstance(block, dict):
            continue
        if block.get("type") == "thinking":
            segments.append(
                ThinkingBlock(
                    text=block.get("thinking", "") or "",
                    signature=block.get("signature") or None,
                    source="anthropic",
                )
            )
        elif block.get("type") == "redacted_thinking":
            segments.append(
                ThinkingBlock(redacted_data=block.get("data") or None, source="anthropic")
            )
    return segments


def _text_from_content(content: list[dict[str, Any]] | None) -> str:
    """从完整消息内容中拼接文本块。"""
    parts: list[str] = []
    for block in content or []:
        if isinstance(block, dict) and block.get("type") == "text":
            parts.append(block.get("text", ""))
    return "".join(parts)


def _encode_assistant_block(block: AssistantBlock) -> dict[str, Any] | None:
    """把 assistant 中立块编成 Anthropic wire 块,不可回传的思考块返回 None。

    Responses 的推理项也可能有签名和加密内容，不能把它当作 Anthropic 签发的状态。
    """
    if isinstance(block, ThinkingBlock):
        if block.source != "anthropic":
            return None
        if block.redacted_data:
            return {"type": "redacted_thinking", "data": block.redacted_data}
        if not block.signature:
            return None
        return {"type": "thinking", "thinking": block.text, "signature": block.signature}
    if isinstance(block, TextBlock):
        return {"type": "text", "text": block.text}
    return {
        "type": "tool_use",
        "id": block.id,
        "name": block.tool_name,
        "input": block.arguments,
    }


def _encode_tool_result(tool_result: ToolResult) -> dict[str, Any]:
    """把中立工具结果编成 Anthropic 的 tool_result 块。

    is_error 仅在为真时下发:Anthropic 该字段缺省即 false,恒发会让 wire 变噪。
    """
    block: dict[str, Any] = {
        "type": "tool_result",
        "tool_use_id": tool_result.tool_call_id,
        "content": tool_result.content,
    }
    if tool_result.is_error:
        block["is_error"] = True
    return block


def _is_tool_result_carrier(message: dict[str, Any]) -> bool:
    """判断某条已编码消息是否为可继续追加 tool_result 的 user 消息。"""
    if message.get("role") != "user":
        return False
    # 普通 user 消息的 content 是字符串;只有工具结果消息是以 tool_result 块开头的数组。
    content = message.get("content")
    if not isinstance(content, list) or not content:
        return False
    first_block = content[0]
    return isinstance(first_block, dict) and first_block.get("type") == "tool_result"


@dataclass
class _OpenBlock:
    """适配过程中正在累积的内容块状态。"""

    index: int
    block_type: BlockType
    tool_id: str = ""
    tool_name: str = ""
    json_buffer: str = ""


def _map_usage(usage: Any) -> Usage | None:
    if not isinstance(usage, dict):
        return None
    return Usage.from_counts(
        input_tokens=usage.get("input_tokens"),
        output_tokens=usage.get("output_tokens"),
        cache_creation_input_tokens=usage.get("cache_creation_input_tokens"),
        cache_read_input_tokens=usage.get("cache_read_input_tokens"),
        input_includes_cache=False,
    )


class _AnthropicChunkAdapter:
    """把 Anthropic 原始 chunk 适配成中立 ModelStreamEvent 序列(模块私有)。

    生命周期为单次 stream() 调用:流开始时创建,结束即弃。
    block_ref 直接沿用 Anthropic 原始 index(调用内本就唯一),
    跨调用全局化由 runtime 侧 TurnEventAssembler 负责。
    tool_use 的入参 JSON 在 content_block_stop 时累积完整后一次性产出;
    合成的 message_final 转为 TURN_RESULT 终结事件。
    """

    def __init__(self) -> None:
        self._open: dict[int, _OpenBlock] = {}

    def adapt(self, chunk: dict[str, Any]) -> list[ModelStreamEvent]:
        """适配单个原始 chunk 为零或多个中立事件。"""
        ctype = _chunk_type(chunk)
        if ctype == "content_block_start":
            return self._on_block_start(chunk)
        if ctype == "content_block_delta":
            return self._on_block_delta(chunk)
        if ctype == "content_block_stop":
            return self._on_block_stop(chunk)
        if ctype == "message_final":
            return self._on_message_final(chunk)
        # ping / message_start / message_delta / signature 等噪声不产出事件。
        return []

    def _on_block_start(self, chunk: dict[str, Any]) -> list[ModelStreamEvent]:
        index = int(chunk.get("index", 0))
        content_block = chunk.get("content_block") or {}
        raw_type = content_block.get("type", "text")
        block_type = _BLOCK_TYPE_MAP.get(raw_type)
        if block_type is None:
            # 无静默兜底:未知块兜成 TEXT 会让内容以错误类型流向前端,
            # 且终局提取按 wire type 过滤时被整块丢掉,故障要在此当场暴露。
            raise AgentException.message(
                "未知的 Anthropic 内容块类型", {"block_type": raw_type}
            )
        # 只有 tool_use 块带 id / name,其余块取空串。
        self._open[index] = _OpenBlock(
            index=index,
            block_type=block_type,
            tool_id=content_block.get("id", "") or "",
            tool_name=content_block.get("name", "") or "",
        )
        return [
            ModelStreamEvent(
                kind=ModelEventKind.BLOCK_START,
                block_ref=index,
                block_type=block_type,
            )
        ]

    def _on_block_delta(self, chunk: dict[str, Any]) -> list[ModelStreamEvent]:
        index = int(chunk.get("index", 0))
        delta = chunk.get("delta") or {}
        dtype = delta.get("type")
        if dtype == "text_delta":
            # text 缺失或不是字符串时按空串处理,事件照常产出。
            text = delta.get("text")
            if not isinstance(text, str):
                text = ""
            return [ModelStreamEvent(kind=ModelEventKind.TEXT_DELTA, block_ref=index, text=text)]
        if dtype == "thinking_delta":
            return [
                ModelStreamEvent(
                    kind=ModelEventKind.THINKING_DELTA,
                    block_ref=index,
                    text=delta.get("thinking", ""),
                )
            ]
        if dtype == "input_json_delta":
            # 累积 tool_use 的入参 JSON,等 block_stop 一次性产出。
            block = self._open.get(index)
            if block is not None:
                block.json_buffer += delta.get("partial_json", "")
            return []
        # signature_delta 等:噪声,不产出。
        return []

    def _on_block_stop(self, chunk: dict[str, Any]) -> list[ModelStreamEvent]:
        index = int(chunk.get("index", 0))
        block = self._open.pop(index, None)
        if block is None:
            # 从没开过的块:原样透传 stop,由装配器判定丢弃并留日志。
            return [ModelStreamEvent(kind=ModelEventKind.BLOCK_STOP, block_ref=index)]
        if block.block_type is not BlockType.TOOL_USE:
            return [ModelStreamEvent(kind=ModelEventKind.BLOCK_STOP, block_ref=index)]

        # tool_use 块:入参累积完毕,一次性产出完整 tool_use 事件;
        # 协议层的 block_stop 配对由装配器补发,provider 侧不参与协议决策。
        # 没收到任何入参增量即无参数调用,入参为空对象。
        tool_input: dict[str, Any] = {}
        if block.json_buffer:
            try:
                tool_input = json.loads(block.json_buffer)
            except json.JSONDecodeError as exc:
                # 无静默兜底:兜成 {} 会让工具带空参执行,失败原因在链路上彻底消失。
                raise AgentException.message(
                    "工具调用入参 JSON 解析失败",
                    {"tool_name": block.tool_name, "tool_use_id": block.tool_id},
                ) from exc
        tool = ToolInfo(id=block.tool_id, name=block.tool_name, input=tool_input)
        return [ModelStreamEvent(kind=ModelEventKind.TOOL_USE, block_ref=index, tool=tool)]

    def _on_message_final(self, chunk: dict[str, Any]) -> list[ModelStreamEvent]:
        """把合成的 message_final 组装成 TURN_RESULT 终结事件。"""
        usage = _map_usage(chunk.get("usage"))
        content = chunk.get("content") or []
        result = ModelTurnResult(
            text=_text_from_content(content),
            tool_calls=_extract_tool_calls(content),
            thinking=_extract_thinking(content),
            usage=usage,
            stop_reason=chunk.get("stop_reason"),
        )
        return [ModelStreamEvent(kind=ModelEventKind.TURN_RESULT, result=result)]


class AnthropicClient(ModelClient):
    def __init__(
        self,
        model: str,
        api_key: str | None = None,
        base_url: str | None = None,
        max_retries: int = 2,
        timeout: float | None = None,
        thinking_budget_tokens: int | None = None,
        reasoning_levels: ReasoningLevels | None = None,
    ) -> None:
        """只接收端点配置；思考强度与输出上限经 ModelSettings 按调用传入。

        reasoning_levels 为 None 表示 .env 端点：未指定思考强度时沿用 anthropic_thinking_*；
        工作区端点由 builder 传入已收敛的档位映射表，thinking_budget_tokens 是其整数档位缺省时的预算。
        """
        self.model = model
        self.api_key = api_key or app_settings.anthropic_api_key
        self.base_url = base_url or app_settings.anthropic_base_url
        self.capacity = ModelCapacityReader("anthropic", (self.base_url, self.api_key))
        self.max_retries = max_retries
        self.timeout = timeout
        self.thinking_budget_tokens = thinking_budget_tokens
        self.reasoning_levels = reasoning_levels

    def _thinking_kwargs(self, effort: Effort | None, max_tokens: int) -> dict[str, Any]:
        """按本次思考强度产出流式与结构化共用的思考参数，严格验证预算和输出上限。"""
        level = resolve_level(self.reasoning_levels, effort)
        # .env 端点未指定思考强度时沿用环境配置。
        if level is None:
            thinking = _thinking_param()
            if isinstance(thinking, dict) and thinking["budget_tokens"] >= max_tokens:
                raise AgentException.message("Anthropic 思考预算须小于本次最大输出长度")
            return {"thinking": thinking}
        if not level.enabled:
            return {"thinking": {"type": "disabled"}}
        # 字符串档位走自适应思考,档位经 output_config.effort 下发。
        if isinstance(level.value, str):
            return {
                "thinking": {"type": "adaptive"},
                "output_config": {"effort": level.value},
            }
        # 整数档位直接作为思考预算;未给出时依次回落到端点预算和环境预算。
        budget = (
            level.value
            or self.thinking_budget_tokens
            or app_settings.anthropic_thinking_budget_tokens
        )
        if not _MIN_THINKING_BUDGET <= budget < max_tokens:
            raise AgentException.message(
                "Anthropic 思考预算须不小于1024且小于最大输出长度"
            )
        return {"thinking": {"type": "enabled", "budget_tokens": budget}}

    def _structured_max_tokens(self, effort: Effort | None, requested: int) -> int:
        """结构化输出在思考预算之外保留请求的结果空间。"""
        level = resolve_level(self.reasoning_levels, effort)
        if level is None:
            enabled = app_settings.anthropic_thinking_enabled
        else:
            enabled = level.enabled
        if not enabled:
            return requested
        # 字符串档位(自适应思考)没有显式预算,按端点预算或环境预算预留空间。
        effort_budget = None
        if level is not None and isinstance(level.value, int):
            effort_budget = level.value
        budget = (
            effort_budget
            or self.thinking_budget_tokens
            or app_settings.anthropic_thinking_budget_tokens
        )
        return min(requested + budget, app_settings.llm_default_max_tokens)

    @property
    def provider(self) -> str:
        return "anthropic"

    @staticmethod
    def _encode_system(
        system_prompt: str | Sequence[PromptBlock] | None,
    ) -> str | list[TextBlockParam]:
        """把中立 system 描述编成 Anthropic SDK 形状。

        cache_breakpoint=True 落成 cache_control={"type": "ephemeral"}，默认 5m TTL
        （turn 内迭代是密集调用，5m 足够，避免 1h 的 2 倍写溢价）。渲染顺序为
        tools → system → messages，故断点落在稳定段末尾时会连 tools 数组一起缓存。
        str 形态（子代理整段纯文本）在此归一化，原样透传。
        """
        if system_prompt is None:
            return ""
        if isinstance(system_prompt, str):
            return system_prompt
        blocks: list[TextBlockParam] = []
        for block in system_prompt:
            encoded: TextBlockParam = {"type": "text", "text": block.text}
            if block.cache_breakpoint:
                encoded["cache_control"] = {"type": "ephemeral"}
            blocks.append(encoded)
        return blocks

    @staticmethod
    def _encode_tools(tools: Sequence[ToolSpec] | None) -> list[ToolParam]:
        """把中立工具描述编成 Anthropic 平铺的 ToolParam 形状。"""
        return [
            ToolParam(
                name=spec.name,
                description=spec.description,
                input_schema=spec.input_schema,
            )
            for spec in (tools or [])
        ]

    @staticmethod
    def _encode_messages(messages: Sequence[Message]) -> list[MessageParam]:
        """把中立消息编成 Anthropic wire 形状(出站翻译,Client 私有)。

        三类中立角色的映射:
        - user:纯文本,原样成为 user 消息;
        - assistant:中立块数组编成 text / tool_use 块;空块数组落成空串
          (Anthropic 拒绝空 content 数组);
        - tool:编成 tool_result 块塞进 role="user" 消息——Anthropic 没有 tool 角色。
          连续的工具结果必须合并进同一条 user 消息,否则会出现连续 user 消息而
          违反角色交替约束(该合并逻辑原在 session/service.py,随出站翻译一并迁入)。

        ToolResult 的 tool_name / arguments 是 AgentOS 自有的排障字段,
        Anthropic 协议无对应位置,不发给模型。
        """
        encoded: list[dict[str, Any]] = []
        # 角色分派与形状校验已在还原领域消息时完成(harness.domain.context.messages_from_rows)。
        for domain_message in messages:
            if isinstance(domain_message, UserMessage):
                if not domain_message.artifacts:
                    encoded.append({"role": "user", "content": domain_message.text})
                    continue
                blocks: list[dict[str, Any]] = []
                if domain_message.text:
                    blocks.append({"type": "text", "text": domain_message.text})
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
                    blocks.append({"type": "text", "text": label})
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
                    blocks.append(
                        {
                            "type": "image",
                            "source": {
                                "type": "base64",
                                "media_type": media_type,
                                "data": encoded_image,
                            },
                        }
                    )
                encoded.append({"role": "user", "content": blocks})
            elif isinstance(domain_message, AssistantMessage):
                # 原样遍历不重排:思考块的落库序即 Anthropic 要求的回传序。
                assistant_blocks: list[dict[str, Any]] = []
                for neutral_block in domain_message.blocks:
                    encoded_block = _encode_assistant_block(neutral_block)
                    if encoded_block is not None:
                        assistant_blocks.append(encoded_block)
                if assistant_blocks:
                    encoded.append({"role": "assistant", "content": assistant_blocks})
                else:
                    encoded.append({"role": "assistant", "content": ""})
            else:
                block = _encode_tool_result(domain_message)
                if encoded and _is_tool_result_carrier(encoded[-1]):
                    encoded[-1]["content"].append(block)
                else:
                    encoded.append({"role": "user", "content": [block]})
        # 接口层用 dict[str, Any] 承载动态 JSON,此处收窄为 SDK 的 TypedDict。
        return cast("list[MessageParam]", encoded)

    def _encode_context(self, context: Context[None]) -> RequestBody:
        return {
            "system": self._encode_system(context.instruction),
            "messages": self._encode_messages(context.messages),
            "tools": self._encode_tools(context.tools),
        }

    async def count_context_input(
        self, context: Context[None], settings: ModelSettings,
    ) -> int | None:
        """独立统计完整的 Messages 输入，供生成预算和多模态预览复用。"""
        model_id = settings.require_model_id()
        max_tokens = settings.max_tokens or app_settings.llm_default_max_tokens
        thinking = self._thinking_kwargs(settings.effort, max_tokens)
        options = {key: value for key, value in thinking.items() if value is not NOT_GIVEN}
        request = {"model": model_id, **self._encode_context(context), **options}
        effective_timeout = settings.timeout if settings.timeout is not None else self.timeout

        async def count(body: RequestBody) -> int | None:
            async with AsyncAnthropic(
                base_url=self.base_url,
                api_key=self.api_key,
                max_retries=0,
                timeout=effective_timeout if effective_timeout is not None else NOT_GIVEN,
            ) as client:
                try:
                    result = await client.messages.count_tokens(**body)
                except APIStatusError as exc:
                    if exc.status_code in {404, 405, 501}:
                        raise CountEndpointUnsupported() from exc
                    raise
                return getattr(result, "input_tokens", None)

        endpoint = (self.base_url, self.api_key)
        return await count_with_capability_cache(endpoint, model_id, request, count)

    async def stream(
        self,
        context: Context[None],
        settings: ModelSettings,
    ) -> AsyncGenerator[ModelStreamEvent]:
        """流式调用,产出中立 ModelStreamEvent。instruction 传块元组时可携带 cache 断点。

        领域入参经私有 _encode_system / _encode_messages / _encode_tools 编成 SDK 形状;
        SDK 原始事件在内部经 _AnthropicChunkAdapter 消化,不外露;
        流末尾以恰好一个 TURN_RESULT 事件收尾(含终局文本、工具调用与用量)。
        模型名取 settings.model_id,别名与云厂商区域前缀原样透传,不做改写。
        思考参数按 settings.effort 现场计算,未指定时沿用端点默认(.env 默认关)。
        """
        effective_timeout = settings.timeout if settings.timeout is not None else self.timeout
        model = settings.require_model_id()
        max_tokens = settings.max_tokens or app_settings.llm_default_max_tokens
        thinking = self._thinking_kwargs(settings.effort, max_tokens)
        request = {
            "max_tokens": max_tokens,
            "model": model,
            **self._encode_context(context),
            **thinking,
        }
        async with AsyncAnthropic(
            base_url=self.base_url,
            api_key=self.api_key,
            max_retries=self.max_retries,
            timeout=effective_timeout if effective_timeout is not None else NOT_GIVEN,
        ) as client:
            stream = self._stream_message(client, request, settings)
            if settings.report_context_usage and not settings.capacity_checked:
                capacity = self.capacity.cached(model)
                if capacity is not None:
                    yield ModelStreamEvent(
                        kind=ModelEventKind.CONTEXT_MEASUREMENT,
                        context_measurement=ContextMeasurement(capacity=capacity),
                    )
                else:
                    count_client = client.with_options(max_retries=0)
                    measure = partial(self.capacity.measure, model, count_client)
                    stream = stream_with_measurements(stream, [measure])
            async with aclosing(stream):
                async for event in stream:
                    yield event

    async def _stream_message(
        self, client: AsyncAnthropic, request: RequestBody, settings: ModelSettings
    ) -> AsyncGenerator[ModelStreamEvent]:
        # 适配器生命周期即单次调用:流开始创建,结束即弃。
        adapter = _AnthropicChunkAdapter()
        final_output_tokens: object = None
        # 建流和迭代都可能抛 SDK 异常(含流中途的 error 事件),统一在此转成中立异常。
        try:
            async with (
                GenerationMeter(settings, self.provider, streaming=True) as meter,
                client.messages.stream(**request) as stream,
            ):
                meter.request_id = getattr(stream, "request_id", None)
                async for event in stream:
                    chunk = _chunk_dict(event)
                    meter.observe_anthropic(chunk)
                    if chunk.get("type") == "message_delta":
                        delta_usage = chunk.get("usage")
                        if isinstance(delta_usage, dict):
                            final_output_tokens = delta_usage.get("output_tokens")
                    elif settings.report_context_usage and chunk.get("type") == "message_start":
                        message = chunk.get("message")
                        usage = message.get("usage") if isinstance(message, dict) else None
                        start_usage = _map_usage(usage)
                        if start_usage is not None:
                            # message_start 已给出本次真实输入，含缓存，生成中无需重复发送完整历史。
                            input_tokens = start_usage.context_input_tokens(self.provider)
                            output_tokens = None
                            if start_usage.output_tokens_known:
                                output_tokens = start_usage.output_tokens
                            yield ModelStreamEvent(
                                kind=ModelEventKind.CONTEXT_MEASUREMENT,
                                context_measurement=ContextMeasurement(
                                    input_tokens=input_tokens,
                                    output_tokens=output_tokens,
                                    input_is_estimated=False,
                                ),
                            )
                    for neutral_event in adapter.adapt(chunk):
                        yield neutral_event

                # 流耗尽后由 SDK 聚合出完整消息,合成 message_final 交给适配器产出 TURN_RESULT。
                final = await stream.get_final_message()

                usage = None
                if hasattr(final, "usage") and final.usage is not None:
                    usage = final.usage.model_dump(mode="json", warnings=False)
                    # 缺少 message_delta 时 SDK 会保留首帧输出数，不能把它当作终局用量。
                    usage["output_tokens"] = final_output_tokens
                    self._log_cache_usage(usage)
                final_content = [
                    block.model_dump(mode="json", warnings=False) for block in final.content
                ]
                message_final = {
                    "type": "message_final",
                    "stop_reason": final.stop_reason,
                    "usage": usage,
                    "content": final_content,
                }
                terminal = adapter.adapt(message_final)
                meter.confirm_stream_result(terminal[0].result)
        except AnthropicError as exc:
            raise _to_model_error(exc) from exc
        for neutral_event in terminal:
            yield neutral_event

    @staticmethod
    def _log_cache_usage(usage: dict[str, Any]) -> None:
        """记录 prompt cache 命中情况。

        写入按 1.25 倍计费、读取按 0.1 倍，故 write 常态不为 0 说明前缀在被反复
        击穿（多为易失内容排在了稳定内容之前）。低于模型最小可缓存长度时不报错，
        只是两项都为 0。
        """
        write = usage.get("cache_creation_input_tokens") or 0
        read = usage.get("cache_read_input_tokens") or 0
        if not write and not read:
            return
        logger.info(
            "prompt cache 使用情况: 写入=%d 读取=%d 未缓存=%d",
            write,
            read,
            usage.get("input_tokens") or 0,
            extra={"cache_write": write, "cache_read": read},
        )

    async def complete_structured[O: BaseModel](
        self,
        context: Context[O],
        settings: ModelSettings,
    ) -> O:
        """用 tool use 强制结构化输出，校验失败时回灌错误重试一次。

        结果落在独立的 tool_use block，模型的思考与寒暄留在 text block，二者互不干扰，
        因此不依赖端点是否实现 output_config 结构化输出。tool use 自 2024 年 GA，
        第三方中转普遍支持。校验由 Pydantic 在客户端完成。
        settings.timeout 作用于单次请求，客户端级超时仍取端点配置。
        """
        output_format = context.require_output_type()
        system_prompt = context.text_instruction()
        model = settings.require_model_id()
        max_tokens = settings.max_tokens or STRUCTURED_DEFAULT_MAX_TOKENS
        timeout = settings.timeout
        client = AsyncAnthropic(
            base_url=self.base_url,
            api_key=self.api_key,
            max_retries=self.max_retries,
            # 同 stream():None 转 NOT_GIVEN,保留 SDK 默认超时而非禁用超时。
            timeout=self.timeout if self.timeout is not None else NOT_GIVEN,
        )
        # Anthropic 的 input_schema 接受标准 JSON Schema，含 $defs/$ref 的嵌套模型可直接使用。
        tool: ToolParam = {
            "name": _STRUCTURED_TOOL_NAME,
            "description": "提交本次任务的结构化结果，所有字段必须严格符合 input_schema。",
            "input_schema": output_format.model_json_schema(),
            # 要求服务端将工具入参也纳入约束解码；不支持该字段的端点会忽略它，
            # 降级为普通 tool use 而不会报错。
            "strict": True,
        }
        # 首轮直接用领域消息编码;回灌重试时要原样回放 SDK 块(含签名思考),故后续轮次是 wire 形状。
        conversation: list[Any] = list(self._encode_messages(context.messages))
        effective_max_tokens = self._structured_max_tokens(settings.effort, max_tokens)
        thinking_kwargs = self._thinking_kwargs(settings.effort, effective_max_tokens)
        thinking = thinking_kwargs["thinking"]
        thinking_on = isinstance(thinking, dict) and thinking["type"] != "disabled"
        # 开启思考时API只允许auto工具选择，不能强制tool或temperature=0。
        request_options: dict[str, Any]
        if thinking_on:
            request_options = {"tool_choice": {"type": "auto"}}
        else:
            request_options = {
                "tool_choice": ToolChoiceToolParam(type="tool", name=_STRUCTURED_TOOL_NAME),
                "temperature": 0,
            }
        structured_system = (system_prompt or "") + (
            "\n请完成必要思考后，必须调用emit_structured_output工具提交结果。"
            "不要用普通文本替代结构化结果。"
        )
        last_error: ValidationError | None = None
        logical_id = (settings.usage and settings.usage.logical_call_id) or uuid7()

        # 首轮 + 一次回灌重试：把 ValidationError 原文交回模型，让它自行修正字段。
        for attempt in range(2):
            request: dict[str, Any] = {
                "max_tokens": effective_max_tokens,
                "model": model,
                "system": structured_system,
                "messages": cast("list[MessageParam]", conversation),
                "tools": [tool],
                **request_options,
                **thinking_kwargs,
                # 显式None会禁用SDK超时，未指定时保留客户端默认值。
                "timeout": timeout if timeout is not None else NOT_GIVEN,
            }
            meter = GenerationMeter(
                settings,
                self.provider,
                streaming=thinking_on,
                logical_call_id=logical_id,
                retry=attempt,
            )
            try:
                async with meter:
                    if thinking_on:
                        # 每次尝试逐帧取用量，后续校验或断流均不会丢掉已收到的计数。
                        async with client.messages.stream(**request) as stream:
                            meter.request_id = getattr(stream, "request_id", None)
                            if settings.usage is not None:
                                async for event in stream:
                                    meter.observe_anthropic(_chunk_dict(event))
                            response = await stream.get_final_message()
                    else:
                        response = await client.messages.create(**request)
                        meter.observe_response(response)
                    meter.stop_reason = getattr(response, "stop_reason", None) or meter.stop_reason
                    for block in response.content:
                        if block.type == "tool_use" and block.name == _STRUCTURED_TOOL_NAME:
                            tool_block = block
                            break
                    else:
                        raise ValueError(f"结构化输出缺失，stop_reason={response.stop_reason}")

                    try:
                        return output_format.model_validate(tool_block.input)
                    except ValidationError as exc:
                        last_error = exc
                        meter.error_type = type(exc).__name__
            except AnthropicError as exc:
                raise _to_model_error(exc) from exc
            if attempt == 0:
                assert last_error is not None
                logger.warning(
                    "结构化输出校验失败，回灌错误重试，模型=%s 目标类型=%s 错误数=%d",
                    model,
                    output_format.__name__,
                    last_error.error_count(),
                )
                # 必须回放 assistant 的 tool_use 轮，再以 tool_result 承载错误，
                # 否则会出现连续 user 消息而违反角色交替约束。
                conversation = [
                    *conversation,
                    {
                        "role": "assistant",
                        # 必须保留带签名的思考块，单独回放tool_use会破坏连续性。
                        "content": [
                            block.model_dump(mode="json", warnings=False)
                            for block in response.content
                        ],
                    },
                    {
                        "role": "user",
                        "content": [
                            {
                                "type": "tool_result",
                                "tool_use_id": tool_block.id,
                                "is_error": True,
                                "content": (
                                    "参数未通过 schema 校验，请修正后重新调用该工具。"
                                    f"错误详情：{last_error}"
                                ),
                            }
                        ],
                    },
                ]

        # 重试后仍不合法，抛出最后一次 ValidationError 以保留字段级错误信息。
        assert last_error is not None
        raise last_error
