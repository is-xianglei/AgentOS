"""OpenAI 客户端实现:中立消息出站编码、裸 chunk 流式适配与结构化输出。"""

import base64
import json
import logging
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from typing import Any, cast

from openai import NOT_GIVEN, APIConnectionError, APIStatusError, AsyncOpenAI, OpenAIError
from openai.types.chat import ChatCompletionFunctionToolParam, ChatCompletionMessageParam
from pydantic import BaseModel

from core.config import settings as app_settings
from core.errors import AgentException
from core.events import BlockType, ToolInfo, Usage
from harness.adapters.models.reasoning import ReasoningLevels, resolve_level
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
    AssistantMessage,
    Message,
    ThinkingBlock,
    ToolCall,
    ToolResult,
    UserMessage,
)
from harness.domain.prompts.artifacts import DOCUMENT_ATTACHMENT, IMAGE_ATTACHMENT

logger = logging.getLogger(__name__)


# OpenAI 的 role="tool" 消息没有 is_error 字段(Anthropic 的 tool_result 有)。
# 该信号不能静默丢弃——否则模型分不清工具返回的是结果还是失败原因,故编成
# 内容前缀显式下发。前缀刻意用方括号中文标记而非裸 "error:",避免与工具自身
# 输出的 "error: ..." 文本(如 subagent 的权限拒绝语)混淆。
_TOOL_ERROR_PREFIX = "[工具执行失败] "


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


def _map_usage(usage: dict[str, Any]) -> Usage:
    """把 OpenAI 的 usage 字段映射成中立 Usage。

    cache_creation_input_tokens 恒 0:OpenAI 无显式缓存写入概念,
    Usage 该字段本就缺省 0。缓存命中读取在 prompt_tokens_details.cached_tokens。
    """
    details = usage.get("prompt_tokens_details") or {}
    return Usage(
        input_tokens=int(usage.get("prompt_tokens", 0) or 0),
        output_tokens=int(usage.get("completion_tokens", 0) or 0),
        cache_read_input_tokens=int(details.get("cached_tokens", 0) or 0),
    )


@dataclass
class _PendingToolCall:
    """适配过程中正在累积的工具调用状态。"""

    ref: int
    tool_id: str
    tool_name: str
    args_buffer: str = ""


class _OpenAIChunkAdapter:
    """把 OpenAI 裸 chunk 适配成中立 ModelStreamEvent 序列(模块私有)。

    生命周期为单次 stream() 调用:流开始时创建,结束即弃。
    OpenAI 没有块索引概念,block_ref 由本类自建:思考块恒占 0、文本块恒占 1
    (各自首个非空增量时开块),工具块占 2 + tool_call.index;编号顺序即 DeepSeek
    下发顺序(reasoning_content 先于 content)。block_ref 只需单次调用内唯一,
    turn 级全局 index 由 TurnEventAssembler 分配。

    收束点是 finish_reason 非空的那个 chunk(OpenAI 无显式 block_stop 事件):
    文本块补 BLOCK_STOP,各工具块入参一次性解析并产出 TOOL_USE——工具块不发
    BLOCK_STOP,由装配器统一补发,provider 侧不参与协议决策。终局四字段全部
    自累积,不依赖 get_final_completion():后者在 finish_reason 为 length /
    content_filter 时抛异常取代返回值,已生成内容会随之丢失。

    THINKING_DELTA 来自 delta.reasoning_content:该字段是 DeepSeek 对 Chat
    Completions 的私有扩展,不在 SDK 的 ChoiceDelta 类型内,故只能从裸 chunk
    的 dict 里读——这也是本类不走 SDK .stream() helper 的又一处收益。
    标准 OpenAI 端点不下发该字段,届时思考块自然不开,无需额外分支。
    """

    # 思考块与文本块的固定 block_ref;不产出 BLOCK_START 就不会有空块,占位是安全的。
    _THINKING_REF = 0
    _TEXT_REF = 1
    # 工具块的 block_ref 起点,跳开上面两个占位。
    _TOOL_REF_BASE = 2

    def __init__(self) -> None:
        self._thinking_open = False
        self._thinking_parts: list[str] = []
        self._text_open = False
        self._text_parts: list[str] = []
        # 键为 OpenAI 的 tool_call.index(与 block_ref 差 _TOOL_REF_BASE)。
        self._tool_calls: dict[int, _PendingToolCall] = {}
        self._usage: Usage | None = None
        self._stop_reason: str | None = None
        self._finished = False
        self._finished_tool_calls: list[ToolCall] = []

    def adapt(self, chunk: dict[str, Any]) -> list[ModelStreamEvent]:
        """适配单个裸 chunk 为零或多个中立事件。

        usage 只在末 chunk 出现(choices 为空、需显式开启 include_usage),
        故与 choices 分支独立记录;role-only 首 chunk、空 delta 等噪声不产出事件。
        """
        usage = chunk.get("usage")
        if isinstance(usage, dict):
            self._usage = _map_usage(usage)
        choices = chunk.get("choices") or []
        if not choices:
            return []
        choice = choices[0] or {}
        delta = choice.get("delta") or {}
        events: list[ModelStreamEvent] = []
        events.extend(self._on_thinking_delta(delta.get("reasoning_content")))
        events.extend(self._on_text_delta(delta.get("content")))
        events.extend(self._on_tool_calls(delta.get("tool_calls") or []))
        finish_reason = choice.get("finish_reason")
        if finish_reason:
            events.extend(self._on_finish(finish_reason))
        return events

    def finalize(self) -> list[ModelStreamEvent]:
        """流耗尽后产出 TURN_RESULT 终结事件。

        终局必须晚于收束产出:usage 在 finish_reason 之后的末 chunk 才到达,
        在收束点直接产出 TURN_RESULT 会恒丢用量。未见 finish_reason 即流意外
        中断:不产出 TURN_RESULT,由装配器抛「LLM 流未产出终局结果」,
        沿用现有失败语义,不新增分支。
        """
        if not self._finished:
            return []
        thinking_text = "".join(self._thinking_parts)
        result = ModelTurnResult(
            text="".join(self._text_parts),
            tool_calls=self._finished_tool_calls,
            # OpenAI 侧无签名概念,整段思考归并为单个 ThinkingBlock;
            # 保持列表形状是为了与 Anthropic 的多段带签名思考共用中立结构。
            thinking=[ThinkingBlock(text=thinking_text)] if thinking_text else [],
            usage=self._usage,
            stop_reason=self._stop_reason,
        )
        return [ModelStreamEvent(kind=ModelEventKind.TURN_RESULT, result=result)]

    def _on_thinking_delta(self, content: Any) -> list[ModelStreamEvent]:
        """处理思考增量:首个非空增量开块,空串与非字符串视为噪声。

        DeepSeek 未开启思考模式时 reasoning_content 恒为 None/缺失,
        走噪声分支自然不开块,故无需读配置判断是否开启。
        """
        if not isinstance(content, str) or not content:
            return []
        events: list[ModelStreamEvent] = []
        if not self._thinking_open:
            self._thinking_open = True
            events.append(
                ModelStreamEvent(
                    kind=ModelEventKind.BLOCK_START,
                    block_ref=self._THINKING_REF,
                    block_type=BlockType.THINKING,
                )
            )
        self._thinking_parts.append(content)
        events.append(
            ModelStreamEvent(
                kind=ModelEventKind.THINKING_DELTA, block_ref=self._THINKING_REF, text=content
            )
        )
        return events

    def _close_thinking(self) -> list[ModelStreamEvent]:
        """思考块收束。思考先于正文下发,首个正文增量即可闭块,无需等到收束点。"""
        if not self._thinking_open:
            return []
        self._thinking_open = False
        return [ModelStreamEvent(kind=ModelEventKind.BLOCK_STOP, block_ref=self._THINKING_REF)]

    def _on_text_delta(self, content: Any) -> list[ModelStreamEvent]:
        """处理文本增量:首个非空增量开块,空串与非字符串视为噪声。

        开块前先关思考块:DeepSeek 先发完 reasoning_content 再发 content,
        正文一开始就意味着思考已结束,提前闭块让前端能立刻收起思考区域。
        """
        if not isinstance(content, str) or not content:
            return []
        events: list[ModelStreamEvent] = self._close_thinking()
        if not self._text_open:
            self._text_open = True
            events.append(
                ModelStreamEvent(
                    kind=ModelEventKind.BLOCK_START,
                    block_ref=self._TEXT_REF,
                    block_type=BlockType.TEXT,
                )
            )
        self._text_parts.append(content)
        events.append(
            ModelStreamEvent(kind=ModelEventKind.TEXT_DELTA, block_ref=self._TEXT_REF, text=content)
        )
        return events

    def _on_tool_calls(self, tool_calls: list[Any]) -> list[ModelStreamEvent]:
        """处理工具调用增量:首个增量开块并登记 id/name,后续只累积入参字符串。"""
        events: list[ModelStreamEvent] = []
        for raw in tool_calls:
            if not isinstance(raw, dict) or not isinstance(raw.get("index"), int):
                raise AgentException.message(
                    "工具调用增量缺少 index,无法与已开块配对",
                    {"tool_call": str(raw)[:200]},
                )
            tool_call_index = raw["index"]
            function = raw.get("function") or {}
            pending = self._tool_calls.get(tool_call_index)
            if pending is None:
                tool_id = raw.get("id") or ""
                tool_name = function.get("name") or ""
                if not tool_id or not tool_name:
                    # 无静默兜底:缺 id 会让后续 tool_result 无法配对,缺 name 无法路由工具。
                    raise AgentException.message(
                        "工具调用首个增量缺少 id 或 name",
                        {"tool_name": tool_name, "tool_call_id": tool_id},
                    )
                pending = _PendingToolCall(
                    ref=self._TOOL_REF_BASE + tool_call_index,
                    tool_id=tool_id,
                    tool_name=tool_name,
                )
                self._tool_calls[tool_call_index] = pending
                events.append(
                    ModelStreamEvent(
                        kind=ModelEventKind.BLOCK_START,
                        block_ref=pending.ref,
                        block_type=BlockType.TOOL_USE,
                    )
                )
            # 后续增量只带入参片段,拼到收束点再统一解析。
            arguments = function.get("arguments")
            if isinstance(arguments, str):
                pending.args_buffer += arguments
        return events

    def _on_finish(self, finish_reason: str) -> list[ModelStreamEvent]:
        """收束:文本块补 BLOCK_STOP,各工具块入参一次性解析产出 TOOL_USE。

        stop_reason 原样带出不归一成 Anthropic 词汇表:该字段无枚举约束,
        强行归一会丢失 content_filter 这类各家独有的语义,由上层判读。
        """
        self._finished = True
        self._stop_reason = finish_reason
        # 只有思考、无正文也无工具时思考块仍开着,在此兜底闭合。
        events: list[ModelStreamEvent] = self._close_thinking()
        if self._text_open:
            self._text_open = False
            events.append(
                ModelStreamEvent(kind=ModelEventKind.BLOCK_STOP, block_ref=self._TEXT_REF)
            )
        for tc_index in sorted(self._tool_calls):
            pending = self._tool_calls[tc_index]
            tool_input = self._parse_tool_input(pending)
            self._finished_tool_calls.append(
                ToolCall(id=pending.tool_id, tool_name=pending.tool_name, arguments=tool_input)
            )
            events.append(
                ModelStreamEvent(
                    kind=ModelEventKind.TOOL_USE,
                    block_ref=pending.ref,
                    tool=ToolInfo(id=pending.tool_id, name=pending.tool_name, input=tool_input),
                )
            )
        return events

    @staticmethod
    def _parse_tool_input(pending: _PendingToolCall) -> dict[str, Any]:
        """解析累积完整的工具入参 JSON;空串视为无参数调用。"""
        if not pending.args_buffer:
            return {}
        try:
            return json.loads(pending.args_buffer)
        except json.JSONDecodeError as exc:
            # 无静默兜底:兜成 {} 会让工具带空参执行,失败原因在链路上彻底消失。
            raise AgentException.message(
                "工具调用入参 JSON 解析失败",
                {"tool_name": pending.tool_name, "tool_call_id": pending.tool_id},
            ) from exc


class OpenAIClient(ModelClient):
    def __init__(
        self,
        model: str,
        api_key: str | None = None,
        base_url: str | None = None,
        max_retries: int = 2,
        timeout: float | None = None,
        thinking_protocol: str = "deepseek",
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
        self.max_retries = max_retries
        self.timeout = timeout
        self.thinking_protocol = thinking_protocol
        self.fast_reasoning_effort = fast_reasoning_effort
        self.reasoning_levels = reasoning_levels

    def _thinking_kwargs(self, effort: Effort | None) -> dict[str, Any]:
        """按本次思考强度产出流式与结构化共用的思考参数。"""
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
    def _encode_tools(
        tools: Sequence[ToolSpec] | None,
    ) -> list[ChatCompletionFunctionToolParam]:
        """把中立工具描述编成 OpenAI 嵌套的 function tool 形状。"""
        return [
            ChatCompletionFunctionToolParam(
                type="function",
                function={
                    "name": spec.name,
                    "description": spec.description,
                    "parameters": spec.input_schema,
                },
            )
            for spec in (tools or [])
        ]

    @staticmethod
    def _encode_messages(messages: Sequence[Message]) -> list[ChatCompletionMessageParam]:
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
                reasoning = "".join(block.text for block in domain_message.thinking)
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
            response = await client.chat.completions.parse(
                model=model,
                # 接口层统一用 dict[str, Any] 承载动态 JSON，此处收窄为 SDK 的 TypedDict。
                messages=cast("list[ChatCompletionMessageParam]", openai_messages),
                response_format=output_format,
                max_completion_tokens=max_tokens,
                **sampling,
                **thinking_kwargs,
            )
        except OpenAIError as exc:
            raise _to_model_error(exc) from exc

        parsed = response.choices[0].message.parsed
        if parsed is None:
            raise ValueError(
                f"结构化输出缺失，finish_reason={response.choices[0].finish_reason}"
            )
        return parsed

    async def stream(
        self,
        context: Context[None],
        settings: ModelSettings,
    ) -> AsyncIterator[ModelStreamEvent]:
        """流式调用,产出中立 ModelStreamEvent。

        走 create(stream=True) 裸 chunk 路径而非 .stream() helper:后者对每个
        工具强制 strict=True 校验(strict 模式倒逼改全部工具 schema,且与
        Anthropic 侧不对称),且其 get_final_completion() 在 finish_reason 为
        length / content_filter 时抛异常取代返回值。裸 chunk 经模块私有
        _OpenAIChunkAdapter 消化,原始格式不外露;流以恰好一个 TURN_RESULT
        收尾(含终局文本、工具调用与用量)。

        与 Anthropic 侧的结构差异:system 不是顶层参数,包成 messages 首条
        role="system" 消息(空串时不插入);终局由适配器自累积产出。

        模型名取 settings.model_id;思考参数按 settings.effort 现场计算,
        未指定时沿用端点默认(.env 由 openai_thinking_enabled 控制,默认关)。
        """
        client = AsyncOpenAI(
            base_url=self.base_url,
            api_key=self.api_key,
            max_retries=self.max_retries,
            # 客户端级 timeout 显式传 None 会被 SDK 视为「禁用超时」,
            # 此处转成 NOT_GIVEN 以保留 SDK 的默认超时计算。
            timeout=self.timeout if self.timeout is not None else NOT_GIVEN,
        )

        openai_messages: list[Any] = []
        system_text = self._encode_system(context.instruction)
        if system_text:
            openai_messages.append({"role": "system", "content": system_text})
        openai_messages.extend(self._encode_messages(context.messages))

        max_tokens = settings.max_tokens or app_settings.llm_default_max_tokens
        request_kwargs: dict[str, Any] = {
            "model": settings.require_model_id(),
            "messages": openai_messages,
            "max_completion_tokens": max_tokens,
            "stream": True,
            # 不显式开启则 usage 恒为 None(SDK 不会自动注入该选项)。
            "stream_options": {"include_usage": True},
        }
        # 空 tools 不传该参数:部分兼容网关对空 tools: [] 报 400。
        if context.tools:
            request_kwargs["tools"] = self._encode_tools(context.tools)
        request_kwargs.update(self._thinking_kwargs(settings.effort))

        # 适配器生命周期即单次调用:流开始创建,结束即弃。
        adapter = _OpenAIChunkAdapter()
        # async with 保证消费方提前中断(用户取消、Agent 提前收束)时底层 HTTP 连接
        # 被显式关闭而非留给 GC;否则解释器回收异步生成器时会抛
        # "generator didn't stop after athrow()"。Anthropic 侧由 messages.stream()
        # 的上下文管理器承担同一职责。
        # 建流和迭代都可能抛 SDK 异常(含流中途的 error 事件),统一在此转成中立异常。
        try:
            async with await client.chat.completions.create(**request_kwargs) as raw_stream:
                async for chunk in raw_stream:
                    chunk_dict = (
                        chunk.model_dump(mode="json", warnings=False)
                        if hasattr(chunk, "model_dump")
                        else cast("dict[str, Any]", chunk)
                    )
                    for neutral_event in adapter.adapt(chunk_dict):
                        yield neutral_event
        except OpenAIError as exc:
            raise _to_model_error(exc) from exc
        for neutral_event in adapter.finalize():
            yield neutral_event
