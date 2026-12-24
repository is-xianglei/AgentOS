"""模型调用上下文：一次调用要交给模型的指令、消息、工具与输出类型。

``Context`` 只描述「说什么」，不描述「怎么调」：模型名、思考强度、输出上限等调用参数
在应用层的 ModelSettings 里按调用传入。模型输入以 instruction、messages 和 tools 为准，
分段归属、工具来源及召回正文另用于统计，不写进供应商请求。
"""

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from core.context_usage import ContextBreakdown, ContextCategory
from core.errors import AgentException
from harness.domain.messages import Message, ToolResult, UserMessage, message_from_row
from harness.domain.prompts.artifacts import DOCUMENT_ATTACHMENT, IMAGE_ATTACHMENT


@dataclass(frozen=True)
class ToolSpec:
    """中立工具描述。各家客户端自行编码成本家 tools 参数形状。"""

    name: str
    description: str
    input_schema: dict[str, Any] = field(default_factory=dict)
    source: str | None = None


@dataclass(frozen=True)
class PromptBlock:
    """中立 system prompt 块。

    cache_breakpoint=True 表示「此块末尾是一个缓存断点」,语义中立;
    Anthropic 编码为 cache_control={"type": "ephemeral"},
    不支持缓存的 provider 直接忽略该标志并拼接纯文本。
    """

    text: str
    cache_breakpoint: bool = False
    sections: tuple[tuple[ContextCategory, str], ...] = ()


@dataclass(frozen=True)
class Context[O]:
    """一次模型调用的输入。

    output_type 为 None 表示流式调用；结构化调用传入 Pydantic 模型类，客户端据此约束输出。
    instruction 传块元组时可携带缓存断点，传字符串即整段纯文本。
    """

    instruction: str | tuple[PromptBlock, ...] | None
    messages: tuple[Message, ...]
    tools: tuple[ToolSpec, ...] = ()
    output_type: type[O] | None = None
    recalled_memory: str | None = None

    def require_output_type(self) -> type[O]:
        """取结构化输出的目标类型，缺失时抛中文异常。"""
        if self.output_type is None:
            raise AgentException.message("结构化输出缺少目标类型")
        return self.output_type

    def text_instruction(self) -> str | None:
        """取纯文本指令；结构化输出不支持缓存断点块，传块元组时抛中文异常。"""
        if isinstance(self.instruction, tuple):
            raise AgentException.message("结构化输出的指令只支持纯文本")
        return self.instruction


def estimate_context_input(context: Context[None]) -> tuple[ContextBreakdown, bool]:
    """估算已组装输入的文本分项，并标记是否包含需要单独计数的内联图片。"""
    breakdown = dict.fromkeys(ContextCategory, 0)
    instruction = context.instruction
    if isinstance(instruction, str):
        breakdown[ContextCategory.SYSTEM_PROMPT] = (len(instruction.encode()) + 3) // 4
    elif instruction is not None:
        for block in instruction:
            sections = block.sections or ((ContextCategory.SYSTEM_PROMPT, block.text),)
            for category, text in sections:
                # 每段保留拼接分隔符的近似开销。
                breakdown[category] += (len(text.encode()) + 5) // 4

    for tool in context.tools:
        definition = {
            "name": tool.name,
            "description": tool.description,
            "schema": tool.input_schema,
        }
        text = json.dumps(definition, ensure_ascii=False, separators=(",", ":"))
        category = ContextCategory.TOOLS
        if (tool.source or "").startswith("mcp:"):
            category = ContextCategory.MCP
        breakdown[category] += (len(text.encode()) + 3) // 4

    has_images = False
    for message in context.messages:
        if isinstance(message, UserMessage):
            text = message.text
            for artifact in message.artifacts:
                template = DOCUMENT_ATTACHMENT
                if artifact.data is not None or artifact.content_type.startswith("image/"):
                    template = IMAGE_ATTACHMENT
                if artifact.data is not None:
                    has_images = True
                text += template.format(
                    filename=artifact.filename, artifact_id=artifact.artifact_id,
                )
        else:
            content: dict[str, Any] | list[dict[str, Any]]
            if isinstance(message, ToolResult):
                content = message.model_content()
            else:
                content = message.to_content()
            text = json.dumps(content, ensure_ascii=False, separators=(",", ":"))
        breakdown[ContextCategory.CONVERSATION] += (len(text.encode()) + 3) // 4 + 3

    if context.recalled_memory:
        tokens = (len(context.recalled_memory.encode()) + 3) // 4
        tokens = min(tokens, breakdown[ContextCategory.CONVERSATION])
        breakdown[ContextCategory.CONVERSATION] -= tokens
        breakdown[ContextCategory.MEMORY] += tokens

    return tuple(breakdown.items()), has_images


def messages_from_rows(rows: Iterable[Mapping[str, Any]]) -> tuple[Message, ...]:
    """把落库/上下文里的中立消息字典批量还原为领域消息，形状非法时抛中文异常。"""
    return tuple(message_from_row(row.get("role"), row.get("content")) for row in rows)
