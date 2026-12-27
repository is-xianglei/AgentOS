"""队友角色：子代理规格之上叠加身份头，把一次推进的历史组装成 Context。

队友的历史逐条落库（team_member_messages），身份块是历史首条 user 消息，由首个轮次边界写入，
缺身份块的旧历史由运行时在读出时补上。记忆正文只拼进请求副本，跳过身份块。
单轮协作的身份与权限提示仅在模型请求中追加，避免污染后续激活。
"""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from harness.domain.context import Context, ToolSpec
from harness.domain.messages import Message
from harness.domain.prompts.teammate import (
    IDENTITY_BLOCK_MARKER,
    IDENTITY_BLOCK_PREFIX,
    render_identity_block,
    render_teammate_header,
)
from harness.domain.roles.subagent import SubAgentSpec, prepend_memory_prefix, with_memory_rules


def is_identity_block(content: Any) -> bool:
    """历史首条是否已是身份块；是则唤醒时不再重复注入。"""
    return (
        isinstance(content, str)
        and content.startswith(IDENTITY_BLOCK_PREFIX)
        and IDENTITY_BLOCK_MARKER in content
    )


@dataclass(frozen=True)
class Teammate:
    """队友角色：规格、团队身份与父回合继承的记忆正文。"""

    spec: SubAgentSpec
    session_id: UUID
    name: str
    role: str
    memory_prefix: str | None = None
    coordinated: bool = False

    def identity_block(self) -> str:
        """历史首条的身份块文本。"""
        return render_identity_block(self.session_id, self.name, self.role)

    def instruction(self, tools: Sequence[ToolSpec] | None = None) -> str:
        """系统提示：身份头 + 规格提示词，继承记忆时追加 Memory 规则。"""
        if tools is None:
            names = set(self.spec.allowed_tools or ()).difference(self.spec.disallowed_tools)
        else:
            names = {tool.name for tool in tools}
        header = render_teammate_header(
            self.session_id, self.name, self.role, coordinated=self.coordinated, tool_names=names,
        )
        prompt = header + (self.spec.system_prompt or "")
        prompt = with_memory_rules(prompt, self.memory_prefix)
        if self.coordinated and self.spec.critical_reminder:
            prompt = f"{prompt}\n\n{self.spec.critical_reminder}"
        return prompt

    def context(self, messages: Sequence[Message], tools: Sequence[ToolSpec]) -> Context[None]:
        """本轮调用的 Context：记忆正文拼到身份块之后的第一条用户消息前。"""
        return Context(
            instruction=self.instruction(tools),
            messages=prepend_memory_prefix(messages, self.memory_prefix),
            tools=tuple(tools),
        )
