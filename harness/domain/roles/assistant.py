"""主 Agent 角色：把一个回合的运行态组装成发给模型的 Context。

系统提示的段序按易失性单调排列：恒定文案 → 环境 → Memory 规则 → skills 目录 →
可委派 Agent 目录 → Team 成员名单 → 会话指令 → Memory 目录 → Plan Mode 指令。最易失的段放在末尾，
其前的稳定前缀才能跨回合复用提示缓存。角色不做 I/O：目录、记忆、Plan 正文、工作目录与日期
都由运行时读好后传进来。
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date

from core.context_usage import ContextCategory
from harness.domain.context import Context, PromptBlock, ToolSpec
from harness.domain.memory import MemoryRecall
from harness.domain.messages import Message, UserMessage
from harness.domain.prompts.lead import (
    DELEGATE_CATALOG_HEADER,
    LEAD_SYSTEM_PROMPT,
    MEMORY_CATALOG_HEADER,
    SKILLS_CATALOG_HEADER,
    render_environment,
)
from harness.domain.prompts.memory import MEMORY_TRUST_RULES
from harness.domain.prompts.plan_mode import render_plan_mode_instructions
from harness.domain.prompts.team import TEAM_ROSTER_HEADER


@dataclass(frozen=True)
class Assistant:
    """主 Agent 一个回合的组装输入；系统指令按回合冻结，消息与工具按轮传入。

    字段按易失性从低到高声明，与系统提示的分段顺序一致。段是否加载取决于真实状态
    （目录是否为空、会话是否带指令），不靠在消息里搜关键词。
    memory 只用 instruction（记忆目录）；message_prefix 由会话加载按本轮起始消息 ID 拼进
    messages，角色不再重复拼接。plan_content 为 None 表示不在 Plan Mode，空串表示计划尚未写入。
    """

    cwd: str
    today: date
    skills_catalog: str | None = None
    # 可委派的自建 Agent 目录；只有未绑定自建 Agent 的默认 Agent 会传入。
    delegate_catalog: str | None = None
    # Team 会话的成员名单（成员名与角色）；整个会话不变，只有 Team 会话的回合会传入。
    team_roster: str | None = None
    session_prompt: str | None = None
    memory: MemoryRecall | None = None
    plan_content: str | None = None

    def instruction(self) -> tuple[PromptBlock, ...]:
        """组装带缓存断点的系统指令块。

        两个断点：稳定段末尾一个（跨回合复用），Memory 目录末尾一个（供同一回合内多轮工具
        迭代复用完整系统指令）。Plan 正文随计划编辑而变，属易失段，不设断点，以免击穿前两段的
        缓存前缀。断点如何落成各家 SDK 形状由客户端编码决定，不支持缓存的 provider 忽略该标志。
        """
        # 段文案多以换行结尾（如 LEAD_SYSTEM_PROMPT），拼接前逐段 strip，保证段间恰好一个空行。
        stable = tuple((key, text.strip()) for key, text in self._stable_sections())
        stable_text = "\n\n".join(text for _, text in stable)
        blocks = [PromptBlock(text=stable_text, cache_breakpoint=True, sections=stable)]
        catalog = self.memory.instruction if self.memory is not None else None
        if catalog and catalog.strip():
            memory_text = f"{MEMORY_CATALOG_HEADER}\n{catalog.strip()}".strip()
            blocks.append(
                PromptBlock(
                    text=memory_text,
                    cache_breakpoint=True,
                    sections=((ContextCategory.MEMORY, memory_text),),
                )
            )
        if self.plan_content is not None:
            blocks.append(PromptBlock(text=render_plan_mode_instructions(self.plan_content)))
        return tuple(blocks)

    def context(self, messages: Sequence[Message], tools: Sequence[ToolSpec]) -> Context[None]:
        """本轮调用的 Context：本回合冻结的系统指令、本轮消息与本轮可见工具。"""
        prefix = self.memory.message_prefix if self.memory is not None else None
        recalled_memory = None
        if prefix and any(
            isinstance(message, UserMessage)
            and (message.text == prefix or message.text.startswith(f"{prefix}\n\n"))
            for message in messages
        ):
            recalled_memory = prefix
        return Context(
            instruction=self.instruction(),
            messages=tuple(messages),
            tools=tuple(tools),
            recalled_memory=recalled_memory,
        )

    def final_context(self, messages: Sequence[Message]) -> Context[None]:
        """轮次耗尽后的收尾调用：同一份系统指令，不带工具，迫使模型直接作答。"""
        return self.context(messages, ())

    def _stable_sections(self) -> list[tuple[ContextCategory, str]]:
        """保留段的归属，统计用量时沿用发送给模型的拼接顺序和缓存断点。"""
        system = ContextCategory.SYSTEM_PROMPT
        sections = [
            (system, LEAD_SYSTEM_PROMPT),
            (system, render_environment(self.cwd, self.today)),
            (system, MEMORY_TRUST_RULES),
        ]
        if self.skills_catalog and self.skills_catalog.strip():
            catalog = f"{SKILLS_CATALOG_HEADER}\n{self.skills_catalog.strip()}"
            sections.append((ContextCategory.SKILLS, catalog))
        if self.delegate_catalog and self.delegate_catalog.strip():
            sections.append((system, f"{DELEGATE_CATALOG_HEADER}\n{self.delegate_catalog.strip()}"))
        if self.team_roster and self.team_roster.strip():
            sections.append((system, f"{TEAM_ROSTER_HEADER}\n{self.team_roster.strip()}"))
        if self.session_prompt and self.session_prompt.strip():
            sections.append((system, self.session_prompt))
        return sections
