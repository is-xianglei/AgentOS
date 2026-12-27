"""主代理只组装中立输入。运行时提供日期、目录、记忆、计划和本次业务快照。"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date

from core.context_usage import ContextCategory
from harness.domain.context import Context, PromptBlock, ToolSpec
from harness.domain.memory import MemoryRecall
from harness.domain.messages import Message, ToolResult, UserMessage
from harness.domain.prompts.application import APPLICATION_WORKSPACE_GUIDANCE, plan_release_spec
from harness.domain.prompts.lead import (
    DELEGATE_CATALOG_HEADER,
    EDIT_GUIDANCE,
    FINAL_GUIDANCE,
    LEAD_SYSTEM_PROMPT,
    QUESTION_GUIDANCE,
    SKILLS_CATALOG_HEADER,
    TEXT_QUESTION_GUIDANCE,
    TOOL_GUIDANCE,
    render_environment,
)
from harness.domain.prompts.memory import MEMORY_TRUST_RULES
from harness.domain.prompts.plan_mode import plan_agent_spec, render_plan_mode_instructions
from harness.domain.prompts.subagents import VERIFICATION_RESULT_GUIDANCE
from harness.domain.prompts.team import TEAM_ROSTER_HEADER
from harness.domain.review import APPLICATION_WORKSPACE_TOOLS


@dataclass(frozen=True)
class Assistant:
    """目录在回合内复用。plan_content 为 None 表示普通模式，空串表示尚未写入。"""

    today: date
    skills_catalog: str | None = None
    delegate_catalog: str | None = None
    team_roster: str | None = None
    session_prompt: str | None = None
    context_prompt: str | None = None
    context_limits: str | None = None
    context_material: str | None = None
    memory: MemoryRecall | None = None
    plan_content: str | None = None

    def instruction(
        self, tool_names: frozenset[str], *, final: bool = False,
    ) -> tuple[PromptBlock, ...]:
        """在稳定段末尾设置缓存断点，最新计划和收尾限制置于其后。"""
        sections = self._stable_sections(tool_names)
        stable = tuple((key, text.strip()) for key, text in sections)
        stable_text = "\n\n".join(text for _, text in stable)
        blocks = [PromptBlock(text=stable_text, cache_breakpoint=True, sections=stable)]
        if self.plan_content is not None:
            plan = render_plan_mode_instructions(self.plan_content, tool_names)
            blocks.append(PromptBlock(text=plan))
        if final:
            blocks.append(PromptBlock(text=FINAL_GUIDANCE))
        return tuple(blocks)

    def context(
        self, messages: Sequence[Message], tools: Sequence[ToolSpec], *, final: bool = False,
    ) -> Context[None]:
        """动态材料随本次调用计入预算，不写入历史或摘要，也不提升为系统指令。"""
        visible: list[ToolSpec] = []
        if not final:
            for spec in tools:
                if self.plan_content is not None and spec.name == "Agent":
                    spec = plan_agent_spec(spec)
                elif self.plan_content is not None and spec.name == "application_ontology_releases":
                    spec = plan_release_spec(spec)
                visible.append(spec)
        names = frozenset(spec.name for spec in visible)
        prefix = self.memory.message_prefix if self.memory is not None else None
        recalled_memory = None
        if prefix and any(
            isinstance(message, UserMessage)
            and (message.text == prefix or message.text.startswith(f"{prefix}\n\n"))
            for message in messages
        ):
            recalled_memory = prefix
        current = tuple(messages)
        if self.context_material:
            current += (UserMessage(text=self.context_material),)
        instruction = self.instruction(names, final=final)
        if final and any(
            isinstance(message, ToolResult)
            and message.tool_name == "Agent"
            and message.arguments.get("agent_type") == "verification"
            for message in messages
        ):
            # 收尾时已移除 Agent 工具描述，保留解读既有验收回执所需的规则。
            instruction = (*instruction, PromptBlock(text=VERIFICATION_RESULT_GUIDANCE))
        return Context(
            instruction=instruction,
            messages=current,
            tools=tuple(visible),
            recalled_memory=recalled_memory,
        )

    def final_context(self, messages: Sequence[Message]) -> Context[None]:
        """轮次耗尽时只保留结论所需的事实和约束。"""
        return self.context(messages, (), final=True)

    def _stable_sections(self, names: frozenset[str]) -> list[tuple[ContextCategory, str]]:
        """操作提示与工具可见性一致，规划和无工具收尾仍保留会话限制。"""
        system = ContextCategory.SYSTEM_PROMPT
        sections = [
            (system, LEAD_SYSTEM_PROMPT),
            (system, render_environment(self.today, names)),
            (system, MEMORY_TRUST_RULES),
        ]
        if names:
            sections.append((system, TOOL_GUIDANCE))
            question = QUESTION_GUIDANCE if "AskUserQuestion" in names else TEXT_QUESTION_GUIDANCE
            sections.append((system, question))
        if names.intersection({"Write", "Edit"}):
            sections.append((system, EDIT_GUIDANCE))
        if self.plan_content is None and APPLICATION_WORKSPACE_TOOLS <= names:
            sections.append((system, APPLICATION_WORKSPACE_GUIDANCE))
        if "Skill" in names and self.skills_catalog and self.skills_catalog.strip():
            catalog = f"{SKILLS_CATALOG_HEADER}\n{self.skills_catalog.strip()}"
            sections.append((ContextCategory.SKILLS, catalog))
        if self.plan_content is None and "Agent" in names and self.delegate_catalog:
            sections.append((system, f"{DELEGATE_CATALOG_HEADER}\n{self.delegate_catalog.strip()}"))
        if "SendMessage" in names and self.team_roster:
            sections.append((system, f"{TEAM_ROSTER_HEADER}\n{self.team_roster.strip()}"))
        if self.session_prompt and self.session_prompt.strip():
            sections.append((system, self.session_prompt))
        if names and self.plan_content is None and self.context_prompt:
            sections.append((system, self.context_prompt))
        elif self.context_limits:
            sections.append((system, self.context_limits))
        return sections
