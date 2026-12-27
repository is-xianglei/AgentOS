"""主 Agent 的系统指令组装和已组装输入的用量估算。"""

from collections.abc import Awaitable, Callable
from datetime import date
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from core.context_usage import ContextWindow
from harness.app.context_budget import assess_context
from harness.app.ports import ModelSettings, ResolvedModel
from harness.domain.context import Context
from harness.domain.memory import MemoryRecall
from harness.domain.roles.assistant import Assistant
from runtime.turn_config import TurnConfiguration
from session.contexts import get_context_kind
from session.service import SessionView

type ContextWindowEstimator = Callable[
    [AsyncSession, SessionView, list[dict[str, Any]]], Awaitable[ContextWindow | None]
]


def lead_role(
    session: SessionView,
    configuration: TurnConfiguration,
    *,
    skills_catalog: str,
    memory: MemoryRecall | None,
    active_plan: str | None = None,
    context_material: str | None = None,
) -> Assistant:
    """按会话绑定选择指令，再追加当前会话上下文的提示片段。"""
    session_prompt = session.system_prompt
    if configuration.agent_id is not None:
        session_prompt = configuration.agent_prompt
    kind = get_context_kind(configuration.context_kind) if configuration.context_kind else None
    return Assistant(
        today=date.today(),
        skills_catalog=skills_catalog,
        delegate_catalog=configuration.delegate_catalog,
        team_roster=configuration.team_roster,
        session_prompt=session_prompt,
        context_prompt=configuration.context_prompt,
        context_limits=kind.prompt_limits if kind else None,
        context_material=context_material,
        memory=memory,
        plan_content=active_plan,
    )


async def estimate_context_window(
    context: Context[None], model: ResolvedModel, settings: ModelSettings,
) -> ContextWindow | None:
    """按实际组成估算文本输入。内联图片使用供应商的完整输入计数。"""
    budget = await assess_context(context, model, settings, preview=True)
    if budget.has_images and budget.measured_input_tokens is None:
        return None
    return budget.window(settings.model_id, "completed")
