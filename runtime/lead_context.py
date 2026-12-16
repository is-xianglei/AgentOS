"""主 Agent 的系统指令组装和已组装输入的用量估算。"""

from collections.abc import Awaitable, Callable
from datetime import date
from pathlib import Path
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from core.context_usage import ContextWindow
from harness.app.ports import ModelSettings, ResolvedModel
from harness.domain.context import Context, estimate_context_input
from harness.domain.memory import MemoryRecall
from harness.domain.roles.assistant import Assistant
from runtime.turn_config import TurnConfiguration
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
    active_plan: str | None,
) -> Assistant:
    """按会话绑定选择指令，再追加当前会话上下文的提示片段。"""
    session_prompt = session.system_prompt
    if configuration.agent_id is not None:
        session_prompt = configuration.agent_prompt
    if configuration.context_prompt:
        session_prompt = (
            f"{session_prompt}\n\n{configuration.context_prompt}"
            if session_prompt
            else configuration.context_prompt
        )
    return Assistant(
        cwd=str(Path.cwd()),
        today=date.today(),
        skills_catalog=skills_catalog,
        delegate_catalog=configuration.delegate_catalog,
        team_roster=configuration.team_roster,
        session_prompt=session_prompt,
        memory=memory,
        plan_content=active_plan,
    )


async def estimate_context_window(
    context: Context[None], model: ResolvedModel, settings: ModelSettings,
) -> ContextWindow | None:
    """按实际组成估算文本输入。内联图片使用供应商的完整输入计数。"""
    breakdown, has_images = estimate_context_input(context)
    input_tokens = sum(tokens for _, tokens in breakdown)
    if has_images:
        if model.count_input is None:
            return None
        measured = await model.count_input(context, settings)
        if type(measured) is not int or measured <= 0:
            return None
        input_tokens = measured

    return ContextWindow(
        model_id=settings.model_id,
        phase="completed",
        capacity=model.context_capacity(settings.model_id),
        input_tokens=input_tokens,
        output_tokens_so_far=0,
        local_input_breakdown=breakdown,
    )
