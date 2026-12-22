"""主 Agent 的应用开发上下文。每个会话固定到一个可编辑的草稿版本。"""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.ext.asyncio import AsyncSession

from application.runtime_context import APPLICATION_PREVIEW_TOOLS
from core.errors import AgentException
from harness.domain.prompts.application import render_application_development
from session.contexts import ContextKind, register_context_kind
from session.models import (
    APPLICATION_DEVELOPMENT_KIND,
    APPLICATION_TARGET_KIND,
    SessionContextRecord,
)
from session.schemas import SessionResponse
from session.service import SessionContextView, SessionService

if TYPE_CHECKING:
    from application.service import ApplicationDevelopmentContext
    from harness.domain.tool import ToolContext

APPLICATION_DEVELOPMENT_TOOLS = (
    "application_describe_draft",
    "application_list_files",
    "application_read_file",
    "application_apply_file_changes",
    "application_wait_for_build",
    *APPLICATION_PREVIEW_TOOLS,
)


class ApplicationDevelopmentState(BaseModel):
    """仅保存会话的乐观并发基线，源码和绑定始终按目标版本解析。"""

    model_config = ConfigDict(extra="forbid")
    expected_edit_sequence: int = Field(ge=0)


async def _bind(
    service: SessionService,
    session_id: UUID,
    user_id: UUID,
    workspace_id: UUID,
    target: ApplicationDevelopmentContext,
) -> SessionContextView:
    state = ApplicationDevelopmentState(expected_edit_sequence=target.edit_sequence)
    metadata = {
        "application_id": str(target.application_id),
        "application_version_id": str(target.application_version_id),
        "mode": "development",
    }
    return await service.bind_context(
        session_id,
        user_id,
        workspace_id,
        kind=APPLICATION_DEVELOPMENT_KIND,
        target_kind=APPLICATION_TARGET_KIND,
        target_id=target.application_version_id,
        state=state.model_dump(mode="json"),
        metadata=metadata,
    )


async def bind_development_context(
    db: AsyncSession,
    session_id: UUID,
    user_id: UUID,
    workspace_id: UUID,
    application_id: UUID,
    version_id: UUID,
) -> SessionContextView:
    """校验会话与应用开发权限后激活对应的草稿。"""
    from application.service import ApplicationService

    target = await ApplicationService(db).get_development_context(
        workspace_id, user_id, application_id, version_id, lock=True
    )
    return await _bind(SessionService(db), session_id, user_id, workspace_id, target)


async def create_development_session(
    db: AsyncSession,
    user_id: UUID,
    workspace_id: UUID,
    application_id: UUID,
    version_id: UUID,
) -> SessionResponse:
    """创建普通主 Agent 会话并在同一事务中绑定草稿。"""
    from application.service import ApplicationService

    target = await ApplicationService(db).get_development_context(
        workspace_id, user_id, application_id, version_id, lock=True
    )
    service = SessionService(db)
    session = await service.create(user_id=user_id, workspace_id=workspace_id)
    await _bind(service, session.id, user_id, workspace_id, target)
    return await service.response(session, user_id, workspace_id)


async def _resolve_target(
    db: AsyncSession,
    context: SessionContextRecord | SessionContextView,
    user_id: UUID,
    workspace_id: UUID,
    *,
    lock: bool = False,
) -> ApplicationDevelopmentContext:
    from application.service import ApplicationService

    if context.target_kind != APPLICATION_TARGET_KIND or context.target_id is None:
        raise AgentException.message(
            "应用开发上下文目标无效", status_code=409, error_code="application_context_invalid"
        )
    return await ApplicationService(db).get_development_context(
        workspace_id, user_id, None, context.target_id, lock=lock
    )


async def _can_write(
    db: AsyncSession,
    context: SessionContextRecord,
    user_id: UUID,
    workspace_id: UUID,
) -> bool:
    try:
        await SessionService(db).require_write_access(context.session_id, user_id, workspace_id)
        await _resolve_target(db, context, user_id, workspace_id)
        return True
    except AgentException:
        return False


APPLICATION_DEVELOPMENT_CONTEXT_KIND = ContextKind(
    key=APPLICATION_DEVELOPMENT_KIND,
    target_kind=APPLICATION_TARGET_KIND,
    state_model=ApplicationDevelopmentState,
    tool_pack=APPLICATION_DEVELOPMENT_TOOLS,
    # 会话沙箱与应用构建沙箱是两个工作区。技能仍可查阅，源码统一经草稿工具读写。
    hidden_tools=(
        "Read",
        "Write",
        "Edit",
        "Glob",
        "Grep",
        "Bash",
        "BashOutput",
        "BashStop",
        "BashList",
        "SkillRun",
    ),
    prompt_fragment=render_application_development,
    resolve_target=_resolve_target,
    can_write=_can_write,
)
register_context_kind(APPLICATION_DEVELOPMENT_CONTEXT_KIND)


async def load_development_context(
    db: AsyncSession,
    ctx: ToolContext,
    *,
    lock: bool = True,
) -> tuple[SessionContextView, ApplicationDevelopmentContext]:
    """每次工具执行都重新解析本轮固定的草稿，发布后禁止继续写入。"""
    if (
        ctx.profile != "lead"
        or ctx.turn_id is None
        or ctx.user_id is None
        or ctx.workspace_id is None
    ):
        raise AgentException.message(
            "应用开发工具仅允许主 Agent 在工作区会话中调用", status_code=403
        )
    sessions = SessionService(db)
    context = await sessions.require_turn_context(
        ctx.session_id,
        ctx.turn_id,
        ctx.user_id,
        ctx.workspace_id,
        APPLICATION_DEVELOPMENT_KIND,
        lock=False,
    )
    # 发布先锁应用再清理会话。工具按相同顺序取锁，避免互相等待。
    target = await _resolve_target(db, context, ctx.user_id, ctx.workspace_id, lock=lock)
    if lock:
        context = await sessions.require_turn_context(
            ctx.session_id,
            ctx.turn_id,
            ctx.user_id,
            ctx.workspace_id,
            APPLICATION_DEVELOPMENT_KIND,
        )
    return context, target
