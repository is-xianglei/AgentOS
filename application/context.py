"""主 Agent 的应用开发上下文。每个会话固定到一个可编辑的草稿版本。"""

from __future__ import annotations

import asyncio
from pathlib import PurePosixPath
from typing import TYPE_CHECKING
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.ext.asyncio import AsyncSession

from application.actions import read_editable_source
from application.runtime_context import (
    APPLICATION_PREVIEW_TOOLS,
    collaboration_pages,
    create_bound_runtime_session,
)
from application.schemas import ApplicationWindowResponse
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from harness.domain.prompts.application import (
    DEVELOPMENT_LIMITS,
    SHADCN_SKILL_PATH,
    render_application_development,
)
from session.contexts import CollaborationSource, ContextKind, register_context_kind
from session.models import (
    APPLICATION_DEVELOPMENT_KIND,
    APPLICATION_TARGET_KIND,
    SessionContextRecord,
)
from session.schemas import SessionResponse
from session.service import SessionContextView, SessionService

if TYPE_CHECKING:
    from application.runtime_service import RuntimeMode
    from application.service import ApplicationDevelopmentContext
    from harness.domain.tool import ToolContext

APPLICATION_DEVELOPMENT_TOOLS = (
    "application_describe_draft",
    "application_save_draft",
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


async def open_application_window(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    application_id: UUID,
    version_id: UUID,
    mode: RuntimeMode,
) -> ApplicationWindowResponse:
    """独立窗口固定访问模式。先锁定并授权目标，再复用会话，刷新时不会重复建会话。"""
    from application.runtime_service import ApplicationRuntimeService
    from application.service import ApplicationService

    draft = None
    if mode == "development":
        await AuthorizationService(db).require(workspace_id, user_id, Permission.APPLICATION_WRITE)
        draft = await ApplicationService(db).get_development_context(
            workspace_id, user_id, application_id, version_id, lock=True
        )
        name = draft.name
    else:
        version_id, name = await ApplicationRuntimeService(db).production_target(
            workspace_id, user_id, application_id, version_id
        )

    service = SessionService(db)
    session_id = await service.active_application_session_id(
        workspace_id, user_id, version_id, development=draft is not None
    )
    if session_id is None:
        if draft is not None:
            session = await service.create(user_id=user_id, workspace_id=workspace_id)
            session_id = session.id
            await _bind(service, session_id, user_id, workspace_id, draft)
        else:
            runtime = await create_bound_runtime_session(
                service, user_id, workspace_id, application_id, version_id
            )
            session_id = runtime.id
    return ApplicationWindowResponse(application_name=name, session_id=session_id)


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


_SOURCE_SUFFIXES = frozenset({
    ".ts", ".tsx", ".js", ".jsx", ".mjs", ".css", ".less", ".scss", ".vue", ".html",
})
_ENTRY_PATHS = ("src/App.tsx", "src/App.jsx", "src/App.vue", "src/App.css", "src/main.tsx")


def template_ui_skill(protected_files: tuple[str, ...]) -> dict[str, str | list[str]] | None:
    """只认草稿所绑定模板的保护清单，避免历史应用或用户添加的同名文件触发技能。"""
    if SHADCN_SKILL_PATH not in protected_files:
        return None

    components: list[str] = []
    examples: list[str] = []
    for path in protected_files:
        file = PurePosixPath(path)
        if file.suffix != ".tsx":
            continue
        directory = file.parent.as_posix()
        if directory == "src/components/ui":
            components.append(file.stem)
        elif directory == "skills/shadcn/examples":
            examples.append(file.stem)
    return {
        "entry": SHADCN_SKILL_PATH,
        "components": sorted(components),
        "examples": sorted(examples),
    }


async def _collaboration_source(
    db: AsyncSession,
    context: SessionContextView,
    turn_id: UUID,
    user_id: UUID,
    workspace_id: UUID,
) -> CollaborationSource:
    """与主线共用开发者、草稿版本和制品检查，不改动会话的编辑基线。"""
    from application.service import ApplicationService

    await AuthorizationService(db).require(workspace_id, user_id, Permission.APPLICATION_READ)
    target = await _resolve_target(db, context, user_id, workspace_id)
    service = ApplicationService(db)
    pages = await collaboration_pages(
        db, context, turn_id, user_id, workspace_id, current_build_id=target.latest_build_id
    )
    build_status = None
    if target.latest_build_id is not None:
        build = await service.get_draft_build(
            workspace_id,
            user_id,
            target.application_id,
            target.application_version_id,
            target.latest_build_id,
        )
        if build is not None:
            build_status = build.status
    data = await service.get_development_source(
        workspace_id,
        user_id,
        target.application_id,
        target.application_version_id,
        target.edit_sequence,
    )
    files = await asyncio.to_thread(read_editable_source, data, target.protected_files)
    # 只分发应用文本源码，排除隐藏文件、环境配置、数据文件与平台模板。
    source = {path: files[path] for path in _ENTRY_PATHS if path in files}
    for path, content in files.items():
        file = PurePosixPath(path)
        if any(part.startswith(".") for part in file.parts):
            continue
        if path == "package.json" or file.suffix.lower() in _SOURCE_SUFFIXES:
            source[path] = content
    details = {
        "name": target.name,
        "application_id": target.application_id,
        "application_version_id": target.application_version_id,
        "edit_sequence": target.edit_sequence,
        "latest_build_id": target.latest_build_id,
        "build_status": build_status,
        "description": target.description,
        "pages": pages,
        "ontology_release_ids": target.ontology_release_ids,
        "definition": target.definition.model_dump(mode="json"),
    }
    ui_skill = template_ui_skill(target.protected_files)
    if ui_skill is not None:
        details["ui_skill"] = ui_skill
    return CollaborationSource(
        "应用开发草稿",
        details,
        files=source,
        edit_sequence=target.edit_sequence,
        build_id=target.latest_build_id,
        build_status=build_status,
    )


async def _verify_build(
    db: AsyncSession,
    context: SessionContextView,
    user_id: UUID,
    workspace_id: UUID,
    edit_sequence: int,
    build_id: UUID,
) -> bool:
    """模型和成员全部返回后再锁草稿，直到本轮验收记录一并提交。"""
    from application.service import ApplicationService

    await AuthorizationService(db).require(workspace_id, user_id, Permission.APPLICATION_READ)
    target = await _resolve_target(db, context, user_id, workspace_id, lock=True)
    if target.edit_sequence != edit_sequence or target.latest_build_id != build_id:
        return False
    service = ApplicationService(db)
    if await service.workspace_dirty(target.application_version_id):
        return False
    build = await service.get_draft_build(
        workspace_id, user_id, target.application_id, target.application_version_id, build_id
    )
    return build is not None and build.status == "succeeded"


APPLICATION_DEVELOPMENT_CONTEXT_KIND = ContextKind(
    key=APPLICATION_DEVELOPMENT_KIND,
    target_kind=APPLICATION_TARGET_KIND,
    state_model=ApplicationDevelopmentState,
    tool_pack=APPLICATION_DEVELOPMENT_TOOLS,
    builtin_skills=("application-development",),
    # 开发沙箱只运行前台命令，后台命令和技能脚本不能绕过工作区的写入边界。
    hidden_tools=(
        "OntologyList",
        "OntologyRunAction",
        "OntologySemanticWrite",
        "OntologySentinel",
        "BashOutput",
        "BashStop",
        "BashList",
        "SkillRun",
    ),
    prompt_fragment=render_application_development,
    prompt_limits=DEVELOPMENT_LIMITS,
    resolve_target=_resolve_target,
    can_write=_can_write,
    collaboration_source=_collaboration_source,
    verify_build=_verify_build,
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
        not ctx.is_context_lead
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
