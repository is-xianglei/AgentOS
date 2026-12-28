"""本体驱动应用和版本生命周期接口。"""

import logging
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, File, Header, Query, Request, UploadFile, status
from fastapi.responses import StreamingResponse
from redis.exceptions import RedisError

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from application.actions import MAX_SOURCE_BYTES
from application.build_logs import (
    START_CURSOR,
    cursor_key,
    follow_application_build_logs,
    get_application_build_log_store,
    validate_build_log_cursor,
)
from application.commands import CommandResult, record_result
from application.context import (
    bind_development_context,
    create_development_session,
    open_application_window,
)
from application.preview_api import router as preview_router
from application.runtime_api import router as runtime_router
from application.runtime_service import RuntimeMode
from application.schemas import (
    ApplicationBuildResponse,
    ApplicationConfirmRequest,
    ApplicationCreateRequest,
    ApplicationDeleteResult,
    ApplicationDevelopmentContextRequest,
    ApplicationDevelopRequest,
    ApplicationDraftSaveRequest,
    ApplicationPublishRequest,
    ApplicationReleaseEventResponse,
    ApplicationResponse,
    ApplicationRollbackRequest,
    ApplicationRuntimeResponse,
    ApplicationSessionGroupResponse,
    ApplicationVersionResponse,
    ApplicationWindowResponse,
    Page,
    SourceResponse,
    VersionType,
)
from application.service import ApplicationService
from core.errors import AgentException
from core.responses import ApiResponse, ok
from core.sse import sse_response
from database.engine import AsyncSessionLocal
from session.schemas import SessionResponse
from session.service import SessionService

logger = logging.getLogger(__name__)
router = APIRouter()
router.include_router(preview_router)


@router.post(
    "/{application_id}/runtime/{session_id}/commands/{command_id}/result",
    summary="提交主 Agent 页面命令回执",
    response_model=ApiResponse[CommandResult],
)
async def submit_command_result(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    session_id: UUID,
    command_id: UUID,
    payload: CommandResult,
) -> dict[str, object]:
    context = await SessionService(db).require_active_context(
        session_id, current_user.id, workspace_id
    )
    if context.kind not in {"application_runtime", "application_development"}:
        raise AgentException.message("该会话没有应用页面", status_code=409)
    identity = {
        "workspace_id": str(workspace_id),
        "user_id": str(current_user.id),
        "application_id": str(application_id),
        "application_version_id": str(context.target_id),
        "page_instance_id": str(payload.page_instance_id),
    }
    try:
        result = await record_result(session_id, command_id, identity, payload)
    except RedisError as exc:
        logger.exception("记录应用页面命令回执失败，命令 ID=%s", command_id)
        raise AgentException.message("页面命令服务暂不可用", status_code=503) from exc
    return ok(result, request)


router.include_router(runtime_router)
VERSION_PATH = "/{application_id}/versions/{version_id}"
PageNumber = Annotated[int, Query(ge=1, le=2**31 - 1)]
PageSize = Annotated[int, Query(ge=1, le=100)]
SourceFile = Annotated[UploadFile, File(description="完整的应用工程 ZIP")]


@router.post(
    "",
    summary="创建本体驱动应用",
    status_code=status.HTTP_201_CREATED,
    response_model=ApiResponse[ApplicationResponse],
    response_model_exclude_unset=True,
)
async def create_application(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    payload: ApplicationCreateRequest,
) -> dict[str, object]:
    data = await ApplicationService(db).create(workspace_id, current_user.id, payload)
    return ok(data, request)


@router.get(
    "",
    summary="查看应用列表",
    response_model=ApiResponse[Page[ApplicationResponse]],
    response_model_exclude_unset=True,
)
async def list_applications(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    ontology_id: UUID | None = None,
    page: PageNumber = 1,
    page_size: PageSize = 20,
) -> dict[str, object]:
    data = await ApplicationService(db).list_applications(
        workspace_id,
        current_user.id,
        ontology_id=ontology_id,
        page=page,
        page_size=page_size,
    )
    return ok(data, request)


@router.get(
    "/session-groups",
    summary="查询非空应用会话分组",
    response_model=ApiResponse[list[ApplicationSessionGroupResponse]],
)
async def list_application_session_groups(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
) -> dict[str, object]:
    data = await ApplicationService(db).list_session_groups(workspace_id, current_user.id)
    return ok(data, request)


@router.get(
    "/{application_id}",
    summary="查看应用详情",
    response_model=ApiResponse[ApplicationResponse],
    response_model_exclude_unset=True,
)
async def get_application(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
) -> dict[str, object]:
    data = await ApplicationService(db).get_application(
        workspace_id, current_user.id, application_id
    )
    return ok(data, request)


@router.delete(
    "/{application_id}",
    summary="删除应用",
    response_model=ApiResponse[ApplicationDeleteResult],
)
async def delete_application(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
) -> dict[str, object]:
    await ApplicationService(db).delete_application(
        workspace_id, current_user.id, application_id
    )
    return ok(ApplicationDeleteResult(deleted=True), request)


@router.get(
    "/{application_id}/sessions",
    summary="查询应用会话列表",
    response_model=ApiResponse[list[SessionResponse]],
)
async def list_application_sessions(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
) -> dict[str, object]:
    data = await ApplicationService(db).list_sessions(workspace_id, current_user.id, application_id)
    return ok(data, request)


@router.post(
    VERSION_PATH + "/window",
    summary="打开指定版本的独立应用窗口",
    response_model=ApiResponse[ApplicationWindowResponse],
)
async def open_version_window(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    version_id: UUID,
    mode: RuntimeMode,
) -> dict[str, object]:
    data = await open_application_window(
        db, workspace_id, current_user.id, application_id, version_id, mode
    )
    return ok(data, request)


@router.post(
    VERSION_PATH + "/development-sessions",
    summary="创建应用开发会话",
    status_code=status.HTTP_201_CREATED,
    response_model=ApiResponse[SessionResponse],
)
async def create_application_development_session(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    version_id: UUID,
) -> dict[str, object]:
    data = await create_development_session(
        db,
        current_user.id,
        workspace_id,
        application_id,
        version_id,
    )
    return ok(data, request)


@router.post(
    VERSION_PATH + "/development-contexts",
    summary="在主 Agent 会话中打开应用开发上下文",
    response_model=ApiResponse[dict[str, object]],
)
async def bind_application_development_context(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    version_id: UUID,
    payload: ApplicationDevelopmentContextRequest,
) -> dict[str, object]:
    context = await bind_development_context(
        db,
        payload.session_id,
        current_user.id,
        workspace_id,
        application_id,
        version_id,
    )
    return ok(
        {
            "id": str(context.id),
            "session_id": str(context.session_id),
            "application_id": str(application_id),
            "application_version_id": str(context.target_id),
            "status": context.status,
        },
        request,
    )


@router.get(
    VERSION_PATH + "/runtime",
    summary="读取应用构建及预览运行状态",
    response_model=ApiResponse[ApplicationRuntimeResponse],
)
async def get_application_runtime(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    version_id: UUID,
) -> dict[str, object]:
    data = await ApplicationService(db).get_runtime(
        workspace_id, current_user.id, application_id, version_id
    )
    return ok(data, request)


@router.get(
    "/{application_id}/builds/{build_id}",
    summary="读取单次应用构建状态",
    response_model=ApiResponse[ApplicationBuildResponse],
)
async def get_application_build(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    build_id: UUID,
) -> dict[str, object]:
    data = await ApplicationService(db).get_build(
        workspace_id, current_user.id, application_id, build_id
    )
    return ok(data, request)


@router.get(
    "/{application_id}/builds/{build_id}/logs",
    summary="实时订阅应用构建日志",
)
async def subscribe_application_build_logs(
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    build_id: UUID,
    last_event_id: Annotated[str | None, Header(alias="Last-Event-ID")] = None,
) -> StreamingResponse:
    service = ApplicationService(db)
    await service.get_build(workspace_id, current_user.id, application_id, build_id)

    cursor = last_event_id or START_CURSOR
    try:
        validate_build_log_cursor(cursor)
    except ValueError as exc:
        raise AgentException.message(
            "应用构建日志游标格式无效",
            status_code=400,
            error_code="application_build_log_cursor_invalid",
        ) from exc

    async def probe_status() -> dict[str, object]:
        async with AsyncSessionLocal() as status_db:
            build = await ApplicationService(status_db).get_build(
                workspace_id,
                current_user.id,
                application_id,
                build_id,
            )
        return {
            "status": build.status,
            "error_code": build.error_code,
            "error_message": build.error_message,
        }

    store = get_application_build_log_store()
    latest_entry = await store.last_entry(build_id)
    if latest_entry is not None and cursor_key(cursor) > cursor_key(latest_entry[0]):
        raise AgentException.message(
            "应用构建日志游标晚于当前日志",
            status_code=400,
            error_code="application_build_log_cursor_ahead",
        )
    return sse_response(follow_application_build_logs(store, build_id, cursor, probe_status))


@router.post(
    "/{application_id}/builds/{build_id}/retry",
    summary="重试最近一次失败的应用构建",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=ApiResponse[ApplicationBuildResponse],
)
async def retry_application_build(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    build_id: UUID,
) -> dict[str, object]:
    data = await ApplicationService(db).retry_build(
        workspace_id, current_user.id, application_id, build_id
    )
    return ok(data, request)


@router.post(
    VERSION_PATH + "/sources",
    summary="上传应用全量源码 ZIP",
    status_code=status.HTTP_201_CREATED,
    response_model=ApiResponse[SourceResponse],
)
async def upload_source(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    version_id: UUID,
    file: SourceFile,
) -> dict[str, object]:
    contents = await file.read(MAX_SOURCE_BYTES + 1)
    data = await ApplicationService(db).upload_source(
        workspace_id, current_user.id, application_id, version_id, contents
    )
    return ok(data, request)


@router.get(
    VERSION_PATH + "/draft",
    summary="读取当前应用草稿",
    response_model=ApiResponse[ApplicationVersionResponse],
)
async def get_draft(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    version_id: UUID,
) -> dict[str, object]:
    data = await ApplicationService(db).get_version(
        workspace_id, current_user.id, application_id, version_id, draft=True
    )
    return ok(data, request)


@router.put(
    VERSION_PATH + "/draft",
    summary="保存应用草稿",
    response_model=ApiResponse[ApplicationVersionResponse],
)
async def save_draft(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    version_id: UUID,
    payload: ApplicationDraftSaveRequest,
) -> dict[str, object]:
    data = await ApplicationService(db).save_draft(
        workspace_id, current_user.id, application_id, version_id, payload
    )
    return ok(data, request)


@router.get(
    "/{application_id}/versions",
    summary="查询可见应用版本",
    response_model=ApiResponse[Page[ApplicationVersionResponse]],
)
async def list_versions(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    version_type: VersionType | None = None,
    page: PageNumber = 1,
    page_size: PageSize = 20,
) -> dict[str, object]:
    data = await ApplicationService(db).list_versions(
        workspace_id,
        current_user.id,
        application_id,
        version_type=version_type,
        page=page,
        page_size=page_size,
    )
    return ok(data, request)


@router.get(
    VERSION_PATH, summary="查看应用版本", response_model=ApiResponse[ApplicationVersionResponse]
)
async def get_version(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    version_id: UUID,
) -> dict[str, object]:
    data = await ApplicationService(db).get_version(
        workspace_id, current_user.id, application_id, version_id
    )
    return ok(data, request)


@router.delete(
    VERSION_PATH,
    summary="删除未发布的应用分支",
    response_model=ApiResponse[ApplicationDeleteResult],
)
async def delete_application_version(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    version_id: UUID,
    expected_edit_sequence: Annotated[int, Query(ge=0, description="确认删除时的草稿修订号")],
) -> dict[str, object]:
    await ApplicationService(db).delete_version(
        workspace_id, current_user.id, application_id, version_id, expected_edit_sequence
    )
    return ok(ApplicationDeleteResult(deleted=True), request)


@router.post(
    VERSION_PATH + "/develop",
    summary="从正式版派生独立草稿",
    response_model=ApiResponse[ApplicationVersionResponse],
    status_code=status.HTTP_201_CREATED,
)
async def develop(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    version_id: UUID,
    payload: ApplicationDevelopRequest,
) -> dict[str, object]:
    data = await ApplicationService(db).develop(
        workspace_id, current_user.id, application_id, version_id, payload
    )
    return ok(data, request)


@router.post(
    "/{application_id}/builds/{build_id}/confirm",
    summary="确认候选预览加载结果",
    response_model=ApiResponse[ApplicationRuntimeResponse],
)
async def confirm_build(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    build_id: UUID,
    payload: ApplicationConfirmRequest,
) -> dict[str, object]:
    data = await ApplicationService(db).confirm_build(
        workspace_id, current_user.id, application_id, build_id, payload.success
    )
    return ok(data, request)


@router.post(
    "/{application_id}/publish",
    summary="冻结草稿并发布",
    response_model=ApiResponse[ApplicationReleaseEventResponse],
)
async def publish(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    payload: ApplicationPublishRequest,
) -> dict[str, object]:
    data = await ApplicationService(db).release(
        workspace_id, current_user.id, application_id, payload.application_version_id, payload
    )
    return ok(data, request)


@router.post(
    VERSION_PATH + "/rollback",
    summary="切换到历史正式版",
    response_model=ApiResponse[ApplicationReleaseEventResponse],
)
async def rollback(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    version_id: UUID,
    payload: ApplicationRollbackRequest,
) -> dict[str, object]:
    data = await ApplicationService(db).release(
        workspace_id, current_user.id, application_id, version_id, payload
    )
    return ok(data, request)


@router.get(
    "/{application_id}/release-events",
    summary="查询发布与回滚记录",
    response_model=ApiResponse[Page[ApplicationReleaseEventResponse]],
)
async def release_events(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    page: PageNumber = 1,
    page_size: PageSize = 20,
) -> dict[str, object]:
    data = await ApplicationService(db).release_events(
        workspace_id, current_user.id, application_id, page=page, page_size=page_size
    )
    return ok(data, request)
