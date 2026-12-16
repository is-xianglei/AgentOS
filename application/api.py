"""本体驱动应用和草稿修订接口。"""

from typing import Annotated

from fastapi import APIRouter, File, Header, Query, Request, UploadFile, status
from fastapi.responses import StreamingResponse

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from application.actions import MAX_SOURCE_BYTES
from application.build_logs import (
    START_CURSOR,
    cursor_key,
    follow_application_build_logs,
    get_application_build_log_store,
    validate_build_log_cursor,
)
from application.context import bind_development_context, create_development_session
from application.preview_api import router as preview_router
from application.schemas import (
    ApplicationCreateRequest,
    ApplicationDraftResponse,
    ApplicationDraftRestoreRequest,
    ApplicationDraftSaveRequest,
    ApplicationBuildResponse,
    ApplicationRuntimeResponse,
    ApplicationDevelopmentContextRequest,
    ApplicationResponse,
    DatabaseId,
    Page,
    SourceResponse,
)
from application.service import ApplicationService
from core.errors import AgentException
from core.responses import ApiResponse, ok
from core.sse import sse_response
from database.engine import AsyncSessionLocal
from session.schemas import SessionResponse

router = APIRouter()
router.include_router(preview_router)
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
    ontology_id: Annotated[int | None, Query(gt=0, le=2**63 - 1)] = None,
    page: Annotated[int, Query(ge=1, le=2**31 - 1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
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
    application_id: DatabaseId,
) -> dict[str, object]:
    data = await ApplicationService(db).get_application(
        workspace_id, current_user.id, application_id
    )
    return ok(data, request)


@router.post(
    "/{application_id}/development-sessions",
    summary="创建应用开发会话",
    status_code=status.HTTP_201_CREATED,
    response_model=ApiResponse[SessionResponse],
)
async def create_application_development_session(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: DatabaseId,
) -> dict[str, object]:
    data = await create_development_session(
        db,
        current_user.id,
        workspace_id,
        application_id,
    )
    return ok(data, request)


@router.post(
    "/{application_id}/development-contexts",
    summary="在主 Agent 会话中打开应用开发上下文",
    response_model=ApiResponse[dict[str, object]],
)
async def bind_application_development_context(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: DatabaseId,
    payload: ApplicationDevelopmentContextRequest,
) -> dict[str, object]:
    context = await bind_development_context(
        db,
        payload.session_id,
        current_user.id,
        workspace_id,
        application_id,
    )
    return ok(
        {
            "id": str(context.id),
            "session_id": str(context.session_id),
            "application_id": str(context.target_id),
            "status": context.status,
        },
        request,
    )


@router.get(
    "/{application_id}/runtime",
    summary="读取应用构建及预览运行状态",
    response_model=ApiResponse[ApplicationRuntimeResponse],
)
async def get_application_runtime(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: DatabaseId,
) -> dict[str, object]:
    data = await ApplicationService(db).get_runtime(
        workspace_id, current_user.id, application_id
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
    application_id: DatabaseId,
    build_id: DatabaseId,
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
    application_id: DatabaseId,
    build_id: DatabaseId,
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
    application_id: DatabaseId,
    build_id: DatabaseId,
) -> dict[str, object]:
    data = await ApplicationService(db).retry_build(
        workspace_id, current_user.id, application_id, build_id
    )
    return ok(data, request)


@router.post(
    "/{application_id}/sources",
    summary="上传应用全量源码 ZIP",
    status_code=status.HTTP_201_CREATED,
    response_model=ApiResponse[SourceResponse],
)
async def upload_source(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: DatabaseId,
    file: SourceFile,
) -> dict[str, object]:
    contents = await file.read(MAX_SOURCE_BYTES + 1)
    data = await ApplicationService(db).upload_source(
        workspace_id, current_user.id, application_id, contents
    )
    return ok(data, request)


@router.get(
    "/{application_id}/draft",
    summary="读取当前应用草稿",
    response_model=ApiResponse[ApplicationDraftResponse],
)
async def get_draft(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: DatabaseId,
) -> dict[str, object]:
    data = await ApplicationService(db).get_draft(workspace_id, current_user.id, application_id)
    return ok(data, request)


@router.get(
    "/{application_id}/draft/revisions",
    summary="查看应用草稿修订历史",
    response_model=ApiResponse[Page[ApplicationDraftResponse]],
)
async def list_draft_revisions(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: DatabaseId,
    page: Annotated[int, Query(ge=1, le=2**31 - 1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
) -> dict[str, object]:
    data = await ApplicationService(db).list_draft_revisions(
        workspace_id,
        current_user.id,
        application_id,
        page=page,
        page_size=page_size,
    )
    return ok(data, request)


@router.get(
    "/{application_id}/draft/revisions/{revision_id}",
    summary="读取应用草稿历史修订",
    response_model=ApiResponse[ApplicationDraftResponse],
)
async def get_draft_revision(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: DatabaseId,
    revision_id: DatabaseId,
) -> dict[str, object]:
    data = await ApplicationService(db).get_draft_revision(
        workspace_id, current_user.id, application_id, revision_id
    )
    return ok(data, request)


@router.put(
    "/{application_id}/draft",
    summary="保存应用草稿",
    response_model=ApiResponse[ApplicationDraftResponse],
)
async def save_draft(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: DatabaseId,
    payload: ApplicationDraftSaveRequest,
) -> dict[str, object]:
    data = await ApplicationService(db).save_draft(
        workspace_id, current_user.id, application_id, payload
    )
    return ok(data, request)


@router.post(
    "/{application_id}/draft/revisions/{revision_id}/restore",
    summary="恢复应用草稿修订",
    status_code=status.HTTP_201_CREATED,
    response_model=ApiResponse[ApplicationDraftResponse],
)
async def restore_draft(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: DatabaseId,
    revision_id: DatabaseId,
    payload: ApplicationDraftRestoreRequest,
) -> dict[str, object]:
    data = await ApplicationService(db).restore_draft(
        workspace_id,
        current_user.id,
        application_id,
        revision_id,
        payload.base_revision_id,
    )
    return ok(data, request)
