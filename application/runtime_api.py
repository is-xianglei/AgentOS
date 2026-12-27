"""运行会话、iframe 引导和 Application Runtime SDK 路由。"""

from datetime import datetime
from typing import Annotated, Any, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, Request, Response, status
from pydantic import BaseModel

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from application import preview, runtime_actions, runtime_context
from application.action_service import ApplicationActionService
from application.definition import RuntimeCapabilities
from application.runtime_service import (
    ActionInput,
    ApplicationRuntimeService,
    RuntimeAccess,
    RuntimeBinding,
    RuntimeMode,
)
from core.responses import ApiResponse, ok
from ontology_runtime.queries import AggregateQuery, ObjectQuery, RelatedQuery
from session.schemas import SessionResponse

router = APIRouter()
RUNTIME = "/{application_id}/runtime/{session_id}"
ONTOLOGY = RUNTIME + "/ontologies/{ontology_id}"


class RuntimeIdentity(BaseModel):
    application_id: UUID
    application_version_id: UUID
    edit_sequence: int
    build_id: UUID
    session_id: UUID
    page_instance_id: UUID
    mode: RuntimeMode
    sdk_version: str
    protocol_version: Literal[1] = 1
    ontologies: tuple[RuntimeBinding, ...]


class BootstrapResponse(BaseModel):
    identity: RuntimeIdentity
    capabilities: RuntimeCapabilities
    preview_url: str
    expires_at: datetime


class InstanceResponse(BaseModel):
    id: str
    fields: dict[str, Any]


class PageResponse(BaseModel):
    items: list[InstanceResponse]
    total: int
    page: int
    page_size: int


class MetricResponse(BaseModel):
    operation: str
    field: str | None = None
    value: int | float | None


class AggregateResponse(BaseModel):
    metrics: list[MetricResponse]


class ActionResponse(BaseModel):
    log_id: UUID
    status: Literal["pending", "executing", "success", "failed", "rejected"]
    message: str | None = None


async def _access(
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    session_id: UUID,
    build_id: UUID | None = None,
) -> RuntimeAccess:
    return await ApplicationRuntimeService(db).resolve(
        workspace_id, current_user.id, session_id, application_id=application_id, build_id=build_id
    )


Access = Annotated[RuntimeAccess, Depends(_access)]


@router.post(
    "/{application_id}/runtime-sessions",
    summary="为指定正式版创建运行会话",
    status_code=status.HTTP_201_CREATED,
    response_model=ApiResponse[SessionResponse],
)
async def create_runtime_session(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    version_id: UUID | None = None,
) -> dict[str, object]:
    data = await runtime_context.create_runtime_session(
        db, current_user.id, workspace_id, application_id, version_id
    )
    return ok(data, request)


@router.get(
    RUNTIME + "/bootstrap",
    summary="获取应用运行身份、可用能力与临时资源地址",
    response_model=ApiResponse[BootstrapResponse],
)
async def bootstrap(
    request: Request,
    response: Response,
    db: DatabaseSession,
    access: Access,
    page_instance_id: UUID,
) -> dict[str, object]:
    artifact = await preview.authorize_preview_access(
        db,
        access.workspace_id,
        access.user_id,
        access.application_id,
        access.build_id,
        published=access.mode == "production",
        reserve=True,
    )
    ticket, expires_at = preview.issue_preview_ticket(artifact, access.user_id)
    url = request.url_for("application_preview_file", ticket=ticket, path=artifact.entrypoint)
    response.headers["Cache-Control"] = "no-store"
    response.headers["Referrer-Policy"] = "no-referrer"
    identity = RuntimeIdentity(
        application_id=access.application_id,
        application_version_id=access.application_version_id,
        edit_sequence=access.edit_sequence,
        build_id=access.build_id,
        session_id=access.session_id,
        page_instance_id=page_instance_id,
        mode=access.mode,
        sdk_version=access.sdk_version,
        ontologies=access.ontologies,
    )
    data = BootstrapResponse(
        identity=identity,
        capabilities=access.capabilities,
        preview_url=url.path,
        expires_at=expires_at,
    )
    return ok(data, request)


@router.post(
    ONTOLOGY + "/objects/{object_type_id}/list",
    summary="查询应用授权的本体实例",
    response_model=ApiResponse[PageResponse],
)
async def object_list(
    request: Request,
    db: DatabaseSession,
    access: Access,
    ontology_id: UUID,
    object_type_id: UUID,
    payload: ObjectQuery,
) -> dict[str, object]:
    data = await ApplicationRuntimeService(db).read(
        access, ontology_id, "objects.list", str(object_type_id), payload.model_dump()
    )
    return ok(data, request)


@router.get(
    ONTOLOGY + "/objects/{object_type_id}/instances/{instance_id}",
    summary="查询本体实例详情",
    response_model=ApiResponse[InstanceResponse],
)
async def object_detail(
    request: Request,
    db: DatabaseSession,
    access: Access,
    ontology_id: UUID,
    object_type_id: UUID,
    instance_id: str,
) -> dict[str, object]:
    data = await ApplicationRuntimeService(db).read(
        access, ontology_id, "objects.detail", str(object_type_id), {}, instance_id
    )
    return ok(data, request)


@router.post(
    ONTOLOGY + "/objects/{object_type_id}/aggregate",
    summary="按授权范围聚合本体实例",
    response_model=ApiResponse[AggregateResponse],
    response_model_exclude_unset=True,
)
async def object_aggregate(
    request: Request,
    db: DatabaseSession,
    access: Access,
    ontology_id: UUID,
    object_type_id: UUID,
    payload: AggregateQuery,
) -> dict[str, object]:
    data = await ApplicationRuntimeService(db).read(
        access, ontology_id, "objects.aggregate", str(object_type_id), payload.model_dump()
    )
    return ok(data, request)


@router.post(
    ONTOLOGY + "/links/{link_type_id}/related",
    summary="按授权关系方向查询对端实例",
    response_model=ApiResponse[PageResponse],
)
async def related_objects(
    request: Request,
    db: DatabaseSession,
    access: Access,
    ontology_id: UUID,
    link_type_id: UUID,
    payload: RelatedQuery,
) -> dict[str, object]:
    data = await ApplicationRuntimeService(db).read(
        access, ontology_id, "links.related", str(link_type_id), payload.model_dump()
    )
    return ok(data, request)


@router.post(
    ONTOLOGY + "/actions/{action_id}/run",
    summary="按本体治理规则执行应用动作",
    response_model=ApiResponse[ActionResponse],
    response_model_exclude_unset=True,
)
async def run_action(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    session_id: UUID,
    ontology_id: UUID,
    action_id: UUID,
    payload: ActionInput,
    build_id: UUID | None = None,
) -> dict[str, object]:
    access = await ApplicationRuntimeService(db).resolve(
        workspace_id,
        current_user.id,
        session_id,
        application_id=application_id,
        build_id=build_id,
        for_write=True,
    )
    data = await runtime_actions.run_action(
        db, access, ontology_id, str(action_id), payload.model_dump()
    )
    return ok(data, request)


@router.get(
    ONTOLOGY + "/actions/{action_id}/logs/{log_id}",
    summary="查询应用动作审批及执行结果",
    response_model=ApiResponse[ActionResponse],
    response_model_exclude_unset=True,
)
async def action_status(
    request: Request,
    db: DatabaseSession,
    access: Access,
    ontology_id: UUID,
    action_id: UUID,
    log_id: UUID,
) -> dict[str, object]:
    data = await ApplicationActionService(db).action_status(
        access, ontology_id, str(action_id), log_id
    )
    return ok(data, request)
