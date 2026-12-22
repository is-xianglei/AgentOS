from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession, get_current_active_user
from core.responses import ApiResponse, ok
from workflow import service as workflow_scripts
from workflow.schemas import (
    WorkflowCreateRequest,
    WorkflowDeleteResult,
    WorkflowListResponse,
    WorkflowModeInfo,
    WorkflowResponse,
    WorkflowUpdateRequest,
)
from workflow.service import WorkflowService

router = APIRouter()


@router.post(
    "",
    summary="创建Workflow",
    response_model=ApiResponse[WorkflowResponse],
)
async def create_workflow(
    payload: WorkflowCreateRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    workflow = await workflow_scripts.create_workflow(
        db, workspace_id, current_user.id, payload
    )
    return ok(workflow, request)


@router.get(
    "",
    summary="查询Workflow列表",
    response_model=ApiResponse[WorkflowListResponse],
)
async def list_workflows(
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    keyword: str | None = Query(default=None, max_length=128),
    is_enabled: bool | None = Query(default=None),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    *, db: DatabaseSession,
):
    page = await workflow_scripts.list_workflows(
        db,
        workspace_id,
        current_user.id,
        keyword,
        is_enabled,
        limit,
        offset,
    )
    return ok(page, request)


# 静态路由必须先于 /{workflow_id} 声明，否则 "modes" 会被当成路径参数解析。
@router.get(
    "/modes",
    summary="查询编排模式元数据",
    response_model=ApiResponse[list[WorkflowModeInfo]],
    dependencies=[Depends(get_current_active_user)],
)
async def list_workflow_modes(request: Request, workspace_id: CurrentWorkspaceId):
    modes = [
        WorkflowModeInfo(mode=meta.mode, name=meta.name, description=meta.description)
        for meta in WorkflowService.list_modes()
    ]
    return ok(modes, request)


@router.get(
    "/{workflow_id}",
    summary="查询Workflow详情",
    response_model=ApiResponse[WorkflowResponse],
)
async def get_workflow(
    workflow_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    workflow = await workflow_scripts.read_workflow(
        db, workspace_id, workflow_id, current_user.id
    )
    return ok(workflow, request)


@router.patch(
    "/{workflow_id}",
    summary="更新Workflow",
    response_model=ApiResponse[WorkflowResponse],
)
async def update_workflow(
    workflow_id: UUID,
    payload: WorkflowUpdateRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    workflow = await workflow_scripts.update_workflow(
        db, workspace_id, workflow_id, current_user.id, payload
    )
    return ok(workflow, request)


@router.delete(
    "/{workflow_id}",
    summary="删除Workflow",
    response_model=ApiResponse[WorkflowDeleteResult],
)
async def delete_workflow(
    workflow_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    await workflow_scripts.delete_workflow(db, workspace_id, workflow_id, current_user.id)
    return ok(WorkflowDeleteResult(deleted=True), request)
