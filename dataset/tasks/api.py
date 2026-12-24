"""数据任务池接口：/api/pipeline-tasks（docs/data-integration-design.html「D4 数据任务池」）。

固定段路由（stats、pipeline-options、selectable-pipelines、histories）排在 /{task_id} 之前注册。
"""

from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Header, Query, Request

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from core.responses import ApiResponse, ok
from dataset.tasks import actions as task_actions
from dataset.tasks import service as task_scripts
from dataset.tasks.schemas import (
    PipelineOptions,
    PipelineTaskCreate,
    PipelineTaskItem,
    PipelineTaskPage,
    PipelineTaskUpdate,
    RunAudit,
    SelectablePipelines,
    TaskDeleteResult,
    TaskRunPage,
    TaskStats,
    TriggerResult,
)

router = APIRouter()

RunStatus = Literal["pending", "running", "success", "failed", "cancelled"]
TriggerType = Literal["manual", "scheduled"]


@router.get("/stats", summary="任务池统计", response_model=ApiResponse[TaskStats])
async def task_stats(request: Request, workspace_id: CurrentWorkspaceId, db: DatabaseSession):
    return ok(await task_scripts.read_task_stats(db, workspace_id), request)


@router.get(
    "/pipeline-options", summary="有任务挂接的流水线", response_model=ApiResponse[PipelineOptions]
)
async def pipeline_options(request: Request, workspace_id: CurrentWorkspaceId, db: DatabaseSession):
    return ok(await task_scripts.read_pipeline_options(db, workspace_id), request)


@router.get(
    "/selectable-pipelines",
    summary="可挂接的流水线",
    response_model=ApiResponse[SelectablePipelines],
)
async def selectable_pipelines(
    request: Request, workspace_id: CurrentWorkspaceId, db: DatabaseSession
):
    return ok(await task_scripts.read_selectable_pipelines(db, workspace_id), request)


@router.get("/histories", summary="全部执行记录", response_model=ApiResponse[TaskRunPage])
async def all_histories(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    db: DatabaseSession, page: int = Query(default=1, ge=1),
    page_size: int = Query(default=10, ge=1, le=100),
    search: str = Query(default="", max_length=200),
    pipeline_id: Annotated[UUID | None, Query()] = None,
    status: Annotated[RunStatus | None, Query()] = None,
    trigger_type: Annotated[TriggerType | None, Query()] = None,
    created_from: Annotated[datetime | None, Query()] = None,
    created_to: Annotated[datetime | None, Query()] = None,
):
    data = await task_scripts.list_task_histories(
        db,
        workspace_id,
        None,
        page,
        page_size,
        status,
        trigger_type,
        created_from,
        created_to,
        search.strip(),
        pipeline_id,
    )
    return ok(data, request)


@router.get("", summary="任务列表", response_model=ApiResponse[PipelineTaskPage])
async def list_tasks(
    db: DatabaseSession,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    search: str = Query(default="", max_length=200),
    status: str = Query(default="", max_length=16),
    enabled: bool | None = Query(default=None),
    pipeline_id: Annotated[UUID | None, Query()] = None,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=50, ge=1, le=100),
):
    data = await task_actions.list_tasks(
        db, workspace_id,
        search=search.strip(),
        status=status.strip(),
        enabled=enabled,
        pipeline_id=pipeline_id,
        page=page,
        page_size=page_size,
    )
    return ok(data, request)


@router.post("", summary="新建任务", response_model=ApiResponse[PipelineTaskItem])
async def create_task(
    db: DatabaseSession,
    payload: PipelineTaskCreate,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await task_actions.create_task(db, workspace_id, current_user.id, payload)
    return ok(data, request)


@router.get("/{task_id}", summary="任务详情", response_model=ApiResponse[PipelineTaskItem])
async def get_task(
    db: DatabaseSession,
    task_id: UUID, request: Request, workspace_id: CurrentWorkspaceId
):
    return ok(await task_actions.read_task(db, workspace_id, task_id), request)


@router.put("/{task_id}", summary="编辑任务", response_model=ApiResponse[PipelineTaskItem])
async def update_task(
    db: DatabaseSession,
    task_id: UUID,
    payload: PipelineTaskUpdate,
    request: Request,
    workspace_id: CurrentWorkspaceId,
):
    return ok(await task_actions.update_task(db, workspace_id, task_id, payload), request)


@router.delete("/{task_id}", summary="删除任务", response_model=ApiResponse[TaskDeleteResult])
async def delete_task(
    db: DatabaseSession,
    task_id: UUID, request: Request, workspace_id: CurrentWorkspaceId
):
    return ok(await task_actions.delete_task(db, workspace_id, task_id), request)


@router.post("/{task_id}/toggle", summary="启停任务", response_model=ApiResponse[PipelineTaskItem])
async def toggle_task(
    db: DatabaseSession,
    task_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    enabled: bool = Query(),
):
    return ok(await task_actions.toggle_task(db, workspace_id, task_id, enabled), request)


@router.post("/{task_id}/trigger", summary="立即执行", response_model=ApiResponse[TriggerResult])
async def trigger_task(
    db: DatabaseSession,
    task_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    full_refresh: bool = Query(default=False),
    idempotency_key: Annotated[UUID | None, Header(alias="Idempotency-Key")] = None,
):
    result = await task_actions.trigger(
        db, workspace_id, task_id, full_refresh, current_user.id, idempotency_key
    )
    return ok(result, request)


@router.get("/{task_id}/histories", summary="任务执行记录", response_model=ApiResponse[TaskRunPage])
async def task_histories(
    task_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    db: DatabaseSession, page: int = Query(default=1, ge=1),
    page_size: int = Query(default=10, ge=1, le=100),
    status: Annotated[RunStatus | None, Query()] = None,
    trigger_type: Annotated[TriggerType | None, Query()] = None,
    created_from: Annotated[datetime | None, Query()] = None,
    created_to: Annotated[datetime | None, Query()] = None,
):
    data = await task_scripts.list_task_histories(
        db,
        workspace_id,
        task_id,
        page,
        page_size,
        status,
        trigger_type,
        created_from,
        created_to,
        "",
        None,
    )
    return ok(data, request)


@router.get(
    "/{task_id}/runs/{run_id}/audit", summary="单次执行审计", response_model=ApiResponse[RunAudit]
)
async def run_audit(
    task_id: UUID,
    run_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId, db: DatabaseSession,
):
    return ok(await task_scripts.read_run_audit(db, workspace_id, task_id, run_id), request)
