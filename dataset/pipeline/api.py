"""数据流水线接口：/api/pipelines 与 /api/steward/status（docs/data-integration-design.html「D3 数据流水线」）。

固定段路由（runs/{run_id}）排在 /{pipeline_id} 之前注册。
"""

from typing import Any, Literal
from uuid import UUID

from fastapi import APIRouter, Query, Request

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from core.responses import ApiResponse, ok
from dataset.pipeline import actions as pipeline_actions
from dataset.pipeline import service as pipeline_scripts
from dataset.pipeline.schemas import (
    ArchiveResult,
    BootstrapBody,
    DryRunResult,
    DryRunRows,
    EnabledBody,
    PipelineCreate,
    PipelineItem,
    PipelinePage,
    PipelineRunView,
    PipelineUpdate,
    PublishBody,
    PublishResult,
    ScriptBody,
    ScriptCancelResult,
    ScriptExecution,
    ScriptSaveResult,
    ScriptVersionList,
    StewardStatus,
    ValidateBody,
    ValidationResult,
)

router = APIRouter()
steward_router = APIRouter()


@router.get("", summary="流水线列表", response_model=ApiResponse[PipelinePage | list[PipelineItem]])
async def list_pipelines(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    search: str = Query(default="", max_length=200),
    engine: str = Query(default="", max_length=16),
    status: str = Query(default="", max_length=16),
    enabled: bool | None = Query(default=None),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
    paginated: bool = Query(default=False),
    *, db: DatabaseSession,
):
    data = await pipeline_scripts.list_pipelines(
        db,
        workspace_id,
        search.strip(),
        engine.strip(),
        status.strip(),
        enabled,
        page,
        page_size,
        paginated,
    )
    return ok(data, request)


@router.post("", summary="新建流水线", response_model=ApiResponse[PipelineItem])
async def create_pipeline(
    payload: PipelineCreate,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await pipeline_scripts.create_pipeline(db, workspace_id, current_user.id, payload)
    return ok(data, request)


@router.get("/runs/{run_id}", summary="单次运行记录", response_model=ApiResponse[PipelineRunView])
async def get_run(
    run_id: UUID, request: Request, workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    return ok(await pipeline_scripts.read_pipeline_run(db, workspace_id, run_id), request)


@router.get("/{pipeline_id}", summary="流水线详情", response_model=ApiResponse[PipelineItem])
async def get_pipeline(
    pipeline_id: UUID, request: Request, workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    return ok(await pipeline_scripts.read_pipeline(db, workspace_id, pipeline_id), request)


@router.put("/{pipeline_id}", summary="修改流水线", response_model=ApiResponse[PipelineItem])
async def update_pipeline(
    pipeline_id: UUID,
    payload: PipelineUpdate,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await pipeline_scripts.update_pipeline(
        db, workspace_id, current_user.id, pipeline_id, payload
    )
    return ok(data, request)


@router.delete("/{pipeline_id}", summary="归档流水线", response_model=ApiResponse[ArchiveResult])
async def archive_pipeline(
    db: DatabaseSession,
    pipeline_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await pipeline_actions.archive(db, workspace_id, current_user.id, pipeline_id)
    return ok(data, request)


@router.post("/{pipeline_id}/clone", summary="克隆为草稿", response_model=ApiResponse[PipelineItem])
async def clone_pipeline(
    db: DatabaseSession,
    pipeline_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await pipeline_actions.clone(db, workspace_id, current_user.id, pipeline_id)
    return ok(data, request)


@router.post("/{pipeline_id}/publish", summary="发布", response_model=ApiResponse[PublishResult])
async def publish_pipeline(
    db: DatabaseSession,
    pipeline_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    payload: PublishBody | None = None,
):
    data = await pipeline_actions.publish(
        db, workspace_id, current_user.id, pipeline_id, (payload or PublishBody()).enable
    )
    return ok(data, request)


@router.patch(
    "/{pipeline_id}/enabled", summary="启用或停用", response_model=ApiResponse[PipelineItem]
)
async def set_enabled(
    db: DatabaseSession,
    pipeline_id: UUID,
    payload: EnabledBody,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await pipeline_actions.set_enabled(
        db, workspace_id, current_user.id, pipeline_id, payload.enabled
    )
    return ok(data, request)


@router.post(
    "/{pipeline_id}/dry-run", summary="试运行（不入湖）", response_model=ApiResponse[DryRunResult]
)
async def dry_run(
    db: DatabaseSession,
    pipeline_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    max_rows: int = Query(default=100, ge=1, le=10000),
):
    data = await pipeline_actions.dry_run(db, workspace_id, current_user.id, pipeline_id, max_rows)
    return ok(data, request)


@router.get(
    "/{pipeline_id}/dry-run/{dry_run_id}/rows",
    summary="分页读试运行结果",
    response_model=ApiResponse[DryRunRows],
)
async def dry_run_rows(
    db: DatabaseSession,
    pipeline_id: UUID,
    dry_run_id: str,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    output_index: int = Query(default=0, ge=0),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=50, ge=1, le=500),
    view: Literal["mapped", "raw"] = Query(default="mapped", description="读取入湖映射或原始输出"),
):
    data = await pipeline_actions.dry_run_rows(
        db, workspace_id, pipeline_id, dry_run_id, output_index, page, page_size, view=view
    )
    return ok(data, request)


@router.post(
    "/{pipeline_id}/validate-definitions",
    summary="校验字段契约",
    description="SQL 复用暂存的预览样本，Python 和 n8n 校验完整暂存输出。",
    response_model=ApiResponse[ValidationResult],
)
async def validate_definitions(
    db: DatabaseSession,
    pipeline_id: UUID,
    payload: ValidateBody,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    dry_run_id: str = Query(..., max_length=64),
):
    data = await pipeline_actions.validate_definitions(
        db, workspace_id, current_user.id, pipeline_id, dry_run_id, payload.column_definitions
    )
    return ok(data, request)


@router.get(
    "/{pipeline_id}/runs", summary="运行记录", response_model=ApiResponse[list[PipelineRunView]]
)
async def list_runs(
    pipeline_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    limit: int = Query(default=50, ge=1, le=200),
    *, db: DatabaseSession,
):
    data = await pipeline_scripts.list_pipeline_runs(db, workspace_id, pipeline_id, limit)
    return ok(data, request)


@router.post(
    "/{pipeline_id}/script/execute", summary="执行脚本", response_model=ApiResponse[ScriptExecution]
)
async def execute_script(
    db: DatabaseSession,
    pipeline_id: UUID,
    payload: ScriptBody,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await pipeline_actions.execute_script(
        db, workspace_id, current_user.id, pipeline_id, payload.script
    )
    return ok(data, request)


@router.post(
    "/{pipeline_id}/script/cancel",
    summary="取消执行",
    response_model=ApiResponse[ScriptCancelResult],
)
async def cancel_script(
    pipeline_id: UUID, request: Request, current_user: CurrentUser, workspace_id: CurrentWorkspaceId,
):
    return ok(pipeline_actions.cancel_script(current_user.id, pipeline_id), request)


@router.put(
    "/{pipeline_id}/script", summary="复验并保存脚本", response_model=ApiResponse[ScriptSaveResult]
)
async def save_script(
    db: DatabaseSession,
    pipeline_id: UUID,
    payload: ScriptBody,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await pipeline_actions.save_script(
        db, workspace_id, current_user.id, pipeline_id, payload.script
    )
    return ok(data, request)


@router.get(
    "/{pipeline_id}/script/versions",
    summary="脚本历史版本",
    response_model=ApiResponse[ScriptVersionList],
)
async def script_versions(
    pipeline_id: UUID, request: Request, workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await pipeline_scripts.list_script_versions(db, workspace_id, pipeline_id)
    return ok(data, request)


@steward_router.post(
    "/pipelines/bootstrap", summary="新建 n8n 流水线", response_model=ApiResponse[dict[str, Any]]
)
async def bootstrap_pipeline(
    db: DatabaseSession,
    payload: BootstrapBody,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    record = await pipeline_actions.bootstrap(
        db, workspace_id, current_user.id, payload.name, payload.description
    )
    return ok({"record": record}, request)


@steward_router.get("/status", summary="引擎可用性", response_model=ApiResponse[StewardStatus])
async def steward_status(db: DatabaseSession, request: Request, workspace_id: CurrentWorkspaceId):
    return ok(await pipeline_actions.steward_status(db, workspace_id), request)
