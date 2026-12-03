"""数据流水线接口：/api/pipelines 与 /api/steward/status（docs/data-integration-design.html「D3 数据流水线」）。

固定段路由（runs/{run_id}）排在 /{pipeline_id} 之前注册。
"""

from fastapi import APIRouter, Query, Request

from api.deps import CurrentUser, CurrentWorkspaceId, UnitOfWorkDep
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
    uow: UnitOfWorkDep,
    workspace_id: CurrentWorkspaceId,
    search: str = Query(default="", max_length=200),
    engine: str = Query(default="", max_length=16),
    status: str = Query(default="", max_length=16),
    enabled: bool | None = Query(default=None),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
    paginated: bool = Query(default=False),
):
    data = await uow.read(
        pipeline_scripts.list_pipelines,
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
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await uow.write(pipeline_scripts.create_pipeline, workspace_id, current_user.id, payload)
    return ok(data, request)


@router.get("/runs/{run_id}", summary="单次运行记录", response_model=ApiResponse[PipelineRunView])
async def get_run(
    run_id: int, request: Request, uow: UnitOfWorkDep, workspace_id: CurrentWorkspaceId
):
    return ok(await uow.read(pipeline_scripts.read_pipeline_run, workspace_id, run_id), request)


@router.get("/{pipeline_id}", summary="流水线详情", response_model=ApiResponse[PipelineItem])
async def get_pipeline(
    pipeline_id: int, request: Request, uow: UnitOfWorkDep, workspace_id: CurrentWorkspaceId
):
    return ok(await uow.read(pipeline_scripts.read_pipeline, workspace_id, pipeline_id), request)


@router.put("/{pipeline_id}", summary="修改流水线", response_model=ApiResponse[PipelineItem])
async def update_pipeline(
    pipeline_id: int,
    payload: PipelineUpdate,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await uow.write(
        pipeline_scripts.update_pipeline, workspace_id, current_user.id, pipeline_id, payload
    )
    return ok(data, request)


@router.delete("/{pipeline_id}", summary="归档流水线", response_model=ApiResponse[ArchiveResult])
async def archive_pipeline(
    pipeline_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await pipeline_actions.archive(uow, workspace_id, current_user.id, pipeline_id)
    return ok(data, request)


@router.post("/{pipeline_id}/clone", summary="克隆为草稿", response_model=ApiResponse[PipelineItem])
async def clone_pipeline(
    pipeline_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await pipeline_actions.clone(uow, workspace_id, current_user.id, pipeline_id)
    return ok(data, request)


@router.post("/{pipeline_id}/publish", summary="发布", response_model=ApiResponse[PublishResult])
async def publish_pipeline(
    pipeline_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    payload: PublishBody | None = None,
):
    data = await pipeline_actions.publish(
        uow, workspace_id, current_user.id, pipeline_id, (payload or PublishBody()).enable
    )
    return ok(data, request)


@router.patch(
    "/{pipeline_id}/enabled", summary="启用或停用", response_model=ApiResponse[PipelineItem]
)
async def set_enabled(
    pipeline_id: int,
    payload: EnabledBody,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await pipeline_actions.set_enabled(
        uow, workspace_id, current_user.id, pipeline_id, payload.enabled
    )
    return ok(data, request)


@router.post(
    "/{pipeline_id}/dry-run", summary="试运行（不入湖）", response_model=ApiResponse[DryRunResult]
)
async def dry_run(
    pipeline_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    max_rows: int = Query(default=100, ge=1, le=10000),
):
    data = await pipeline_actions.dry_run(uow, workspace_id, current_user.id, pipeline_id, max_rows)
    return ok(data, request)


@router.get(
    "/{pipeline_id}/dry-run/{dry_run_id}/rows",
    summary="分页读试运行结果",
    response_model=ApiResponse[DryRunRows],
)
async def dry_run_rows(
    pipeline_id: int,
    dry_run_id: str,
    request: Request,
    uow: UnitOfWorkDep,
    workspace_id: CurrentWorkspaceId,
    output_index: int = Query(default=0, ge=0),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=50, ge=1, le=500),
):
    data = await pipeline_actions.dry_run_rows(
        uow, workspace_id, pipeline_id, dry_run_id, output_index, page, page_size
    )
    return ok(data, request)


@router.post(
    "/{pipeline_id}/validate-definitions",
    summary="全量校验字段契约",
    response_model=ApiResponse[ValidationResult],
)
async def validate_definitions(
    pipeline_id: int,
    payload: ValidateBody,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    dry_run_id: str = Query(..., max_length=64),
):
    data = await pipeline_actions.validate_definitions(
        uow, workspace_id, current_user.id, pipeline_id, dry_run_id, payload.column_definitions
    )
    return ok(data, request)


@router.get(
    "/{pipeline_id}/runs", summary="运行记录", response_model=ApiResponse[list[PipelineRunView]]
)
async def list_runs(
    pipeline_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    workspace_id: CurrentWorkspaceId,
    limit: int = Query(default=50, ge=1, le=200),
):
    data = await uow.read(pipeline_scripts.list_pipeline_runs, workspace_id, pipeline_id, limit)
    return ok(data, request)


@router.post(
    "/{pipeline_id}/script/execute", summary="执行脚本", response_model=ApiResponse[ScriptExecution]
)
async def execute_script(
    pipeline_id: int,
    payload: ScriptBody,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await pipeline_actions.execute_script(
        uow, workspace_id, current_user.id, pipeline_id, payload.script
    )
    return ok(data, request)


@router.post(
    "/{pipeline_id}/script/cancel",
    summary="取消执行",
    response_model=ApiResponse[ScriptCancelResult],
)
async def cancel_script(pipeline_id: int, request: Request, current_user: CurrentUser):
    return ok(pipeline_actions.cancel_script(current_user.id, pipeline_id), request)


@router.put(
    "/{pipeline_id}/script", summary="复验并保存脚本", response_model=ApiResponse[ScriptSaveResult]
)
async def save_script(
    pipeline_id: int,
    payload: ScriptBody,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await pipeline_actions.save_script(
        uow, workspace_id, current_user.id, pipeline_id, payload.script
    )
    return ok(data, request)


@router.get(
    "/{pipeline_id}/script/versions",
    summary="脚本历史版本",
    response_model=ApiResponse[ScriptVersionList],
)
async def script_versions(
    pipeline_id: int, request: Request, uow: UnitOfWorkDep, workspace_id: CurrentWorkspaceId
):
    data = await uow.read(pipeline_scripts.list_script_versions, workspace_id, pipeline_id)
    return ok(data, request)


@steward_router.post(
    "/pipelines/bootstrap", summary="新建 n8n 流水线", response_model=ApiResponse[dict]
)
async def bootstrap_pipeline(
    payload: BootstrapBody,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    record = await pipeline_actions.bootstrap(
        uow, workspace_id, current_user.id, payload.name, payload.description
    )
    return ok({"record": record}, request)


@steward_router.get("/status", summary="引擎可用性", response_model=ApiResponse[StewardStatus])
async def steward_status(request: Request, uow: UnitOfWorkDep, workspace_id: CurrentWorkspaceId):
    return ok(await pipeline_actions.steward_status(uow, workspace_id), request)
