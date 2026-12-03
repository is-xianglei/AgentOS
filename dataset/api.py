"""数据资产接口：/api/datasets（docs/ontology-design.html「数据资产」），
人工数据集的分享管理 /api/manual-dataset-sharing 与免登录的 /api/public/manual-datasets
（docs/data-integration-design.html）。"""

from typing import Annotated, Literal
from urllib.parse import quote

from fastapi import APIRouter, File, Form, Query, Request, Response, UploadFile

from api.deps import CurrentUser, CurrentWorkspaceId, UnitOfWorkDep
from core.config import settings
from core.responses import ApiResponse, ok
from dataset import actions as dataset_actions
from dataset import curated as curated_scripts
from dataset import migrations as migration_scripts
from dataset import service as dataset_scripts
from dataset import sharing as share_scripts
from dataset.imports import read_import_job
from dataset.schemas import (
    ContractRequest,
    ContractResult,
    CreatedTable,
    CreateShareRequest,
    CreateTableRequest,
    CuratedDataset,
    CuratedPage,
    CuratedReviewDiff,
    DatasetDeleteResult,
    DatasetImportJob,
    DatasetMigrationJob,
    DatasetOverviewItem,
    DatasetOverviewPage,
    DatasetPreview,
    DatasetSchema,
    DatasetVersionItem,
    MigrationRequest,
    PublicShareView,
    ReviewChangeRequest,
    ReviewDecision,
    ReviewEditsRequest,
    ReviewEditsResult,
    ReviewStarted,
    RowEditResult,
    RowEditsRequest,
    ShareChange,
    ShareChangePage,
    ShareCreated,
    ShareItem,
    ShareRevoked,
    UploadVersionResult,
)
from dataset.service import dataset_error

router = APIRouter()
share_router = APIRouter()
public_router = APIRouter()
curated_router = APIRouter()

DatasetFile = Annotated[UploadFile, File(description="数据文件：csv、xlsx 或 json")]
TableFile = Annotated[UploadFile, File(description="表格文件：csv、xlsx 或 xls")]


async def _read_upload(file: UploadFile) -> bytes:
    data = await file.read(settings.dataset_upload_max_bytes + 1)
    if len(data) > settings.dataset_upload_max_bytes:
        raise dataset_error(
            "validation_failed",
            f"文件超过大小限制 {settings.dataset_upload_max_bytes // 1024 // 1024}MB",
        )
    return data


@router.get("", summary="数据集总览", response_model=ApiResponse[DatasetOverviewPage])
async def list_datasets(
    request: Request,
    uow: UnitOfWorkDep,
    workspace_id: CurrentWorkspaceId,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=200),
    source: Literal["upload", "manual", "sync", "pipeline"] | None = Query(
        default=None, description="manual 表示人工数据集（upload 与 manual）"
    ),
    search: str = Query(default="", max_length=200),
    sort_by: Literal["created_at", "updated_at"] = Query(default="updated_at"),
):
    data = await uow.read(
        dataset_scripts.list_overview, workspace_id, page, page_size, source, search, sort_by
    )
    return ok(data, request)


@router.post(
    "/imports", summary="上传表格（异步解析）", response_model=ApiResponse[DatasetImportJob]
)
async def start_import(
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    file: TableFile,
):
    data = await dataset_actions.start_import(
        uow,
        workspace_id,
        current_user.id,
        filename=file.filename or "upload.csv",
        data=await _read_upload(file),
    )
    return ok(data, request)


@router.get(
    "/imports/{job_id}", summary="导入任务进度", response_model=ApiResponse[DatasetImportJob]
)
async def get_import(
    job_id: str,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await uow.read(read_import_job, workspace_id, current_user.id, job_id)
    return ok(data, request)


@router.post(
    "/imports/{job_id}/commit",
    summary="确认字段契约并导入",
    response_model=ApiResponse[DatasetImportJob],
)
async def commit_import(
    job_id: str,
    payload: CreateTableRequest,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await dataset_actions.commit_import(uow, workspace_id, current_user.id, job_id, payload)
    return ok(data, request)


@router.post(
    "/migrations", summary="成品数据集迁移到人工数据集", response_model=ApiResponse[DatasetMigrationJob]
)
async def submit_migration(
    payload: MigrationRequest,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await dataset_actions.submit_migration(
        uow, workspace_id, current_user.id, payload.curated_dataset_id
    )
    return ok(data, request)


@router.get(
    "/migrations", summary="我的迁移任务", response_model=ApiResponse[list[DatasetMigrationJob]]
)
async def list_migrations(
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    limit: int = Query(default=20, ge=1, le=100),
):
    data = await uow.read(migration_scripts.list_migrations, workspace_id, current_user.id, limit)
    return ok(data, request)


@router.get(
    "/migrations/{job_id}", summary="迁移任务", response_model=ApiResponse[DatasetMigrationJob]
)
async def get_migration(
    job_id: str,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await uow.read(migration_scripts.read_migration, workspace_id, current_user.id, job_id)
    return ok(data, request)


@router.post("/create-table", summary="定义空表", response_model=ApiResponse[CreatedTable])
async def create_table(
    payload: CreateTableRequest,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await dataset_actions.create_table(uow, workspace_id, current_user.id, payload)
    return ok(data, request)


@router.post("", summary="上传文件建数据集", response_model=ApiResponse[DatasetOverviewItem])
async def upload_dataset(
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    file: DatasetFile,
    name: Annotated[str, Form(max_length=200)] = "",
    kind: Annotated[Literal["raw"], Form()] = "raw",
    primary_key: Annotated[str, Form(max_length=255)] = "",
    write_mode: Annotated[
        Literal["overwrite", "append", "upsert", "append_dedup"], Form()
    ] = "upsert",
):
    data = await dataset_actions.upload_dataset(
        uow,
        workspace_id,
        current_user.id,
        filename=file.filename or "upload.csv",
        data=await _read_upload(file),
        name=name,
        kind=kind,
        primary_key=primary_key,
        write_mode=write_mode,
    )
    return ok(data, request)


@router.get("/{dataset_id}/schema", summary="数据集字段", response_model=ApiResponse[DatasetSchema])
async def get_schema(
    dataset_id: int, request: Request, uow: UnitOfWorkDep, workspace_id: CurrentWorkspaceId
):
    return ok(await dataset_actions.dataset_schema(uow, workspace_id, dataset_id), request)


@router.get(
    "/{dataset_id}/versions",
    summary="数据集版本",
    response_model=ApiResponse[list[DatasetVersionItem]],
)
async def list_versions(
    dataset_id: int, request: Request, uow: UnitOfWorkDep, workspace_id: CurrentWorkspaceId
):
    return ok(await uow.read(dataset_scripts.list_versions, workspace_id, dataset_id), request)


@router.get("/{dataset_id}/preview", summary="数据预览", response_model=ApiResponse[DatasetPreview])
async def preview(
    dataset_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    workspace_id: CurrentWorkspaceId,
    limit: int = Query(default=20, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
):
    data = await dataset_actions.preview_dataset(uow, workspace_id, dataset_id, offset, limit)
    return ok(data, request)


@router.post(
    "/{dataset_id}/upload",
    summary="人工数据集上传新版本",
    response_model=ApiResponse[UploadVersionResult],
)
async def upload_manual_version(
    dataset_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    workspace_id: CurrentWorkspaceId,
    file: DatasetFile,
):
    data = await dataset_actions.upload_manual_version(
        uow,
        workspace_id,
        dataset_id,
        filename=file.filename or "upload.csv",
        data=await _read_upload(file),
    )
    return ok(data, request)


@router.put(
    "/{dataset_id}/contract", summary="声明主键", response_model=ApiResponse[ContractResult]
)
async def declare_primary_key(
    dataset_id: int,
    payload: ContractRequest,
    request: Request,
    uow: UnitOfWorkDep,
    workspace_id: CurrentWorkspaceId,
):
    data = await dataset_actions.declare_primary_key(
        uow, workspace_id, dataset_id, payload.primary_key
    )
    return ok(data, request)


@router.post(
    "/{dataset_id}/rows/edit", summary="在线编辑", response_model=ApiResponse[RowEditResult]
)
async def edit_rows(
    dataset_id: int,
    payload: RowEditsRequest,
    request: Request,
    uow: UnitOfWorkDep,
    workspace_id: CurrentWorkspaceId,
):
    data = await dataset_actions.edit_rows(uow, workspace_id, dataset_id, payload)
    return ok(data, request)


@router.get("/{dataset_id}/export", summary="导出人工数据集", response_class=Response)
async def export_dataset(
    dataset_id: int,
    uow: UnitOfWorkDep,
    workspace_id: CurrentWorkspaceId,
    format: Literal["csv", "xlsx"] = Query(default="csv"),
):
    content, filename, media_type = await dataset_actions.export_dataset(
        uow, workspace_id, dataset_id, format
    )
    return Response(
        content=content,
        media_type=media_type,
        headers={"Content-Disposition": f"attachment; filename*=UTF-8''{quote(filename)}"},
    )


@router.delete(
    "/{dataset_id}",
    summary="删除人工数据集（工作区管理员）",
    response_model=ApiResponse[DatasetDeleteResult],
)
async def delete_dataset(
    dataset_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await uow.write(
        dataset_scripts.delete_dataset, workspace_id, current_user.id, dataset_id
    )
    return ok(data, request)


# ---------------------------------------------------------------------- 分享管理


@share_router.post(
    "/{dataset_id}/shares", summary="生成分享链接", response_model=ApiResponse[ShareCreated]
)
async def create_share(
    dataset_id: int,
    payload: CreateShareRequest,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await dataset_actions.create_share(
        uow, workspace_id, current_user.id, dataset_id, payload
    )
    return ok(data, request)


@share_router.get(
    "/{dataset_id}/shares", summary="分享列表", response_model=ApiResponse[list[ShareItem]]
)
async def list_shares(
    dataset_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await dataset_actions.list_shares(uow, workspace_id, current_user.id, dataset_id)
    return ok(data, request)


@share_router.delete(
    "/shares/{share_id}", summary="停用分享链接", response_model=ApiResponse[ShareRevoked]
)
async def revoke_share(
    share_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await uow.write(share_scripts.revoke_share, workspace_id, current_user.id, share_id)
    return ok(data, request)


@share_router.get("/changes", summary="审批任务", response_model=ApiResponse[ShareChangePage])
async def list_changes(
    request: Request,
    uow: UnitOfWorkDep,
    workspace_id: CurrentWorkspaceId,
    dataset_id: int | None = Query(default=None),
    status: str | None = Query(default=None),
    search: str = Query(default="", max_length=200),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=10, ge=1, le=100),
):
    data = await uow.read(
        share_scripts.list_share_changes,
        workspace_id,
        dataset_id,
        status or None,
        search,
        page,
        page_size,
    )
    return ok(data, request)


@share_router.post(
    "/changes/{change_id}/review", summary="批准或驳回", response_model=ApiResponse[ShareChange]
)
async def review_change(
    change_id: int,
    payload: ReviewChangeRequest,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await dataset_actions.review_change(
        uow, workspace_id, current_user.id, change_id, payload
    )
    return ok(data, request)


# ---------------------------------------------------------------------- 公开分享（免登录）


@public_router.get("/{token}", summary="打开分享", response_model=ApiResponse[PublicShareView])
async def public_view(
    token: str,
    request: Request,
    uow: UnitOfWorkDep,
    offset: int = Query(default=0, ge=0),
    limit: int = Query(default=50, ge=1, le=500),
):
    return ok(await dataset_actions.public_view(uow, token, offset, limit), request)


@public_router.post(
    "/{token}/changes", summary="提交修改待审批", response_model=ApiResponse[ShareChange]
)
async def public_submit(
    token: str,
    request: Request,
    uow: UnitOfWorkDep,
    payload: RowEditsRequest,
):
    return ok(await dataset_actions.public_submit(uow, token, payload), request)


# ---------------------------------------------------------------------- 成品数据集（D2）


@curated_router.get(
    "",
    summary="成品数据集",
    response_model=ApiResponse[CuratedPage | list[CuratedDataset]],
)
async def list_curated(
    request: Request,
    uow: UnitOfWorkDep,
    workspace_id: CurrentWorkspaceId,
    paginated: bool = Query(default=False),
    pipeline: str = Query(default="", max_length=200),
    task_id: str = Query(default="", max_length=20),
    status: str = Query(default="", max_length=32),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
):
    data = await uow.read(
        curated_scripts.list_curated_page,
        workspace_id,
        pipeline.strip(),
        status.strip(),
        page,
        page_size,
        paginated,
        int(task_id) if task_id.strip().isdigit() else (-1 if task_id.strip() else None),
    )
    return ok(data, request)


@curated_router.post(
    "/reviews/{review_id}/edits", summary="保存行级修正", response_model=ApiResponse[ReviewEditsResult]
)
async def save_review_edits(
    review_id: int,
    payload: ReviewEditsRequest,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await uow.write(
        curated_scripts.save_review_edits, workspace_id, current_user.id, review_id, payload.edits
    )
    return ok(data, request)


@curated_router.post(
    "/reviews/{review_id}/approve",
    summary="批准（工作区管理员）",
    response_model=ApiResponse[ReviewDecision],
)
async def approve_review(
    review_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    notes: str = Query(default="", max_length=2000),
):
    data = await uow.write(
        curated_scripts.approve_review, workspace_id, current_user.id, review_id, notes
    )
    return ok(data, request)


@curated_router.post(
    "/reviews/{review_id}/reject",
    summary="驳回（工作区管理员）",
    response_model=ApiResponse[ReviewDecision],
)
async def reject_review(
    review_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    notes: str = Query(default="", max_length=2000),
):
    data = await uow.write(
        curated_scripts.reject_review, workspace_id, current_user.id, review_id, notes
    )
    return ok(data, request)


@curated_router.get("/{dataset_id}", summary="成品数据集详情", response_model=ApiResponse[CuratedDataset])
async def get_curated(
    dataset_id: int, request: Request, uow: UnitOfWorkDep, workspace_id: CurrentWorkspaceId
):
    return ok(await uow.read(curated_scripts.read_curated, workspace_id, dataset_id), request)


@curated_router.get(
    "/{dataset_id}/review-diff", summary="审核视图数据", response_model=ApiResponse[CuratedReviewDiff]
)
async def review_diff(
    dataset_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    workspace_id: CurrentWorkspaceId,
    limit: int = Query(default=200, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
    review_id: int | None = Query(default=None),
):
    data = await uow.read(
        curated_scripts.read_review_diff, workspace_id, dataset_id, review_id, offset, limit
    )
    return ok(data, request)


@curated_router.post(
    "/{dataset_id}/reviews", summary="发起审核", response_model=ApiResponse[ReviewStarted]
)
async def start_review(
    dataset_id: int, request: Request, uow: UnitOfWorkDep, workspace_id: CurrentWorkspaceId
):
    return ok(await uow.write(curated_scripts.start_review, workspace_id, dataset_id), request)


@curated_router.get("/{dataset_id}/export", summary="导出成品数据集", response_class=Response)
async def export_curated(
    dataset_id: int,
    uow: UnitOfWorkDep,
    workspace_id: CurrentWorkspaceId,
    format: Literal["csv", "xlsx"] = Query(default="csv"),
):
    content, filename, media_type = await dataset_actions.export_curated(
        uow, workspace_id, dataset_id, format
    )
    return Response(
        content=content,
        media_type=media_type,
        headers={"Content-Disposition": f"attachment; filename*=UTF-8''{quote(filename)}"},
    )


@curated_router.delete(
    "/{dataset_id}", summary="删除成品数据集（工作区管理员）", response_model=ApiResponse[DatasetDeleteResult]
)
async def delete_curated(
    dataset_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await uow.write(curated_scripts.delete_curated, workspace_id, current_user.id, dataset_id)
    return ok(data, request)
