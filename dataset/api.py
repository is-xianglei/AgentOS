"""数据资产接口：/api/datasets（docs/ontology-design.html「数据资产」），
人工数据集的分享管理 /api/manual-dataset-sharing 与免登录的 /api/public/manual-datasets
（docs/data-integration-design.html）。"""

from typing import Annotated, Literal
from urllib.parse import quote
from uuid import UUID

from fastapi import APIRouter, File, Form, Query, Request, Response, UploadFile

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from core.config import settings
from core.responses import ApiResponse, ok
from dataset import actions as dataset_actions
from dataset import curated as curated_scripts
from dataset import migrations as migration_scripts
from dataset import service as dataset_scripts
from dataset import sharing as share_scripts
from dataset.imports import read_import_job
from dataset.quality import QUALITY_SAMPLE_LIMIT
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
    DatasetQualityReport,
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
    workspace_id: CurrentWorkspaceId,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=200),
    source: Literal["upload", "manual", "sync", "pipeline"] | None = Query(
        default=None, description="manual 表示人工数据集（upload 与 manual）"
    ),
    search: str = Query(default="", max_length=200),
    sort_by: Literal["created_at", "updated_at"] = Query(default="updated_at"),
    *, db: DatabaseSession,
):
    data = await dataset_scripts.list_overview(
        db, workspace_id, page, page_size, source, search, sort_by
    )
    return ok(data, request)


@router.post(
    "/imports", summary="上传表格（异步解析）", response_model=ApiResponse[DatasetImportJob]
)
async def start_import(
    db: DatabaseSession,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    file: TableFile,
):
    data = await dataset_actions.start_import(
        db, workspace_id,
        current_user.id,
        filename=file.filename or "upload.csv",
        data=await _read_upload(file),
    )
    return ok(data, request)


@router.get(
    "/imports/{job_id}", summary="导入任务进度", response_model=ApiResponse[DatasetImportJob]
)
async def get_import(
    job_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await read_import_job(db, workspace_id, current_user.id, job_id)
    return ok(data, request)


@router.post(
    "/imports/{job_id}/commit",
    summary="确认字段契约并导入",
    response_model=ApiResponse[DatasetImportJob],
)
async def commit_import(
    db: DatabaseSession,
    job_id: UUID,
    payload: CreateTableRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await dataset_actions.commit_import(db, workspace_id, current_user.id, job_id, payload)
    return ok(data, request)


@router.post(
    "/migrations", summary="成品数据集迁移到人工数据集", response_model=ApiResponse[DatasetMigrationJob]
)
async def submit_migration(
    db: DatabaseSession,
    payload: MigrationRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await dataset_actions.submit_migration(
        db, workspace_id, current_user.id, payload.curated_dataset_id
    )
    return ok(data, request)


@router.get(
    "/migrations", summary="我的迁移任务", response_model=ApiResponse[list[DatasetMigrationJob]]
)
async def list_migrations(
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    limit: int = Query(default=20, ge=1, le=100),
    *, db: DatabaseSession,
):
    data = await migration_scripts.list_migrations(db, workspace_id, current_user.id, limit)
    return ok(data, request)


@router.get(
    "/migrations/{job_id}", summary="迁移任务", response_model=ApiResponse[DatasetMigrationJob]
)
async def get_migration(
    job_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await migration_scripts.read_migration(db, workspace_id, current_user.id, job_id)
    return ok(data, request)


@router.post("/create-table", summary="定义空表", response_model=ApiResponse[CreatedTable])
async def create_table(
    db: DatabaseSession,
    payload: CreateTableRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await dataset_actions.create_table(db, workspace_id, current_user.id, payload)
    return ok(data, request)


@router.post("", summary="上传文件建数据集", response_model=ApiResponse[DatasetOverviewItem])
async def upload_dataset(
    db: DatabaseSession,
    request: Request,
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
        db, workspace_id,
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
    db: DatabaseSession,
    dataset_id: UUID, request: Request, workspace_id: CurrentWorkspaceId
):
    return ok(await dataset_actions.dataset_schema(db, workspace_id, dataset_id), request)


@router.get(
    "/{dataset_id}/versions",
    summary="数据集版本",
    response_model=ApiResponse[list[DatasetVersionItem]],
)
async def list_versions(
    dataset_id: UUID, request: Request, workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    return ok(await dataset_scripts.list_versions(db, workspace_id, dataset_id), request)


@router.get("/{dataset_id}/preview", summary="数据预览", response_model=ApiResponse[DatasetPreview])
async def preview(
    db: DatabaseSession,
    dataset_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    limit: int = Query(default=20, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
):
    data = await dataset_actions.preview_dataset(db, workspace_id, dataset_id, offset, limit)
    return ok(data, request)


@router.post(
    "/{dataset_id}/upload",
    summary="人工数据集上传新版本",
    response_model=ApiResponse[UploadVersionResult],
)
async def upload_manual_version(
    db: DatabaseSession,
    dataset_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    file: DatasetFile,
):
    data = await dataset_actions.upload_manual_version(
        db, workspace_id,
        dataset_id,
        filename=file.filename or "upload.csv",
        data=await _read_upload(file),
    )
    return ok(data, request)


@router.put(
    "/{dataset_id}/contract", summary="声明主键", response_model=ApiResponse[ContractResult]
)
async def declare_primary_key(
    db: DatabaseSession,
    dataset_id: UUID,
    payload: ContractRequest,
    request: Request,
    workspace_id: CurrentWorkspaceId,
):
    data = await dataset_actions.declare_primary_key(
        db, workspace_id, dataset_id, payload.primary_key
    )
    return ok(data, request)


@router.post(
    "/{dataset_id}/rows/edit", summary="在线编辑", response_model=ApiResponse[RowEditResult]
)
async def edit_rows(
    db: DatabaseSession,
    dataset_id: UUID,
    payload: RowEditsRequest,
    request: Request,
    workspace_id: CurrentWorkspaceId,
):
    data = await dataset_actions.edit_rows(db, workspace_id, dataset_id, payload)
    return ok(data, request)


@router.get("/{dataset_id}/export", summary="导出人工数据集", response_class=Response)
async def export_dataset(
    db: DatabaseSession,
    dataset_id: UUID,
    workspace_id: CurrentWorkspaceId,
    format: Literal["csv", "xlsx"] = Query(default="csv"),
):
    content, filename, media_type = await dataset_actions.export_dataset(
        db, workspace_id, dataset_id, format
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
    dataset_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await dataset_scripts.delete_dataset(
        db, workspace_id, current_user.id, dataset_id
    )
    return ok(data, request)


# ---------------------------------------------------------------------- 分享管理


@share_router.post(
    "/{dataset_id}/shares", summary="生成分享链接", response_model=ApiResponse[ShareCreated]
)
async def create_share(
    db: DatabaseSession,
    dataset_id: UUID,
    payload: CreateShareRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await dataset_actions.create_share(
        db, workspace_id, current_user.id, dataset_id, payload
    )
    return ok(data, request)


@share_router.get(
    "/{dataset_id}/shares", summary="分享列表", response_model=ApiResponse[list[ShareItem]]
)
async def list_shares(
    db: DatabaseSession,
    dataset_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await dataset_actions.list_shares(db, workspace_id, current_user.id, dataset_id)
    return ok(data, request)


@share_router.delete(
    "/shares/{share_id}", summary="停用分享链接", response_model=ApiResponse[ShareRevoked]
)
async def revoke_share(
    share_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await share_scripts.revoke_share(db, workspace_id, current_user.id, share_id)
    return ok(data, request)


@share_router.get("/changes", summary="审批任务", response_model=ApiResponse[ShareChangePage])
async def list_changes(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    dataset_id: UUID | None = Query(default=None),
    status: str | None = Query(default=None),
    search: str = Query(default="", max_length=200),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=10, ge=1, le=100),
    *, db: DatabaseSession,
):
    data = await share_scripts.list_share_changes(
        db,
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
    db: DatabaseSession,
    change_id: UUID,
    payload: ReviewChangeRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await dataset_actions.review_change(
        db, workspace_id, current_user.id, change_id, payload
    )
    return ok(data, request)


# ---------------------------------------------------------------------- 公开分享（免登录）


@public_router.get("/{token}", summary="打开分享", response_model=ApiResponse[PublicShareView])
async def public_view(
    db: DatabaseSession,
    token: str,
    request: Request,
    offset: int = Query(default=0, ge=0),
    limit: int = Query(default=50, ge=1, le=500),
):
    return ok(await dataset_actions.public_view(db, token, offset, limit), request)


@public_router.post(
    "/{token}/changes", summary="提交修改待审批", response_model=ApiResponse[ShareChange]
)
async def public_submit(
    db: DatabaseSession,
    token: str,
    request: Request,
    payload: RowEditsRequest,
):
    return ok(await dataset_actions.public_submit(db, token, payload), request)


# ---------------------------------------------------------------------- 成品数据集（D2）


@curated_router.get(
    "",
    summary="成品数据集",
    response_model=ApiResponse[CuratedPage | list[CuratedDataset]],
)
async def list_curated(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    paginated: bool = Query(default=False),
    pipeline: str = Query(default="", max_length=200),
    task_id: UUID | None = Query(default=None),
    status: str = Query(default="", max_length=32),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
    *, db: DatabaseSession,
):
    data = await curated_scripts.list_curated_page(
        db,
        workspace_id,
        pipeline.strip(),
        status.strip(),
        page,
        page_size,
        paginated,
        task_id,
    )
    return ok(data, request)


@curated_router.post(
    "/reviews/{review_id}/edits", summary="保存行级修正", response_model=ApiResponse[ReviewEditsResult]
)
async def save_review_edits(
    review_id: UUID,
    payload: ReviewEditsRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await curated_scripts.save_review_edits(
        db, workspace_id, current_user.id, review_id, payload.edits
    )
    return ok(data, request)


@curated_router.post(
    "/reviews/{review_id}/approve",
    summary="批准（工作区管理员）",
    response_model=ApiResponse[ReviewDecision],
)
async def approve_review(
    review_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    notes: str = Query(default="", max_length=2000),
    *, db: DatabaseSession,
):
    data = await curated_scripts.approve_review(
        db, workspace_id, current_user.id, review_id, notes
    )
    return ok(data, request)


@curated_router.post(
    "/reviews/{review_id}/reject",
    summary="驳回（工作区管理员）",
    response_model=ApiResponse[ReviewDecision],
)
async def reject_review(
    review_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    notes: str = Query(default="", max_length=2000),
    *, db: DatabaseSession,
):
    data = await curated_scripts.reject_review(
        db, workspace_id, current_user.id, review_id, notes
    )
    return ok(data, request)


@curated_router.get("/{dataset_id}", summary="成品数据集详情", response_model=ApiResponse[CuratedDataset])
async def get_curated(
    dataset_id: UUID, request: Request, workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    return ok(await curated_scripts.read_curated(db, workspace_id, dataset_id), request)


@curated_router.get(
    "/{dataset_id}/quality",
    summary="成品数据集质量报告",
    response_model=ApiResponse[DatasetQualityReport],
)
async def get_curated_quality(
    dataset_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    sample_size: int = Query(
        default=QUALITY_SAMPLE_LIMIT,
        ge=1,
        le=QUALITY_SAMPLE_LIMIT,
        description="最新版本的最大取样行数",
    ),
    *, db: DatabaseSession,
):
    data = await dataset_scripts.read_quality_report(db, workspace_id, dataset_id, sample_size)
    return ok(data, request)


@curated_router.get(
    "/{dataset_id}/review-diff", summary="审核视图数据", response_model=ApiResponse[CuratedReviewDiff]
)
async def review_diff(
    dataset_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    limit: int = Query(default=200, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
    review_id: UUID | None = Query(default=None),
    *, db: DatabaseSession,
):
    data = await curated_scripts.read_review_diff(
        db, workspace_id, dataset_id, review_id, offset, limit
    )
    return ok(data, request)


@curated_router.post(
    "/{dataset_id}/reviews", summary="发起审核", response_model=ApiResponse[ReviewStarted]
)
async def start_review(
    dataset_id: UUID, request: Request, workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    return ok(await curated_scripts.start_review(db, workspace_id, dataset_id), request)


@curated_router.get("/{dataset_id}/export", summary="导出成品数据集", response_class=Response)
async def export_curated(
    db: DatabaseSession,
    dataset_id: UUID,
    workspace_id: CurrentWorkspaceId,
    format: Literal["csv", "xlsx"] = Query(default="csv"),
):
    content, filename, media_type = await dataset_actions.export_curated(
        db, workspace_id, dataset_id, format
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
    dataset_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await curated_scripts.delete_curated(db, workspace_id, current_user.id, dataset_id)
    return ok(data, request)
