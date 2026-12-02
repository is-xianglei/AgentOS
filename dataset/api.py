"""数据资产接口：/api/datasets 与 /api/pipelines（docs/ontology-design.html「数据资产」）。"""

from typing import Annotated, Literal

from fastapi import APIRouter, File, Form, Query, Request, UploadFile

from api.deps import CurrentUser, CurrentWorkspaceId, UnitOfWorkDep
from core.config import settings
from core.responses import ApiResponse, ok
from dataset import actions as dataset_actions
from dataset import service as dataset_scripts
from dataset.schemas import (
    CuratedDataset,
    DatasetOverviewItem,
    DatasetOverviewPage,
    DatasetPreview,
    DatasetSchema,
    DatasetVersionItem,
    PipelineItem,
    ReviewRequest,
)
from dataset.service import dataset_error

router = APIRouter()
pipeline_router = APIRouter()

DatasetFile = Annotated[UploadFile, File(description="数据文件：csv、xlsx 或 json")]


async def _read_upload(file: UploadFile) -> bytes:
    data = await file.read(settings.dataset_upload_max_bytes + 1)
    if len(data) > settings.dataset_upload_max_bytes:
        raise dataset_error(
            "validation_failed",
            f"文件不能超过 {settings.dataset_upload_max_bytes // 1024 // 1024} MB",
        )
    return data


@router.get("", summary="数据集总览", response_model=ApiResponse[DatasetOverviewPage])
async def list_datasets(
    request: Request,
    uow: UnitOfWorkDep,
    workspace_id: CurrentWorkspaceId,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=200),
    source: Literal["upload", "manual", "sync", "pipeline"] | None = Query(default=None),
):
    data = await uow.read(dataset_scripts.list_overview, workspace_id, page, page_size, source)
    return ok(data, request)


@router.post("", summary="上传文件建数据集", response_model=ApiResponse[DatasetOverviewItem])
async def upload_dataset(
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    file: DatasetFile,
    name: Annotated[str, Form(max_length=200)] = "",
    kind: Annotated[Literal["raw", "curated"], Form()] = "raw",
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


@router.get("/curated", summary="成品数据集", response_model=ApiResponse[list[CuratedDataset]])
async def list_curated(request: Request, uow: UnitOfWorkDep, workspace_id: CurrentWorkspaceId):
    return ok(await uow.read(dataset_scripts.list_curated, workspace_id), request)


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


@router.post(
    "/{dataset_id}/versions",
    summary="上传新版本",
    response_model=ApiResponse[DatasetVersionItem],
)
async def upload_version(
    dataset_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    workspace_id: CurrentWorkspaceId,
    file: DatasetFile,
):
    data = await dataset_actions.upload_version(
        uow,
        workspace_id,
        dataset_id,
        filename=file.filename or "upload.csv",
        data=await _read_upload(file),
    )
    return ok(data, request)


@router.post(
    "/{dataset_id}/versions/{version_id}/review",
    summary="审核成品数据集版本",
    response_model=ApiResponse[DatasetVersionItem],
)
async def review_version(
    dataset_id: int,
    version_id: int,
    payload: ReviewRequest,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await uow.write(
        dataset_scripts.review_dataset_version,
        workspace_id,
        current_user.id,
        dataset_id,
        version_id,
        payload,
    )
    return ok(data, request)


@router.get("/{dataset_id}/preview", summary="数据预览", response_model=ApiResponse[DatasetPreview])
async def preview(
    dataset_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    workspace_id: CurrentWorkspaceId,
    limit: int = Query(default=20, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
):
    data = await dataset_actions.preview_dataset(uow, workspace_id, dataset_id, offset, limit)
    return ok(data, request)


@pipeline_router.get("", summary="流水线列表", response_model=ApiResponse[list[PipelineItem]])
async def list_pipelines(request: Request, uow: UnitOfWorkDep, workspace_id: CurrentWorkspaceId):
    return ok(await uow.read(dataset_scripts.list_pipelines, workspace_id), request)
