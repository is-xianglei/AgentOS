from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query, Request

from api.deps import CurrentUser, CurrentWorkspaceId, UnitOfWorkDep
from core.responses import ApiResponse, ok
from memory import service as memory_scripts
from memory.jobs import dream as dream_scripts
from memory.schemas import (
    MemoryCreateRequest,
    MemoryDeleteRequest,
    MemoryDeleteResponse,
    MemoryDetailResponse,
    MemoryDreamRollbackRequest,
    MemoryDreamRollbackResponse,
    MemoryExportResponse,
    MemoryListResponse,
    MemoryPurgeConfirmationResponse,
    MemoryPurgeRequest,
    MemoryPurgeResponse,
    MemorySearchRequest,
    MemorySearchResponse,
    MemoryStatus,
    MemoryType,
    MemoryUpdateRequest,
)

router = APIRouter()
MemoryStatusFilter = Annotated[MemoryStatus | None, Query()]
MemoryTypeFilter = Annotated[MemoryType | None, Query()]
PageLimit = Annotated[int, Query(ge=1, le=100)]
PageOffset = Annotated[int, Query(ge=0)]


@router.get(
    "",
    summary="分页列出当前用户的 Memory",
    response_model=ApiResponse[MemoryListResponse],
)
async def list_memories(
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    uow: UnitOfWorkDep,
    status: MemoryStatusFilter = "active",
    memory_type: MemoryTypeFilter = None,
    limit: PageLimit = 20,
    offset: PageOffset = 0,
):
    page = await uow.read(
        memory_scripts.list_memories,
        workspace_id,
        current_user.id,
        status,
        memory_type,
        limit,
        offset,
    )
    return ok(page, request)


@router.post(
    "",
    summary="显式创建 Memory",
    response_model=ApiResponse[MemoryDetailResponse],
)
async def create_memory(
    payload: MemoryCreateRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    uow: UnitOfWorkDep,
):
    detail = await uow.write(memory_scripts.create_memory, workspace_id, current_user.id, payload)
    return ok(detail, request)


@router.post(
    "/search",
    summary="词法搜索当前用户的 Memory",
    response_model=ApiResponse[MemorySearchResponse],
)
async def search_memories(
    payload: MemorySearchRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    uow: UnitOfWorkDep,
):
    found = await uow.read(memory_scripts.search_memories, workspace_id, current_user.id, payload)
    return ok(found, request)


@router.get(
    "/export",
    summary="导出当前用户的完整 Memory 数据",
    response_model=ApiResponse[MemoryExportResponse],
)
async def export_memories(
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    uow: UnitOfWorkDep,
):
    # 读脚本在 REPEATABLE READ 只读快照里执行，多条查询读到一致状态。
    exported = await uow.read(memory_scripts.export_memories, workspace_id, current_user.id)
    return ok(exported, request)


@router.post(
    "/purge-confirmation",
    summary="签发 Memory 彻底删除确认令牌",
    response_model=ApiResponse[MemoryPurgeConfirmationResponse],
)
async def issue_purge_confirmation(
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    uow: UnitOfWorkDep,
):
    confirmation = await uow.read(
        memory_scripts.issue_purge_confirmation, workspace_id, current_user.id
    )
    return ok(confirmation, request)


@router.delete(
    "/purge",
    summary="彻底删除当前用户的完整 Memory 数据",
    response_model=ApiResponse[MemoryPurgeResponse],
)
async def purge_memories(
    payload: MemoryPurgeRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    uow: UnitOfWorkDep,
):
    counts = await uow.write(
        memory_scripts.purge_memories,
        workspace_id,
        current_user.id,
        payload.confirmation_token,
        payload.expected_catalog_version,
    )
    return ok(counts, request)


@router.post(
    "/dreams/{dream_job_id}/rollback",
    summary="按审计快照回滚一次已完成的 Dream",
    response_model=ApiResponse[MemoryDreamRollbackResponse],
)
async def rollback_dream(
    dream_job_id: UUID,
    payload: MemoryDreamRollbackRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    uow: UnitOfWorkDep,
):
    result = await uow.write(
        dream_scripts.rollback_dream_by_user,
        workspace_id,
        current_user.id,
        dream_job_id,
        payload.expected_after_catalog_version,
    )
    return ok(result, request)


@router.get(
    "/{memory_id}",
    summary="查询 Memory 详情",
    response_model=ApiResponse[MemoryDetailResponse],
)
async def get_memory(
    memory_id: int,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    uow: UnitOfWorkDep,
):
    detail = await uow.read(memory_scripts.read_memory, workspace_id, current_user.id, memory_id)
    return ok(detail, request)


@router.patch(
    "/{memory_id}",
    summary="按版本更新 Memory",
    response_model=ApiResponse[MemoryDetailResponse],
)
async def update_memory(
    memory_id: int,
    payload: MemoryUpdateRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    uow: UnitOfWorkDep,
):
    detail = await uow.write(
        memory_scripts.update_memory, workspace_id, current_user.id, memory_id, payload
    )
    return ok(detail, request)


@router.delete(
    "/{memory_id}",
    summary="按版本软删除 Memory",
    response_model=ApiResponse[MemoryDeleteResponse],
)
async def delete_memory(
    memory_id: int,
    payload: MemoryDeleteRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    uow: UnitOfWorkDep,
):
    result = await uow.write(
        memory_scripts.delete_memory, workspace_id, current_user.id, memory_id, payload.version
    )
    return ok(result, request)
