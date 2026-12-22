from uuid import UUID

from fastapi import APIRouter, Query, Request

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from core.responses import ApiResponse, ok
from team_definition import service as definition_scripts
from team_definition.schemas import (
    TeamDefinitionCreateRequest,
    TeamDefinitionDeleteResult,
    TeamDefinitionListResponse,
    TeamDefinitionResponse,
    TeamDefinitionUpdateRequest,
)

router = APIRouter()


@router.post(
    "",
    summary="创建Team",
    response_model=ApiResponse[TeamDefinitionResponse],
)
async def create_team_definition(
    payload: TeamDefinitionCreateRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    definition = await definition_scripts.create_definition(
        db, workspace_id, current_user.id, payload
    )
    return ok(definition, request)


@router.get(
    "",
    summary="查询Team列表",
    response_model=ApiResponse[TeamDefinitionListResponse],
)
async def list_team_definitions(
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    keyword: str | None = Query(default=None, max_length=128),
    is_enabled: bool | None = Query(default=None),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    *, db: DatabaseSession,
):
    page = await definition_scripts.list_definitions(
        db,
        workspace_id,
        current_user.id,
        keyword,
        is_enabled,
        limit,
        offset,
    )
    return ok(page, request)


@router.get(
    "/{definition_id}",
    summary="查询Team详情",
    response_model=ApiResponse[TeamDefinitionResponse],
)
async def get_team_definition(
    definition_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    definition = await definition_scripts.read_definition(
        db, workspace_id, definition_id, current_user.id
    )
    return ok(definition, request)


@router.patch(
    "/{definition_id}",
    summary="更新Team",
    response_model=ApiResponse[TeamDefinitionResponse],
)
async def update_team_definition(
    definition_id: UUID,
    payload: TeamDefinitionUpdateRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    definition = await definition_scripts.update_definition(
        db,
        workspace_id,
        definition_id,
        current_user.id,
        payload,
    )
    return ok(definition, request)


@router.delete(
    "/{definition_id}",
    summary="删除Team",
    response_model=ApiResponse[TeamDefinitionDeleteResult],
)
async def delete_team_definition(
    definition_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    await definition_scripts.delete_definition(
        db, workspace_id, definition_id, current_user.id
    )
    return ok(TeamDefinitionDeleteResult(deleted=True), request)
