"""个人模型用量。身份和工作区一律从鉴权依赖取得。"""

from typing import Annotated, Any

from fastapi import APIRouter, Query, Request

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from core.responses import ApiResponse, ok
from model_usage.schemas import (
    ModelUsageCallsQuery,
    ModelUsageCallsResponse,
    ModelUsageQuery,
    ModelUsageResponse,
)
from model_usage.service import ModelUsageService

router = APIRouter()


@router.get("", summary="查询个人模型用量", response_model=ApiResponse[ModelUsageResponse])
async def get_model_usage(
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    query: Annotated[ModelUsageQuery, Query()],
    db: DatabaseSession,
) -> dict[str, Any]:
    data = await ModelUsageService(db).summary(workspace_id, current_user.id, query)
    return ok(data, request)


@router.get(
    "/calls",
    summary="分页查询个人模型调用明细",
    response_model=ApiResponse[ModelUsageCallsResponse],
)
async def list_model_calls(
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    query: Annotated[ModelUsageCallsQuery, Query()],
    db: DatabaseSession,
) -> dict[str, Any]:
    data = await ModelUsageService(db).calls(workspace_id, current_user.id, query)
    return ok(data, request)
