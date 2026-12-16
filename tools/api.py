from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query, Request

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from core.responses import ApiResponse, ok
from tools import service as tool_scripts
from tools.schemas import ToolDetailResponse, ToolListResponse

router = APIRouter()
PageLimit = Annotated[int, Query(ge=1, le=100)]
PageOffset = Annotated[int, Query(ge=0)]


@router.get("", summary="查询内置工具目录", response_model=ApiResponse[ToolListResponse])
async def list_tools(
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    keyword: str | None = Query(default=None, max_length=120),
    is_enabled: bool | None = Query(default=True),
    limit: PageLimit = 50,
    offset: PageOffset = 0,
    *, db: DatabaseSession,
):
    page = await tool_scripts.list_catalog(db, keyword, is_enabled, limit, offset)
    return ok(page, request)


@router.get(
    "/{tool_id}",
    summary="查询内置工具详情",
    response_model=ApiResponse[ToolDetailResponse],
)
async def get_tool(
    tool_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    tool = await tool_scripts.read_catalog_tool(db, tool_id)
    return ok(tool, request)
