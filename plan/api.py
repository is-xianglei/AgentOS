
from uuid import UUID

from fastapi import APIRouter, Request

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from core.responses import ApiResponse, ok
from plan import service as plan_scripts
from plan.schemas import SessionPlanResponse

router = APIRouter()


@router.get(
    "/{session_id}",
    summary="查询会话当前或最近的计划",
    response_model=ApiResponse[SessionPlanResponse | None],
)
async def get_session_plan(
    session_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    # 会话从未进入过 Plan Mode 时返回 data=null。
    plan = await plan_scripts.read_latest_plan(db, session_id, current_user.id, workspace_id)
    return ok(plan, request)
