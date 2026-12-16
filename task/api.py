from uuid import UUID

from fastapi import APIRouter, Request

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from core.responses import ApiResponse, ok
from task import service as task_scripts
from task.schemas import TaskResponse

router = APIRouter()


@router.get("", summary="查询会话任务", response_model=ApiResponse[list[TaskResponse]])
async def list_tasks(
    session_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    tasks = await task_scripts.list_session_tasks(db, session_id, current_user.id, workspace_id)
    return ok(tasks, request)
