"""工作区邮件配置。四个入口统一通过当前工作区的 mail.manage 权限检查。"""

from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, Request

from api.deps import CurrentWorkspaceId, DatabaseSession
from core.errors import AgentException
from core.responses import ApiResponse, ok
from mail_service import actions
from mail_service.schemas import MailSettingsRequest, MailSettingsResponse, MailTestResponse
from mail_service.service import MailSettingsService

router = APIRouter()


async def _mail_workspace_id(workspace_id: UUID, current_workspace_id: CurrentWorkspaceId) -> UUID:
    """即使同一用户管理多个工作区，也不允许切换后提交原工作区的表单。"""
    if workspace_id != current_workspace_id:
        raise AgentException.message("路径工作区与当前工作区不一致", status_code=403)
    return current_workspace_id


MailWorkspaceId = Annotated[UUID, Depends(_mail_workspace_id)]


@router.get("", response_model=ApiResponse[MailSettingsResponse])
async def read_settings(
    request: Request, current_id: MailWorkspaceId, db: DatabaseSession,
) -> dict[str, Any]:
    response = await MailSettingsService(db, current_id).read()
    return ok(response, request)


@router.put("", response_model=ApiResponse[MailSettingsResponse])
async def save_settings(
    payload: MailSettingsRequest,
    request: Request,
    current_id: MailWorkspaceId,
    db: DatabaseSession,
) -> dict[str, Any]:
    response = await MailSettingsService(db, current_id).save(payload)
    return ok(response, request)


@router.post("/skip", response_model=ApiResponse[MailSettingsResponse])
async def skip_setup(
    request: Request, current_id: MailWorkspaceId, db: DatabaseSession,
) -> dict[str, Any]:
    response = await MailSettingsService(db, current_id).skip()
    return ok(response, request)


@router.post("/test", response_model=ApiResponse[MailTestResponse])
async def test_connection(
    payload: MailSettingsRequest,
    request: Request,
    current_id: MailWorkspaceId,
    db: DatabaseSession,
) -> dict[str, Any]:
    request_id = getattr(request.state, "request_id", None)
    response = await actions.check_connection(db, current_id, payload, request_id)
    return ok(response, request)
