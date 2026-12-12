from typing import Annotated

from fastapi import APIRouter, File, Request, UploadFile

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from artifact import actions
from artifact.constants import MAX_ARTIFACT_BYTES
from artifact.schemas import ArtifactLookupRequest, ArtifactResponse
from artifact.service import ArtifactService
from core.responses import ApiResponse, ok

router = APIRouter()
ArtifactFile = Annotated[UploadFile, File(description="会话附件")]


@router.post("/lookup", summary="查找已上传附件", response_model=ApiResponse[ArtifactResponse])
async def lookup(
    request: Request,
    payload: ArtifactLookupRequest,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *,
    db: DatabaseSession,
) -> ApiResponse[ArtifactResponse]:
    view = await ArtifactService(db).find_by_content(
        workspace_id=workspace_id,
        owner_user_id=current_user.id,
        sha256=payload.sha256,
        size=payload.size,
    )
    if view is None:
        return ok(None, request)
    return ok(ArtifactResponse.model_validate(view), request)


@router.post("", summary="上传会话附件", response_model=ApiResponse[ArtifactResponse])
async def upload(
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    file: ArtifactFile,
    *,
    db: DatabaseSession,
) -> ApiResponse[ArtifactResponse]:
    data = await file.read(MAX_ARTIFACT_BYTES + 1)
    view = await actions.upload_artifact(
        db,
        workspace_id=workspace_id,
        user_id=current_user.id,
        filename=file.filename or "",
        data=data,
    )
    return ok(ArtifactResponse.model_validate(view), request)

