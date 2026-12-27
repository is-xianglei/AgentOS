"""流水线文件资产接口（docs/data-integration-design.html N4）。

- /api/file-transfer/upload：n8n 经文件网关上传，靠上传令牌鉴权，不经用户登录；
- /api/file-assets/...：登录用户查看、下载、管理匿名分享；
- /api/public/file-assets/{token}/download：免登录下载。
"""

from typing import Any
from urllib.parse import quote
from uuid import UUID

from fastapi import APIRouter, File, Form, Header, Query, Request, Response, UploadFile

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from core.responses import ApiResponse, ok
from dataset.assets import actions as asset_actions
from dataset.assets import service as asset_scripts
from dataset.assets.service import AssetView
from dataset.service import dataset_error

transfer_router = APIRouter()
asset_router = APIRouter()
public_router = APIRouter()


def _file_response(content: bytes, view: AssetView) -> Response:
    return Response(
        content=content,
        media_type=view.content_type or "application/octet-stream",
        headers={
            "Content-Disposition": f"attachment; filename*=UTF-8''{quote(view.name)}",
            "X-Content-Type-Options": "nosniff",
            "Cache-Control": "private, no-store",
        },
    )


@transfer_router.post("/upload", summary="n8n 上传文件（上传令牌鉴权）")
async def upload_file(
    db: DatabaseSession,
    request: Request,
    file: UploadFile = File(...),  # noqa: B008  FastAPI 的表单声明方式
    idempotency_key: str = Form(default=""),
    authorization: str | None = Header(default=None),
):
    data = await file.read(asset_actions.MAX_UPLOAD_BYTES + 1)
    if len(data) > asset_actions.MAX_UPLOAD_BYTES:
        raise dataset_error(
            "validation_failed",
            f"附件超过 {asset_actions.MAX_UPLOAD_BYTES // 1024 // 1024} MB 上限",
        )
    ref = await asset_actions.upload(
        db, authorization,
        filename=file.filename or "",
        content_type=file.content_type or "",
        data=data,
        idempotency_key=idempotency_key,
    )
    return ok({"file_ref": ref}, request)


@asset_router.get("/{asset_id}", summary="附件信息", response_model=ApiResponse[dict[str, Any]])
async def get_asset(
    asset_id: UUID, request: Request, workspace_id: CurrentWorkspaceId, db: DatabaseSession
):
    view = await asset_scripts.read_file_asset(db, workspace_id, asset_id)
    return ok(asset_actions.file_ref(view), request)


@asset_router.get("/{asset_id}/download", summary="下载附件", response_class=Response)
async def download_asset(db: DatabaseSession, asset_id: UUID, workspace_id: CurrentWorkspaceId):
    content, view = await asset_actions.download(db, workspace_id, asset_id)
    return _file_response(content, view)


@asset_router.get(
    "/{asset_id}/share", summary="匿名分享状态", response_model=ApiResponse[dict[str, Any]]
)
async def get_share(
    asset_id: UUID, request: Request, workspace_id: CurrentWorkspaceId, db: DatabaseSession
):
    view = await asset_scripts.read_file_asset(db, workspace_id, asset_id)
    return ok(asset_actions.share_view(view), request)


@asset_router.post(
    "/{asset_id}/share", summary="生成匿名分享", response_model=ApiResponse[dict[str, Any]]
)
async def create_share(
    db: DatabaseSession,
    asset_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    regenerate: bool = Query(default=False),
):
    data = await asset_actions.share(db, workspace_id, current_user.id, asset_id, regenerate)
    return ok(data, request)


@asset_router.delete(
    "/{asset_id}/share", summary="吊销匿名分享", response_model=ApiResponse[dict[str, Any]]
)
async def revoke_share(
    asset_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId, db: DatabaseSession,
):
    view = await asset_scripts.revoke_file_share(db, workspace_id, current_user.id, asset_id)
    return ok({**asset_actions.share_view(view), "status": "revoked"}, request)


@public_router.get("/{token}/download", summary="匿名下载附件", response_class=Response)
async def public_download(db: DatabaseSession, token: str):
    content, view = await asset_actions.public_download(db, token)
    return _file_response(content, view)
