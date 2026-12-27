"""浏览器预览地址签发及静态文件读取路由。"""

import html
from datetime import datetime
from pathlib import Path as FilePath
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Path, Request, Response, status
from pydantic import BaseModel

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from application import preview
from core.responses import ApiResponse, ok

router = APIRouter()

# 在响应层适配已构建和已发布的页面，不改变原始制品和预览地址。
_SCROLL_SCRIPT = FilePath(__file__).with_name("preview_scroll.js").read_bytes()
_SELECTION_SCRIPT = FilePath(__file__).with_name("preview_selection.js").read_bytes()


class PreviewUrlResponse(BaseModel):
    """短时预览地址及其有效截止时间。"""

    preview_url: str
    expires_at: datetime


@router.post(
    "/{application_id}/builds/{build_id}/preview-url",
    summary="签发应用构建的临时预览地址",
    response_model=ApiResponse[PreviewUrlResponse],
)
async def create_preview_url(
    request: Request,
    response: Response,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    build_id: UUID,
) -> dict[str, object]:
    artifact = await preview.authorize_preview_access(
        db, workspace_id, current_user.id, application_id, build_id, reserve=True
    )
    ticket, expires_at = preview.issue_preview_ticket(artifact, current_user.id)
    # 仅返回同源路径，避免信任客户端可控的 Host 头生成绝对 URL。
    preview_url = request.url_for(
        "application_preview_file",
        ticket=ticket,
        path=artifact.entrypoint,
    ).path
    response.headers["Cache-Control"] = "no-store"
    response.headers["Referrer-Policy"] = "no-referrer"
    return ok(PreviewUrlResponse(preview_url=preview_url, expires_at=expires_at), request)


@router.get(
    "/preview/{ticket}/{path:path}",
    name="application_preview_file",
    summary="读取应用构建的静态预览文件",
    response_class=Response,
    include_in_schema=False,
)
async def get_preview_file(
    ticket: str,
    path: Annotated[str, Path(max_length=2048)],
    db: DatabaseSession,
    request: Request,
) -> Response:
    artifact = await preview.resolve_preview_ticket(db, ticket)
    accepts_html = "text/html" in request.headers.get("accept", "").lower()
    file = await preview.read_preview_member(
        artifact,
        path,
        fallback_to_entrypoint=accepts_html,
    )
    content = file.content
    if file.used_entrypoint_fallback:
        insertion = content.lower().find(b"<head")
        if insertion >= 0:
            close = content.find(b">", insertion)
            if close >= 0:
                entrypoint_url = request.url_for(
                    "application_preview_file",
                    ticket=ticket,
                    path=artifact.entrypoint,
                ).path
                preview_root = f'{entrypoint_url.rpartition("/")[0]}/'
                base_element = f'<base href="{html.escape(preview_root, quote=True)}">'.encode()
                content = content[: close + 1] + base_element + content[close + 1 :]
    if file.content_type == "text/html" and request.headers.get("sec-fetch-dest") == "iframe":
        end = content.lower().rfind(b"</body>")
        if end < 0:
            end = len(content)
        scripts = b"<script>" + _SCROLL_SCRIPT + b"</script>"
        if not artifact.published:
            scripts += b"<script>" + _SELECTION_SCRIPT + b"</script>"
        content = content[:end] + scripts + content[end:]
    return Response(
        content=content,
        media_type=file.content_type,
        headers={
            "Access-Control-Allow-Origin": "*",
            "Cache-Control": "private, no-store",
            # 与宿主 iframe 同步放行 submit 事件，禁止原生表单向任何地址发送数据。
            "Content-Security-Policy": "sandbox allow-scripts allow-forms; form-action 'none'",
            "Cross-Origin-Resource-Policy": "cross-origin",
            "Referrer-Policy": "no-referrer",
            "X-Content-Type-Options": "nosniff",
        },
        status_code=status.HTTP_200_OK,
    )


__all__ = ["PreviewUrlResponse", "router"]
