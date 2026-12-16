from __future__ import annotations

import hashlib
import logging
from mimetypes import guess_type
from pathlib import PurePath
from uuid import UUID, uuid7

from sqlalchemy.ext.asyncio import AsyncSession

from artifact.constants import MAX_ARTIFACT_BYTES, MAX_MODEL_IMAGE_BYTES
from artifact.service import ArtifactService, ArtifactView
from core import object_storage
from core.errors import AgentException
from core.object_storage import ObjectStorageUnavailable
from core.storage_names import ARTIFACT

logger = logging.getLogger(__name__)

_IMAGE_EXTENSIONS = frozenset({"gif", "jpeg", "jpg", "png", "webp"})
ALLOWED_EXTENSIONS = frozenset(
    {
        "csv",
        "docx",
        "gif",
        "jpeg",
        "jpg",
        "md",
        "pdf",
        "png",
        "pptx",
        "txt",
        "webp",
        "xls",
        "xlsx",
    }
)


def _extension(filename: str) -> str:
    name = PurePath(filename or "").name
    return name.rsplit(".", 1)[-1].lower() if "." in name else ""


async def upload_artifact(
    db: AsyncSession,
    *,
    workspace_id: UUID,
    user_id: UUID,
    filename: str,
    data: bytes,
) -> ArtifactView:
    safe_name = PurePath((filename or "").replace("\\", "/")).name.replace(
        "\x00", "\ufffd"
    )
    extension = _extension(safe_name)
    if not safe_name or extension not in ALLOWED_EXTENSIONS:
        raise AgentException.message("不支持的附件格式", {"extension": extension or None})
    if len(safe_name) > 500:
        raise AgentException.message("附件文件名不能超过 500 个字符")
    if not data:
        raise AgentException.message("不能上传空附件")
    if len(data) > MAX_ARTIFACT_BYTES:
        details = {"max_bytes": MAX_ARTIFACT_BYTES}
        raise AgentException.message(
            f"附件超过 {MAX_ARTIFACT_BYTES // 1024 // 1024} MB 上限",
            details,
        )
    if extension in _IMAGE_EXTENSIONS and len(data) > MAX_MODEL_IMAGE_BYTES:
        details = {"max_bytes": MAX_MODEL_IMAGE_BYTES}
        raise AgentException.message(
            "图片超过模型单张图片大小上限，请压缩后重新上传",
            details,
        )

    digest = hashlib.sha256(data).hexdigest()
    service = ArtifactService(db)
    existing = await service.find_by_content(
        workspace_id=workspace_id,
        owner_user_id=user_id,
        sha256=digest,
        size=len(data),
        lock_for_upload=True,
    )
    if existing is not None:
        return existing

    artifact_id = uuid7()
    object_key = ARTIFACT.pattern.format(workspace_id=workspace_id, artifact_id=artifact_id)
    inferred_content_type, _ = guess_type(safe_name)
    resolved_content_type = inferred_content_type or "application/octet-stream"
    try:
        await object_storage.put_object(
            object_key,
            data,
            resolved_content_type,
        )
    except ObjectStorageUnavailable as exc:
        raise AgentException.message("附件存储暂时不可用", status_code=503) from exc
    try:
        return await service.create(
            artifact_id=artifact_id,
            workspace_id=workspace_id,
            owner_user_id=user_id,
            filename=safe_name,
            content_type=resolved_content_type,
            size=len(data),
            sha256=digest,
            object_key=object_key,
        )
    except BaseException:
        try:
            await object_storage.remove_object(object_key)
        except ObjectStorageUnavailable:
            logger.exception(
                "附件元数据写入失败后清理对象失败，附件 ID=%s",
                artifact_id,
            )
        raise


async def read_artifact_bytes(view: ArtifactView) -> bytes:
    try:
        return await object_storage.get_object(view.object_key)
    except ObjectStorageUnavailable as exc:
        raise AgentException.message("附件存储暂时不可用", status_code=503) from exc

