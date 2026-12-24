"""把本轮消息引用的附件解析为模型可用的临时图像数据。"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace
from mimetypes import guess_type
from pathlib import PurePath
from uuid import UUID

from artifact import actions
from artifact.constants import MAX_MODEL_IMAGE_BYTES
from artifact.service import ArtifactService
from core.errors import AgentException
from database.engine import AsyncSessionLocal
from harness.domain.messages import ArtifactReference, Message, UserMessage

_SUPPORTED_IMAGE_TYPES = frozenset({"image/gif", "image/jpeg", "image/png", "image/webp"})


def _image_content_type(artifact: ArtifactReference) -> str | None:
    content_type = artifact.content_type.split(";", 1)[0].strip().lower()
    if content_type == "image/jpg":
        content_type = "image/jpeg"
    if content_type in _SUPPORTED_IMAGE_TYPES:
        return content_type
    if content_type.startswith("image/"):
        details = {
            "artifact_id": artifact.artifact_id,
            "content_type": content_type,
        }
        raise AgentException.message(
            "模型不支持该图片格式",
            details,
        )

    guessed_type, _ = guess_type(PurePath(artifact.filename).name)
    if guessed_type in _SUPPORTED_IMAGE_TYPES:
        return guessed_type
    return None


async def load_model_artifacts(
    messages: Sequence[Message],
    *,
    workspace_id: UUID | None,
    user_id: UUID | None,
) -> tuple[Message, ...]:
    """在短会话内校验附件归属，结束会话后才读取图片字节。

    文档附件仍通过 read_artifact 按需读取。
    """
    artifact_ids: list[UUID] = []
    seen_artifact_ids: set[UUID] = set()

    for message in messages:
        if not isinstance(message, UserMessage):
            continue
        for artifact in message.artifacts:
            if artifact.artifact_id in seen_artifact_ids:
                continue
            seen_artifact_ids.add(artifact.artifact_id)
            artifact_ids.append(artifact.artifact_id)

    if not artifact_ids:
        return tuple(messages)
    if workspace_id is None or user_id is None:
        raise AgentException.message("附件消息缺少可信用户或工作区上下文")

    async with AsyncSessionLocal() as db:
        artifact_references = await ArtifactService(db).require_message_references(
            artifact_ids,
            workspace_id,
            user_id,
        )
    artifacts_by_id: dict[UUID, ArtifactReference] = {}
    for view in artifact_references:
        reference = ArtifactReference(
            artifact_id=view.id,
            filename=view.filename,
            content_type=view.content_type,
        )
        image_content_type = _image_content_type(reference)
        if image_content_type is None:
            artifacts_by_id[view.id] = reference
            continue
        data = await actions.read_artifact_bytes(view)
        if len(data) > MAX_MODEL_IMAGE_BYTES:
            details = {"artifact_id": view.id, "max_bytes": MAX_MODEL_IMAGE_BYTES}
            raise AgentException.message("图片超过模型单张图片大小上限，请压缩后重新上传",details)
        artifacts_by_id[view.id] = replace(reference, content_type=image_content_type, data=data)

    return bind_artifacts(messages, artifacts_by_id)


def bind_artifacts(
    messages: Sequence[Message],
    artifacts_by_id: dict[UUID, ArtifactReference],
) -> tuple[Message, ...]:
    """按附件 ID 复用本次请求已经校验、下载的图片，压缩与生成共用同一份字节。"""
    resolved_messages: list[Message] = []
    for message in messages:
        if isinstance(message, UserMessage) and message.artifacts:
            references = tuple(artifacts_by_id[item.artifact_id] for item in message.artifacts)
            message = replace(message, artifacts=references)
        resolved_messages.append(message)
    return tuple(resolved_messages)
