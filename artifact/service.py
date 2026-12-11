from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from mimetypes import guess_type
from pathlib import PurePath
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from artifact.constants import MAX_MESSAGE_ARTIFACTS, MAX_MODEL_IMAGE_BYTES
from artifact.models import ArtifactRecord
from artifact.repository import ArtifactRepository
from core.errors import AgentException


@dataclass(frozen=True)
class ArtifactView:
    id: str
    workspace_id: int
    owner_user_id: int
    filename: str
    content_type: str
    size: int
    sha256: str
    object_key: str
    created_at: datetime


def artifact_view(record: ArtifactRecord) -> ArtifactView:
    return ArtifactView(
        id=record.id,
        workspace_id=record.workspace_id,
        owner_user_id=record.owner_user_id,
        filename=record.original_name,
        content_type=record.content_type,
        size=record.size,
        sha256=record.sha256,
        object_key=record.object_key,
        created_at=record.created_at,
    )


class ArtifactService:
    def __init__(self, db: AsyncSession) -> None:
        self.db = db
        self.repo = ArtifactRepository(db)

    async def find_by_content(
        self,
        *,
        workspace_id: int,
        owner_user_id: int,
        sha256: str,
        size: int,
        lock_for_upload: bool = False,
    ) -> ArtifactView | None:
        """查询同一工作区、同一用户已有的附件，上传时先加锁再查询。"""
        sha256 = sha256.lower()
        if lock_for_upload:
            await self.repo.lock_upload(
                workspace_id=workspace_id,
                owner_user_id=owner_user_id,
                sha256=sha256,
                size=size,
            )
        record = await self.repo.find_by_content(
            workspace_id=workspace_id,
            owner_user_id=owner_user_id,
            sha256=sha256,
            size=size,
        )
        if record is None:
            return None
        return artifact_view(record)

    async def create(
        self,
        *,
        artifact_id: str,
        workspace_id: int,
        owner_user_id: int,
        filename: str,
        content_type: str,
        size: int,
        sha256: str,
        object_key: str,
    ) -> ArtifactView:
        record = ArtifactRecord(
            id=artifact_id,
            workspace_id=workspace_id,
            owner_user_id=owner_user_id,
            original_name=filename[:500],
            content_type=content_type[:200],
            size=size,
            sha256=sha256,
            object_key=object_key,
        )
        return artifact_view(await self.repo.add(record))

    async def require_readable(
        self,
        artifact_id: str,
        workspace_id: int,
        user_id: int,
    ) -> ArtifactView:
        try:
            UUID(artifact_id)
        except (TypeError, ValueError):
            raise AgentException.message(
                "附件不存在或无权访问",
                status_code=404,
            ) from None
        record = await self.repo.get(artifact_id)
        if (
            record is None
            or record.workspace_id != workspace_id
            or record.owner_user_id != user_id
        ):
            raise AgentException.message("附件不存在或无权访问", status_code=404)
        return artifact_view(record)

    async def require_message_references(
        self,
        artifact_ids: list[str],
        workspace_id: int,
        user_id: int,
    ) -> tuple[ArtifactView, ...]:
        """校验发言引用的附件，并按请求顺序返回其元数据。"""
        for artifact_id in artifact_ids:
            try:
                UUID(artifact_id)
            except (TypeError, ValueError):
                raise AgentException.message(
                    "附件不存在或无权访问",
                    status_code=404,
                ) from None

        records = await self.repo.get_many(artifact_ids)
        references: list[ArtifactView] = []
        for artifact_id in artifact_ids:
            record = records.get(artifact_id)
            if (
                record is None
                or record.workspace_id != workspace_id
                or record.owner_user_id != user_id
            ):
                raise AgentException.message("附件不存在或无权访问", status_code=404)
            references.append(artifact_view(record))
        return tuple(references)

    async def require_submission_references(
        self,
        artifact_ids: list[str],
        workspace_id: int,
        user_id: int,
        references: tuple[ArtifactView, ...] | None = None,
    ) -> tuple[ArtifactView, ...]:
        """准入时检查本条发言的附件数量、归属及图片大小。"""
        if len(artifact_ids) > MAX_MESSAGE_ARTIFACTS:
            details = {"max_artifacts": MAX_MESSAGE_ARTIFACTS}
            raise AgentException.message(
                f"一条消息最多附带 {MAX_MESSAGE_ARTIFACTS} 个附件", details
            )
        if len(set(artifact_ids)) != len(artifact_ids):
            raise AgentException.message("同一附件不能在一条消息中重复引用")
        resolved_references = references
        if resolved_references is None:
            resolved_references = await self.require_message_references(
                artifact_ids,
                workspace_id,
                user_id,
            )
        reference_ids = [reference.id for reference in resolved_references]
        if reference_ids != artifact_ids or any(
            reference.workspace_id != workspace_id or reference.owner_user_id != user_id
            for reference in resolved_references
        ):
            raise AgentException.message("附件校验结果与发言引用不匹配")
        for reference in resolved_references:
            content_type = reference.content_type.split(";", 1)[0].strip().lower()
            guessed_type, _ = guess_type(PurePath(reference.filename).name)
            if not content_type.startswith("image/"):
                content_type = guessed_type or content_type
            if (
                content_type.startswith("image/")
                and reference.size > MAX_MODEL_IMAGE_BYTES
            ):
                details = {"artifact_id": reference.id, "max_bytes": MAX_MODEL_IMAGE_BYTES}
                raise AgentException.message(
                    "图片超过模型单张图片大小上限，请压缩后重新上传",
                    details,
                )
        return resolved_references

