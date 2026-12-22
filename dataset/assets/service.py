"""流水线文件资产的数据层（docs/data-integration-design.html N4，照参考 file_assets/service.py）。

令牌签发、Fernet 加解密、MinIO 读写在 dataset/assets/actions.py；这里只存取元数据、核对归属与有效期，
返回不含 ORM 的视图。删除只改状态并交回对象键，由动作层删 MinIO 对象。
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from dataset.assets.repository import FileAssetRepository
from dataset.models import PipelineFileAssetRecord
from dataset.pipeline.repository import PipelineRepository
from dataset.service import DatasetService, dataset_error, utc_now

PREVIEW_RETENTION = timedelta(hours=24)
RUN_RETENTION = timedelta(hours=2)
_NOT_FOUND = "附件不存在或已过期"


@dataclass(frozen=True)
class UploadScope:
    """上传令牌里的执行范围。"""

    workspace_id: UUID
    pipeline_id: UUID
    workflow_id: str
    invocation_id: str
    purpose: str
    owner_user_id: UUID | None


@dataclass(frozen=True)
class AssetView:
    id: UUID
    name: str
    size: int
    content_type: str
    sha256: str
    object_key: str | None
    owner_user_id: UUID | None
    share_token_hash: str | None
    share_token_encrypted: str | None
    share_created_at: datetime | None
    share_revoked_at: datetime | None
    expires_at: datetime | None

    @property
    def share_active(self) -> bool:
        return bool(self.share_token_hash) and self.share_revoked_at is None


def asset_view(record: PipelineFileAssetRecord) -> AssetView:
    return AssetView(
        id=record.id,
        name=record.original_name,
        size=record.size,
        content_type=record.content_type,
        sha256=record.sha256,
        object_key=record.object_key,
        owner_user_id=record.owner_user_id,
        share_token_hash=record.share_token_hash,
        share_token_encrypted=record.share_token_encrypted,
        share_created_at=record.share_created_at,
        share_revoked_at=record.share_revoked_at,
        expires_at=record.expires_at,
    )


def _accessible(record: PipelineFileAssetRecord, now: datetime) -> bool:
    if not record.object_key:
        return False
    if record.status == "committed":
        return True
    return record.status == "ready" and (record.expires_at is None or record.expires_at > now)


def _delete(records: Sequence[PipelineFileAssetRecord], now: datetime) -> list[str]:
    keys: list[str] = []
    for record in records:
        if record.object_key:
            keys.append(record.object_key)
        record.status = "deleted"
        record.object_key = None
        record.deleted_at = now
    return keys


class FileAssetService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = FileAssetRepository(db)

    # -------------------------------------------------------------- 上传

    async def check_scope(self, scope: UploadScope) -> None:
        pipeline = await PipelineRepository(self.db).get(scope.workspace_id, scope.pipeline_id)
        workflow = (
            str(((pipeline.definition or {}).get("n8n") or {}).get("workflow_id") or "")
            if pipeline
            else ""
        )
        if pipeline is None or pipeline.engine != "n8n" or workflow != scope.workflow_id:
            raise dataset_error("validation_failed", "上传令牌对应的受管流水线已不存在或绑定已失效")

    async def existing(self, scope: UploadScope, idempotency_key: str, sha256: str) -> AssetView | None:
        record = await self.repo.by_key(scope.pipeline_id, scope.invocation_id, idempotency_key)
        if record is None:
            return None
        if record.status not in ("ready", "committed") or not record.object_key:
            raise dataset_error(
                "validation_failed", "该幂等上传记录已失效，请使用新的 idempotency_key"
            )
        if record.sha256 != sha256:
            raise dataset_error("validation_failed", "同一 idempotency_key 已用于不同文件")
        return asset_view(record)

    async def create(
        self,
        scope: UploadScope,
        *,
        asset_id: UUID,
        idempotency_key: str,
        name: str,
        object_key: str,
        size: int,
        content_type: str,
        sha256: str,
    ) -> AssetView:
        await self.check_scope(scope)
        retention = PREVIEW_RETENTION if scope.purpose == "preview" else RUN_RETENTION
        record = PipelineFileAssetRecord(
            id=asset_id,
            workspace_id=scope.workspace_id,
            pipeline_id=scope.pipeline_id,
            workflow_id=scope.workflow_id,
            invocation_id=scope.invocation_id,
            owner_user_id=scope.owner_user_id,
            purpose=scope.purpose,
            status="ready",
            idempotency_key=idempotency_key,
            original_name=name[:500],
            object_key=object_key,
            size=size,
            content_type=content_type[:200],
            sha256=sha256,
            expires_at=utc_now() + retention,
        )
        try:
            async with self.db.begin_nested():
                await self.repo.add(record)
        except IntegrityError as exc:
            raise dataset_error("conflict", "并发幂等上传冲突") from exc
        return asset_view(record)

    # -------------------------------------------------------------- 读取与分享

    async def accessible(self, workspace_id: UUID, asset_id: UUID) -> AssetView:
        record = await self.repo.get(asset_id)
        if (
            record is None
            or record.workspace_id != workspace_id
            or not _accessible(record, utc_now())
        ):
            raise dataset_error("file_asset_not_found", _NOT_FOUND)
        return asset_view(record)

    async def by_share(self, token_hash: str) -> AssetView:
        record = await self.repo.by_share(token_hash)
        if (
            record is None
            or record.share_revoked_at is not None
            or not _accessible(record, utc_now())
        ):
            raise dataset_error("file_asset_not_found", "分享附件不存在或已失效")
        return asset_view(record)

    async def _manageable(
        self, workspace_id: UUID, user_id: UUID, asset_id: UUID
    ) -> PipelineFileAssetRecord:
        record = await self.repo.get(asset_id, for_update=True)
        if (
            record is None
            or record.workspace_id != workspace_id
            or not _accessible(record, utc_now())
        ):
            raise dataset_error("file_asset_not_found", _NOT_FOUND)
        if record.owner_user_id != user_id and not await DatasetService(self.db).is_manager(
            workspace_id, user_id
        ):
            raise dataset_error("dataset_permission_denied", "仅附件所有者或管理员可以管理匿名分享")
        return record

    async def share(
        self,
        workspace_id: UUID,
        user_id: UUID,
        asset_id: UUID,
        token_hash: str,
        encrypted: str,
        regenerate: bool,
    ) -> AssetView:
        """生成匿名分享并永久保留文件；已有有效分享且不要求重新生成时沿用。"""
        record = await self._manageable(workspace_id, user_id, asset_id)
        record.expires_at = None
        if regenerate or not record.share_token_hash or record.share_revoked_at is not None:
            record.share_token_hash = token_hash
            record.share_token_encrypted = encrypted
            record.share_created_at = utc_now()
            record.share_revoked_at = None
        await self.db.flush()
        return asset_view(record)

    async def revoke(self, workspace_id: UUID, user_id: UUID, asset_id: UUID) -> AssetView:
        record = await self._manageable(workspace_id, user_id, asset_id)
        if record.share_token_hash and record.share_revoked_at is None:
            record.share_revoked_at = utc_now()
        await self.db.flush()
        return asset_view(record)

    # -------------------------------------------------------------- 输出行里的引用

    async def check_refs(
        self, workspace_id: UUID, pipeline_id: UUID, invocation_id: str, ids: Sequence[UUID]
    ) -> list[AssetView]:
        records = await self.repo.by_ids(ids)
        found = {record.id: record for record in records}
        missing = sorted(set(ids) - set(found))
        if missing:
            raise dataset_error("validation_failed", f"输出引用了不存在的 file_ref：{missing[0]}")
        now = utc_now()
        for record in records:
            if (
                record.workspace_id != workspace_id
                or record.pipeline_id != pipeline_id
                or record.invocation_id != invocation_id
            ):
                raise dataset_error(
                    "validation_failed", f"file_ref {record.id} 不属于本流水线的本次执行"
                )
            if record.status != "ready" or not record.object_key:
                raise dataset_error(
                    "validation_failed",
                    f"file_ref {record.id} 当前不可用（status={record.status}）",
                )
            if record.expires_at is not None and record.expires_at <= now:
                raise dataset_error(
                    "validation_failed", f"file_ref {record.id} 已过期，请重新执行流水线"
                )
        return [asset_view(found[item]) for item in sorted(found)]

    async def keep_preview(
        self,
        pipeline_id: UUID,
        invocation_id: str,
        shares: Mapping[UUID, tuple[str, str]],
    ) -> list[str]:
        """预览成功：被引用的文件签发匿名分享并永久保留，没被引用的删除；交回要删的对象键。"""
        now = utc_now()
        records = await self.repo.ready_in_invocation(pipeline_id, invocation_id)
        for record in records:
            if record.id in shares:
                record.expires_at = None
                record.share_token_hash, record.share_token_encrypted = shares[record.id]
                record.share_created_at = now
                record.share_revoked_at = None
        return _delete([record for record in records if record.id not in shares], now)

    async def commit_run(
        self,
        workspace_id: UUID,
        pipeline_id: UUID,
        invocation_id: str,
        ids: Sequence[UUID],
        dataset_version_id: UUID | None,
    ) -> list[str]:
        """正式运行成功：被引用的文件提交为 committed 并绑定版本，其余删除；交回要删的对象键。"""
        now = utc_now()
        records = await self.repo.ready_in_invocation(pipeline_id, invocation_id)
        if dataset_version_id is None:
            return _delete(records, now)
        by_id = {record.id: record for record in records}
        wanted = set(ids)
        for asset_id in wanted:
            record = by_id.get(asset_id)
            if (
                record is None
                or record.workspace_id != workspace_id
                or not record.object_key
                or (record.expires_at is not None and record.expires_at <= now)
            ):
                raise dataset_error(
                    "validation_failed", "正式入湖前 file_ref 已失效，请重新运行流水线"
                )
        for asset_id in wanted:
            record = by_id[asset_id]
            record.status = "committed"
            record.dataset_version_id = dataset_version_id
            record.expires_at = None
            record.committed_at = now
        return _delete([record for record in records if record.id not in wanted], now)

    async def abandon(self, pipeline_id: UUID, invocation_id: str) -> list[str]:
        """执行失败：整次删除。"""
        return _delete(await self.repo.ready_in_invocation(pipeline_id, invocation_id), utc_now())

    async def expired(self, limit: int) -> list[str]:
        now = utc_now()
        return _delete(await self.repo.expired(now, limit), now)


# ====================================================================== 脚本


async def check_upload_scope(db: AsyncSession, scope: UploadScope) -> None:
    await FileAssetService(db).check_scope(scope)


async def find_existing_upload(
    db: AsyncSession, scope: UploadScope, idempotency_key: str, sha256: str
) -> AssetView | None:
    return await FileAssetService(db).existing(scope, idempotency_key, sha256)


async def create_file_asset(
    db: AsyncSession,
    scope: UploadScope,
    asset_id: UUID,
    idempotency_key: str,
    name: str,
    object_key: str,
    size: int,
    content_type: str,
    sha256: str,
) -> AssetView:
    return await FileAssetService(db).create(
        scope,
        asset_id=asset_id,
        idempotency_key=idempotency_key,
        name=name,
        object_key=object_key,
        size=size,
        content_type=content_type,
        sha256=sha256,
    )


async def read_file_asset(db: AsyncSession, workspace_id: UUID, asset_id: UUID) -> AssetView:
    return await FileAssetService(db).accessible(workspace_id, asset_id)


async def read_shared_asset(db: AsyncSession, token_hash: str) -> AssetView:
    return await FileAssetService(db).by_share(token_hash)


async def share_file_asset(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    asset_id: UUID,
    token_hash: str,
    encrypted: str,
    regenerate: bool,
) -> AssetView:
    return await FileAssetService(db).share(
        workspace_id, user_id, asset_id, token_hash, encrypted, regenerate
    )


async def revoke_file_share(db: AsyncSession, workspace_id: UUID, user_id: UUID, asset_id: UUID) -> AssetView:
    return await FileAssetService(db).revoke(workspace_id, user_id, asset_id)


async def check_file_refs(
    db: AsyncSession, workspace_id: UUID, pipeline_id: UUID, invocation_id: str, ids: list[UUID]
) -> list[AssetView]:
    return await FileAssetService(db).check_refs(workspace_id, pipeline_id, invocation_id, ids)


async def keep_preview_files(
    db: AsyncSession, pipeline_id: UUID, invocation_id: str, shares: Mapping[UUID, tuple[str, str]]
) -> list[str]:
    return await FileAssetService(db).keep_preview(pipeline_id, invocation_id, shares)


async def abandon_files(db: AsyncSession, pipeline_id: UUID, invocation_id: str) -> list[str]:
    return await FileAssetService(db).abandon(pipeline_id, invocation_id)


async def expire_files(db: AsyncSession, limit: int) -> list[str]:
    return await FileAssetService(db).expired(limit)
