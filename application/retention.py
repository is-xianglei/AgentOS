"""按使用中的版本、构建和预览票据回收历史开发数据。"""

import asyncio
import contextlib
import logging
import re
from datetime import UTC, datetime, timedelta
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from application.preview import PREVIEW_TICKET_TTL_SECONDS
from application.repository import ApplicationRepository
from core import object_storage
from core.storage_names import APPLICATION_PREVIEW, APPLICATION_SOURCE, application_preview_key
from database.engine import AsyncSessionLocal

logger = logging.getLogger(__name__)

_INTERVAL_SECONDS = 3600
_BATCH_SIZE = 1000
_PAGES_PER_KIND = 16
_ARTIFACT_PATHS = {"source": APPLICATION_SOURCE.pattern, "frontend": APPLICATION_PREVIEW.pattern}
_BUILD_RETENTION = timedelta(days=7)
# 跨节点上传后的源码授权有效期为一小时，复用同一哈希也从最后一次登记开始计算。
_ARTIFACT_GRACE = timedelta(days=1)
_PREVIEW_GRACE = timedelta(seconds=PREVIEW_TICKET_TTL_SECONDS + 60)


class ApplicationRetentionService:
    def __init__(self, db: AsyncSession) -> None:
        self.repo = ApplicationRepository(db)

    async def expire_builds(self) -> tuple[int, list[UUID]]:
        count = await self.repo.expire_builds(_BUILD_RETENTION, _PREVIEW_GRACE, _BATCH_SIZE)
        ids = await self.repo.unused_artifact_ids(_ARTIFACT_GRACE, _BATCH_SIZE)
        return count, ids

    async def recover_page(
        self, kind: str, shard: int, start_after: str | None
    ) -> tuple[int, str | None]:
        """补录上传后业务事务回滚遗留的 ZIP。只接受哈希、分片和路径完全一致的对象。"""
        shard_name = f"{shard:02x}"
        prefix = _ARTIFACT_PATHS[kind].partition("{digest}")[0].format(shard=shard_name)
        page = await object_storage.list_object_page(
            prefix, start_after=start_after, limit=_BATCH_SIZE
        )
        cutoff = datetime.now(UTC) - _ARTIFACT_GRACE
        objects: dict[str, tuple[str, int]] = {}
        key_pattern = re.compile(re.escape(prefix) + r"([0-9a-f]{64})\.zip")
        for item in page:
            if (
                item.size is None
                or item.size <= 0
                or item.last_modified is None
                or item.last_modified.tzinfo is None
                or item.last_modified >= cutoff
            ):
                continue
            match = key_pattern.fullmatch(item.key)
            if match and match[1].startswith(shard_name):
                objects[match[1]] = (item.key, item.size)
        recovered = await self.repo.recover_artifacts(kind, objects)
        cursor = page[-1].key if len(page) == _BATCH_SIZE else None
        return recovered, cursor

    async def remove_artifact(self, artifact_id: UUID) -> bool:
        """持有行锁直到删除结束。MinIO 失败时调用方回滚，下一次扫描可以重试。"""
        artifact = await self.repo.lock_unused_artifact(artifact_id, _ARTIFACT_GRACE)
        if artifact is None:
            return False
        digest = artifact.content_hash
        if artifact.kind == "source":
            key = APPLICATION_SOURCE.pattern.format(shard=digest[:2], digest=digest)
        else:
            key = application_preview_key(digest)
        if key != artifact.storage_key:
            raise ValueError("应用制品存储键与内容哈希不匹配")
        await object_storage.remove_object(key)
        artifact.is_deleted = True
        artifact.deleted_at = datetime.now(UTC)
        return True


async def run_application_retention(stop: asyncio.Event) -> None:
    """各节点独立定时扫描，按行跳过在用对象以及其他节点已经锁定的工作。"""
    first_shard = int(datetime.now(UTC).timestamp() // _INTERVAL_SECONDS) % 256
    cursors: dict[str, tuple[int, str | None]] = {}
    while not stop.is_set():
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), timeout=_INTERVAL_SECONDS)
            return
        try:
            async with AsyncSessionLocal.begin() as db:
                expired, candidates = await ApplicationRetentionService(db).expire_builds()
        except Exception:
            logger.exception("扫描过期应用构建和制品失败")
            continue
        removed = 0
        for artifact_id in candidates:
            if stop.is_set():
                return
            try:
                async with AsyncSessionLocal.begin() as db:
                    deleted = await ApplicationRetentionService(db).remove_artifact(artifact_id)
                if deleted:
                    removed += 1
            except Exception:
                logger.exception("回收应用制品失败，制品 ID=%s", artifact_id)
        if expired or removed:
            logger.info("已回收 %s 项过期应用构建和 %s 份无引用制品", expired, removed)
        if not object_storage.object_storage_configured():
            continue
        # 每类目录每小时最多读 16 页，按分片和对象键续扫，大分片跨周期完成。
        for kind in _ARTIFACT_PATHS:
            recovered = 0
            shard, cursor = cursors.get(kind, (first_shard, None))
            for _ in range(_PAGES_PER_KIND):
                if stop.is_set():
                    return
                try:
                    async with AsyncSessionLocal.begin() as db:
                        service = ApplicationRetentionService(db)
                        count, cursor = await service.recover_page(kind, shard, cursor)
                except Exception:
                    logger.exception("核对应用制品失败，类型=%s，分片=%02x", kind, shard)
                    break
                recovered += count
                if cursor is None:
                    shard = (shard + 1) % 256
                cursors[kind] = (shard, cursor)
            if recovered:
                logger.info("已补录 %s 份应用制品，类型=%s", recovered, kind)
