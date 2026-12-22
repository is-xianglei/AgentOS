import hashlib
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from artifact.models import ArtifactRecord


class ArtifactRepository:
    def __init__(self, db: AsyncSession) -> None:
        self.db = db

    async def add(self, record: ArtifactRecord) -> ArtifactRecord:
        self.db.add(record)
        await self.db.flush()
        await self.db.refresh(record)
        return record

    async def get(self, artifact_id: UUID) -> ArtifactRecord | None:
        stmt = select(ArtifactRecord).where(ArtifactRecord.id == artifact_id)
        return (await self.db.scalars(stmt)).first()

    async def find_by_content(
        self,
        *,
        workspace_id: UUID,
        owner_user_id: UUID,
        sha256: str,
        size: int,
    ) -> ArtifactRecord | None:
        # 对同一内容按固定顺序取回一条记录。
        stmt = (
            select(ArtifactRecord)
            .where(
                ArtifactRecord.workspace_id == workspace_id,
                ArtifactRecord.owner_user_id == owner_user_id,
                ArtifactRecord.sha256 == sha256,
                ArtifactRecord.size == size,
            )
            .order_by(ArtifactRecord.created_at, ArtifactRecord.id)
            .limit(1)
        )
        return (await self.db.scalars(stmt)).first()

    async def lock_upload(
        self,
        *,
        workspace_id: UUID,
        owner_user_id: UUID,
        sha256: str,
        size: int,
    ) -> None:
        """串行化同一用户上传相同字节的请求，锁随事务结束释放。"""
        lock_scope = f"artifact-upload:{workspace_id}:{owner_user_id}:{sha256}:{size}"
        digest = hashlib.sha256(lock_scope.encode()).digest()
        lock_key = int.from_bytes(digest[:8], "big", signed=True)
        await self.db.execute(select(func.pg_advisory_xact_lock(lock_key)))

    async def get_many(self, artifact_ids: list[UUID]) -> dict[UUID, ArtifactRecord]:
        if not artifact_ids:
            return {}
        stmt = select(ArtifactRecord).where(ArtifactRecord.id.in_(artifact_ids))
        records = (await self.db.scalars(stmt)).all()
        return {record.id: record for record in records}

