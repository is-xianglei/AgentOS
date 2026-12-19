"""认证会话的数据访问。"""

from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from auth.models import RefreshSessionRecord


class RefreshSessionRepository:
    """Refresh Token 会话读写，不提交事务。"""

    def __init__(self, db: AsyncSession):
        self.db = db

    async def get_by_token_hash(
        self,
        token_hash: str,
        *,
        for_update: bool = False,
    ) -> RefreshSessionRecord | None:
        """按摘要读取未软删的会话；轮换与撤销时可持有行锁。"""
        stmt = select(RefreshSessionRecord).where(
            RefreshSessionRecord.token_hash == token_hash,
            RefreshSessionRecord.is_deleted.is_(False),
        )
        if for_update:
            stmt = stmt.with_for_update().execution_options(populate_existing=True)
        return await self.db.scalar(stmt)

    async def add(
        self,
        *,
        user_id: UUID,
        workspace_id: UUID | None,
        token_hash: str,
        expires_at: datetime,
    ) -> RefreshSessionRecord:
        """新增会话并刷新数据库生成的审计字段与主键。"""
        record = RefreshSessionRecord(
            user_id=user_id,
            workspace_id=workspace_id,
            token_hash=token_hash,
            expires_at=expires_at,
        )
        self.db.add(record)
        await self.db.flush()
        await self.db.refresh(record)
        return record

    async def revoke(
        self,
        record: RefreshSessionRecord,
        *,
        replaced_by_id: UUID | None = None,
    ) -> None:
        """撤销会话；同一事务内可同时记录轮换后的替代会话。"""
        if record.revoked_at is None:
            record.revoked_at = datetime.now(UTC)
        if replaced_by_id is not None:
            record.replaced_by_id = replaced_by_id
        await self.db.flush()

    async def revoke_by_token_hash(self, token_hash: str) -> bool:
        """按摘要撤销当前会话；找不到或已撤销时返回 False。"""
        record = await self.get_by_token_hash(token_hash, for_update=True)
        if record is None or record.revoked_at is not None:
            return False
        await self.revoke(record)
        return True
