"""邮件配置按请求绑定工作区，事务由调用方提交。"""

from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from mail_service.models import MailSettingsRecord


class MailSettingsRepository:
    def __init__(self, db: AsyncSession, workspace_id: UUID) -> None:
        self.db = db
        self.workspace_id = workspace_id

    async def get(self, *, for_update: bool = False) -> MailSettingsRecord | None:
        statement = select(MailSettingsRecord).where(
            MailSettingsRecord.workspace_id == self.workspace_id
        )
        if for_update:
            statement = statement.with_for_update()
        return await self.db.scalar(statement.execution_options(populate_existing=True))

    async def save(
        self,
        *,
        enabled: bool,
        host: str,
        port: int,
        security: str,
        from_email: str,
        username: str,
        encrypted_password: str,
        timeout_seconds: int,
    ) -> MailSettingsRecord:
        values = {
            "enabled": enabled,
            "host": host,
            "port": port,
            "security": security,
            "from_email": from_email,
            "username": username,
            "encrypted_password": encrypted_password,
            "timeout_seconds": timeout_seconds,
        }
        return await self._upsert(values, only_if_missing=False)

    async def skip(self) -> MailSettingsRecord:
        """仅在尚未配置时记录跳过，避免覆盖其他管理员并发保存的配置。"""
        values = {
            "enabled": False,
            "host": "",
            "port": 587,
            "security": "starttls",
            "from_email": "",
            "username": "",
            "encrypted_password": "",
            "timeout_seconds": 10,
        }
        return await self._upsert(values, only_if_missing=True)

    async def _upsert(
        self, values: dict[str, object], *, only_if_missing: bool,
    ) -> MailSettingsRecord:
        updates = dict(values, updated_at=func.now(), is_deleted=False, deleted_at=None)
        # 主键包含软删除行。跳过时只复用已删除的行，保留有效配置和它的审计时间。
        statement = insert(MailSettingsRecord).values(workspace_id=self.workspace_id, **values)
        statement = statement.on_conflict_do_update(
            index_elements=[MailSettingsRecord.workspace_id],
            set_=updates,
            where=MailSettingsRecord.is_deleted.is_(True) if only_if_missing else None,
        )
        returning = statement.returning(MailSettingsRecord)
        returning = returning.execution_options(populate_existing=True)
        saved = await self.db.scalar(returning)
        if saved is not None:
            return saved

        # 未更新的冲突行不会出现在 RETURNING 中。锁仍在本事务内，重新读取已生效的配置。
        existing = select(MailSettingsRecord).where(
            MailSettingsRecord.workspace_id == self.workspace_id
        )
        result = await self.db.execute(existing.execution_options(populate_existing=True))
        return result.scalar_one()
