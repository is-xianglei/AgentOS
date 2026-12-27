"""模型服务数据访问，事务由请求或运行时边界提交。"""

from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from model_service.models import (
    ModelProviderRecord,
    ModelRoleRecord,
    WorkspaceModelPolicyRecord,
)


class ModelServiceRepository:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def list_providers(self, workspace_id: UUID) -> list[ModelProviderRecord]:
        statement = (
            select(ModelProviderRecord)
            .where(ModelProviderRecord.workspace_id == workspace_id)
            .order_by(ModelProviderRecord.created_at, ModelProviderRecord.provider_id)
        )
        return list(await self.db.scalars(statement))

    async def get_provider(
        self,
        workspace_id: UUID,
        provider_id: UUID,
    ) -> ModelProviderRecord | None:
        statement = select(ModelProviderRecord).where(
            ModelProviderRecord.workspace_id == workspace_id,
            ModelProviderRecord.provider_id == provider_id,
        )
        return await self.db.scalar(statement)

    async def get_provider_for_update(
        self, workspace_id: UUID, provider_id: UUID
    ) -> ModelProviderRecord | None:
        """加行锁读供应商：FOR NO KEY UPDATE 只挡同一行的写，不挡角色外键检查的 KEY SHARE。"""
        statement = (
            select(ModelProviderRecord)
            .where(
                ModelProviderRecord.workspace_id == workspace_id,
                ModelProviderRecord.provider_id == provider_id,
            )
            .with_for_update(key_share=True)
        )
        return await self.db.scalar(statement)

    async def list_roles(self, workspace_id: UUID) -> list[ModelRoleRecord]:
        statement = select(ModelRoleRecord).where(ModelRoleRecord.workspace_id == workspace_id)
        return list(await self.db.scalars(statement))

    async def get_workspace_policy(self, workspace_id: UUID) -> WorkspaceModelPolicyRecord | None:
        statement = select(WorkspaceModelPolicyRecord).where(
            WorkspaceModelPolicyRecord.workspace_id == workspace_id,
        )
        return await self.db.scalar(statement)

    async def get_role_including_deleted(
        self,
        workspace_id: UUID,
        role_key: str,
    ) -> ModelRoleRecord | None:
        statement = (
            select(ModelRoleRecord)
            .where(
                ModelRoleRecord.workspace_id == workspace_id,
                ModelRoleRecord.role_key == role_key,
            )
            .execution_options(include_deleted=True)
        )
        return await self.db.scalar(statement)

    async def save(
        self,
        record: ModelProviderRecord | ModelRoleRecord | WorkspaceModelPolicyRecord,
    ) -> None:
        self.db.add(record)
        await self.db.flush()
        await self.db.refresh(record)

    async def delete(self, record: ModelProviderRecord | ModelRoleRecord) -> None:
        record.is_deleted = True
        record.deleted_at = datetime.now(UTC)
        await self.db.flush()
