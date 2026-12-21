from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import defer, selectinload

from skill.models import SkillRecord


def _metadata_only() -> tuple[Any, ...]:
    """列表类查询不加载正文与附属文件:二者可达数 MB,catalog 和列表只用元数据。

    须在调用时构造:模块级 defer() 会在导入期触发 mapper 配置,早于 registry 登记全部实体。
    """
    return (
        defer(SkillRecord.content),
        defer(SkillRecord.extra_files),
        selectinload(SkillRecord.created_by_user),
    )


class SkillRepository:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def get_by_id(self, workspace_id: UUID, skill_id: UUID) -> SkillRecord | None:
        """按 ID 取未软删整行;带工作区条件,别的工作区的 ID 与不存在同样返回 None。"""
        stmt = select(SkillRecord).options(selectinload(SkillRecord.created_by_user)).where(
            SkillRecord.workspace_id == workspace_id,
            SkillRecord.id == skill_id,
        )
        return (await self.db.scalars(stmt)).first()

    async def get_by_name(self, workspace_id: UUID, name: str) -> SkillRecord | None:
        """按 name 取未软删整行(含正文与附属文件),供运行时按名访问。"""
        stmt = select(SkillRecord).options(selectinload(SkillRecord.created_by_user)).where(
            SkillRecord.workspace_id == workspace_id,
            SkillRecord.name == name,
        )
        return (await self.db.scalars(stmt)).first()

    async def get_by_name_including_deleted(
        self,
        workspace_id: UUID,
        name: str,
    ) -> SkillRecord | None:
        """按 name 读取元数据，含已软删行，不加锁；供只读的安装预览判定。"""
        stmt = (
            select(SkillRecord)
            .options(*_metadata_only())
            .where(SkillRecord.workspace_id == workspace_id, SkillRecord.name == name)
            .execution_options(include_deleted=True)
        )
        return (await self.db.scalars(stmt)).first()

    async def lock_by_name(self, workspace_id: UUID, name: str) -> SkillRecord | None:
        """按 name 加行锁读取,含已软删行;供新建前判重与复活。

        行锁让并发复活同一软删行串行化,后到者读到已复活的行而判为冲突;
        populate_existing 保证锁内读到的是库中最新状态而非 identity map 里的旧值。
        """
        stmt = (
            select(SkillRecord)
            .where(SkillRecord.workspace_id == workspace_id, SkillRecord.name == name)
            .with_for_update()
            # 全局软删过滤(database/engine.py 的 do_orm_execute)默认会追加 is_deleted=false,
            # 复活需读到已软删行,故显式关闭本次过滤。
            .execution_options(include_deleted=True, populate_existing=True)
        )
        return (await self.db.scalars(stmt)).first()

    async def list_enabled(
        self,
        workspace_id: UUID,
        skill_ids: list[UUID] | None = None,
    ) -> list[SkillRecord]:
        """列出已启用的 skill 元数据,按创建时间倒序,供 catalog 发现用。"""
        stmt = (
            select(SkillRecord)
            .options(*_metadata_only())
            .where(SkillRecord.workspace_id == workspace_id, SkillRecord.is_enabled.is_(True))
        )
        if skill_ids is not None:
            stmt = stmt.where(SkillRecord.id.in_(skill_ids))
        stmt = stmt.order_by(SkillRecord.created_at.desc())
        return list(await self.db.scalars(stmt))

    async def list_and_count(
        self,
        workspace_id: UUID,
        *,
        keyword: str | None,
        is_enabled: bool | None,
        limit: int,
        offset: int,
    ) -> tuple[list[SkillRecord], int]:
        """统计匹配的 Skill 并读取当前页元数据。"""
        filters = [SkillRecord.workspace_id == workspace_id]
        if keyword and keyword.strip():
            pattern = f"%{keyword.strip()}%"
            filters.append(
                or_(SkillRecord.name.ilike(pattern), SkillRecord.description.ilike(pattern))
            )
        if is_enabled is not None:
            filters.append(SkillRecord.is_enabled.is_(is_enabled))
        total = await self.db.scalar(select(func.count(SkillRecord.id)).where(*filters))
        stmt = (
            select(SkillRecord)
            .options(*_metadata_only())
            .where(*filters)
            .order_by(SkillRecord.created_at.desc(), SkillRecord.id.desc())
            .limit(limit)
            .offset(offset)
        )
        return list(await self.db.scalars(stmt)), int(total or 0)

    async def list_by_ids(self, workspace_id: UUID, skill_ids: list[UUID]) -> list[SkillRecord]:
        """按 ID 取未软删 skill 元数据(含禁用)。"""
        if not skill_ids:
            return []
        stmt = (
            select(SkillRecord)
            .options(*_metadata_only())
            .where(SkillRecord.workspace_id == workspace_id, SkillRecord.id.in_(skill_ids))
        )
        return list(await self.db.scalars(stmt))

    async def list_existing_ids(self, skill_ids: list[UUID]) -> list[UUID]:
        """不限工作区，返回其中未软删除的 Skill ID；只查 ID 列，不加载整行。"""
        if not skill_ids:
            return []
        stmt = select(SkillRecord.id).where(
            SkillRecord.id.in_(skill_ids),
            SkillRecord.is_deleted.is_(False),
        )
        return list(await self.db.scalars(stmt))

    async def save(
        self,
        record: SkillRecord | None,
        *,
        workspace_id: UUID,
        name: str,
        description: str,
        frontmatter: dict[str, Any],
        version: str | None,
        skill_hash: str,
        content: str,
        extra_files: dict[str, dict[str, str]],
        actor_user_id: UUID,
    ) -> SkillRecord:
        """写入 skill 内容；只 flush/refresh，由调用方提交。

        record 为 None 时新建;为软删行时原地复活,沿用原 ID;为有效行时覆盖内容。
        workspace_id 与 name 只在新建时使用,其余情况由调用方保证与 record 一致。
        启用状态:新建与复活为启用;覆盖有效记录时保持原值,重新上传不会自动启用。
        """
        if record is None:
            record = SkillRecord(
                workspace_id=workspace_id,
                name=name,
                is_enabled=True,
                created_by_user_id=actor_user_id,
            )
            self.db.add(record)
        elif record.is_deleted:
            # 复活等同重新创建,创建者与启用状态随之重置。
            record.is_deleted = False
            record.deleted_at = None
            record.is_enabled = True
            record.created_by_user_id = actor_user_id
        record.description = description
        record.frontmatter = frontmatter
        record.version = version
        record.skill_hash = skill_hash
        record.content = content
        record.extra_files = extra_files
        await self.db.flush()
        await self.db.refresh(record)
        refreshed = await self.get_by_id(workspace_id, record.id)
        return refreshed or record

    async def set_enabled(self, record: SkillRecord, enabled: bool) -> SkillRecord:
        record.is_enabled = enabled
        await self.db.flush()
        await self.db.refresh(record)
        return record

    async def soft_delete(self, record: SkillRecord) -> None:
        """软删除:置 is_deleted=True/deleted_at=now。"""
        record.is_deleted = True
        record.deleted_at = datetime.now(UTC)
        await self.db.flush()
