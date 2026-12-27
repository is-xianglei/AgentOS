from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TypeVar
from uuid import UUID

from sqlalchemy import Select, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from agent.models import AgentMcpServerRecord, AgentRecord, AgentSkillRecord, AgentToolRecord

BindingRecord = TypeVar("BindingRecord", AgentToolRecord, AgentSkillRecord)


@dataclass(frozen=True)
class McpBindingRow:
    """一条已校验的 MCP 绑定：tool_names 为 None 表示全部工具，非 None 时已去重且非空。"""

    server_id: UUID
    tool_names: list[str] | None


class AgentRepository:
    """Agent 域持久化，仅操作 Agent 及其绑定表。"""

    def __init__(self, db: AsyncSession):
        self.db = db

    @staticmethod
    def _with_bindings(
        stmt: Select[tuple[AgentRecord]],
    ) -> Select[tuple[AgentRecord]]:
        """预加载工具、Skill 与 MCP server 绑定，避免异步会话中访问关系时触发懒加载。"""
        return stmt.options(
            selectinload(AgentRecord.created_by_user),
            selectinload(AgentRecord.tool_bindings),
            selectinload(AgentRecord.skill_bindings),
            selectinload(AgentRecord.mcp_bindings),
        )

    async def first_model_reference(self, workspace_id: UUID, provider_id: UUID) -> str | None:
        stmt = select(AgentRecord.name).where(
            AgentRecord.workspace_id == workspace_id,
            AgentRecord.model_provider_id == provider_id,
        )
        return await self.db.scalar(stmt.limit(1))

    async def create(
        self,
        *,
        workspace_id: UUID,
        name: str,
        description: str | None,
        system_prompt: str,
        model_name: str | None,
        model_provider_id: UUID | None = None,
        is_enabled: bool,
        created_by_user_id: UUID,
    ) -> AgentRecord:
        record = AgentRecord(
            workspace_id=workspace_id,
            name=name,
            description=description,
            system_prompt=system_prompt,
            model_name=model_name,
            model_provider_id=model_provider_id,
            is_enabled=is_enabled,
            created_by_user_id=created_by_user_id,
        )
        self.db.add(record)
        await self.db.flush()
        await self.db.refresh(record)
        return record

    async def get(self, workspace_id: UUID, agent_id: UUID) -> AgentRecord | None:
        # populate_existing 让同一会话里刚替换过的绑定重新加载，不复用身份映射里的旧集合。
        stmt = self._with_bindings(
            select(AgentRecord).where(
                AgentRecord.id == agent_id,
                AgentRecord.workspace_id == workspace_id,
            )
        ).execution_options(populate_existing=True)
        return (await self.db.scalars(stmt)).first()

    async def get_for_update(self, workspace_id: UUID, agent_id: UUID) -> AgentRecord | None:
        stmt = self._with_bindings(
            select(AgentRecord)
            .where(
                AgentRecord.id == agent_id,
                AgentRecord.workspace_id == workspace_id,
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return (await self.db.scalars(stmt)).first()

    async def get_by_name(
        self,
        workspace_id: UUID,
        name: str,
        *,
        exclude_agent_id: UUID | None = None,
    ) -> AgentRecord | None:
        stmt = select(AgentRecord).where(
            AgentRecord.workspace_id == workspace_id,
            AgentRecord.name == name,
        )
        if exclude_agent_id is not None:
            stmt = stmt.where(AgentRecord.id != exclude_agent_id)
        return (await self.db.scalars(stmt)).first()

    async def list_by_ids(self, workspace_id: UUID, agent_ids: list[UUID]) -> list[AgentRecord]:
        if not agent_ids:
            return []
        stmt = select(AgentRecord).where(
            AgentRecord.workspace_id == workspace_id,
            AgentRecord.id.in_(agent_ids),
        )
        return list(await self.db.scalars(stmt))

    async def list_existing_ids(self, agent_ids: list[UUID]) -> list[UUID]:
        """不限工作区，返回其中未软删除的 Agent ID；只查 ID 列，不加载整行。"""
        if not agent_ids:
            return []
        stmt = select(AgentRecord.id).where(
            AgentRecord.id.in_(agent_ids),
            AgentRecord.is_deleted.is_(False),
        )
        return list(await self.db.scalars(stmt))

    async def list_enabled(self, workspace_id: UUID) -> list[AgentRecord]:
        """列出工作区内全部已启用的 Agent(含绑定),按 ID 升序,让目录文本跨轮次保持稳定。"""
        stmt = self._with_bindings(
            select(AgentRecord)
            .where(
                AgentRecord.workspace_id == workspace_id,
                AgentRecord.is_enabled.is_(True),
            )
            .order_by(AgentRecord.id)
        )
        return list(await self.db.scalars(stmt))

    async def list_and_count(
        self,
        workspace_id: UUID,
        *,
        keyword: str | None = None,
        is_enabled: bool | None = None,
        model_name: str | None = None,
        limit: int,
        offset: int,
    ) -> tuple[list[AgentRecord], int]:
        filters = [AgentRecord.workspace_id == workspace_id]
        if keyword:
            pattern = f"%{keyword.strip()}%"
            filters.append(
                or_(
                    AgentRecord.name.ilike(pattern),
                    AgentRecord.description.ilike(pattern),
                )
            )
        if is_enabled is not None:
            filters.append(AgentRecord.is_enabled.is_(is_enabled))
        if model_name:
            filters.append(AgentRecord.model_name == model_name.strip())
        total = await self.db.scalar(select(func.count(AgentRecord.id)).where(*filters))
        stmt = self._with_bindings(
            select(AgentRecord)
            .where(*filters)
            .order_by(AgentRecord.updated_at.desc(), AgentRecord.id.desc())
            .limit(limit)
            .offset(offset)
        )
        return list(await self.db.scalars(stmt)), int(total or 0)

    async def update(self, record: AgentRecord) -> AgentRecord:
        await self.db.flush()
        await self.db.refresh(record)
        return record

    async def soft_delete(self, record: AgentRecord) -> None:
        """软删除 Agent，并用批量 UPDATE 同时软删除它的工具、Skill 与 MCP server 绑定。"""
        now = datetime.now(UTC)
        record.is_deleted = True
        record.deleted_at = now
        await self.db.execute(
            update(AgentToolRecord)
            .where(
                AgentToolRecord.agent_id == record.id,
                AgentToolRecord.is_deleted.is_(False),
            )
            .values(is_deleted=True, deleted_at=now)
        )
        await self.db.execute(
            update(AgentSkillRecord)
            .where(
                AgentSkillRecord.agent_id == record.id,
                AgentSkillRecord.is_deleted.is_(False),
            )
            .values(is_deleted=True, deleted_at=now)
        )
        await self.db.execute(
            update(AgentMcpServerRecord)
            .where(
                AgentMcpServerRecord.agent_id == record.id,
                AgentMcpServerRecord.is_deleted.is_(False),
            )
            .values(is_deleted=True, deleted_at=now)
        )
        await self.db.flush()

    async def replace_tool_bindings(
        self,
        agent_id: UUID,
        tool_ids: list[UUID],
    ) -> None:
        existing = await self._list_bindings(AgentToolRecord, agent_id)
        await self._replace_bindings(
            existing,
            target_ids=tool_ids,
            target_attr="tool_id",
            create=lambda target_id: AgentToolRecord(agent_id=agent_id, tool_id=target_id),
        )

    async def soft_delete_tool_bindings(self, tool_ids: tuple[UUID, ...]) -> None:
        """内置工具目录由所有工作区共用，下架时解除对这些工具的有效绑定。"""
        stmt = (
            update(AgentToolRecord)
            .where(
                AgentToolRecord.tool_id.in_(tool_ids),
                AgentToolRecord.is_deleted.is_(False),
            )
            .values(is_deleted=True, deleted_at=func.now())
        )
        await self.db.execute(stmt)

    async def replace_skill_bindings(
        self,
        agent_id: UUID,
        skill_ids: list[UUID],
    ) -> None:
        existing = await self._list_bindings(AgentSkillRecord, agent_id)
        await self._replace_bindings(
            existing,
            target_ids=skill_ids,
            target_attr="skill_id",
            create=lambda target_id: AgentSkillRecord(agent_id=agent_id, skill_id=target_id),
        )

    async def soft_delete_skill_bindings(
        self,
        workspace_id: UUID,
        skill_id: UUID,
    ) -> None:
        """软删除当前工作区内所有 Agent 对该 Skill 的绑定。"""
        now = datetime.now(UTC)
        # 子查询把范围限定在当前工作区，避免误删其他工作区的绑定。
        agent_ids = select(AgentRecord.id).where(
            AgentRecord.workspace_id == workspace_id,
            AgentRecord.is_deleted.is_(False),
        )
        await self.db.execute(
            update(AgentSkillRecord)
            .where(
                AgentSkillRecord.agent_id.in_(agent_ids),
                AgentSkillRecord.skill_id == skill_id,
                AgentSkillRecord.is_deleted.is_(False),
            )
            .values(is_deleted=True, deleted_at=now)
        )
        await self.db.flush()

    async def replace_mcp_bindings(self, agent_id: UUID, rows: list[McpBindingRow]) -> None:
        """把 MCP 绑定全量替换为 rows：已有的更新白名单，多出的软删，缺的新建。

        (agent_id, server_id) 只对有效行唯一，所以只读有效行；解除过又重新绑定时插新行，不复活旧行。
        """
        stmt = select(AgentMcpServerRecord).where(AgentMcpServerRecord.agent_id == agent_id)
        existing = {record.server_id: record for record in await self.db.scalars(stmt)}
        desired = {row.server_id: row for row in rows}
        now = datetime.now(UTC)
        for server_id, record in existing.items():
            row = desired.get(server_id)
            if row is None:
                record.is_deleted = True
                record.deleted_at = now
            elif record.tool_names != row.tool_names:
                record.tool_names = None if row.tool_names is None else list(row.tool_names)
        new_records = [
            AgentMcpServerRecord(
                agent_id=agent_id,
                server_id=row.server_id,
                tool_names=None if row.tool_names is None else list(row.tool_names),
            )
            for server_id, row in desired.items()
            if server_id not in existing
        ]
        if new_records:
            self.db.add_all(new_records)
        await self.db.flush()

    async def soft_delete_mcp_bindings_for_server(self, server_id: UUID) -> None:
        """软删全部 Agent 对该 MCP server 的有效绑定；server_id 全局唯一，不必再限定工作区。"""
        await self.db.execute(
            update(AgentMcpServerRecord)
            .where(
                AgentMcpServerRecord.server_id == server_id,
                AgentMcpServerRecord.is_deleted.is_(False),
            )
            .values(is_deleted=True, deleted_at=datetime.now(UTC))
        )
        await self.db.flush()

    async def _list_bindings(
        self,
        model: type[BindingRecord],
        agent_id: UUID,
    ) -> list[BindingRecord]:
        # 连同已软删除的绑定一起读出：(agent_id, 目标 ID) 有唯一约束，
        # 重新绑定时只能恢复旧行，不能再插入新行。
        stmt = (
            select(model)
            .where(model.agent_id == agent_id)
            .execution_options(include_deleted=True)
        )
        return list(await self.db.scalars(stmt))

    async def _replace_bindings(
        self,
        existing: list[BindingRecord],
        *,
        target_ids: list[UUID],
        target_attr: str,
        create: Callable[[UUID], BindingRecord],
    ) -> None:
        """把绑定全量替换为 target_ids：目标内的恢复或新建，目标外的软删除。"""
        desired = set(target_ids)
        existing_by_target = {getattr(item, target_attr): item for item in existing}
        now = datetime.now(UTC)

        for target_id, item in existing_by_target.items():
            if target_id in desired:
                item.is_deleted = False
                item.deleted_at = None
            elif not item.is_deleted:
                item.is_deleted = True
                item.deleted_at = now

        new_records: list[BindingRecord] = []
        for target_id in desired:
            if target_id not in existing_by_target:
                new_records.append(create(target_id))
        if new_records:
            self.db.add_all(new_records)
        await self.db.flush()
