"""下架工具、技能或 MCP 服务时，清理对应的 Agent 绑定。"""

from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from agent.repository import AgentRepository


class AgentBindingService:
    def __init__(self, db: AsyncSession) -> None:
        self.repo = AgentRepository(db)

    async def unbind_mcp_server(self, server_id: UUID) -> None:
        """供 mcp_server 域删除 server 时软删全部 Agent 对它的绑定；下一回合起这些 Agent 就看不到它。"""
        await self.repo.soft_delete_mcp_bindings_for_server(server_id)

    async def remove_tool_bindings(self, tool_ids: tuple[UUID, ...]) -> None:
        """供工具目录同步时解除已下架工具的绑定。"""
        await self.repo.soft_delete_tool_bindings(tool_ids)

    async def remove_skill_bindings(self, workspace_id: UUID, skill_id: UUID) -> None:
        """供Skill域删除资产时清理本域绑定。"""
        await self.repo.soft_delete_skill_bindings(workspace_id, skill_id)
