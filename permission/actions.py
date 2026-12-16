"""permission 域的动作层：工具调用审核用的权限判定。

数据层 PermissionService 是同步的；PermissionReads 每次判定执行一个只读数据库事务（lead、子代理、队友都不持有
长事务），组装根据此构造审核员。判定与写入规则都在 PermissionService。
"""

from typing import Any, Protocol
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from harness.domain.tool import ToolPolicy
from permission.service import Behavior, evaluate_permission


class PermissionEvaluator(Protocol):
    """审核规则链判定权限用的窄接口：PermissionReads 满足，测试可给替身。"""

    async def evaluate(
        self,
        session_id: UUID,
        tool_name: str,
        tool_input: dict[str, Any] | None = None,
        agent_type: str | None = None,
        workspace_id: UUID | None = None,
        *,
        policy: ToolPolicy,
    ) -> Behavior: ...


class PermissionReads:
    """复用当前 Agent 执行的异步会话判定权限。"""

    def __init__(self, db: AsyncSession) -> None:
        self._db = db

    async def evaluate(
        self,
        session_id: UUID,
        tool_name: str,
        tool_input: dict[str, Any] | None = None,
        agent_type: str | None = None,
        workspace_id: UUID | None = None,
        *,
        policy: ToolPolicy,
    ) -> Behavior:
        return await evaluate_permission(
            self._db,
            session_id,
            tool_name,
            tool_input,
            agent_type,
            workspace_id,
            policy,
        )
