"""permission 域的动作层（docs/short-transaction-design.md §3.1）：工具调用审核用的权限转发器。

数据层 PermissionService 是同步的；审核规则链与运行时持有 AsyncSession，PermissionRules 在调用方的事务里
经 run_sync 原样转发，判定与写入规则都在 PermissionService。组装根的 permissions 字段用它构造。
第 2 步过渡层，运行时改走网关后删除（§18）。
"""

from typing import Any, Literal

from sqlalchemy.ext.asyncio import AsyncSession

from harness.domain.tool import ToolPolicy
from permission.models import PermissionRuleRecord
from permission.service import Behavior, PermissionService


class PermissionRules:
    """按会话与工作区的权限规则判定工具调用，并落「始终允许」规则；绑定传入的数据库会话。"""

    def __init__(self, db: AsyncSession) -> None:
        self.db = db

    async def evaluate(
        self,
        session_id: int,
        tool_name: str,
        tool_input: dict[str, Any] | None = None,
        agent_type: str | None = None,
        workspace_id: int | None = None,
        *,
        policy: ToolPolicy,
    ) -> Behavior:
        return await self.db.run_sync(
            lambda sync_db: PermissionService(sync_db).evaluate(
                session_id,
                tool_name,
                tool_input,
                agent_type=agent_type,
                workspace_id=workspace_id,
                policy=policy,
            )
        )

    async def add_always_allow(
        self,
        session_id: int,
        tool_name: str,
        scope: Literal["session", "global"] = "session",
        workspace_id: int | None = None,
    ) -> PermissionRuleRecord:
        return await self.db.run_sync(
            lambda sync_db: PermissionService(sync_db).add_always_allow(
                session_id,
                tool_name,
                scope,
                workspace_id=workspace_id,
            )
        )
