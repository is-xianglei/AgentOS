"""permission 域的动作层（docs/short-transaction-design.md §3.1）：工具调用审核用的权限判定。

数据层 PermissionService 是同步的；PermissionReads 经执行的工作单元读脚本判定（lead、子代理、队友都不持有
长事务），组装根据此构造审核员。判定与写入规则都在 PermissionService。
"""

from typing import Any, Protocol

from harness.app.uow_port import UnitOfWork
from harness.domain.tool import ToolPolicy
from permission.service import Behavior, evaluate_permission


class PermissionEvaluator(Protocol):
    """审核规则链判定权限用的窄接口：PermissionReads 满足，测试可给替身。"""

    async def evaluate(
        self,
        session_id: int,
        tool_name: str,
        tool_input: dict[str, Any] | None = None,
        agent_type: str | None = None,
        workspace_id: int | None = None,
        *,
        policy: ToolPolicy,
    ) -> Behavior: ...


class PermissionReads:
    """经工作单元的读脚本判定权限：每次判定一个只读短事务，不把事务挂过模型或工具调用。"""

    def __init__(self, uow: UnitOfWork) -> None:
        self._uow = uow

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
        return await self._uow.read(
            evaluate_permission,
            session_id,
            tool_name,
            tool_input,
            agent_type,
            workspace_id,
            policy,
        )
