"""主 Agent 的工具执行：逐个审核工具调用，按审核结论拒绝、停下等待人工交互，或经网关执行并写回结果。

主循环与人工交互恢复后的续跑共用这一份实现，工具调用通过 RunCalls 使用执行体的数据库会话：
没经网关的（被拒、路由已变）只写结果行；每个工具前的 Plan 状态经读取操作读取。
审核要求人工交互时只停在该调用并返回 ToolApprovalRequired，挂起由执行体经挂起操作负责。
恢复续跑时，挂起时冻结了路由快照的调用（MCP 工具）先核对快照，工具已变的不再审核和执行。
"""

import logging
from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import Any
from uuid import UUID

from core.config import settings
from core.event_bus import RunBus
from core.events import Actor
from harness.app.ports import ToolCallReviewer
from harness.domain.budget import ToolCallBudget
from harness.domain.messages import ToolCall
from harness.domain.prompts.interaction import AFTER_INTERACTION_NOT_RUN
from harness.domain.review import (
    INTERACTION_TOOL_KINDS,
    SOURCE_PERMISSION,
    InteractionKind,
    ReviewRequest,
)
from runtime.calls import RunCalls
from runtime.operations.turn import read_active_plan
from runtime.turn_config import TurnConfiguration
from tools.actions import TEAM_TOOL_BLOCKED
from tools.service import LedgerEntry

logger = logging.getLogger(__name__)

# 挂起时冻结的路由快照与恢复时重新解析出的不一致（server 删除、配置版本或 schema 变化）时回给模型的文本。
ROUTE_CHANGED_MESSAGE = "MCP 工具已变更，本次审批的调用未执行"


def route_changed(
    configuration: TurnConfiguration,
    tool_call: ToolCall,
    expected_routes: Mapping[str, Any],
) -> bool:
    """该调用挂起时冻结了路由快照，且与本回合重新解析出的同名工具不一致（含工具已不存在）。"""
    expected = expected_routes.get(tool_call.id)
    if expected is None:
        return False
    return configuration.policies.route_snapshot_of(tool_call.tool_name) != expected


def default_tool_budget() -> ToolCallBudget:
    """一次 Turn 的默认工具预算：总额度是轮次上限的 4 倍，单个工具不超过轮次上限。"""
    return ToolCallBudget(
        total_limit=max(1, settings.max_tool_iterations * 4),
        per_tool_limit=max(1, settings.max_tool_iterations),
    )


@dataclass(frozen=True)
class ToolApprovalRequired:
    """审核要求人工交互：kind 是交互类型，remaining 从该调用起是本批还没完成的调用。"""

    kind: InteractionKind
    remaining: list[ToolCall]


class LeadToolExecutor:
    """主 Agent 一次运行的工具执行者，身份、工具边界与网关都取自回合配置，落库经本执行的 RunCalls。"""

    def __init__(
        self,
        *,
        configuration: TurnConfiguration,
        reviewer: ToolCallReviewer,
        calls: RunCalls,
        bus: RunBus,
        session_id: UUID,
        turn_id: UUID,
        user_id: UUID | None,
        workspace_id: UUID | None,
    ) -> None:
        self._configuration = configuration
        self._reviewer = reviewer
        self._calls = calls
        self._bus = bus
        self._session_id = session_id
        self._turn_id = turn_id
        self._user_id = user_id
        self._workspace_id = workspace_id

    async def active_plan(self) -> str | None:
        """进行中的计划正文（读已提交的数据）。"""
        return await read_active_plan(self._calls.db, self._session_id)

    async def execute(
        self,
        actor: Actor,
        assistant_message_id: UUID,
        tool_calls: list[ToolCall],
        done_ids: list[str],
        budget: ToolCallBudget | None = None,
        *,
        expected_routes: Mapping[str, Any] | None = None,
    ) -> ToolApprovalRequired | None:
        """按原始顺序审核并执行工具；需要人工交互时停在该调用，返回待挂起的剩余调用。

        审核规范化后的入参会写回 tool_calls，完成（含被拒）的调用 ID 追加到 done_ids。
        expected_routes 是恢复时 continuation 里冻结的路由快照（按 tool_use_id）：
        与本回合不一致的调用直接记为拒绝，不审核也不执行，其余调用照常处理。
        """
        if budget is None:
            budget = default_tool_budget()
        configuration = self._configuration
        session_id = self._session_id
        after_interaction = False
        for idx, tool_call in enumerate(tool_calls):
            # 交互之后的参数生成时尚无决定。恢复时为每个未执行调用配对回执，交给下一轮重新生成。
            # 普通工具审批只针对被审批的调用，不改变同批其他工具的审核和执行方式。
            if after_interaction:
                if tool_call.id not in done_ids:
                    await self.record_response(tool_call, AFTER_INTERACTION_NOT_RUN, is_error=True)
                    done_ids.append(tool_call.id)
                continue
            after_interaction = tool_call.tool_name in INTERACTION_TOOL_KINDS
            if tool_call.id in done_ids:
                continue
            if expected_routes and route_changed(configuration, tool_call, expected_routes):
                logger.warning(
                    "MCP 工具在挂起期间已变更，该调用未执行",
                    extra={
                        "session_id": session_id,
                        "turn_id": str(self._turn_id),
                        "tool_name": tool_call.tool_name,
                    },
                )
                await self.record_response(tool_call, ROUTE_CHANGED_MESSAGE, is_error=True)
                done_ids.append(tool_call.id)
                continue

            # 审核时仍按已提交的计划状态独立核对可用工具。
            plan_content = await self.active_plan()
            plan_mode = plan_content is not None
            round_tools = configuration.tools_for_mode(plan_mode)
            decision = await self._reviewer.review(
                tool_call,
                ReviewRequest(
                    session_id=session_id,
                    profile=configuration.profile,
                    agent_type=configuration.profile,
                    budget=budget,
                    workspace_id=self._workspace_id,
                    allowed_skill_names=configuration.allowed_skill_names,
                    plan_content=plan_content,
                    tools=round_tools if plan_mode else configuration.tools,
                    policies=configuration.policies,
                ),
            )
            # 审核可能规范化了入参：执行、落库与挂起的续跑状态都用审核后的入参。
            if decision.arguments is not tool_call.arguments:
                tool_call = replace(tool_call, arguments=decision.arguments)
                tool_calls[idx] = tool_call

            if decision.behavior == "deny":
                if decision.source == SOURCE_PERMISSION:
                    logger.warning(
                        "工具权限策略拒绝执行该工具调用",
                        extra={
                            "session_id": session_id,
                            "turn_id": str(self._turn_id),
                            "tool_name": tool_call.tool_name,
                            "decision": "deny",
                        },
                    )
                await self.record_response(tool_call, decision.message, is_error=True)
                done_ids.append(tool_call.id)
                continue

            if decision.behavior == "ask":
                allowed = configuration.gateway.team_tool_allowed
                if allowed is not None and not allowed(tool_call.tool_name):
                    await self.record_response(tool_call, TEAM_TOOL_BLOCKED, is_error=True)
                    done_ids.append(tool_call.id)
                    continue
                interaction = decision.require_interaction()
                if decision.source == SOURCE_PERMISSION:
                    logger.info(
                        "工具权限策略要求人工审批，挂起等待用户确认",
                        extra={
                            "session_id": session_id,
                            "turn_id": str(self._turn_id),
                            "tool_name": tool_call.tool_name,
                            "decision": "ask",
                        },
                    )
                remaining = [item for item in tool_calls[idx:] if item.id not in done_ids]
                return ToolApprovalRequired(kind=interaction, remaining=remaining)

            # 审核、应用工具的只读限制与委派裁剪共用本次读取的模式。
            await self.execute_one(
                actor,
                assistant_message_id,
                tool_call,
                round_tool_names=round_tools.names,
                plan_mode=plan_mode,
            )
            done_ids.append(tool_call.id)
        return None

    async def execute_one(
        self,
        actor: Actor,
        assistant_message_id: UUID,
        tool_call: ToolCall,
        *,
        round_tool_names: frozenset[str],
        plan_mode: bool,
        existing: LedgerEntry | None = None,
    ) -> str:
        """执行单个工具：经工具网关运行，写入账本与结果行后发出 tool_result。

        existing 非空时沿用账本里那条记录再执行一次（审批通过后的 awaiting 记录、续跑时 safe 重放的
        running 记录），不新记意图。规划状态和本轮生效名单一同传给工具，限制业务读取与委派。
        """
        configuration = self._configuration
        result = await configuration.gateway.run(
            self._session_id,
            tool_call.tool_name,
            tool_call.arguments,
            tool_use_id=tool_call.id,
            message_id=assistant_message_id,
            existing=existing,
            bus=self._bus,
            actor=actor,
            turn_id=self._turn_id,
            user_id=self._user_id,
            workspace_id=self._workspace_id,
            agent_id=configuration.agent_id,
            allowed_skill_names=configuration.allowed_skill_names,
            round_tool_names=round_tool_names,
            plan_mode=plan_mode,
        )
        # 结果行与 tool_result 已在工具网关流程中处理：这里只清掉「已写过」的标记，不再写第二遍。
        await self._calls.settle(tool_call, result.text, result.is_error)
        return result.text

    async def record_response(
        self,
        tool_call: ToolCall,
        output: str,
        *,
        is_error: bool,
    ) -> None:
        """不经真实执行的合成结果（审核拒绝、路由已变）：写结果行并发出 tool_result。"""
        await self._calls.settle(tool_call, output, is_error)
