"""团队运行时：调度器认领到的运行的启动——lead / Workflow 回合与队友激活，以及激活的准备。

唤醒只依赖数据库（docs/short-transaction-design.md §8.3、§9）：给队友的投递在成员没有活跃激活时建 queued 激活，
给 lead 的消息与用户发言一样走入队握手，没有活跃回合时建 queued 回合；激活与回合的终态脚本在锁内认领未消费的
输入建后继。提交后以唤醒提示交给本进程调度器（runtime/scheduler.py），调度器认领后经这里启动后台执行。
会话团队流只做通知（新激活、队友消息触发的 lead 回合），前端据此订阅对应的事件流，正文不经过它。
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from typing import Any, Protocol

from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from core.errors import LeaseLostError
from core.event_bus import RunBus, RunStreamBus
from core.run_events import get_run_event_store
from harness.app.agent_service import ExecutionHandle
from harness.domain.roles.subagent import AgentType
from runtime.execution import RunLeases, launch_activation_execution
from runtime.subagent import (
    SessionFactory,
    SubAgentRunnerFactory,
    TeammateLaunch,
    TeammatePlan,
)
from runtime.teammate import ActivationRef, TeammateRunner
from session.service import TurnClaim
from team.service import ActivationClaim, TeamService

logger = logging.getLogger(__name__)


def team_stream_key(session_id: int) -> str:
    """会话团队流在 run 事件流存储里的 key。"""
    return f"team:{session_id}"


class TurnLauncher(Protocol):
    """调度器认领了回合之后启动后台执行：主 Agent 运行时与 Workflow 运行时各自实现。"""

    async def launch_turn(self, claim: TurnClaim) -> ExecutionHandle: ...


class LeadRuntime(TurnLauncher, Protocol):
    """团队运行时需要的 lead 能力：由主 Agent 运行时提供（runtime/agent.py 的 AgentRuntime）。"""

    async def teammate_launch(
        self,
        session_id: int,
        agent_type: AgentType | None,
        *,
        agent_id: int | None = None,
    ) -> TeammateLaunch:
        """agent_id 非空时按该自建 Agent 的运行配置构造队友规格，此时不看 agent_type。"""
        ...


# 按数据库会话与会话所有者构造 lead 运行时、Workflow 运行时，由组装根提供。
type LeadRuntimeFactory = Callable[[AsyncSession, int, int], LeadRuntime]
type WorkflowRuntimeFactory = Callable[[AsyncSession, int, int], TurnLauncher]
# 按激活的事件出口构造队友激活的执行体，由组装根提供（工作单元属于这次执行）。
type TeammateRunnerFactory = Callable[[RunBus], TeammateRunner]


class TeamRuntime:
    """调度器认领到的运行的启动（调度器的 RunStarter）：lead 与 Workflow 回合、队友激活。

    无状态，组装根按需现建；运行以会话所有者的身份执行，多个进程认领同一运行由 SKIP LOCKED 保证只有一方得到。
    """

    def __init__(
        self,
        *,
        session_factory: SessionFactory,
        runners: SubAgentRunnerFactory,
        teammates: TeammateRunnerFactory,
        lead: LeadRuntimeFactory,
        workflow: WorkflowRuntimeFactory,
        leases: RunLeases,
    ) -> None:
        """leases 是队友激活的租约存储（执行包装层的心跳、offset 预留与收尾经它）。"""
        self._session_factory = session_factory
        self._leases = leases
        self._runners = runners
        self._teammates = teammates
        self._lead = lead
        self._workflow = workflow

    # ----- 回合：调度器认领之后启动 -----

    async def launch_turn(self, claim: TurnClaim) -> None:
        """认领已提交：以会话所有者的身份启动执行（Workflow 会话交给 Workflow 运行时）；启动失败时
        租约到期后由调度器再认领。队友消息触发的新回合在会话团队流上通知前端。"""
        try:
            async with self._session_factory() as db:
                if claim.workflow_id is not None:
                    launcher = self._workflow(db, claim.user_id, claim.workspace_id)
                else:
                    launcher = self._lead(db, claim.user_id, claim.workspace_id)
                handle = await launcher.launch_turn(claim)
        except Exception:
            logger.exception(
                "启动 lead 回合失败，等待租约过期后重试",
                extra={"session_id": claim.session_id, "turn_id": str(claim.turn_id)},
            )
            return
        if not (claim.fresh and claim.origin == "team"):
            return
        logger.info(
            "队友消息触发了 lead 自动回合",
            extra={"session_id": claim.session_id, "turn_id": str(handle.turn_id)},
        )
        await self._notify(
            claim.session_id,
            {
                "type": "team_lead_turn",
                "session_id": claim.session_id,
                "turn_id": str(handle.turn_id),
            },
        )

    # ----- 队友激活：调度器认领之后启动 -----

    async def launch_activation(self, claim: ActivationClaim) -> None:
        """认领已提交：启动后台执行；启动失败时租约到期后由调度器续跑。"""

        async def body(bus: RunStreamBus) -> None:
            await self._run_activation(claim, bus)

        try:
            await launch_activation_execution(
                activation_id=claim.activation_id,
                session_id=claim.session_id,
                owner=claim.owner,
                start_offset=claim.start_offset,
                body=body,
                leases=self._leases,
            )
        except Exception:
            logger.exception(
                "启动队友激活失败，等待租约过期后续跑",
                extra={"session_id": claim.session_id, "activation_id": str(claim.activation_id)},
            )
            return
        await self._notify(
            claim.session_id,
            {
                "type": "team_activation",
                "session_id": claim.session_id,
                "member": claim.member_name,
                "activation_id": str(claim.activation_id),
            },
        )

    async def _run_activation(self, claim: ActivationClaim, bus: RunStreamBus) -> None:
        """激活的执行体：短事务里准备（运行边界、模型、继承的记忆），事务结束后才开始工作周期。"""
        ref = ActivationRef(
            session_id=claim.session_id,
            member_id=claim.member_id,
            activation_id=claim.activation_id,
            owner=claim.owner,
        )
        teammate = self._teammates(bus)
        try:
            plan = await self._prepare(claim, bus)
        except LeaseLostError:
            raise
        except Exception as exc:
            # 配置解析不出（如极速模式、模型缺配置）：按激活失败收尾，否则成员一直 working 会被反复续跑。
            logger.exception(
                "队友激活的运行边界解析失败",
                extra={"session_id": claim.session_id, "activation_id": str(claim.activation_id)},
            )
            await teammate.fail_before_start(ref, exc)
            return
        await teammate.run(ref, plan)

    async def _prepare(self, claim: ActivationClaim, bus: RunStreamBus) -> TeammatePlan:
        """准备阶段（§6.2 preparing）的读都在这个短会话里，关闭会话即结束事务；作用域工具（MCP）的
        解析在读事务之外（见 AgentRuntime.teammate_launch）。"""
        async with self._session_factory() as db:
            user_id, workspace_id = await db.run_sync(
                lambda sync_db: TeamService(sync_db).session_owner(claim.session_id)
            )
            # 读完即结束事务，接下来解析作用域工具要走网络。
            await db.rollback()
            lead = self._lead(db, user_id, workspace_id)
            # Team 名单成员按自建 Agent 运行，只有内置类型队友才转换子代理类型。
            agent_type: AgentType | None = None
            if claim.agent_id is None:
                agent_type = AgentType(claim.agent_type)
            launch = await lead.teammate_launch(
                claim.session_id, agent_type, agent_id=claim.agent_id
            )
            await db.rollback()
        # 继承的记忆、会话的模型选项都是读脚本，模型解析在独立短会话里：不借用上面的会话。
        return await self._runners(bus=bus).prepare_activation(claim.session_id, launch)

    async def _notify(self, session_id: int, event: dict[str, Any]) -> None:
        """写会话团队流；写失败只影响实时通知，数据库仍是事实来源，前端可经列表接口补齐。"""
        key = team_stream_key(session_id)
        store = get_run_event_store()
        try:
            await store.append(key, json.dumps(event, ensure_ascii=False))
            await store.expire(key, settings.run_stream_ttl_seconds)
        except Exception:
            logger.exception("写入会话团队流失败", extra={"session_id": session_id})
