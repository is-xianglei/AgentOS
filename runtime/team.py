"""团队运行时：lead 收件与自动回合、调度器认领到的队友激活的启动与准备、lead 的周期兜底。

队友侧的唤醒只依赖数据库：投递在成员没有活跃激活时建待认领的激活，激活终态在锁内检查未读建后继激活，
提交后以唤醒提示交给本进程调度器（runtime/scheduler.py），调度器认领后经 launch_activation 启动后台执行。
lead 侧暂沿用现有的 wake_lead（docs/short-transaction-design.md §18 第 5 步）：队友给 lead 的消息以提示交给调度器，
由它调 wake_lead；lead 回合完成后直接调 wake_lead；周期兜底补上被跳过的唤醒。第 7 步入队握手上线后一并删除。
会话团队流只做通知（新激活、新的自动回合），前端据此订阅对应的事件流，正文不经过它。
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
from runtime.execution import launch_activation_execution
from runtime.subagent import (
    SessionFactory,
    SubAgentRunnerFactory,
    TeammateLaunch,
    TeammatePlan,
)
from runtime.teammate import ActivationRef, TeammateRunner
from session.service import TurnClaim
from team.models import LEAD_NAME
from team.service import ActivationClaim, TeamService, render_team_mail

logger = logging.getLogger(__name__)


def team_stream_key(session_id: int) -> str:
    """会话团队流在 run 事件流存储里的 key。"""
    return f"team:{session_id}"


class TeamLeadInbox:
    """LeadInbox 端口的实现：在调用方的数据库会话里取出 lead 的未读消息，已读标记随调用方事务提交。

    第 2 步过渡期经 run_sync 转发给同步的 TeamService（docs/short-transaction-design.md §18 第 2 步）；
    第 7 步 lead 收件改为轮次边界脚本后删除。
    """

    def __init__(self, db: AsyncSession) -> None:
        self._db = db

    async def drain(self, session_id: int) -> list[str]:
        mails = await self._db.run_sync(
            lambda sync_db: TeamService(sync_db).claim_inbox(session_id, LEAD_NAME)
        )
        return [render_team_mail(mail) for mail in mails]


class LeadRuntime(Protocol):
    """团队运行时需要的 lead 能力：由主 Agent 运行时提供（runtime/agent.py 的 AgentRuntime）。"""

    async def start_team_turn(
        self,
        session_id: int,
        *,
        max_auto_turns: int,
    ) -> ExecutionHandle | None: ...

    async def teammate_launch(
        self,
        session_id: int,
        agent_type: AgentType | None,
        *,
        agent_id: int | None = None,
    ) -> TeammateLaunch:
        """agent_id 非空时按该自建 Agent 的运行配置构造队友规格，此时不看 agent_type。"""
        ...

    async def launch_resumed(self, claim: TurnClaim) -> ExecutionHandle:
        """调度器认领了租约过期的 lead 回合：启动续跑执行。"""
        ...


# 按数据库会话与会话所有者构造 lead 运行时，由组装根提供。
type LeadRuntimeFactory = Callable[[AsyncSession, int, int], LeadRuntime]
# 按激活的事件出口构造队友激活的执行体，由组装根提供（工作单元属于这次执行）。
type TeammateRunnerFactory = Callable[[RunBus], TeammateRunner]


class TeamRuntime:
    """lead 唤醒（LeadWaker 端口）与队友激活的启动（调度器的 ActivationStarter）。

    无状态，组装根按需现建；多个进程同时唤醒同一会话由数据库锁保证只有一方成功。
    """

    def __init__(
        self,
        *,
        session_factory: SessionFactory,
        runners: SubAgentRunnerFactory,
        teammates: TeammateRunnerFactory,
        lead: LeadRuntimeFactory,
        max_auto_turns: int,
    ) -> None:
        self._session_factory = session_factory
        self._runners = runners
        self._teammates = teammates
        self._lead = lead
        self._max_auto_turns = max_auto_turns

    # ----- lead：自动回合（第 7 步由入队握手取代） -----

    async def wake_lead(self, session_id: int) -> None:
        """lead 有未读消息且会话空闲时起一个自动回合；失败只记日志，由周期兜底重试。"""
        try:
            async with self._session_factory() as db:
                user_id, workspace_id = await db.run_sync(
                    lambda sync_db: TeamService(sync_db).session_owner(session_id)
                )
                lead = self._lead(db, user_id, workspace_id)
                handle = await lead.start_team_turn(
                    session_id,
                    max_auto_turns=self._max_auto_turns,
                )
        except Exception:
            logger.exception("唤醒 lead 失败，等待周期兜底重试", extra={"session_id": session_id})
            return
        if handle is None:
            return
        logger.info(
            "队友消息触发了 lead 自动回合",
            extra={"session_id": session_id, "turn_id": str(handle.turn_id)},
        )
        await self._notify(
            session_id,
            {"type": "team_lead_turn", "session_id": session_id, "turn_id": str(handle.turn_id)},
        )

    async def sweep_leads(self) -> None:
        """补上漏掉的 lead 唤醒：有未读且会话空闲（唤醒取会话行锁时被跳过、进程崩溃等）。"""
        async with self._session_factory() as db:
            lead_sessions = await db.run_sync(
                lambda sync_db: TeamService(sync_db).list_sessions_with_lead_unread()
            )
        for session_id in lead_sessions:
            await self.wake_lead(session_id)

    # ----- lead 回合续跑：调度器认领之后启动（第 7 步起同样认领待执行的回合） -----

    async def launch_turn(self, claim: TurnClaim) -> None:
        """认领已提交：以会话所有者的身份启动续跑执行；启动失败时租约到期后由调度器再认领。"""
        try:
            async with self._session_factory() as db:
                lead = self._lead(db, claim.user_id, claim.workspace_id)
                await lead.launch_resumed(claim)
        except Exception:
            logger.exception(
                "启动续跑的 lead 回合失败，等待租约过期后重试",
                extra={"session_id": claim.session_id, "turn_id": str(claim.turn_id)},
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
            plan = await self._runners(db, bus=bus).prepare_activation(claim.session_id, launch)
            await db.rollback()
        return plan

    async def _notify(self, session_id: int, event: dict[str, Any]) -> None:
        """写会话团队流；写失败只影响实时通知，数据库仍是事实来源，前端可经列表接口补齐。"""
        key = team_stream_key(session_id)
        store = get_run_event_store()
        try:
            await store.append(key, json.dumps(event, ensure_ascii=False))
            await store.expire(key, settings.run_stream_ttl_seconds)
        except Exception:
            logger.exception("写入会话团队流失败", extra={"session_id": session_id})
