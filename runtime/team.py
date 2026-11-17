"""团队邮箱运行时：团队工具的写入与唤醒、队友激活的认领与启动、lead 自动回合、周期兜底。

唤醒的正确性只依赖数据库（成员行锁与激活状态），不依赖任何跨进程通知：
- 投递在短事务里提交，提交后认领本会话的待认领队友并启动激活，收件人是 lead 时尝试起自动回合；
  团队工具触发的唤醒交给后台任务，调用方（lead 回合、队友周期）开着长事务，不能等另一个事务；
- 队友转空闲与投递都持成员行锁，转空闲前锁后再看未读，所以不会错过消息；
- 任何一步失败或进程崩溃，周期兜底（sweep，随孤儿回收循环）会补上认领与自动回合。
会话团队流只做通知（新激活、新的自动回合），前端据此订阅对应的事件流，正文不经过它。
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Callable
from typing import Any, Protocol
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from core.event_bus import RunStreamBus
from core.run_events import get_run_event_store
from harness.app.agent_service import ExecutionHandle
from harness.domain.roles.subagent import AgentType
from runtime.execution import (
    LOCAL_STOP_TIMEOUT_SECONDS,
    launch_activation_execution,
    lease_seconds,
    new_lease_owner,
)
from runtime.subagent import (
    ActivationEnd,
    SessionFactory,
    SubAgentRunnerFactory,
    TeammateLaunch,
    render_team_mail,
)
from team.models import LEAD_NAME
from team.schemas import TeamMemberResponse, TeamMessageResponse, TeamResponse
from team.service import ActivationClaim, Delivery, TeamService

logger = logging.getLogger(__name__)

# 团队工具触发的后台唤醒：进程内登记，结束即移除，进程关停时限时等完。
# TeamRuntime 由组装根按需现建，登记放在模块级，关停时才找得到全部。
_pending_wakes: set[asyncio.Task[None]] = set()


def _on_wake_done(task: asyncio.Task[None], session_id: int) -> None:
    _pending_wakes.discard(task)
    if task.cancelled():
        return
    exc = task.exception()
    if exc is not None:
        # wake_members / wake_lead 已兜住业务异常，走到这里属意外；
        # 消息仍在收件箱里，由周期兜底补上。
        logger.error(
            "后台唤醒出现未处理异常，错误类型=%s",
            type(exc).__name__,
            exc_info=exc,
            extra={"session_id": session_id},
        )


async def wait_pending_wakes(timeout: float = LOCAL_STOP_TIMEOUT_SECONDS) -> None:
    """等本进程的后台唤醒全部结束（含等待期间新登记的），超时取消剩余的；进程关停与测试共用。

    被取消的唤醒不丢消息：消息已提交在收件箱里，由周期兜底（其他进程或重启后）补上认领与自动回合。
    """
    deadline = time.monotonic() + timeout
    while _pending_wakes:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        await asyncio.wait(set(_pending_wakes), timeout=remaining)
    if _pending_wakes:
        pending = list(_pending_wakes)
        for task in pending:
            task.cancel()
        logger.warning(
            "后台唤醒未在时限内结束，已取消，等待周期兜底", extra={"count": len(pending)}
        )


def team_stream_key(session_id: int) -> str:
    """会话团队流在 run 事件流存储里的 key。"""
    return f"team:{session_id}"


class TeamLeadInbox:
    """LeadInbox 端口的实现：在调用方的数据库会话里取出 lead 的未读消息，已读标记随调用方事务提交。

    第 2 步过渡期经 run_sync 转发给同步的 TeamService（docs/short-transaction-design.md §18 第 2 步）。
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


# 按数据库会话与会话所有者构造 lead 运行时，由组装根提供。
type LeadRuntimeFactory = Callable[[AsyncSession, int, int], LeadRuntime]


class TeamRuntime:
    """团队邮箱（TeamMailbox 端口）的实现，兼管队友激活与 lead 自动回合。

    无状态，组装根按需现建；进程内并发由数据库锁保证，多个进程同时唤醒同一会话也只会有一方认领成功。
    团队工具触发的后台唤醒登记在模块级（见 wait_pending_wakes）。
    """

    def __init__(
        self,
        *,
        session_factory: SessionFactory,
        runners: SubAgentRunnerFactory,
        lead: LeadRuntimeFactory,
        max_auto_turns: int,
    ) -> None:
        self._session_factory = session_factory
        self._runners = runners
        self._lead = lead
        self._max_auto_turns = max_auto_turns

    # ----- TeamMailbox：团队工具的写入，短事务提交后在后台唤醒 -----

    async def create_team(
        self,
        session_id: int,
        *,
        team_name: str,
        creator_id: str,
    ) -> dict[str, Any]:
        async with self._session_factory() as db:
            team = await db.run_sync(
                lambda sync_db: TeamService(sync_db).get_or_create_team(
                    session_id,
                    team_name=team_name,
                    creator_type="agent",
                    creator_id=creator_id,
                )
            )
            data = TeamResponse.model_validate(team).model_dump(mode="json")
            await db.commit()
        return data

    async def spawn(
        self,
        session_id: int,
        *,
        name: str,
        role: str,
        prompt: str,
        agent_type: str,
        creator_id: str,
    ) -> dict[str, Any]:
        async with self._session_factory() as db:
            member, delivery = await db.run_sync(
                lambda sync_db: TeamService(sync_db).spawn_member(
                    session_id,
                    name=name,
                    role=role,
                    prompt=prompt,
                    agent_type=agent_type,
                    creator_type="agent",
                    creator_id=creator_id,
                )
            )
            data = TeamMemberResponse.model_validate(member).model_dump(mode="json")
            await db.commit()
        self._wake_in_background(session_id, delivery)
        return data

    async def send(
        self,
        session_id: int,
        *,
        sender: str,
        recipient: str,
        content: str,
        message_type: str,
        request_id: UUID | None,
        approve: bool | None,
    ) -> dict[str, Any]:
        async with self._session_factory() as db:
            delivery = await db.run_sync(
                lambda sync_db: TeamService(sync_db).send(
                    session_id,
                    sender=sender,
                    recipient=recipient,
                    content=content,
                    message_type=message_type,
                    request_id=request_id,
                    approve=approve,
                )
            )
            if recipient == "*":
                data: dict[str, Any] = {"delivered": len(delivery.messages)}
            else:
                data = TeamMessageResponse.model_validate(delivery.messages[0]).model_dump(
                    mode="json"
                )
            await db.commit()
        self._wake_in_background(session_id, delivery)
        return data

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

    def _wake_in_background(self, session_id: int, delivery: Delivery) -> None:
        """投递已提交：唤醒交给后台任务，团队工具立即返回。

        调用方（lead 回合、队友工作周期）的长事务因外键检查对会话行持 KEY SHARE，唤醒 lead
        要另开事务锁会话行；在调用方里同步等，等待环的一条边在 Python 里，数据库检测不到
        （见 docs/team-wake-lead-deadlock.md）。
        不推迟到调用方提交后再唤醒：lead 回合的事务贯穿整个回合，队友要等回合结束才开工。
        """
        if not (delivery.wake_members or delivery.wake_lead):
            return
        task = asyncio.create_task(
            self._after_delivery(session_id, delivery), name=f"team-wake:{session_id}"
        )
        _pending_wakes.add(task)
        task.add_done_callback(lambda done: _on_wake_done(done, session_id))

    async def _after_delivery(self, session_id: int, delivery: Delivery) -> None:
        """投递已提交：唤醒收件的队友与 lead；失败只记日志，消息已在收件箱里，由周期兜底补上。"""
        if delivery.wake_members:
            await self.wake_members(session_id)
        if delivery.wake_lead:
            await self.wake_lead(session_id)

    # ----- 队友激活 -----

    async def wake_members(self, session_id: int) -> None:
        """认领本会话全部待认领的队友并逐个启动激活；失败只记日志，由周期兜底重试。"""
        try:
            async with self._session_factory() as db:
                claims = await db.run_sync(
                    lambda sync_db: TeamService(sync_db).claim_members(
                        session_id, new_lease_owner, lease_seconds()
                    )
                )
                await db.commit()
        except Exception:
            logger.exception("认领队友失败，等待周期兜底重试", extra={"session_id": session_id})
            return
        for claim in claims:
            await self._launch_activation(claim)

    async def _launch_activation(self, claim: ActivationClaim) -> None:
        async def body(bus: RunStreamBus) -> None:
            await self._run_activation(claim, bus)

        try:
            await launch_activation_execution(
                activation_id=claim.activation_id,
                session_id=claim.session_id,
                owner=claim.owner,
                body=body,
            )
        except Exception:
            # 激活已提交但没启动：租约到期后由孤儿回收收尾，成员保持 working 再被认领。
            logger.exception(
                "启动队友激活失败，等待租约过期后回收",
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
        """激活的执行体：按会话当前的 lead 配置算出运行边界，再在独立数据库会话里跑工作周期。"""
        try:
            async with self._session_factory() as db:
                user_id, workspace_id = await db.run_sync(
                    lambda sync_db: TeamService(sync_db).session_owner(claim.session_id)
                )
                lead = self._lead(db, user_id, workspace_id)
                # Team 名单成员按自建 Agent 运行，只有内置类型队友才转换子代理类型。
                agent_type: AgentType | None = None
                if claim.agent_id is None:
                    agent_type = AgentType(claim.agent_type)
                launch = await lead.teammate_launch(
                    claim.session_id, agent_type, agent_id=claim.agent_id
                )
                # 只读的配置解析到此结束，不让事务挂过整个激活。
                await db.rollback()
        except Exception as exc:
            # 配置解析不出（如极速模式、模型缺配置）：按激活失败收尾，否则成员一直 working 会被反复认领。
            logger.exception(
                "队友激活的运行边界解析失败",
                extra={"session_id": claim.session_id, "activation_id": str(claim.activation_id)},
            )
            await self._fail_before_start(claim, exc)
            await self.wake_lead(claim.session_id)
            return
        async with self._session_factory() as db:
            end = await self._runners(db, bus=bus).run_activation(
                claim.session_id,
                claim.member_name,
                claim.activation_id,
                claim.owner,
                launch,
            )
        if end is ActivationEnd.HANDOVER:
            await self.wake_members(claim.session_id)
        # 转空闲、关停回应与失败都会给 lead 留言，lead 空闲时据此起自动回合。
        await self.wake_lead(claim.session_id)

    async def _fail_before_start(self, claim: ActivationClaim, exc: Exception) -> None:
        try:
            async with self._session_factory() as db:
                await db.run_sync(
                    lambda sync_db: TeamService(sync_db).fail_activation(
                        claim.session_id,
                        claim.member_name,
                        claim.activation_id,
                        claim.owner,
                        str(exc),
                    )
                )
                await db.commit()
        except Exception:
            logger.exception(
                "记录队友激活失败状态失败，等待租约过期后回收",
                extra={"session_id": claim.session_id, "activation_id": str(claim.activation_id)},
            )

    # ----- 周期兜底 -----

    async def sweep(self) -> None:
        """补上漏掉的唤醒：待认领的队友（崩溃、启动失败、被中断）与有未读且空闲的 lead。"""
        async with self._session_factory() as db:
            member_sessions = await db.run_sync(
                lambda sync_db: TeamService(sync_db).list_sessions_needing_activation()
            )
            lead_sessions = await db.run_sync(
                lambda sync_db: TeamService(sync_db).list_sessions_with_lead_unread()
            )
        for session_id in member_sessions:
            await self.wake_members(session_id)
        for session_id in lead_sessions:
            await self.wake_lead(session_id)

    async def _notify(self, session_id: int, event: dict[str, Any]) -> None:
        """写会话团队流；写失败只影响实时通知，数据库仍是事实来源，前端可经列表接口补齐。"""
        key = team_stream_key(session_id)
        store = get_run_event_store()
        try:
            await store.append(key, json.dumps(event, ensure_ascii=False))
            await store.expire(key, settings.run_stream_ttl_seconds)
        except Exception:
            logger.exception("写入会话团队流失败", extra={"session_id": session_id})
