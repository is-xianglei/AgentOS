"""团队运行时：启动 lead、Workflow 回合与队友激活，并准备队友执行环境。

唤醒只依赖数据库：给队友的投递在成员没有活跃激活时建 queued 激活，给 lead 的消息与用户发言一样走入队握手。
提交后直接启动待执行项。会话团队流只做通知，正文通过各自的运行事件流传递。
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from typing import Any, Protocol

from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from core.event_bus import RunBus, RunStreamBus
from core.run_events import get_run_event_store
from harness.app.agent_service import ExecutionHandle
from harness.domain.roles.subagent import AgentType
from runtime.execution import launch_activation_execution
from runtime.operations.activation import read_session_owner
from runtime.subagent import SubAgentRunnerFactory, TeammateLaunch, TeammatePlan
from runtime.teammate import ActivationRef, TeammateRunner
from session.service import TurnLaunch
from team.service import ActivationLaunch

logger = logging.getLogger(__name__)


def team_stream_key(session_id: int) -> str:
    """会话团队流在运行事件存储里的 key。"""
    return f"team:{session_id}"


class TurnLauncher(Protocol):
    """启动已进入运行状态的回合。"""

    async def launch_turn(self, launch: TurnLaunch) -> ExecutionHandle: ...


class LeadRuntime(TurnLauncher, Protocol):
    """由主 Agent 运行时提供的队友配置能力。"""

    async def teammate_launch(
        self,
        db: AsyncSession,
        session_id: int,
        agent_type: AgentType | None,
        *,
        agent_id: int | None = None,
    ) -> TeammateLaunch: ...


type LeadRuntimeFactory = Callable[[int, int], LeadRuntime]
type WorkflowRuntimeFactory = Callable[[int, int], TurnLauncher]
type TeammateRunnerFactory = Callable[[RunBus, AsyncSession], TeammateRunner]


class TeamRuntime:
    """按运行构造 lead、Workflow 与队友执行体。"""

    def __init__(
        self,
        *,
        runners: SubAgentRunnerFactory,
        teammates: TeammateRunnerFactory,
        lead: LeadRuntimeFactory,
        workflow: WorkflowRuntimeFactory,
    ) -> None:
        self._runners = runners
        self._teammates = teammates
        self._lead = lead
        self._workflow = workflow

    async def launch_turn(self, launch: TurnLaunch) -> None:
        """以会话所有者身份启动回合，并通知队友消息触发的 lead 自动回合。"""
        try:
            if launch.workflow_id is not None:
                runner = self._workflow(launch.user_id, launch.workspace_id)
            else:
                runner = self._lead(launch.user_id, launch.workspace_id)
            handle = await runner.launch_turn(launch)
        except Exception:
            logger.exception(
                "启动 lead 回合失败",
                extra={"session_id": launch.session_id, "turn_id": str(launch.turn_id)},
            )
            return
        if not (launch.fresh and launch.origin == "team"):
            return
        await self._notify(
            launch.session_id,
            {
                "type": "team_lead_turn",
                "session_id": launch.session_id,
                "turn_id": str(handle.turn_id),
            },
        )

    async def launch_activation(self, launch: ActivationLaunch) -> None:
        """启动队友激活的后台执行并通知会话团队流。"""

        async def body(bus: RunStreamBus, db: AsyncSession) -> None:
            await self._run_activation(launch, bus, db)

        try:
            await launch_activation_execution(
                activation_id=launch.activation_id,
                session_id=launch.session_id,
                body=body,
            )
        except Exception:
            logger.exception(
                "启动队友激活失败",
                extra={"session_id": launch.session_id, "activation_id": str(launch.activation_id)},
            )
            return
        await self._notify(
            launch.session_id,
            {
                "type": "team_activation",
                "session_id": launch.session_id,
                "member": launch.member_name,
                "activation_id": str(launch.activation_id),
            },
        )

    async def _run_activation(
        self, activation: ActivationLaunch, bus: RunStreamBus, db: AsyncSession
    ) -> None:
        """读取运行边界与配置，再开始队友工作周期。"""
        ref = ActivationRef(
            session_id=activation.session_id,
            member_id=activation.member_id,
            activation_id=activation.activation_id,
        )
        teammate = self._teammates(bus, db)
        try:
            plan = await self._prepare(activation, bus, db)
        except Exception as exc:
            logger.exception(
                "队友激活的运行边界解析失败",
                extra={"session_id": activation.session_id, "activation_id": str(activation.activation_id)},
            )
            await teammate.fail_before_start(ref, exc)
            return
        await teammate.run(ref, plan)

    async def _prepare(
        self, activation: ActivationLaunch, bus: RunBus, db: AsyncSession
    ) -> TeammatePlan:
        """读取会话所有者与成员配置，并准备队友的模型、记忆和工具。"""
        user_id, workspace_id = await read_session_owner(db, activation.session_id)
        lead = self._lead(user_id, workspace_id)
        agent_type = (
            AgentType(activation.agent_type)
            if activation.agent_id is None
            else None
        )
        teammate_launch = await lead.teammate_launch(
            db,
            activation.session_id,
            agent_type,
            agent_id=activation.agent_id,
        )
        return await self._runners(bus=bus, db=db).prepare_activation(
            activation.session_id, teammate_launch
        )

    async def _notify(self, session_id: int, event: dict[str, Any]) -> None:
        """写会话团队流；失败只影响实时通知。"""
        key = team_stream_key(session_id)
        store = get_run_event_store()
        try:
            await store.append(key, json.dumps(event, ensure_ascii=False))
            await store.expire(key, settings.run_stream_ttl_seconds)
        except Exception:
            logger.exception("写入会话团队流失败", extra={"session_id": session_id})
