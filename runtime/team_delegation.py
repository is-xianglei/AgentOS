"""负责人通过 Mailbox 派发分工，监督已提交的激活，只从邮箱回执领取交付。"""

import asyncio
import logging
from dataclasses import dataclass
from uuid import UUID

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from agent.service import read_runtime_config
from core.errors import AgentException, DatabaseTimeoutError
from harness.domain.collaboration import Assignment
from harness.domain.messages import UserMessage
from runtime.execution import (
    LOCAL_STOP_TIMEOUT_SECONDS,
    commit_tool_batch,
    local_execution_task,
)
from runtime.team import TeamRuntime
from session.service import SessionView
from team.service import TeamService
from team_definition.service import TeamLaunchRoster, TeamRosterMember

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class MemberJob:
    assignment: Assignment
    question: UserMessage


class TeamNeedsAttention(Exception):
    """已有不确定的工具效果，交给负责人处理，禁止自动重试。"""

    def __init__(self, member: TeamRosterMember, parent_id: str) -> None:
        super().__init__(member.name)
        self.member = member
        self.parent_id = parent_id


async def stop_pending(db: AsyncSession, turn_id: UUID) -> None:
    """先释放负责人持有的锁，再停止本轮任务，最后回收尚未启动的激活。"""
    await db.rollback()
    team = TeamService(db)
    runs = await team.active_mailbox_runs(turn_id)
    await db.commit()
    tasks = set()
    for run in runs:
        task = local_execution_task(run.activation_id)
        if task and not task.done():
            task.cancel()
            tasks.add(task)
    if tasks:
        await asyncio.wait(tasks, timeout=LOCAL_STOP_TIMEOUT_SECONDS)
    await team.interrupt_turn_activations(turn_id)
    await db.commit()


async def start_mailbox(
    db: AsyncSession, turn_id: UUID, runtime: TeamRuntime,
) -> set[asyncio.Task[None]]:
    """启动已投递的分工、追问和周期交接。只交回等待句柄，成员结果始终从邮箱读取。"""
    team = TeamService(db)
    runs = await team.active_mailbox_runs(turn_id)
    launches = []
    for run in runs:
        if run.status == "queued":
            launch = await team.start_queued_activation(run.activation_id)
            if launch is not None:
                launches.append(launch)
    # 成员由独立的执行会话收信。先提交激活，再交给本地运行时。
    await commit_tool_batch(db)
    for launch in launches:
        try:
            await runtime.launch_activation(launch)
        except (SQLAlchemyError, DatabaseTimeoutError):
            raise
        except Exception:
            logger.exception(
                "启动团队成员失败",
                extra={"activation_id": launch.activation_id, "turn_id": turn_id},
            )
            await team.stop_activation(launch.activation_id, cancelled=False)
            await commit_tool_batch(db)
    tasks = set()
    for run in runs:
        task = local_execution_task(run.activation_id)
        if task is not None and not task.done():
            tasks.add(task)
        else:
            # 执行可能在查询后交付，也可能已中断。行锁内只回收仍然活跃的记录。
            await team.stop_activation(run.activation_id, cancelled=False)
    if runs:
        await commit_tool_batch(db)
    return tasks


async def post_team_jobs(
    db: AsyncSession,
    *,
    session: SessionView,
    turn_id: UUID,
    roster: TeamLaunchRoster,
    jobs: tuple[MemberJob, ...],
    retry_failed: bool = False,
    read_only: bool = False,
) -> None:
    """核对冻结名单和旧回执，与调用方的分工进度一起提交。恢复时不重复投递。"""
    if len({job.assignment.assignment_id for job in jobs}) != len(jobs):
        raise AgentException.message("本批存在重复的团队任务 ID", status_code=409)
    identities = {item.name: item for item in roster.members}
    for job in jobs:
        task = job.assignment
        member = identities.get(task.name)
        if not member or member.agent_id != task.agent_id or member.role != task.role:
            raise AgentException.message("任务成员与本轮冻结的团队名单不匹配", status_code=409)

    team = TeamService(db)
    receipts = await team.assignment_receipts(turn_id)
    pending = []
    for job in jobs:
        task = job.assignment
        state = receipts.get(task.assignment_id)
        if state:
            if state.status == "succeeded" and state.report:
                continue
            if state.unsafe_effects:
                raise TeamNeedsAttention(identities[task.name], task.assignment_id)
            if state.status in ("running", "queued") or not retry_failed or state.attempts >= 2:
                continue
        pending.append((task, job.question))

    # 整批校验后才允许任何成员收信。一个 Agent 可以承担多个不同的名单席位。
    checked: set[UUID] = set()
    for task, _ in pending:
        if task.agent_id not in checked:
            await read_runtime_config(db, session.workspace_id, task.agent_id)
            checked.add(task.agent_id)
    if pending:
        await team.assign_members(
            session.id, turn_id, pending, read_only=read_only, retry_failed=retry_failed,
        )
