"""Workflow 回合冻结计划、成员运行、路由与终态所需的异步服务操作。"""

from dataclasses import dataclass
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from core.wake import WakeHint
from harness.domain.messages import UserMessage
from harness.domain.tool import ToolCaller
from runtime.collaboration_context import load_collaboration_context
from session.service import AssistantReply, SessionService, SessionView
from team.service import ParentCallState, TeamService
from workflow.service import WorkflowPlan, WorkflowService


@dataclass(frozen=True)
class WorkflowTurnStart:
    """Workflow 执行体开始或续跑时读到的现场：会话、用户的提问、已冻结的计划（没有时为 None）、
    各成员的子运行现状（按成员步骤的 tool_use_id）。"""

    session: SessionView
    question: UserMessage
    plan: WorkflowPlan | None
    members: dict[str, ParentCallState]
    task_summary: str = ""


async def load_workflow_turn(
    db: AsyncSession, session_id: UUID, turn_id: UUID, *, context_kind: str | None = None
) -> WorkflowTurnStart:
    """读取操作：执行体的现场。轮次不属于该会话时按不存在处理。"""
    sessions = SessionService(db)
    session = await sessions.get_required(session_id)
    turn = await sessions.get_turn_required(turn_id)
    if turn.session_id != session.id:
        raise AgentException.message("交互轮次不存在", status_code=404)
    view = await sessions.turn_session_view(session, turn)
    context = await load_collaboration_context(
        db, session=view, turn_id=turn_id, context_kind=context_kind
    )
    plan = await WorkflowService(db).turn_plan(turn_id)
    caller = ToolCaller.workflow(turn_id)
    members = await TeamService(db).parent_call_states(caller.run_id, caller.caller_key)
    return WorkflowTurnStart(
        session=view,
        question=context.for_member(),
        plan=plan,
        members=members,
        task_summary=context.question.text[:512],
    )


async def freeze_workflow_plan(
    db: AsyncSession,
    session_id: UUID,
    turn_id: UUID,
    workflow_id: UUID,
    workspace_id: UUID,
) -> WorkflowPlan:
    """冻结本回合的编排计划（已冻结过时原样返回），阶段推进到 tools：之后的成员是子运行。"""
    plan = await WorkflowService(db).freeze_turn_plan(session_id, turn_id, workflow_id, workspace_id)
    await SessionService(db).set_turn_phase(turn_id, "tools")
    return plan


async def record_workflow_route(db: AsyncSession, turn_id: UUID, agent_id: UUID) -> None:
    """智能路由的决策落库（模型调用在脚本之外）。"""
    await WorkflowService(db).record_route(turn_id, agent_id)


async def record_workflow_merge(db: AsyncSession, turn_id: UUID, agent_ids: tuple[UUID, ...]) -> None:
    """并行汇总的输入（参与汇总的成员）落库，之后才在脚本之外调汇总模型。"""
    await WorkflowService(db).record_merge_inputs(turn_id, agent_ids)


async def checkpoint_workflow(db: AsyncSession, turn_id: UUID, stream_offset: int | None) -> None:
    """记录已折叠进事件流的编排状态水位。"""
    await WorkflowService(db).checkpoint(turn_id, stream_offset)


async def complete_workflow_turn(
    db: AsyncSession,
    session_id: UUID,
    turn_id: UUID,
    final: AssistantReply,
    stream_offset: int | None = None,
) -> tuple[WakeHint, ...]:
    """终态操作：最终回复落库、回合完成；有未消费输入时建后继回合，提示随返回值交回，提交后交给调度器。"""
    return await SessionService(db).complete_workflow_turn(
        session_id, turn_id, final, stream_offset=stream_offset
    )


async def end_workflow_turn(
    db: AsyncSession, session_id: UUID, turn_id: UUID, end_reason: str
) -> tuple[WakeHint, ...]:
    """终态操作：回合失败（failed）或转需要人工处理（needs_attention）；有未消费输入时建后继回合。"""
    return await SessionService(db).end_workflow_turn(session_id, turn_id, end_reason)
