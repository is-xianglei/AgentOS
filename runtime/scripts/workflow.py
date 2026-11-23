"""Workflow 回合的事务脚本（docs/short-transaction-design.md §13.1、§12）。

编排逐步落库：执行体开头冻结计划（模式与成员），成员是子运行、各自完成即记录结果（runtime/scripts/subagent.py），
路由决策与汇总输入在模型调用之后各一次写，最终回复与完成同一个终态脚本。路由与汇总的模型调用都在脚本之外。
续跑读回冻结的计划、已落库的决策与各成员的子运行现状，已完成的成员不重跑。所有写带本回合的围栏。
"""

from dataclasses import dataclass, field
from uuid import UUID

from sqlalchemy.orm import Session

from core.errors import AgentException
from core.events import subagent_run_key
from core.wake import WakeHint
from harness.app.uow_port import Outcome
from harness.domain.tool import ToolCaller
from session.service import AssistantReply, SessionService, SessionView
from team.service import ParentCallState, TeamService
from workflow.service import WorkflowPlan, WorkflowService


@dataclass(frozen=True)
class WorkflowTurnStart:
    """Workflow 执行体开始或续跑时读到的现场：会话、用户的提问、已冻结的计划（没有时为 None）、各成员的子运行
    现状（按成员步骤的 tool_use_id）、回合的落库水位与各成员子运行自己的落库水位（按 sub_run_id，续跑时
    作 run_resumed 的 sub_run_watermarks）。"""

    session: SessionView
    question: str
    plan: WorkflowPlan | None
    members: dict[str, ParentCallState]
    watermark: int
    lanes: dict[str, int] = field(default_factory=dict)


def load_workflow_turn(db: Session, session_id: int, turn_id: UUID) -> WorkflowTurnStart:
    """读脚本：执行体的现场。轮次不属于该会话时按不存在处理。

    回合的落库水位取已完成成员结束时的水位与编排步骤落库时的水位里最大的，编排者自己的内容按它丢弃。并行成员交错
    写事件流，回合的水位分不开它们：各成员子运行另按自己的水位丢弃（已结束的保留到结束时，没结束的整段丢弃，
    续跑以新的运行标识重新流出），前端按协议丢弃之后看到的与库里一致（P3）。
    """
    sessions = SessionService(db)
    session = sessions.get_required(session_id)
    if sessions.get_turn_required(turn_id).session_id != session.id:
        raise AgentException.message("交互轮次不存在", status_code=404)
    plan = WorkflowService(db).turn_plan(turn_id)
    caller = ToolCaller.workflow(turn_id)
    team = TeamService(db)
    members = team.parent_call_states(caller.run_id, caller.caller_key)
    offsets = [plan.stream_offset if plan is not None else None]
    offsets.extend(state.stream_offset for state in members.values() if state.status == "succeeded")
    lanes = team.lane_watermarks(caller.run_id, caller.caller_key)
    return WorkflowTurnStart(
        session=sessions.view(session),
        question=sessions.started_text(turn_id),
        plan=plan,
        members=members,
        watermark=max((offset for offset in offsets if offset is not None), default=0),
        lanes={subagent_run_key(run_id): offset for run_id, offset in lanes.items()},
    )


def freeze_workflow_plan(
    db: Session,
    session_id: int,
    turn_id: UUID,
    workflow_id: int,
    workspace_id: int,
) -> Outcome[WorkflowPlan]:
    """冻结本回合的编排计划（已冻结过时原样返回），阶段推进到 tools：之后的成员是子运行。"""
    plan = WorkflowService(db).freeze_turn_plan(session_id, turn_id, workflow_id, workspace_id)
    SessionService(db).set_turn_phase(turn_id, "tools")
    return Outcome(plan)


def record_workflow_route(
    db: Session, turn_id: UUID, agent_id: int, stream_offset: int | None
) -> Outcome[None]:
    """智能路由的决策落库（模型调用在脚本之外）。"""
    WorkflowService(db).record_route(turn_id, agent_id, stream_offset)
    return Outcome(None)


def record_workflow_merge(
    db: Session, turn_id: UUID, agent_ids: tuple[int, ...], stream_offset: int | None
) -> Outcome[None]:
    """并行汇总的输入（参与汇总的成员）落库，之后才在脚本之外调汇总模型。"""
    WorkflowService(db).record_merge_inputs(turn_id, agent_ids, stream_offset)
    return Outcome(None)


def complete_workflow_turn(
    db: Session, session_id: int, turn_id: UUID, final: AssistantReply
) -> Outcome[None]:
    """终态脚本：最终回复落库、回合完成；有未消费输入时建后继回合，提示随提交交给调度器。"""
    wake: tuple[WakeHint, ...] = SessionService(db).complete_workflow_turn(
        session_id, turn_id, final
    )
    return Outcome(None, wake=wake)


def end_workflow_turn(
    db: Session, session_id: int, turn_id: UUID, end_reason: str
) -> Outcome[None]:
    """终态脚本：回合失败（failed）或转需要人工处理（needs_attention）；有未消费输入时建后继回合。"""
    wake = SessionService(db).end_workflow_turn(session_id, turn_id, end_reason)
    return Outcome(None, wake=wake)
