"""一次性子代理与 Workflow 成员的事务脚本（docs/short-transaction-design.md §13.1）。

子运行沿用根运行的围栏：建记录、每个工具调用的账本、结束都是一次带根运行检查点围栏的写，根失租后下一次写即抛
LeaseLostError。子代理的消息历史只在内存里，不落库；运行记录指回父调用（Agent 工具在根运行账本里的那次调用，
或 Workflow 回合的成员步骤），续跑时据此对账（§7.2）。
"""

from dataclasses import dataclass

from sqlalchemy.orm import Session

from harness.app.uow_port import Outcome
from harness.domain.tool import ToolCallKey
from session.service import ModelOptionsView, SessionService
from team.service import TeamService


@dataclass(frozen=True)
class SubAgentRunStart:
    """建子代理运行记录的入参：所属会话、运行标识、任务提示、数据库 Agent（只有它构造的规格才有）、父调用与显示名。"""

    session_id: int
    member_name: str
    prompt: str
    agent_id: int | None
    parent: ToolCallKey
    # 子运行的显示名（SubAgentSpec.public_name）：与 agent_id 同源，不带运行标识的前缀。
    agent_name: str


def read_session_options(db: Session, session_id: int) -> ModelOptionsView:
    """读脚本：所属会话冻结的模型选项（子代理与队友据此解析自己的模型）。"""
    return ModelOptionsView.of(SessionService(db).runtime_model_options(session_id))


def open_subagent_run(db: Session, start: SubAgentRunStart) -> Outcome[int]:
    """建 running 的运行记录（同一父调用上一次尝试还在 running 的先打断），返回记录 ID。"""
    run_id = TeamService(db).open_subagent_run(
        start.session_id,
        start.member_name,
        start.prompt,
        agent_id=start.agent_id,
        agent_name=start.agent_name,
        parent=start.parent,
    )
    return Outcome(run_id)


def finish_subagent_run(
    db: Session,
    run_id: int,
    report: str | None,
    error: str | None,
    stream_offset: int | None,
) -> Outcome[bool]:
    """子代理结束：有报告记 succeeded，否则 failed；只在仍是 running 时写，返回是否命中。"""
    finished = TeamService(db).finish_subagent_run(
        run_id, report=report, error=error, stream_offset=stream_offset
    )
    return Outcome(finished)
