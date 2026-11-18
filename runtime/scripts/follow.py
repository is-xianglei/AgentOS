"""SSE 跟随的读脚本（docs/short-transaction-design.md §5.6）：请求不持有会话，跟随事件流期间的探测各是一次读。

lead 回合与队友激活的执行状态形状相同，跟随方据此判断运行是否仍会有事件（待认领、执行中、租约过期待续跑），
发言接口的流据 input_turn 找到负责这条输入的回合。
"""

from uuid import UUID

from sqlalchemy.orm import Session

from harness.app.session_port import TurnExecutionState
from session.service import SessionService
from team.service import TeamService


def turn_execution(db: Session, turn_id: UUID) -> TurnExecutionState | None:
    """轮次的业务状态与是否有执行中的任务；轮次不存在时为 None。"""
    return SessionService(db).get_turn_execution(turn_id)


def input_turn(db: Session, input_id: int) -> UUID | None:
    """负责这条输入的回合：已认领的是认领它的回合，还没认领的是会话的活跃回合。"""
    return SessionService(db).input_turn(input_id)


def activation_execution(db: Session, activation_id: UUID) -> TurnExecutionState | None:
    """激活的业务状态与是否仍在执行，形状与轮次一致。"""
    return TeamService(db).get_activation_execution(activation_id)
