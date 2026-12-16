"""SSE 跟随时读取回合与激活的当前状态。"""

from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from session.service import SessionService, TurnExecutionState
from team.service import TeamService


async def turn_execution(db: AsyncSession, turn_id: UUID) -> TurnExecutionState | None:
    """轮次的业务状态与是否有执行中的任务；轮次不存在时为 None。"""
    return await SessionService(db).get_turn_execution(turn_id)


async def input_turn(db: AsyncSession, input_id: UUID) -> UUID | None:
    """负责这条输入的回合：已认领的是认领它的回合，还没认领的是会话的活跃回合。"""
    return await SessionService(db).input_turn(input_id)


async def activation_execution(db: AsyncSession, activation_id: UUID) -> TurnExecutionState | None:
    """激活的业务状态与是否仍在执行，形状与轮次一致。"""
    return await TeamService(db).get_activation_execution(activation_id)
