"""一次性子代理与 Workflow 成员共用的异步服务操作。"""

from dataclasses import dataclass
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from harness.domain.tool import ToolCallKey
from session.service import ModelOptionsView, SessionService
from team.service import TeamService


@dataclass(frozen=True)
class SubAgentRunStart:
    """建子代理运行记录的入参：所属会话、运行标识、任务提示、数据库 Agent（只有它构造的规格才有）、父调用与显示名。"""

    session_id: UUID
    member_name: str
    prompt: str
    agent_id: UUID | None
    parent: ToolCallKey
    # 子运行的显示名（SubAgentSpec.public_name）：与 agent_id 同源，不带运行标识的前缀。
    agent_name: str


async def read_session_options(db: AsyncSession, session_id: UUID) -> ModelOptionsView:
    """读取操作：所属会话冻结的模型选项（子代理与队友据此解析自己的模型）。"""
    return ModelOptionsView.of(await SessionService(db).runtime_model_options(session_id))


async def open_subagent_run(db: AsyncSession, start: SubAgentRunStart) -> UUID:
    """建 running 的运行记录（同一父调用上一次尝试还在 running 的先打断），返回记录 ID。"""
    return await TeamService(db).open_subagent_run(
        start.session_id,
        start.member_name,
        start.prompt,
        agent_id=start.agent_id,
        agent_name=start.agent_name,
        parent=start.parent,
    )


async def finish_subagent_run(
    db: AsyncSession,
    run_id: UUID,
    report: str | None,
    error: str | None,
    stream_offset: int | None = None,
) -> bool:
    """子代理结束：有报告记 succeeded，否则 failed；只在仍是 running 时写，返回是否命中。"""
    return await TeamService(db).finish_subagent_run(
        run_id, report=report, error=error, stream_offset=stream_offset
    )
