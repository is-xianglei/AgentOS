from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any, cast
from uuid import UUID

from sqlalchemy import CursorResult, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from team.models import SubAgentRunRecord


class SubAgentRunRepository:
    """子代理运行记录持久化：建出即 running，结束时按 CAS 转 succeeded / failed，被打断时转 interrupted。"""

    def __init__(self, db: AsyncSession):
        self.db = db

    async def create(
        self,
        session_id: UUID,
        member_name: str,
        prompt: str,
        *,
        agent_id: UUID | None,
        agent_name: str,
        run_id: UUID,
        caller_key: str,
        tool_use_id: str,
    ) -> UUID:
        """建一条 running 的运行记录并返回 ID；run_id、caller_key、tool_use_id 指回父调用，agent_name 是显示名。"""
        run = SubAgentRunRecord(
            session_id=session_id,
            member_name=member_name,
            agent_id=agent_id,
            agent_name=agent_name,
            status="running",
            prompt=prompt,
            run_id=run_id,
            caller_key=caller_key,
            tool_use_id=tool_use_id,
        )
        self.db.add(run)
        await self.db.flush()
        return run.id

    async def finish(
        self,
        run_id: UUID,
        *,
        status: str,
        report: str | None,
        error_message: str | None,
        stream_offset: int | None = None,
    ) -> bool:
        """仍在 running 时写结束状态，返回是否命中（已被根运行的终态或重新执行打断时不改）。"""
        stmt = (
            update(SubAgentRunRecord)
            .where(SubAgentRunRecord.id == run_id, SubAgentRunRecord.status == "running")
            .values(
                status=status,
                report=report,
                error_message=error_message,
                stream_offset=stream_offset,
                finished_at=datetime.now(UTC),
            )
            .execution_options(synchronize_session=False)
        )
        result = await self.db.execute(stmt)
        return (cast(CursorResult[Any], result).rowcount or 0) > 0

    async def stream_watermarks(self, root_run_id: UUID) -> dict[UUID, int]:
        """根运行各子运行独立的已持久化事件水位。"""
        stmt = select(SubAgentRunRecord.id, SubAgentRunRecord.stream_offset).where(
            SubAgentRunRecord.run_id == root_run_id,
            SubAgentRunRecord.stream_offset.is_not(None),
        )
        return {
            run_id: offset
            for run_id, offset in await self.db.execute(stmt)
            if offset is not None
        }

    async def interrupt_running(
        self,
        run_id: UUID,
        *,
        caller_key: str | None = None,
        tool_use_id: str | None = None,
    ) -> list[UUID]:
        """把根运行（可再限定到一次父调用）名下仍在 running 的记录改 interrupted，返回它们的 ID。"""
        conditions = [SubAgentRunRecord.run_id == run_id, SubAgentRunRecord.status == "running"]
        if caller_key is not None:
            conditions.append(SubAgentRunRecord.caller_key == caller_key)
        if tool_use_id is not None:
            conditions.append(SubAgentRunRecord.tool_use_id == tool_use_id)
        stmt = (
            update(SubAgentRunRecord)
            .where(*conditions)
            .values(status="interrupted", finished_at=datetime.now(UTC))
            .returning(SubAgentRunRecord.id)
            .execution_options(synchronize_session=False)
        )
        return list(await self.db.scalars(stmt))

    async def list_by_parent(
        self,
        run_id: UUID,
        caller_key: str,
        tool_use_ids: Sequence[str] | None = None,
    ) -> list[SubAgentRunRecord]:
        """父调用名下的历次运行，按建出先后。tool_use_ids 为 None 表示这个发起方的全部父调用。"""
        stmt = select(SubAgentRunRecord).where(
            SubAgentRunRecord.run_id == run_id, SubAgentRunRecord.caller_key == caller_key
        )
        if tool_use_ids is not None:
            stmt = stmt.where(SubAgentRunRecord.tool_use_id.in_(list(tool_use_ids)))
        # 子运行收尾用 CAS 更新，父调用可能在同一事务里立即读取报告。
        stmt = stmt.order_by(SubAgentRunRecord.sequence).execution_options(populate_existing=True)
        return list(await self.db.scalars(stmt))

    async def list_by_session(self, session_id: UUID) -> list[SubAgentRunRecord]:
        stmt = (
            select(SubAgentRunRecord)
            .where(SubAgentRunRecord.session_id == session_id)
            .order_by(SubAgentRunRecord.sequence)
        )
        return list(await self.db.scalars(stmt))

    async def list_workflow_runs(
        self, session_id: UUID, turn_ids: Sequence[UUID],
    ) -> list[SubAgentRunRecord]:
        """只读取指定轮次由 Workflow 编排器发起的成员步骤。"""
        stmt = (
            select(SubAgentRunRecord)
            .where(
                SubAgentRunRecord.session_id == session_id,
                SubAgentRunRecord.run_id.in_(turn_ids),
                SubAgentRunRecord.caller_key == "workflow",
            )
            .order_by(SubAgentRunRecord.sequence)
        )
        return list(await self.db.scalars(stmt))
