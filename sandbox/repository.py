from datetime import datetime
from uuid import UUID

from sqlalchemy import func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from sandbox.models import (
    COMMAND_RUNNING_STATES,
    SANDBOX_LIVE_STATES,
    SandboxCommandRecord,
    SandboxRecord,
)


class SandboxRepository:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def now(self) -> datetime:
        """数据库时钟：期限与租约一律按它判断，不用各进程的本地时间。"""
        clock = await self.db.scalar(select(func.now()))
        assert clock is not None
        return clock

    # ---- sandboxes ----

    async def get_live(self, session_id: UUID, *, for_update: bool = False) -> SandboxRecord | None:
        """会话的存活行；for_update 时加 FOR NO KEY UPDATE，串行化同一会话的认领与绑定。"""
        stmt = select(SandboxRecord).where(
            SandboxRecord.session_id == session_id,
            SandboxRecord.state.in_(SANDBOX_LIVE_STATES),
        )
        if for_update:
            stmt = stmt.with_for_update(key_share=True)
        return (await self.db.scalars(stmt)).first()

    async def get(self, row_id: UUID, *, for_update: bool = False) -> SandboxRecord | None:
        stmt = select(SandboxRecord).where(SandboxRecord.id == row_id)
        if for_update:
            stmt = stmt.with_for_update(key_share=True)
        return (await self.db.scalars(stmt)).first()

    async def count_live_in_workspace(self, workspace_id: UUID) -> int:
        stmt = select(func.count()).where(
            SandboxRecord.workspace_id == workspace_id,
            SandboxRecord.state.in_(SANDBOX_LIVE_STATES),
        )
        return int(await self.db.scalar(stmt) or 0)

    async def list_live(self, driver: str) -> list[SandboxRecord]:
        stmt = (
            select(SandboxRecord)
            .where(SandboxRecord.driver == driver, SandboxRecord.state.in_(SANDBOX_LIVE_STATES))
            .order_by(SandboxRecord.id)
        )
        return list(await self.db.scalars(stmt))

    async def list_live_for_session(self, session_id: UUID) -> list[SandboxRecord]:
        stmt = (
            select(SandboxRecord)
            .where(
                SandboxRecord.session_id == session_id,
                SandboxRecord.state.in_(SANDBOX_LIVE_STATES),
            )
            .with_for_update(key_share=True)
        )
        return list(await self.db.scalars(stmt))

    async def add_sandbox(self, record: SandboxRecord) -> SandboxRecord:
        self.db.add(record)
        await self.db.flush()
        await self.db.refresh(record)
        return record

    async def touch(self, row_id: UUID) -> None:
        await self.db.execute(
            update(SandboxRecord)
            .where(SandboxRecord.id == row_id, SandboxRecord.state == "active")
            .values(last_used_at=func.now())
        )

    # ---- sandbox_commands ----

    async def get_command(
        self,
        command_id: UUID,
        *,
        for_update: bool = False,
    ) -> SandboxCommandRecord | None:
        stmt = select(SandboxCommandRecord).where(SandboxCommandRecord.id == command_id)
        if for_update:
            stmt = stmt.with_for_update()
        return (await self.db.scalars(stmt)).first()

    async def get_call_command(
        self, run_id: UUID, caller_key: str, tool_use_id: str
    ) -> SandboxCommandRecord | None:
        stmt = select(SandboxCommandRecord).where(
            SandboxCommandRecord.run_id == run_id,
            SandboxCommandRecord.caller_key == caller_key,
            SandboxCommandRecord.tool_use_id == tool_use_id,
        )
        return (await self.db.scalars(stmt)).first()

    async def list_call_commands(
        self, session_id: UUID, run_id: UUID, caller_key: str, tool_use_ids: tuple[str, ...],
    ) -> list[SandboxCommandRecord]:
        """只读本次发起方的命令，以看护进程写入的最新状态刷新会话缓存。"""
        stmt = (
            select(SandboxCommandRecord)
            .where(
                SandboxCommandRecord.session_id == session_id,
                SandboxCommandRecord.run_id == run_id,
                SandboxCommandRecord.caller_key == caller_key,
                SandboxCommandRecord.tool_use_id.in_(tool_use_ids),
            )
            .execution_options(populate_existing=True)
        )
        return list(await self.db.scalars(stmt))

    async def add_command(self, record: SandboxCommandRecord) -> SandboxCommandRecord:
        self.db.add(record)
        await self.db.flush()
        await self.db.refresh(record)
        return record

    async def count_running(self, session_id: UUID) -> int:
        stmt = select(func.count()).where(
            SandboxCommandRecord.session_id == session_id,
            SandboxCommandRecord.state.in_(COMMAND_RUNNING_STATES),
        )
        return int(await self.db.scalar(stmt) or 0)

    async def open_command_states(self, session_id: UUID, recipient: str) -> dict[UUID, str]:
        """取得运行中和通知待领取的命令快照，供切换时核对是否完整认领。"""
        # 切换方已持会话锁，看护方先锁命令再唤醒会话。这里只读已提交状态，避免反向加锁。
        stmt = select(SandboxCommandRecord.id, SandboxCommandRecord.state).where(
            SandboxCommandRecord.session_id == session_id,
            SandboxCommandRecord.recipient == recipient,
            or_(
                SandboxCommandRecord.state.in_(COMMAND_RUNNING_STATES),
                SandboxCommandRecord.notice_state == "pending",
            ),
        )
        return {command_id: state for command_id, state in await self.db.execute(stmt)}

    async def open_team_notifications(
        self, session_id: UUID, recipient_prefix: str,
    ) -> list[SandboxCommandRecord]:
        """切换名单时查找可能发送通知的队友命令及尚未认领的通知。"""
        stmt = (
            select(SandboxCommandRecord)
            .where(
                SandboxCommandRecord.session_id == session_id,
                SandboxCommandRecord.recipient.startswith(recipient_prefix),
                or_(
                    SandboxCommandRecord.state.in_(COMMAND_RUNNING_STATES),
                    SandboxCommandRecord.notice_state == "pending",
                ),
            )
            .order_by(SandboxCommandRecord.finished_at, SandboxCommandRecord.id)
            .execution_options(populate_existing=True)
        )
        return list(await self.db.scalars(stmt))

    async def list_session_commands(
        self,
        session_id: UUID,
        limit: int,
    ) -> list[SandboxCommandRecord]:
        """运行中的在前，其余按开始时间倒序。"""
        running_first = SandboxCommandRecord.state.in_(COMMAND_RUNNING_STATES).desc()
        stmt = (
            select(SandboxCommandRecord)
            .where(SandboxCommandRecord.session_id == session_id)
            .order_by(running_first, SandboxCommandRecord.started_at.desc())
            .limit(limit)
        )
        return list(await self.db.scalars(stmt))

    async def running_commands_of(self, sandbox_row_id: UUID) -> list[SandboxCommandRecord]:
        stmt = (
            select(SandboxCommandRecord)
            .where(
                SandboxCommandRecord.sandbox_id == sandbox_row_id,
                SandboxCommandRecord.state.in_(COMMAND_RUNNING_STATES),
            )
            .with_for_update()
        )
        return list(await self.db.scalars(stmt))

    async def due_watch_ids(self, now: datetime, limit: int) -> list[UUID]:
        """启动与低频恢复只取无人看护的到期命令，认领留给按 ID 消费的处理器。"""
        stmt = (
            select(SandboxCommandRecord.id)
            .where(
                SandboxCommandRecord.state.in_(COMMAND_RUNNING_STATES),
                SandboxCommandRecord.watch_after <= now,
                or_(
                    SandboxCommandRecord.watch_until.is_(None),
                    SandboxCommandRecord.watch_until <= now,
                ),
            )
            .order_by(SandboxCommandRecord.watch_until.asc().nulls_first(), SandboxCommandRecord.id)
            .limit(limit)
        )
        return list(await self.db.scalars(stmt))

    async def pending_notices(
        self,
        session_id: UUID,
        recipient: str,
        limit: int | None,
        *,
        skip_locked: bool = False,
    ) -> list[SandboxCommandRecord]:
        stmt = (
            select(SandboxCommandRecord)
            .where(
                SandboxCommandRecord.session_id == session_id,
                SandboxCommandRecord.recipient == recipient,
                SandboxCommandRecord.notice_state == "pending",
            )
            .order_by(SandboxCommandRecord.finished_at, SandboxCommandRecord.id)
            .limit(limit)
            .with_for_update(skip_locked=skip_locked)
        )
        if skip_locked:
            stmt = stmt.execution_options(populate_existing=True)
        return list(await self.db.scalars(stmt))

    async def has_pending_notice(self, session_id: UUID, recipient: str) -> bool:
        stmt = select(SandboxCommandRecord.id).where(
            SandboxCommandRecord.session_id == session_id,
            SandboxCommandRecord.recipient == recipient,
            SandboxCommandRecord.notice_state == "pending",
        )
        return (await self.db.scalars(stmt.limit(1))).first() is not None
