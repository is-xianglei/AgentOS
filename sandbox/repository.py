from datetime import datetime, timedelta
from uuid import UUID

from sqlalchemy import func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from sandbox.models import (
    COMMAND_RUNNING_STATES,
    SANDBOX_LIVE_STATES,
    SandboxCommandRecord,
    SandboxRecord,
    SandboxReleaseRecord,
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

    async def get_live(self, session_id: int, *, for_update: bool = False) -> SandboxRecord | None:
        """会话的存活行；for_update 时加 FOR NO KEY UPDATE，串行化同一会话的认领与绑定。"""
        stmt = select(SandboxRecord).where(
            SandboxRecord.session_id == session_id,
            SandboxRecord.state.in_(SANDBOX_LIVE_STATES),
        )
        if for_update:
            stmt = stmt.with_for_update(key_share=True)
        return (await self.db.scalars(stmt)).first()

    async def get(self, row_id: int, *, for_update: bool = False) -> SandboxRecord | None:
        stmt = select(SandboxRecord).where(SandboxRecord.id == row_id)
        if for_update:
            stmt = stmt.with_for_update(key_share=True)
        return (await self.db.scalars(stmt)).first()

    async def count_live_in_workspace(self, workspace_id: int) -> int:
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

    async def list_live_for_session(self, session_id: int) -> list[SandboxRecord]:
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

    async def touch(self, row_id: int) -> None:
        await self.db.execute(
            update(SandboxRecord)
            .where(SandboxRecord.id == row_id, SandboxRecord.state == "active")
            .values(last_used_at=func.now())
        )

    # ---- sandbox_commands ----

    async def get_command(self, command_id: UUID, *, for_update: bool = False) -> SandboxCommandRecord | None:
        stmt = select(SandboxCommandRecord).where(SandboxCommandRecord.id == command_id)
        if for_update:
            stmt = stmt.with_for_update()
        return (await self.db.scalars(stmt)).first()

    async def add_command(self, record: SandboxCommandRecord) -> SandboxCommandRecord:
        self.db.add(record)
        await self.db.flush()
        await self.db.refresh(record)
        return record

    async def count_running(self, session_id: int) -> int:
        stmt = select(func.count()).where(
            SandboxCommandRecord.session_id == session_id,
            SandboxCommandRecord.state.in_(COMMAND_RUNNING_STATES),
        )
        return int(await self.db.scalar(stmt) or 0)

    async def list_session_commands(self, session_id: int, limit: int) -> list[SandboxCommandRecord]:
        """运行中的在前，其余按开始时间倒序。"""
        running_first = SandboxCommandRecord.state.in_(COMMAND_RUNNING_STATES).desc()
        stmt = (
            select(SandboxCommandRecord)
            .where(SandboxCommandRecord.session_id == session_id)
            .order_by(running_first, SandboxCommandRecord.started_at.desc())
            .limit(limit)
        )
        return list(await self.db.scalars(stmt))

    async def running_commands_of(self, sandbox_row_id: int) -> list[SandboxCommandRecord]:
        stmt = (
            select(SandboxCommandRecord)
            .where(
                SandboxCommandRecord.sandbox_id == sandbox_row_id,
                SandboxCommandRecord.state.in_(COMMAND_RUNNING_STATES),
            )
            .with_for_update()
        )
        return list(await self.db.scalars(stmt))

    async def claim_watch(
        self, owner: str, now: datetime, lease: timedelta, limit: int
    ) -> list[tuple[SandboxCommandRecord, SandboxRecord]]:
        """认领一批要看护的命令：过了 watch_after，租约空着、已过期或本来就归 owner；SKIP LOCKED 让多个进程各取各的。

        归 owner 的也要取回：看护进程每个周期都要轮询自己租着的命令，续租只是防止别的进程抢走。
        """
        stmt = (
            select(SandboxCommandRecord)
            .where(
                SandboxCommandRecord.state.in_(COMMAND_RUNNING_STATES),
                SandboxCommandRecord.watch_after <= now,
                or_(
                    SandboxCommandRecord.watch_until.is_(None),
                    SandboxCommandRecord.watch_until < now,
                    SandboxCommandRecord.watch_owner == owner,
                ),
            )
            .order_by(SandboxCommandRecord.watch_until.asc().nulls_first())
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        commands = list(await self.db.scalars(stmt))
        claimed: list[tuple[SandboxCommandRecord, SandboxRecord]] = []
        for command in commands:
            command.watch_owner = owner
            command.watch_until = now + lease
            sandbox = await self.get(command.sandbox_id)
            assert sandbox is not None
            claimed.append((command, sandbox))
        await self.db.flush()
        return claimed

    async def pending_notices(
        self, session_id: int, recipient: str, limit: int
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
            .with_for_update()
        )
        return list(await self.db.scalars(stmt))

    async def has_pending_notice(self, session_id: int, recipient: str) -> bool:
        stmt = select(SandboxCommandRecord.id).where(
            SandboxCommandRecord.session_id == session_id,
            SandboxCommandRecord.recipient == recipient,
            SandboxCommandRecord.notice_state == "pending",
        )
        return (await self.db.scalars(stmt.limit(1))).first() is not None

    # ---- sandbox_releases ----

    async def add_release(self, kind: str, driver: str, external_id: str, sandbox_id: int | None) -> None:
        self.db.add(
            SandboxReleaseRecord(
                kind=kind, driver=driver, external_id=external_id, sandbox_id=sandbox_id
            )
        )
        await self.db.flush()

    async def claim_releases(
        self, now: datetime, lease: timedelta, limit: int
    ) -> list[SandboxReleaseRecord]:
        """认领到期的 outbox：把下次尝试时间推到租约之后，别的进程就不会同时处理它。"""
        stmt = (
            select(SandboxReleaseRecord)
            .where(SandboxReleaseRecord.done_at.is_(None), SandboxReleaseRecord.next_attempt_at <= now)
            .order_by(SandboxReleaseRecord.next_attempt_at)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        releases = list(await self.db.scalars(stmt))
        for release in releases:
            release.attempts += 1
            release.next_attempt_at = now + lease
        await self.db.flush()
        return releases

    async def get_release(self, release_id: int) -> SandboxReleaseRecord | None:
        stmt = (
            select(SandboxReleaseRecord)
            .where(SandboxReleaseRecord.id == release_id)
            .with_for_update()
        )
        return (await self.db.scalars(stmt)).first()
