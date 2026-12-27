"""沙箱丢失和命令终态通知，在同一事务内唤醒收件人。"""

from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.wake import WakeHint
from harness.domain.sandbox import CommandState
from sandbox.models import COMMAND_RUNNING_STATES
from sandbox.schemas import CommandOutcome, CommandRow
from sandbox.service import LEAD_RECIPIENT, TEAMMATE_RECIPIENT_PREFIX, SandboxService, command_row


class SandboxWatchService(SandboxService):
    async def mark_lost(self, row_id: UUID, external_id: str) -> tuple[WakeHint, ...]:
        """驱动确认沙箱已不存在：按 external_id CAS 转 lost，运行中的命令全部转 lost，有接收方的置待通知。"""
        record = await self.repo.get(row_id, for_update=True)
        if record is None or record.state != "active" or record.external_id != external_id:
            return ()
        record.state = "lost"
        record.error = "驱动确认沙箱已不存在"
        clock = await self.repo.now()
        recipients: set[tuple[UUID, str]] = set()
        for command in await self.repo.running_commands_of(row_id):
            command.state = CommandState.LOST.value
            command.stop_reason = "sandbox_lost"
            command.finished_at = clock
            command.watch_owner = None
            command.watch_until = None
            if command.recipient is not None:
                command.notice_state = "pending"
                recipients.add((command.session_id, command.recipient))
        await self.db.flush()
        return await self._wake_recipients(recipients)

    async def finish_watched(
        self, command_id: UUID, owner: str, outcome: CommandOutcome
    ) -> tuple[CommandRow | None, tuple[WakeHint, ...]]:
        """看护进程写终态：按 watch_owner CAS；有接收方的置待通知，并按入队握手交给活跃回合或建回合。"""
        record = await self.repo.get_command(command_id, for_update=True)
        if (
            record is None
            or record.state not in COMMAND_RUNNING_STATES
            or record.watch_owner != owner
        ):
            return None, ()
        await self._write_terminal(record, outcome)
        wake: tuple[WakeHint, ...] = ()
        if record.recipient is not None:
            record.notice_state = "pending"
            await self.db.flush()
            wake = await self._wake_recipients({(record.session_id, record.recipient)})
        return command_row(record), wake

    async def _wake_recipients(self, recipients: set[tuple[UUID, str]]) -> tuple[WakeHint, ...]:
        """待通知已写入：lead 走会话的入队握手（活跃回合认领或建回合），队友走团队域的唤醒。"""
        from session.queue_service import SessionQueueService
        from team.service import TeamService

        wake: list[WakeHint] = []
        for session_id, recipient in sorted(recipients):
            if recipient == LEAD_RECIPIENT:
                wake.extend(await SessionQueueService(self.db).ensure_lead_turn(session_id))
            elif recipient.startswith(TEAMMATE_RECIPIENT_PREFIX):
                member = recipient.removeprefix(TEAMMATE_RECIPIENT_PREFIX)
                wake.extend(await TeamService(self.db).wake_member_for_notice(session_id, member))
        return tuple(wake)


async def mark_sandbox_lost(
    db: AsyncSession,
    row_id: UUID,
    external_id: str,
) -> tuple[WakeHint, ...]:
    """行转 lost 并交回待发通知的唤醒提示，由调用方在提交之后交给调度器。"""
    return await SandboxWatchService(db).mark_lost(row_id, external_id)


async def finish_watched_command(
    db: AsyncSession, command_id: UUID, owner: str, outcome: CommandOutcome
) -> tuple[CommandRow | None, tuple[WakeHint, ...]]:
    """看护写终态；交回的行与唤醒提示由调用方在提交之后分别处理。"""
    return await SandboxWatchService(db).finish_watched(command_id, owner, outcome)
