"""验证切换默认执行对象与沙箱命令看护、通知认领之间的事务边界。"""

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from sandbox.models import SandboxCommandRecord
from sandbox.service import LEAD_RECIPIENT, SandboxService
from session.models import SessionMessage, SessionRecord, SessionTurnRecord
from session.service import SessionService
from team.service import TeamService
from tests.test_execution_target_concurrency import (
    ROSTER,
    SESSION_ID,
    USER_ID,
    WORKFLOW,
    WORKSPACE_ID,
    _database,
)
from tests.test_team_roster_switch import _background_command


def _pending_notice(output: str) -> SandboxCommandRecord:
    command = _background_command(SESSION_ID)
    command.recipient = LEAD_RECIPIENT
    command.state = "exited"
    command.notice_state = "pending"
    command.stdout_tail = output
    command.finished_at = datetime.now(UTC)
    return command


async def _change_default(db: AsyncSession, workflow: bool) -> SessionRecord:
    target = WORKFLOW.to_dict() if workflow else None
    changes = {"default_execution_target": target}
    return await SessionService(db).update_options(SESSION_ID, USER_ID, WORKSPACE_ID, changes)


async def _assert_pending(db: AsyncSession, command_id: UUID) -> None:
    command = await db.get(SandboxCommandRecord, command_id)
    assert command.notice_state == "pending" and command.notice_turn_id is None
    assert await db.scalar(select(SessionMessage.id)) is None
    assert await db.scalar(select(SessionTurnRecord.id)) is None


@pytest.mark.parametrize("state", ["launching", "running"])
def test_lead_command_blocks_switch_while_watcher_holds_command_lock(
    monkeypatch: pytest.MonkeyPatch, state: str,
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as sessions:
            async with sessions.begin() as setup:
                command = _background_command(SESSION_ID)
                command.recipient = LEAD_RECIPIENT
                command.state = state
                pending = _pending_notice("此前已完成")
                setup.add_all([command, pending])
            async with sessions.begin() as watcher:
                # 看护已写终态，尚未唤醒会话或提交。切换方不能反向等待命令锁。
                locked = await watcher.get(SandboxCommandRecord, command.id, with_for_update=True)
                locked.state = "exited"
                locked.notice_state = "pending"
                await watcher.flush()
                async with sessions.begin() as db:
                    await _change_default(db, workflow=False)
                    await _assert_pending(db, pending.id)
                with pytest.raises(AgentException, match="后台命令在执行") as conflict:
                    async with sessions.begin() as db:
                        await _change_default(db, workflow=True)
                assert conflict.value.status_code == 409
                assert conflict.value.error_code == "sandbox_busy"
                async with sessions() as db:
                    assert (await db.get(SessionRecord, SESSION_ID)).workflow_id is None
                    await _assert_pending(db, pending.id)

    asyncio.run(run())


@pytest.mark.parametrize("was_workflow", [False, True])
def test_switch_preserves_all_lead_notices_once_without_opening_a_turn(
    monkeypatch: pytest.MonkeyPatch, was_workflow: bool,
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as sessions:
            async with sessions.begin() as setup:
                await _change_default(setup, workflow=was_workflow)
                later = _pending_notice("后完成")
                earlier = _pending_notice("先完成")
                earlier.finished_at = later.finished_at - timedelta(seconds=1)
                setup.add_all([later, earlier])

            async with sessions.begin() as receiver:
                locked = await SandboxService(receiver).lock_notices(SESSION_ID, LEAD_RECIPIENT, 1)
                assert [notice.command_id for notice in locked] == [earlier.id]
                with pytest.raises(AgentException, match="通知正在处理") as conflict:
                    async with sessions.begin() as db:
                        await _change_default(db, workflow=not was_workflow)
                assert conflict.value.status_code == 409
                assert conflict.value.error_code == "sandbox_busy"
                async with sessions() as db:
                    await _assert_pending(db, later.id)
                    await _assert_pending(db, earlier.id)
                    current = await db.get(SessionRecord, SESSION_ID)
                    assert current.workflow_id == (WORKFLOW.id if was_workflow else None)

            async with sessions.begin() as db:
                changed = await _change_default(db, workflow=not was_workflow)
                assert changed.workflow_id == (None if was_workflow else WORKFLOW.id)
            async with sessions.begin() as db:
                await _change_default(db, workflow=was_workflow)
            async with sessions() as db:
                first, second = await SessionService(db).list_messages(SESSION_ID)
                for message, original in ((first, earlier), (second, later)):
                    assert message.role == "user" and message.turn_id is None
                    assert original.stdout_tail in message.content
                    assert str(original.id) in message.content
                    command = await db.get(SandboxCommandRecord, original.id)
                    assert command.notice_state == "consumed" and command.notice_turn_id is None
                assert await db.scalar(select(SessionTurnRecord.id)) is None

    asyncio.run(run())


def test_switch_ignores_other_sessions_teammates_and_commands_without_recipient(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as sessions:
            async with sessions.begin() as setup:
                other = await SessionService(setup).create(
                    user_id=USER_ID, workspace_id=WORKSPACE_ID
                )
                other_command = _background_command(other.id)
                other_command.recipient = LEAD_RECIPIENT
                other_notice = _pending_notice("其他会话")
                other_notice.session_id = other.id
                teammate = _background_command(SESSION_ID)
                teammate_notice = _pending_notice("队友通知")
                teammate_notice.recipient = teammate.recipient
                silent = _background_command(SESSION_ID)
                silent.recipient = None
                setup.add_all([other_command, other_notice, teammate, teammate_notice, silent])
            async with sessions.begin() as db:
                changed = await _change_default(db, workflow=True)
                assert changed.workflow_id == WORKFLOW.id
            async with sessions() as db:
                await _assert_pending(db, teammate_notice.id)
                await _assert_pending(db, other_notice.id)

    asyncio.run(run())


def test_team_conflict_rolls_back_lead_notice_history_and_consumption(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as sessions:
            async with sessions.begin() as setup:
                await TeamService(setup).replace_roster(SESSION_ID, ROSTER, str(USER_ID))
                pending = _pending_notice("稍后再接收")
                setup.add(pending)
            async with sessions.begin() as team:
                await TeamService(team).repo.lock_member(SESSION_ID, ROSTER.members[0].name)
                with pytest.raises(AgentException) as conflict:
                    async with sessions.begin() as db:
                        await _change_default(db, workflow=True)
                assert conflict.value.error_code == "team_busy"
            async with sessions() as db:
                await _assert_pending(db, pending.id)
                assert (await db.get(SessionRecord, SESSION_ID)).workflow_id is None

    asyncio.run(run())
