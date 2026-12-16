"""沙箱维护循环：认领后的恢复、轮询与丢失通知。"""

from datetime import UTC, datetime
from unittest.mock import ANY, AsyncMock, Mock
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from core.wake import WakeHint
from harness.app.sandbox import SandboxConfig, SessionSandboxes
from harness.app.sandbox_port import SandboxDriver
from harness.domain.sandbox import (
    CommandProgress,
    CommandState,
    OutputCursor,
    SandboxGone,
    SandboxUnavailable,
)
from runtime import command_watch
from sandbox.schemas import CommandRow, SandboxBinding, WatchedCommand

pytestmark = pytest.mark.anyio


@pytest.fixture
def watched() -> WatchedCommand:
    now = datetime.now(UTC)
    binding = SandboxBinding(
        row_id=12,
        session_id=13,
        workspace_id=7,
        state="active",
        driver="cube",
        external_id="test-sandbox",
        snapshot_ref=None,
        template_ref="test-template",
        spec_hash="test-spec",
        creation_deadline=None,
        last_used_at=now,
        clock=now,
    )
    command = Mock(spec=CommandRow, command_id=uuid4(), session_id=binding.session_id)
    return WatchedCommand(command, binding)


@pytest.fixture
def driver(watched: WatchedCommand) -> Mock:
    driver = Mock(spec=SandboxDriver)
    driver.resume.return_value = watched.binding.ref()
    return driver


@pytest.fixture
def wake() -> Mock:
    return Mock()


@pytest.fixture
def maintenance(
    monkeypatch: pytest.MonkeyPatch,
    driver: Mock,
    watched: WatchedCommand,
    wake: Mock,
) -> command_watch.SandboxMaintenance:
    # 认领和写回用独立会话，不连接开发库。
    monkeypatch.setattr(command_watch, "AsyncSessionLocal", AsyncSession)
    monkeypatch.setattr(command_watch, "claim_command_watch", AsyncMock(return_value=[watched]))
    config = Mock(spec=SandboxConfig, output_limit_chars=1000)
    sandboxes = SessionSandboxes(driver=lambda: driver, config=lambda: config, wake=wake)
    return command_watch.SandboxMaintenance(
        sandboxes=sandboxes,
        owner=lambda: "watcher",
        wake=wake,
        poll_seconds=2,
        lease_seconds=30,
    )


async def test_watch_resumes_and_records_running_command(
    monkeypatch: pytest.MonkeyPatch,
    maintenance: command_watch.SandboxMaintenance,
    watched: WatchedCommand,
    driver: Mock,
    wake: Mock,
) -> None:
    command_id = watched.command.command_id
    progress = CommandProgress(command_id, CommandState.RUNNING, None, "ok", "", OutputCursor(2))
    driver.inspect_command.return_value = progress
    driver.poll_command.return_value = progress
    record = AsyncMock(return_value=True)
    monkeypatch.setattr(command_watch, "record_command_progress", record)

    assert await maintenance.watch_once() == 1

    ref = watched.binding.ref()
    driver.resume.assert_awaited_once_with(ref)
    driver.inspect_command.assert_awaited_once_with(ref, command_id)
    driver.poll_command.assert_awaited_once_with(
        ref, command_id, OutputCursor(), max_bytes=4000, tail=True,
    )
    record.assert_awaited_once_with(ANY, command_id, "watcher", ANY, 30)
    outcome = record.await_args.args[3]
    assert outcome.state is CommandState.RUNNING
    assert outcome.stdout_tail == "ok" and outcome.cursor == progress.cursor
    wake.assert_not_called()


async def test_watch_finishes_missing_command_and_wakes_recipient(
    monkeypatch: pytest.MonkeyPatch,
    maintenance: command_watch.SandboxMaintenance,
    watched: WatchedCommand,
    driver: Mock,
    wake: Mock,
) -> None:
    driver.inspect_command.return_value = None
    wakes = (WakeHint("turn", uuid4()),)
    finish = AsyncMock(return_value=(watched.command, wakes))
    monkeypatch.setattr(command_watch, "finish_watched_command", finish)

    assert await maintenance.watch_once() == 1

    finish.assert_awaited_once_with(ANY, watched.command.command_id, "watcher", ANY)
    assert finish.await_args.args[3].state is CommandState.LOST
    wake.assert_called_once_with(wakes)


async def test_watch_commits_lost_sandbox_before_waking(
    monkeypatch: pytest.MonkeyPatch,
    maintenance: command_watch.SandboxMaintenance,
    watched: WatchedCommand,
    driver: Mock,
    wake: Mock,
) -> None:
    driver.resume.side_effect = SandboxGone("沙箱已不存在")
    wakes = (WakeHint("turn", uuid4()),)
    lost = AsyncMock(return_value=wakes)
    monkeypatch.setattr(command_watch, "mark_sandbox_lost", lost)
    commits: list[AsyncSession] = []

    async def commit(db: AsyncSession) -> None:
        wake.assert_not_called()
        commits.append(db)

    monkeypatch.setattr(AsyncSession, "commit", commit)
    assert await maintenance.watch_once() == 1

    claim_db, lost_db = commits
    assert lost_db is not claim_db
    lost.assert_awaited_once_with(lost_db, watched.binding.row_id, watched.binding.external_id)
    wake.assert_called_once_with(wakes)
    driver.inspect_command.assert_not_awaited()


async def test_watch_does_not_mark_unreachable_sandbox_lost(
    monkeypatch: pytest.MonkeyPatch,
    maintenance: command_watch.SandboxMaintenance,
    driver: Mock,
    wake: Mock,
) -> None:
    driver.resume.side_effect = SandboxUnavailable("暂时不可达")
    lost = AsyncMock()
    monkeypatch.setattr(command_watch, "mark_sandbox_lost", lost)

    assert await maintenance.watch_once() == 1

    lost.assert_not_awaited()
    driver.inspect_command.assert_not_awaited()
    wake.assert_not_called()
