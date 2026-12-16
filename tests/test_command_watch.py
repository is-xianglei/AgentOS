"""沙箱看护和回收消息的认领、重试与提交后通知。"""

from datetime import UTC, datetime, timedelta
from unittest.mock import ANY, AsyncMock, Mock
from uuid import uuid4, uuid7

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from core import task_queue
from core.wake import WakeHint
from harness.app.sandbox import SandboxConfig, SessionSandboxes
from harness.app.sandbox_port import SandboxDriver
from harness.domain.sandbox import (
    CommandProgress,
    CommandState,
    OutputCursor,
    SandboxGone,
    SandboxInventoryItem,
    SandboxUnavailable,
)
from harness.domain.tool import ToolCaller
from runtime import command_watch
from sandbox.models import SandboxCommandRecord, SandboxRecord
from sandbox.schemas import CommandOpen, CommandRow, LiveSandbox, SandboxBinding, WatchedCommand
from sandbox.service import RELEASE_TOPIC, WATCH_TOPIC, SandboxService
from session.models import SessionRecord
from workspace.models import WorkspaceRecord

pytestmark = pytest.mark.anyio


@pytest.fixture
def watched() -> WatchedCommand:
    now = datetime.now(UTC)
    binding = SandboxBinding(
        row_id=uuid4(),
        session_id=uuid4(),
        workspace_id=uuid4(),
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
    driver.name = "cube"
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
    monkeypatch.setattr(command_watch, "claim_command_watch", AsyncMock(return_value=watched))
    config = Mock(spec=SandboxConfig, output_limit_chars=1000, deployment_tag="test")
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
    # 持有者发生变化时，旧看护停止轮询。
    record = AsyncMock(return_value=False)
    monkeypatch.setattr(command_watch, "record_command_progress", record)

    await maintenance.handle_watch({"command_id": str(watched.command.command_id)})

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

    await maintenance.handle_watch({"command_id": str(watched.command.command_id)})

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
    await maintenance.handle_watch({"command_id": str(watched.command.command_id)})

    claim_db, lost_db = commits
    assert lost_db is not claim_db
    lost.assert_awaited_once_with(lost_db, watched.binding.row_id, watched.binding.external_id)
    wake.assert_called_once_with(wakes)
    driver.inspect_command.assert_not_awaited()


async def test_watch_does_not_mark_unreachable_sandbox_lost(
    monkeypatch: pytest.MonkeyPatch,
    maintenance: command_watch.SandboxMaintenance,
    watched: WatchedCommand,
    driver: Mock,
    wake: Mock,
) -> None:
    driver.resume.side_effect = SandboxUnavailable("暂时不可达")
    lost = AsyncMock()
    monkeypatch.setattr(command_watch, "mark_sandbox_lost", lost)

    with pytest.raises(task_queue.RetryTask) as exc:
        await maintenance.handle_watch({"command_id": str(watched.command.command_id)})
    assert exc.value.delay == 30
    lost.assert_not_awaited()
    driver.inspect_command.assert_not_awaited()
    wake.assert_not_called()


async def test_watch_waits_for_deadline_and_lease_without_contacting_driver(
    monkeypatch: pytest.MonkeyPatch,
    maintenance: command_watch.SandboxMaintenance,
    driver: Mock,
) -> None:
    claim = AsyncMock(side_effect=[9.5, None])
    monkeypatch.setattr(command_watch, "claim_command_watch", claim)
    command_id = uuid4()
    payload = {"command_id": str(command_id)}
    with pytest.raises(task_queue.RetryTask) as exc:
        await maintenance.handle_watch(payload)
    assert exc.value.delay == 9.5
    claim.assert_awaited_once_with(ANY, command_id, "watcher", 30)
    await maintenance.handle_watch(payload)
    driver.resume.assert_not_awaited()


async def test_active_watch_only_claims_once(
    monkeypatch: pytest.MonkeyPatch,
    maintenance: command_watch.SandboxMaintenance,
    watched: WatchedCommand,
    driver: Mock,
    wake: Mock,
) -> None:
    command_id = watched.command.command_id
    running = CommandProgress(command_id, CommandState.RUNNING, None, "", "", OutputCursor())
    done = CommandProgress(command_id, CommandState.EXITED, 0, "ok", "", OutputCursor(2))
    driver.inspect_command.side_effect = [running, done]
    driver.poll_command.side_effect = [running, done]
    wait = AsyncMock()
    monkeypatch.setattr(command_watch.asyncio, "sleep", wait)
    record = AsyncMock(return_value=True)
    monkeypatch.setattr(command_watch, "record_command_progress", record)
    wakes = (WakeHint("turn", uuid4()),)
    finish = AsyncMock(return_value=(watched.command, wakes))
    monkeypatch.setattr(command_watch, "finish_watched_command", finish)

    await maintenance.handle_watch({"command_id": str(command_id)})

    command_watch.claim_command_watch.assert_awaited_once_with(ANY, command_id, "watcher", 30)
    wait.assert_awaited_once_with(2)
    record.assert_awaited_once()
    finish.assert_awaited_once_with(ANY, command_id, "watcher", ANY)
    assert finish.await_args.args[-1].state == CommandState.EXITED
    wake.assert_called_once_with(wakes)


async def test_release_destroys_or_deletes_snapshot_and_retries(
    monkeypatch: pytest.MonkeyPatch, maintenance: command_watch.SandboxMaintenance, driver: Mock,
) -> None:
    consumers = {spec.name: spec for spec in maintenance.consumers()}
    assert consumers.keys() == {WATCH_TOPIC, RELEASE_TOPIC}
    assert consumers[RELEASE_TOPIC].max_deliver == -1
    release = consumers[RELEASE_TOPIC].handler
    payload = {"driver": "cube", "kind": "destroy_sandbox", "external_id": "test-sandbox"}
    await release(payload)
    driver.destroy.assert_awaited_once_with(driver.resume.return_value)
    driver.delete_snapshot.assert_not_awaited()

    snapshot = {"driver": "cube", "kind": "delete_snapshot", "external_id": "snapshot"}
    driver.delete_snapshot.side_effect = [SandboxUnavailable("重试"), SandboxGone("已清理")]
    monkeypatch.setattr(task_queue, "delivery_attempt", lambda: 2)
    with pytest.raises(task_queue.RetryTask) as exc:
        await release(snapshot)
    assert exc.value.delay == 60
    await release(snapshot)
    assert driver.delete_snapshot.await_count == 2


async def test_release_rejects_invalid_resource(
    maintenance: command_watch.SandboxMaintenance, driver: Mock,
) -> None:
    driver.name = "host"
    payload = {"driver": "host", "kind": "destroy_sandbox", "external_id": "../invalid"}
    await maintenance.handle_release(payload)
    await maintenance.handle_release({"kind": "unknown"})
    driver.destroy.assert_not_awaited()
    driver.delete_snapshot.assert_not_awaited()


async def test_reconcile_only_publishes_for_orphan(
    monkeypatch: pytest.MonkeyPatch, maintenance: command_watch.SandboxMaintenance, driver: Mock,
) -> None:
    now = datetime.now(UTC)
    creating = LiveSandbox(uuid4(), "creating", None, now + timedelta(seconds=1), now)
    labels = (("agentos-sandbox-row", str(creating.row_id)),)
    driver.capabilities.inventory = True
    driver.inventory.return_value = [
        SandboxInventoryItem("new", "running", labels),
        SandboxInventoryItem("orphan", "running", ()),
    ]
    monkeypatch.setattr(command_watch, "read_live_sandboxes", AsyncMock(return_value=[creating]))
    publish = AsyncMock()
    monkeypatch.setattr(task_queue, "publish", publish)

    await maintenance.reconcile_once()

    payload = {"driver": "cube", "kind": "destroy_sandbox", "external_id": "orphan"}
    publish.assert_awaited_once_with(
        RELEASE_TOPIC, payload, "sandbox.release:cube:destroy_sandbox:orphan",
    )
    driver.destroy.assert_not_awaited()


async def test_release_dispatches_after_commit_and_stops_commands(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    publish = AsyncMock()
    monkeypatch.setattr(task_queue, "publish", publish)
    now = datetime.now(UTC)
    row = SandboxRecord(
        id=uuid4(), driver="cube", state="active", external_id="vm", snapshot_ref="snapshot",
    )
    command = SandboxCommandRecord(
        id=uuid4(), state="running", watch_owner="owner", watch_until=now,
    )
    async with AsyncSession() as db:
        sandboxes = SandboxService(db)
        sandboxes.repo = AsyncMock(spec=sandboxes.repo)
        sandboxes.repo.now.return_value = now
        sandboxes.repo.get.return_value = row
        sandboxes.repo.running_commands_of.return_value = [command]
        async with db.begin():
            assert await sandboxes.release_one(row.id)
            assert row.state == "released"
            assert command.state == "lost"
            assert command.watch_owner is None and command.watch_until is None
            publish.assert_not_awaited()

    assert publish.await_count == 2
    vm = {"driver": "cube", "kind": "destroy_sandbox", "external_id": "vm"}
    snapshot = {"driver": "cube", "kind": "delete_snapshot", "external_id": "snapshot"}
    publish.assert_any_await(RELEASE_TOPIC, vm, "sandbox.release:cube:destroy_sandbox:vm")
    publish.assert_any_await(
        RELEASE_TOPIC, snapshot, "sandbox.release:cube:delete_snapshot:snapshot",
    )


async def test_command_deadline_lease_and_recovery(postgres: AsyncSession) -> None:
    """用测试库的事务时钟验证按 ID 认领、过期接管以及旧持有者不能覆盖终态。"""
    name = uuid4().hex
    workspace = WorkspaceRecord(name=name, slug=name, display_name=name)
    session = SessionRecord()
    postgres.add_all([workspace, session])
    await postgres.flush()
    sandbox = SandboxRecord(
        session_id=session.id,
        workspace_id=workspace.id,
        driver="cube",
        state="active",
        external_id="test-sandbox",
        template_ref="test-template",
        spec_hash="test-hash",
    )
    postgres.add(sandbox)
    await postgres.flush()
    service = SandboxService(postgres)
    call = ToolCaller.lead(uuid7()).key("test-command")
    spec = CommandOpen(
        sandbox_row_id=sandbox.id,
        session_id=session.id,
        user_id=None,
        call=call,
        command="true",
        cwd="/",
        run_as="agent",
        timeout_seconds=60,
        background=False,
        recipient=None,
        watch_after_seconds=15,
        max_running=1,
    )
    row = await service.open_command(spec)
    command_id = row.command_id
    assert row.created and command_id.version == 7
    replayed = await service.open_command(spec)
    assert not replayed.created and replayed.command_id == command_id
    assert await service.call_command(session.id, call) == replayed
    assert await service.call_command(uuid7(), call) is None
    assert await service.claim_watch(command_id, "early", 30) == 15
    running = CommandProgress(command_id, CommandState.RUNNING, None, "", "", OutputCursor())
    outcome = command_watch.command_outcome(running, 100)
    await service.detach(command_id, outcome)
    now = await service.repo.now()
    assert command_id in await service.repo.due_watch_ids(now, 128)
    assert isinstance(await service.claim_watch(command_id, "first", 30), WatchedCommand)
    assert command_id not in await service.repo.due_watch_ids(now, 128)
    assert await service.claim_watch(command_id, "second", 30) == 30

    command = await service.repo.get_command(command_id, for_update=True)
    assert command is not None
    command.watch_until = now - timedelta(seconds=1)
    await postgres.flush()
    assert isinstance(await service.claim_watch(command_id, "second", 30), WatchedCommand)
    assert not await service.record_progress(command_id, "first", outcome, 30)
    done = CommandProgress(command_id, CommandState.EXITED, 0, "ok", "", OutputCursor(2))
    terminal = command_watch.command_outcome(done, 100)
    completed, wakes = await service.finish_watched(command_id, "second", terminal)
    assert completed is not None and completed.state == CommandState.EXITED and not wakes
    assert await service.claim_watch(command_id, "third", 30) is None
