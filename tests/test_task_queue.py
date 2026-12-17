"""事务提交、JetStream 发布与消费的边界。只替换网络，使用真实的 SDK 消息协议。"""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call
from uuid import uuid7

import pytest
from nats.aio.msg import Msg
from nats.js.api import AckPolicy, RetentionPolicy, StreamConfig
from nats.js.errors import NotFoundError
from sqlalchemy.ext.asyncio import AsyncSession

from core import task_queue as queue
from core.config import settings
from core.errors import AgentException
from core.event_bus import RunStreamBus
from core.run_events import LocalRunEventStore
from core.wake import WakeHint
from database.tasks import defer_task
from dataset import actions
from dataset.service import VERSION_TOPIC, DatasetService
from runtime import execution
from session.models import SessionTurnRecord

pytestmark = pytest.mark.anyio


async def test_nested_tasks_wait_for_outer_commit_and_discard_rollbacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    published = AsyncMock()
    monkeypatch.setattr(queue, "publish", published)
    async with AsyncSession() as db:
        async with db.begin():
            defer_task(db, "a", {}, "1")
            async with db.begin_nested():
                defer_task(db, "b", {}, "2")
                async with db.begin_nested():
                    defer_task(db, "c", {}, "3")
            with pytest.raises(ValueError):
                async with db.begin_nested():
                    defer_task(db, "discard", {}, "4")
                    async with db.begin_nested():
                        defer_task(db, "discard", {}, "5")
                    raise ValueError("撤销保存点")
            defer_task(db, "d", {}, "6")
            published.assert_not_awaited()
        await db.begin()
        async with db.begin_nested():
            defer_task(db, "discard", {}, "7")
        await db.rollback()
        await db.commit()
        await db.begin()
        defer_task(db, "discard", {}, "8")
    assert published.await_args_list == [
        call("a", {}, "1"),
        call("b", {}, "2"),
        call("c", {}, "3"),
        call("d", {}, "6"),
    ]


@pytest.mark.parametrize("recoverable", [True, False])
async def test_publish_failure_after_commit_does_not_replay_or_skip_siblings(
    monkeypatch: pytest.MonkeyPatch, recoverable: bool
) -> None:
    published = AsyncMock(side_effect=[queue.TaskQueueUnavailable("超时"), None])
    monkeypatch.setattr(queue, "publish", published)
    async with AsyncSession() as db:
        await db.begin()
        defer_task(db, "a", {}, "1", recoverable=recoverable)
        defer_task(db, "b", {}, "2")
        if recoverable:
            await db.commit()
        else:
            with pytest.raises(AgentException, match="业务数据已保存") as failure:
                await db.commit()
            assert failure.value.status_code == 503
            assert failure.value.error_code == "task_queue_unavailable"
        assert not db.in_transaction()
        await db.rollback()
        await db.commit()
    assert published.await_args_list == [call("a", {}, "1"), call("b", {}, "2")]


async def test_committed_turn_keeps_wakes_and_callbacks_when_publication_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = LocalRunEventStore(maxlen=20)
    turn = execution._Execution(uuid7(), uuid7(), "0-0", SessionTurnRecord)
    wake = WakeHint("turn", uuid7())
    callback = AsyncMock()
    dispatch = AsyncMock()
    publish = AsyncMock(side_effect=queue.TaskQueueUnavailable("派发超时"))
    monkeypatch.setattr(queue, "publish", publish)
    monkeypatch.setattr(execution, "get_run_event_store", lambda: store)
    monkeypatch.setattr(execution, "AsyncSessionLocal", AsyncSession)
    monkeypatch.setattr(execution._DatabaseOffsetSource, "take", AsyncMock(side_effect=[1, 2]))
    monkeypatch.setattr(execution, "_persist_last_event_offset", AsyncMock())
    monkeypatch.setattr(execution, "_run_status", AsyncMock(return_value="completed"))
    monkeypatch.setattr(execution, "dispatch_wakes", dispatch)

    async def body(bus: RunStreamBus, db: AsyncSession) -> None:
        await db.begin()
        defer_task(db, "example", {}, "message")
        execution.defer_after_commit(callback)
        execution.wake([wake])

    await execution._run(turn, body)
    publish.assert_awaited_once()
    callback.assert_awaited_once()
    dispatch.assert_awaited_once_with([wake])
    capture = await store.capture(str(turn.run_id))
    assert capture.entries[-1][1]["status"] == "completed"


async def test_committed_tool_batch_keeps_its_wake_when_next_round_is_cancelled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = LocalRunEventStore(maxlen=20)
    turn = execution._Execution(uuid7(), uuid7(), "0-0", SessionTurnRecord)
    committed_wake = WakeHint("turn", uuid7())
    uncommitted_wake = WakeHint("turn", uuid7())
    dispatch = AsyncMock()
    monkeypatch.setattr(execution, "get_run_event_store", lambda: store)
    monkeypatch.setattr(execution, "AsyncSessionLocal", AsyncSession)
    monkeypatch.setattr(execution._DatabaseOffsetSource, "take", AsyncMock(return_value=1))
    monkeypatch.setattr(execution, "_persist_last_event_offset", AsyncMock())
    monkeypatch.setattr(execution, "dispatch_wakes", dispatch)

    async def body(bus: RunStreamBus, db: AsyncSession) -> None:
        await db.begin()
        execution.wake([committed_wake])
        await execution.commit_tool_batch(db)
        assert not db.in_transaction()
        dispatch.assert_not_awaited()

        await db.begin()
        execution.wake([uncommitted_wake])
        raise asyncio.CancelledError

    await execution._run(turn, body)

    dispatch.assert_awaited_once_with([committed_wake])


async def test_version_event_uses_stable_message_id(monkeypatch: pytest.MonkeyPatch) -> None:
    published = AsyncMock()
    monkeypatch.setattr(queue, "publish", published)
    dataset_id, version_id = uuid7(), uuid7()
    async with AsyncSession() as db, db.begin():
        service = DatasetService(db)
        first = service.defer_version_event(dataset_id, version_id, "version_published")
        service.defer_version_event(dataset_id, version_id, "version_published")
        service.defer_version_event(dataset_id, version_id, "review_approved")
        published.assert_not_awaited()
    event, duplicate, review = published.await_args_list
    topic, payload, key = event.args
    assert topic == VERSION_TOPIC
    assert key == duplicate.args[2] != review.args[2]
    assert payload == {
        "event_id": str(first),
        "dataset_id": str(dataset_id),
        "version_id": str(version_id),
        "event_type": "version_published",
    }


@pytest.mark.parametrize("migration", [True, False])
@pytest.mark.parametrize("fail", [True, False])
async def test_dataset_dispatch_commits_before_publish_and_persists_failure(
    monkeypatch: pytest.MonkeyPatch, migration: bool, fail: bool
) -> None:
    db = AsyncMock(spec=AsyncSession)
    job = SimpleNamespace(job_id=uuid7())
    failed = AsyncMock()
    if migration:
        handler = actions.migration_scripts
        topic = "dataset.migrate"
        monkeypatch.setattr(handler, "submit_migration", AsyncMock(return_value=job))
        monkeypatch.setattr(handler, "mark_migration_dispatched", AsyncMock(return_value=job))
        monkeypatch.setattr(handler, "mark_migration_dispatch_failed", failed)
        operation = actions.submit_migration(db, uuid7(), uuid7(), uuid7())
    else:
        topic = "dataset.import"
        monkeypatch.setattr(actions.import_scripts, "mark_import_dispatch_failed", failed)
        operation = actions._dispatch_import(db, job.job_id, "inspect")

    async def publish(name: str, payload: dict[str, str], msg_id: str) -> None:
        db.commit.assert_awaited_once()
        assert name == topic and payload["job_id"] == str(job.job_id)
        assert msg_id.startswith(f"{topic}:{job.job_id}")
        if fail:
            raise queue.TaskQueueUnavailable("发布超时")

    sent = AsyncMock(side_effect=publish)
    monkeypatch.setattr(queue, "publish", sent)
    if fail:
        with pytest.raises(AgentException) as error:
            await operation
        assert error.value.status_code == 503
        failed.assert_awaited_once_with(db, job.job_id)
        assert db.commit.await_count == 2
    else:
        await operation
        db.commit.assert_awaited_once()
        failed.assert_not_awaited()
    sent.assert_awaited_once()


async def test_work_queue_stream_and_publisher(monkeypatch: pytest.MonkeyPatch) -> None:
    js = AsyncMock()
    js.stream_info.side_effect = NotFoundError()
    await queue._ensure_stream(js)
    config = js.add_stream.await_args.args[0]
    assert config.retention == RetentionPolicy.WORK_QUEUE
    assert config.subjects == [queue.subject(">")]
    assert 0 < config.duplicate_window < config.max_age
    nc = Mock()
    nc.jetstream.return_value = js
    monkeypatch.setattr(queue, "_connection", AsyncMock(return_value=nc))
    await queue.publish("example", {"data": "中文"}, "key")
    args = js.publish.await_args
    assert args.args[0] == queue.subject("example")
    assert json.loads(args.args[1]) == {"data": "中文"}
    assert args.kwargs["headers"] == {"Nats-Msg-Id": "key"}
    js.stream_info.side_effect = None
    js.stream_info.return_value.config = StreamConfig(retention=RetentionPolicy.LIMITS)
    with pytest.raises(queue.TaskQueueUnavailable):
        await queue._ensure_stream(js)
    js.update_stream.assert_not_awaited()


@pytest.mark.parametrize(
    ("data", "failure", "expected"),
    [
        (b"{}", None, b""),
        (b"{}", queue.RetryTask(12), b'-NAK {"delay": 12000000000}'),
        (b"{}", RuntimeError("临时错误"), b'-NAK {"delay": 5000000000}'),
        (b"[]", None, b"+TERM"),
        (b"{", None, b"+TERM"),
    ],
)
async def test_jetstream_confirmations(
    data: bytes, failure: Exception | None, expected: bytes
) -> None:
    nc = AsyncMock()
    reply = "$JS.ACK.STREAM.WORKER.3.4.5.1000000000.0"
    message = Msg(nc, data=data, reply=reply)

    async def consume(payload: dict[str, str]) -> None:
        assert queue.delivery_attempt() == 3
        if failure:
            raise failure

    handler = AsyncMock(side_effect=consume)
    await queue._handle(queue.ConsumerSpec("example", "worker", handler), message)
    assert queue.delivery_attempt() == 1
    assert message.is_acked
    nc.publish.assert_awaited_once()
    args = nc.publish.await_args.args
    assert args[0] == reply
    if expected:
        assert args[1] == expected
    if data == b"{}":
        handler.assert_awaited_once_with({})
    else:
        handler.assert_not_awaited()


async def test_interrupted_long_job_renews_without_ack(monkeypatch: pytest.MonkeyPatch) -> None:
    renewed = asyncio.Event()
    monkeypatch.setattr(queue, "_HEARTBEAT_SECONDS", 0.001)
    message = Mock(spec=Msg, data=b"{}")
    message.metadata.num_delivered = 1
    message.in_progress.side_effect = renewed.set

    async def consume(payload: dict[str, str]) -> None:
        await asyncio.Event().wait()

    spec = queue.ConsumerSpec("example", "worker", consume)
    task = asyncio.create_task(queue._handle(spec, message))
    try:
        await asyncio.wait_for(renewed.wait(), 1)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    message.ack.assert_not_awaited()
    message.nak.assert_not_awaited()


async def test_shutdown_unsubscribes_before_draining_shared_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    nc = Mock(is_closed=False, drain=AsyncMock())
    sub = AsyncMock()
    pulling = asyncio.Event()

    async def fetch(batch: int, timeout: int) -> None:
        assert batch == 2
        pulling.set()
        await asyncio.Event().wait()

    sub.fetch.side_effect = fetch
    subscribe = AsyncMock(return_value=sub)
    nc.jetstream.return_value.pull_subscribe = subscribe
    monkeypatch.setattr(settings, "nats_url", "nats://example.invalid")
    monkeypatch.setattr(queue, "_nc", nc)
    monkeypatch.setattr(queue, "_stream_ready", True)
    monkeypatch.setattr(queue, "_consumers", [])
    spec = queue.ConsumerSpec("example", "worker", AsyncMock(), concurrency=2, max_deliver=-1)
    queue.start_consumers([spec])
    try:
        await asyncio.wait_for(pulling.wait(), 1)
    finally:
        await queue.stop_consumers()
    config = subscribe.await_args.kwargs["config"]
    assert config.ack_policy == AckPolicy.EXPLICIT and config.max_deliver == -1
    sub.unsubscribe.assert_awaited_once()
    nc.drain.assert_not_awaited()
    await queue.close_connection()
    nc.drain.assert_awaited_once()
    assert queue._nc is None
