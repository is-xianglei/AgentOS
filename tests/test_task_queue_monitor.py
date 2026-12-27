"""任务队列探活应与消费并发、关闭和 JetStream 指标相互独立。"""

import asyncio
from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock

import pytest
from nats.errors import NoRespondersError
from nats.errors import TimeoutError as NatsTimeoutError
from nats.js.api import ConsumerConfig, ConsumerInfo
from nats.js.errors import NotFoundError

from core import task_queue

TOPIC = "ontology.evaluate"
DURABLE = "agentos-ontology-evaluate"


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> Mock:
    info = ConsumerInfo(
        name=DURABLE,
        stream_name=task_queue.settings.nats_stream,
        config=ConsumerConfig(filter_subject=task_queue.subject(TOPIC)),
        created=datetime.now(UTC),
        num_pending=11,
        num_ack_pending=3,
        num_redelivered=1,
        num_waiting=0,
    )
    nc = Mock(is_connected=True, is_closed=False)
    nc.jetstream().consumer_info = AsyncMock(return_value=info)
    nc.request = AsyncMock(return_value=Mock(data=b"pong"))
    nc.publish = AsyncMock()
    nc.subscribe = AsyncMock()
    monkeypatch.setattr(task_queue, "task_queue_configured", lambda: True)
    monkeypatch.setattr(task_queue, "_nc", None)
    monkeypatch.setattr(task_queue, "_stream_ready", False)
    monkeypatch.setattr(task_queue.nats, "connect", AsyncMock(return_value=nc))
    monkeypatch.setattr(task_queue, "_ensure_stream", AsyncMock())
    return nc


def test_status_reads_remote_worker_without_creating_stream(client: Mock) -> None:
    status = asyncio.run(task_queue.consumer_status(TOPIC, DURABLE))
    assert status == task_queue.ConsumerStatus(True, True, 11, 3, 1, 0)
    stream = task_queue.settings.nats_stream
    client.jetstream().consumer_info.assert_awaited_once_with(stream, DURABLE)
    probe = client.request.await_args.args[0]
    assert not probe.startswith(f"{task_queue.settings.nats_subject_prefix}.")
    assert probe != task_queue._probe_subject(TOPIC, "other")
    assert probe != task_queue._probe_subject("other", DURABLE)
    task_queue._ensure_stream.assert_not_awaited()
    assert not task_queue._stream_ready
    asyncio.run(task_queue._connection())
    task_queue._ensure_stream.assert_awaited_once()


@pytest.mark.parametrize("failure", [NoRespondersError(), NatsTimeoutError(), RuntimeError()])
def test_no_worker_keeps_metrics_even_with_waiting_pulls(client: Mock, failure: Exception) -> None:
    client.jetstream().consumer_info.return_value.num_waiting = 2
    client.request.side_effect = failure
    status = asyncio.run(task_queue.consumer_status(TOPIC, DURABLE))
    assert status.available and not status.worker_alive and status.error
    assert status.num_waiting == 2
    assert status.num_ack_pending == 3


def test_unrecognized_reply_cannot_report_running(client: Mock) -> None:
    client.request.return_value.data = b""
    status = asyncio.run(task_queue.consumer_status(TOPIC, DURABLE))
    assert status.available and not status.worker_alive and status.error


@pytest.mark.parametrize("failure", [NotFoundError(), NatsTimeoutError(), RuntimeError("内部详情")])
def test_unavailable_metrics_remain_unknown(
    client: Mock, failure: Exception, caplog: pytest.LogCaptureFixture
) -> None:
    client.jetstream().consumer_info.side_effect = failure
    status = asyncio.run(task_queue.consumer_status(TOPIC, DURABLE))
    assert not status.available and not status.worker_alive
    assert status.error and "内部详情" not in status.error
    assert "内部详情" not in caplog.text
    assert status.num_pending is None
    client.request.assert_not_awaited()


def test_paused_consumer_and_incorrect_filter_cannot_be_healthy(client: Mock) -> None:
    info = client.jetstream().consumer_info.return_value
    info.paused = True
    status = asyncio.run(task_queue.consumer_status(TOPIC, DURABLE))
    assert not status.available and status.worker_alive and status.error
    info.paused = False
    info.config.filter_subject = "other"
    status = asyncio.run(task_queue.consumer_status(TOPIC, DURABLE))
    assert not status.available and not status.worker_alive
    assert status.num_pending is None
    client.request.assert_awaited_once()


def test_disconnected_or_unconfigured_queue_does_not_send_requests(
    client: Mock, monkeypatch: pytest.MonkeyPatch
) -> None:
    client.is_connected = False
    status = asyncio.run(task_queue.consumer_status(TOPIC, DURABLE))
    assert not status.available and not status.worker_alive
    monkeypatch.setattr(task_queue, "task_queue_configured", lambda: False)
    status = asyncio.run(task_queue.consumer_status(TOPIC, DURABLE))
    assert not status.available and not status.worker_alive
    client.jetstream().consumer_info.assert_not_awaited()
    client.request.assert_not_awaited()


@pytest.mark.parametrize("probe_disabled", [False, True])
def test_consumer_probe_lifecycle_while_all_slots_busy(client: Mock, probe_disabled: bool) -> None:
    async def run() -> None:
        started = asyncio.Event()
        release = asyncio.Event()

        async def handler(payload: dict[str, object]) -> None:
            started.set()
            await release.wait()

        message = Mock(data=b"{}", ack=AsyncMock())
        message.metadata.num_delivered = 1
        pull = AsyncMock()
        pull.fetch.return_value = [message]
        client.jetstream().pull_subscribe = AsyncMock(return_value=pull)
        if probe_disabled:
            client.subscribe.side_effect = RuntimeError("探活不可用")
        spec = task_queue.ConsumerSpec(TOPIC, DURABLE, handler)
        task = asyncio.create_task(task_queue._consume(spec))
        try:
            await asyncio.wait_for(started.wait(), timeout=2)
            pull.fetch.assert_awaited_once()
            if not probe_disabled:
                monitor = task_queue._probe_subject(TOPIC, DURABLE)
                assert client.subscribe.await_args.args[0] == monitor
                callback = client.subscribe.await_args.kwargs["cb"]
                ping = Mock(data=b"ping", reply="_INBOX.test")
                await callback(ping)
                await callback(Mock(data=b"ping", reply=task_queue.subject(TOPIC)))
                client.is_connected = False
                await callback(ping)
                client.is_connected = True
                await callback(ping)
                assert client.publish.await_count == 2
                client.publish.assert_awaited_with("_INBOX.test", b"pong")
        finally:
            task.cancel()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await task
        pull.unsubscribe.assert_awaited_once()
        message.ack.assert_awaited_once()
        if not probe_disabled:
            client.subscribe.return_value.unsubscribe.assert_awaited_once()
            await callback(ping)
            assert client.publish.await_count == 2

    asyncio.run(run())
