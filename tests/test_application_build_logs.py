"""应用构建 Redis Stream 与 SSE 续读契约。"""

import asyncio
from collections import deque
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import UUID, uuid7

import pytest

from application import build_logs, worker as application_worker
from application.build_logs import (
    START_CURSOR,
    RedisApplicationBuildLogStore,
    cursor_key,
    follow_application_build_logs,
    validate_build_log_cursor,
)
from application.build_types import BuildClaim
from application.development import DevelopmentError
from application.worker import ApplicationBuildWorker
from core.redis_client import RedisClients
from core.sse import format_sse, with_heartbeat

BUILD_ID = uuid7()


class FakeBuildLogStore:
    def __init__(
        self,
        first: tuple[str, dict[str, object]] | None,
        waits: list[list[tuple[str, dict[str, object]]]],
    ) -> None:
        self.first = first
        self.waits = deque(waits)
        self.wait_calls: list[tuple[str, int]] = []

    async def append(self, build_id: UUID, event: dict[str, object]) -> str:
        raise NotImplementedError

    async def wait(
        self,
        build_id: UUID,
        after: str,
        *,
        timeout_ms: int,
        count: int = 200,
    ) -> list[tuple[str, dict[str, object]]]:
        self.wait_calls.append((after, timeout_ms))
        return self.waits.popleft()

    async def first_entry(self, build_id: UUID) -> tuple[str, dict[str, object]] | None:
        return self.first

    async def ping(self) -> None:
        return None

    async def aclose(self) -> None:
        return None


@pytest.mark.anyio
async def test_build_log_stream_appends_with_ttl_and_reads_with_blocking_pool() -> None:
    clients = RedisClients(command=MagicMock(), blocking=AsyncMock())
    store = RedisApplicationBuildLogStore(
        clients,
        maxlen=500,
        ttl_seconds=90,
        key_prefix="agentos:test",
    )
    pipe = Mock(execute=AsyncMock(return_value=["10-0", True]))
    clients.command.pipeline.return_value.__aenter__.return_value = pipe

    assert store.stream_key(BUILD_ID) == f"agentos:test:application:build:{BUILD_ID}:logs"
    assert await store.append(BUILD_ID, {"type": "build_started"}) == "10-0"
    pipe.xadd.assert_called_once_with(
        f"agentos:test:application:build:{BUILD_ID}:logs",
        {"data": '{"type":"build_started"}'},
        maxlen=500,
        approximate=True,
    )
    pipe.expire.assert_called_once_with(f"agentos:test:application:build:{BUILD_ID}:logs", 90)

    clients.blocking.xread.return_value = [
        (
            f"agentos:test:application:build:{BUILD_ID}:logs",
            [("11-0", {"data": '{"type":"build_finished"}'})],
        )
    ]
    assert await store.wait(BUILD_ID, "10-0", timeout_ms=250) == [
        ("11-0", {"type": "build_finished"})
    ]
    clients.blocking.xread.assert_awaited_once_with(
        {f"agentos:test:application:build:{BUILD_ID}:logs": "10-0"},
        count=200,
        block=250,
    )
    clients.command.xrevrange = AsyncMock(
        return_value=[("11-0", {"data": '{"type":"build_finished"}'})]
    )
    assert await store.last_entry(BUILD_ID) == ("11-0", {"type": "build_finished"})


def test_build_log_decode_marks_poison_entries_so_subscriber_can_advance() -> None:
    decoded = RedisApplicationBuildLogStore._decode(
        [
            ("1-0", {"data": "invalid-json"}),
            ("2-0", {"data": "[]"}),
            ("3-0", {}),
            ("4-0", {"data": '{"type":"build_finished"}'}),
        ]
    )
    assert decoded == [
        ("1-0", {"_unreadable": True}),
        ("2-0", {"_unreadable": True}),
        ("3-0", {"_unreadable": True}),
        ("4-0", {"type": "build_finished"}),
    ]


@pytest.mark.anyio
async def test_follow_emits_stream_ids_and_continues_after_unreadable_entry() -> None:
    store = FakeBuildLogStore(
        ("9-0", {"type": "build_started"}),
        [
            [
                ("10-0", {"_unreadable": True}),
                ("11-0", {"type": "build_finished", "status": "succeeded"}),
            ]
        ],
    )

    async def probe_status() -> dict[str, object]:
        return {"status": "succeeded"}

    events = [
        event
        async for event in follow_application_build_logs(
            store, BUILD_ID, START_CURSOR, probe_status
        )
    ]
    assert events == [
        {
            "type": "build_finished",
            "status": "succeeded",
            "cursor": "11-0",
            "_sse_id": "11-0",
        }
    ]
    assert store.wait_calls == [(START_CURSOR, 5000)]


@pytest.mark.anyio
async def test_follow_reports_trimmed_logs_and_resumes_from_requested_cursor() -> None:
    store = FakeBuildLogStore(
        ("20-0", {"type": "build_phase", "phase": "installing_dependencies"}),
        [
            [
                ("20-0", {"type": "build_phase", "phase": "installing_dependencies"}),
                ("21-0", {"type": "build_finished", "status": "succeeded"}),
            ]
        ],
    )

    async def probe_status() -> dict[str, object]:
        return {"status": "running"}

    events = [
        event
        async for event in follow_application_build_logs(store, BUILD_ID, "10-0", probe_status)
    ]
    assert events[0] == {
        "type": "logs_trimmed",
        "build_id": str(BUILD_ID),
        "first_available_cursor": "20-0",
    }
    assert [event["type"] for event in events[1:]] == ["build_phase", "build_finished"]
    assert store.wait_calls == [("10-0", 5000)]
    assert cursor_key("21-0") > cursor_key("10-0")


@pytest.mark.anyio
async def test_terminal_status_without_entry_gets_synthetic_event() -> None:
    store = FakeBuildLogStore(None, [[], []])
    probe_status = AsyncMock(
        side_effect=[
            {"status": "failed", "error_code": "build_failed", "error_message": "构建失败"},
            {"status": "failed", "error_code": "build_failed", "error_message": "构建失败"},
        ]
    )

    events = [
        event
        async for event in follow_application_build_logs(
            store, BUILD_ID, START_CURSOR, probe_status
        )
    ]
    assert events == [
        {
            "type": "build_finished",
            "build_id": str(BUILD_ID),
            "status": "failed",
            "error_code": "build_failed",
            "error_message": "构建失败",
        }
    ]
    assert store.wait_calls == [(START_CURSOR, 5000), (START_CURSOR, 250)]


@pytest.mark.anyio
async def test_worker_log_writes_are_best_effort_and_include_attempt_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = MagicMock(append=AsyncMock(return_value="10-0"))
    monkeypatch.setattr(build_logs, "get_application_build_log_store", lambda: store)
    worker = object.__new__(ApplicationBuildWorker)
    claim = BuildClaim(
        application_id=uuid7(),
        workspace_id=uuid7(),
        build_id=BUILD_ID,
        application_version_id=uuid7(),
        template_release_id=uuid7(),
        source_artifact_id=uuid7(),
        edit_sequence=0,
        token=UUID("00000000-0000-0000-0000-000000000001"),
        toolchain={},
    )

    await worker._append_log(claim, "attempt-1", {"type": "build_phase", "phase": "checking"})
    store.append.assert_awaited_once_with(
        BUILD_ID,
        {
            "build_id": str(BUILD_ID),
            "attempt_id": "attempt-1",
            "type": "build_phase",
            "phase": "checking",
        },
    )

    store.append.side_effect = ConnectionError("Redis unavailable")
    await worker._append_log(claim, "attempt-1", {"type": "build_started"})


@pytest.mark.anyio
async def test_worker_persists_build_diagnostic_before_finishing_log(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    claim = BuildClaim(
        application_id=uuid7(),
        workspace_id=uuid7(),
        build_id=BUILD_ID,
        application_version_id=uuid7(),
        template_release_id=uuid7(),
        source_artifact_id=uuid7(),
        edit_sequence=1,
        token=uuid7(),
        toolchain={"runtime_sdk_version": "1.0.0", "sdk_sha256": "0" * 64},
    )
    error = DevelopmentError(
        "check_failed",
        "应用类型检查失败",
        phase="checking",
        stderr=(
            "TS2322 [ERROR]: Type 'string' is not assignable to type 'number'.\n"
            "    at file:///workspace/application/src/App.tsx:12:7"
        ),
    )
    monkeypatch.setattr(application_worker, "prepare_development", AsyncMock(side_effect=error))
    worker = object.__new__(ApplicationBuildWorker)
    worker.driver = Mock()
    worker._build_config = Mock()
    worker._load_artifact = AsyncMock(return_value=(b"source", False))
    worker._fail = AsyncMock(return_value=True)

    async def heartbeat(claim: BuildClaim) -> None:
        await asyncio.Event().wait()

    async def publish_log(claim: BuildClaim, attempt_id: str, event: dict[str, object]) -> None:
        if event["type"] == "build_finished":
            worker._fail.assert_awaited_once()

    worker._heartbeat = AsyncMock(side_effect=heartbeat)
    worker._append_log = AsyncMock(side_effect=publish_log)
    await worker._execute(claim)

    record_claim, code, _, diagnostics = worker._fail.await_args.args
    assert (record_claim, code) == (claim, "check_failed")
    assert [(item["code"], item["path"], item["line"], item["column"]) for item in diagnostics] == [
        ("TS2322", "src/App.tsx", 12, 7),
    ]
    assert worker._append_log.await_args.args[2]["status"] == "failed"


def test_build_log_cursor_requires_ascii_stream_id() -> None:
    for cursor in ("", "1", "1-2-3", "1-", "-2", "x-0", "１-０"):
        with pytest.raises(ValueError):
            validate_build_log_cursor(cursor)
    validate_build_log_cursor("0-0")
    validate_build_log_cursor("1734567890000-12")


@pytest.mark.anyio
async def test_sse_encoder_preserves_last_event_id_for_browser_reconnect() -> None:
    assert format_sse({"type": "build_phase"}, event_id="12-0") == (
        'id: 12-0\ndata: {"type": "build_phase"}\n\n'
    )

    async def events():
        yield {"type": "build_phase", "_sse_id": "13-0"}

    frames = [frame async for frame in with_heartbeat(events())]
    assert frames == ['id: 13-0\ndata: {"type": "build_phase"}\n\n']
