"""应用构建日志的 Redis Streams 写入、续读与保留。"""

from __future__ import annotations

import json
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any, Protocol
from uuid import UUID

from core.config import settings
from core.errors import AgentException
from core.redis_client import RedisClients, build_redis_clients, stream_groups
from core.storage_names import APPLICATION_BUILD_LOGS, redis_prefix

logger = logging.getLogger(__name__)

START_CURSOR = "0-0"
STREAM_BLOCK_MS = 5000
TERMINAL_GRACE_MS = 250
READ_BATCH = 200

type BuildLogEntry = tuple[str, dict[str, Any]]
type BuildStatusProbe = Callable[[], Awaitable[dict[str, Any]]]


class ApplicationBuildLogStore(Protocol):
    """应用构建日志流协议。"""

    async def append(self, build_id: UUID, event: dict[str, Any]) -> str: ...

    async def wait(
        self,
        build_id: UUID,
        after: str,
        *,
        timeout_ms: int,
        count: int = READ_BATCH,
    ) -> list[BuildLogEntry]: ...

    async def first_entry(self, build_id: UUID) -> BuildLogEntry | None: ...

    async def last_entry(self, build_id: UUID) -> BuildLogEntry | None: ...

    async def ping(self) -> None: ...

    async def aclose(self) -> None: ...


class RedisApplicationBuildLogStore:
    """使用独立 Redis 双连接池，避免阻塞续读影响构建日志写入。"""

    def __init__(
        self,
        clients: RedisClients,
        *,
        maxlen: int,
        ttl_seconds: int,
        key_prefix: str | None = None,
    ) -> None:
        self._clients = clients
        self._maxlen = maxlen
        self._ttl_seconds = ttl_seconds
        self._prefix = redis_prefix() if key_prefix is None else key_prefix

    def stream_key(self, build_id: UUID) -> str:
        suffix = APPLICATION_BUILD_LOGS.pattern.format(build_id=build_id)
        return f"{self._prefix}:{suffix}"

    async def append(self, build_id: UUID, event: dict[str, Any]) -> str:
        key = self.stream_key(build_id)
        data = json.dumps(event, ensure_ascii=False, separators=(",", ":"), default=str)
        async with self._clients.command.pipeline(transaction=True) as pipe:
            pipe.xadd(key, {"data": data}, maxlen=self._maxlen, approximate=True)
            pipe.expire(key, self._ttl_seconds)
            results = await pipe.execute()
        return str(results[0])

    async def wait(
        self,
        build_id: UUID,
        after: str,
        *,
        timeout_ms: int,
        count: int = READ_BATCH,
    ) -> list[BuildLogEntry]:
        result = await self._clients.blocking.xread(
            {self.stream_key(build_id): after},
            count=count,
            block=timeout_ms,
        )
        for _key, entries in stream_groups(result):
            return self._decode(entries)
        return []

    async def first_entry(self, build_id: UUID) -> BuildLogEntry | None:
        entries = await self._clients.command.xrange(
            self.stream_key(build_id), "-", "+", count=1
        )
        decoded = self._decode(entries)
        return decoded[0] if decoded else None

    async def last_entry(self, build_id: UUID) -> BuildLogEntry | None:
        entries = await self._clients.command.xrevrange(
            self.stream_key(build_id), "+", "-", count=1
        )
        decoded = self._decode(entries)
        return decoded[0] if decoded else None

    async def ping(self) -> None:
        await self._clients.command.ping()

    async def aclose(self) -> None:
        await self._clients.aclose()

    @staticmethod
    def _decode(entries: Any) -> list[BuildLogEntry]:
        decoded: list[BuildLogEntry] = []
        for cursor, fields in entries or ():
            if not isinstance(fields, dict):
                decoded.append((str(cursor), {"_unreadable": True}))
                continue
            raw = fields.get("data")
            if raw is None:
                decoded.append((str(cursor), {"_unreadable": True}))
                continue
            try:
                event = json.loads(raw)
            except (TypeError, ValueError):
                logger.warning("跳过格式无效的应用构建日志 Stream 条目")
                decoded.append((str(cursor), {"_unreadable": True}))
                continue
            if isinstance(event, dict):
                decoded.append((str(cursor), event))
            else:
                logger.warning("跳过非对象格式的应用构建日志 Stream 条目")
                decoded.append((str(cursor), {"_unreadable": True}))
        return decoded


async def follow_application_build_logs(
    store: ApplicationBuildLogStore,
    build_id: UUID,
    after: str,
    probe_status: BuildStatusProbe,
) -> AsyncIterator[dict[str, Any]]:
    """先续读保留日志，再以数据库状态补齐终态并结束 SSE。"""
    cursor = after
    trim_notice_cursor: str | None = None
    terminal_observed = False

    while True:
        first_entry = await store.first_entry(build_id)
        if first_entry is not None:
            first_cursor, first_event = first_entry
            stream_started_event_was_trimmed = first_event.get("type") != "build_started"
            cursor_was_trimmed = (
                cursor != START_CURSOR
                and cursor_key(first_cursor) > cursor_key(cursor)
                and stream_started_event_was_trimmed
            )
            trimmed = cursor_was_trimmed or (
                cursor == START_CURSOR and stream_started_event_was_trimmed
            )
            if trimmed and first_cursor != trim_notice_cursor:
                trim_notice_cursor = first_cursor
                yield {
                    "type": "logs_trimmed",
                    "build_id": str(build_id),
                    "first_available_cursor": first_cursor,
                }

        entries = await store.wait(
            build_id,
            cursor,
            timeout_ms=TERMINAL_GRACE_MS if terminal_observed else STREAM_BLOCK_MS,
        )
        if entries:
            terminal_observed = False
            for entry_cursor, event in entries:
                cursor = entry_cursor
                if event.get("_unreadable"):
                    continue
                yield {**event, "cursor": entry_cursor, "_sse_id": entry_cursor}
                if event.get("type") == "build_finished":
                    return
            continue

        state = await probe_status()
        if state["status"] in {"succeeded", "failed"}:
            if terminal_observed:
                yield {
                    "type": "build_finished",
                    "build_id": str(build_id),
                    "status": state["status"],
                    "error_code": state.get("error_code"),
                    "error_message": state.get("error_message"),
                }
                return
            terminal_observed = True
            continue
        terminal_observed = False


def validate_build_log_cursor(cursor: str) -> None:
    """拒绝不符合 Redis Stream entry ID 语法的续读游标。"""
    parts = cursor.split("-")
    if len(parts) != 2 or not all(part.isascii() and part.isdecimal() for part in parts):
        raise ValueError("应用构建日志游标格式无效")


def cursor_key(cursor: str) -> tuple[int, int]:
    millis, sequence = cursor.split("-", maxsplit=1)
    return int(millis), int(sequence)


_store: RedisApplicationBuildLogStore | None = None


def get_application_build_log_store() -> RedisApplicationBuildLogStore:
    """返回本进程的 Redis Stream 客户端，不提供仅进程内的伪分布式回退。"""
    global _store
    if _store is None:
        _store = RedisApplicationBuildLogStore(
            build_redis_clients(block_ms=STREAM_BLOCK_MS),
            maxlen=settings.run_stream_maxlen,
            ttl_seconds=settings.run_stream_ttl_seconds,
        )
    return _store


async def check_application_build_log_store() -> None:
    """启动自检 Redis Streams，避免应用已启动但构建 Console 无法订阅。"""
    store = get_application_build_log_store()
    try:
        await store.ping()
    except Exception as exc:
        raise AgentException.message(
            "应用构建日志 Redis 不可连接，请检查 "
            "AGENTOS_REDIS_URL / AGENTOS_REDIS_PASSWORD",
            {"error_type": type(exc).__name__},
        ) from exc


async def close_application_build_log_store() -> None:
    """关闭本进程的 Redis 连接池。"""
    global _store
    if _store is not None:
        store = _store
        _store = None
        await store.aclose()
