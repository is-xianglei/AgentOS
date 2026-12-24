"""向实际服务端计数，给模型流补充窗口用量；计数失败不影响生成。"""

import asyncio
import hashlib
import json
import logging
import time
from collections import OrderedDict
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import aclosing
from typing import Any
from weakref import WeakValueDictionary

from core.context_usage import ContextMeasurement
from harness.app.ports import ModelEventKind, ModelStreamEvent

logger = logging.getLogger(__name__)
_MEASUREMENT_TIMEOUT = 2.0
_CACHE_TTL = 600.0
_CACHE_SIZE = 512
_counts: OrderedDict[bytes, tuple[float, int | None]] = OrderedDict()
_count_support: OrderedDict[bytes, tuple[float, bool]] = OrderedDict()
_count_probes: WeakValueDictionary[tuple[asyncio.AbstractEventLoop, bytes], asyncio.Lock] = (
    WeakValueDictionary()
)


type Endpoint = tuple[str | None, str | None]
type RequestBody = dict[str, Any]
type CountTokens = Callable[[RequestBody], Awaitable[int | None]]
type MeasureContext = Callable[[], Awaitable[ContextMeasurement | None]]


class CountEndpointUnsupported(Exception):
    """供应商明确拒绝精确计数端点。"""


def _count_key(endpoint: Endpoint, request: RequestBody) -> bytes:
    encoded = json.dumps((endpoint, request), separators=(",", ":")).encode()
    return hashlib.sha256(encoded).digest()


def _cached_count_support(key: bytes) -> bool | None:
    cached = _count_support.get(key)
    if cached is None or cached[0] <= time.monotonic():
        return None
    _count_support.move_to_end(key)
    return cached[1]


async def count_with_capability_cache(
    endpoint: Endpoint,
    model_id: str,
    request: RequestBody,
    count: CountTokens,
) -> int | None:
    """按端点和模型记住计数能力，仅对相同的完整输入复用已取得的计数。"""
    key = _count_key(endpoint, {"model": model_id})

    async def query(_: RequestBody) -> int | None:
        try:
            tokens = await count(request)
        except CountEndpointUnsupported:
            supported = False
            tokens = None
        else:
            if type(tokens) is not int or tokens <= 0:
                return None
            supported = True
        _count_support[key] = time.monotonic() + _CACHE_TTL, supported
        _count_support.move_to_end(key)
        if len(_count_support) > _CACHE_SIZE:
            _count_support.popitem(last=False)
        return tokens

    supported = _cached_count_support(key)
    if supported is False:
        return None
    probe = {"model": model_id, "input_request": request}
    if supported is True:
        return await cached_token_count(endpoint, probe, query)

    # 首次只发一个请求确认端点支持计数，之后不同输入可并行。
    async with _probe_lock(key):
        supported = _cached_count_support(key)
        if supported is False:
            return None
        if supported is None:
            return await cached_token_count(endpoint, probe, query)
    return await cached_token_count(endpoint, probe, query)


def _probe_lock(key: bytes) -> asyncio.Lock:
    probe_key = (asyncio.get_running_loop(), key)
    lock = _count_probes.get(probe_key)
    if lock is None:
        lock = asyncio.Lock()
        _count_probes[probe_key] = lock
    return lock


def _read_cached_count(key: bytes) -> tuple[float, int | None] | None:
    cached = _counts.get(key)
    if cached is not None and cached[0] > time.monotonic():
        _counts.move_to_end(key)
        return cached
    return None


def read_cached_token_count(endpoint: Endpoint, request: RequestBody) -> int | None:
    cached = _read_cached_count(_count_key(endpoint, request))
    return cached[1] if cached is not None else None


async def cached_token_count(
    endpoint: Endpoint,
    request: RequestBody,
    count: CountTokens,
    *,
    missing_ttl: float | None = None,
) -> int | None:
    """缓存键只保留端点、密钥和请求的联合摘要。元数据可短暂缓存未命中的结果。"""
    key = _count_key(endpoint, request)
    async with _probe_lock(key):
        cached = _read_cached_count(key)
        if cached is not None:
            return cached[1]

        tokens = await count(request)
        ttl = _CACHE_TTL
        if type(tokens) is not int or tokens <= 0:
            if missing_ttl is None:
                return None
            tokens = None
            ttl = missing_ttl
        _counts[key] = time.monotonic() + ttl, tokens
        _counts.move_to_end(key)
        if len(_counts) > _CACHE_SIZE:
            _counts.popitem(last=False)
        return tokens


async def _try_measure(measure: MeasureContext) -> ContextMeasurement | None:
    try:
        async with asyncio.timeout(_MEASUREMENT_TIMEOUT):
            return await measure()
    except Exception as exc:  # noqa: BLE001
        # 可选遥测不得中断主流。上游异常正文可能包含请求内容，不写入日志。
        logger.debug(
            "未能获取模型上下文计数或容量",
            extra={
                "error_type": type(exc).__name__,
                "status_code": getattr(exc, "status_code", None),
            },
        )
        return None


async def stream_with_measurements(
    stream: AsyncGenerator[ModelStreamEvent],
    measurements: Sequence[MeasureContext],
) -> AsyncGenerator[ModelStreamEvent]:
    """生成期间合并已完成的测量，终局、取消和中断都及时回收剩余任务。"""
    pending = {asyncio.create_task(_try_measure(measure)) for measure in measurements}
    reading = None
    async with aclosing(stream):
        try:
            while pending:
                if reading is None:
                    reading = asyncio.create_task(anext(stream, None))
                ready, _ = await asyncio.wait(
                    pending | {reading}, return_when=asyncio.FIRST_COMPLETED
                )
                event = None
                if reading in ready:
                    event = reading.result()
                    reading = None
                    if event is None:
                        return
                for task in pending & ready:
                    measured = await task
                    pending.remove(task)
                    if measured is not None:
                        yield ModelStreamEvent(
                            kind=ModelEventKind.CONTEXT_MEASUREMENT,
                            context_measurement=measured,
                        )
                if event is not None:
                    if event.kind is ModelEventKind.TURN_RESULT:
                        # 即使消费方收到终局就停止读取，也先取消尚未完成的计数。
                        for task in pending:
                            task.cancel()
                        yield event
                        return
                    yield event
            if reading is not None:
                event = await reading
                reading = None
                if event is None:
                    return
                yield event
            async for event in stream:
                yield event
        finally:
            unfinished: list[
                asyncio.Task[ContextMeasurement | None] | asyncio.Task[ModelStreamEvent | None]
            ] = [*pending]
            if reading is not None:
                unfinished.append(reading)
            for remaining in unfinished:
                # 已取消的计数可能正在异步关闭连接，重复取消会中断清理。
                if not remaining.cancelling():
                    remaining.cancel()
            await asyncio.gather(*unfinished, return_exceptions=True)
