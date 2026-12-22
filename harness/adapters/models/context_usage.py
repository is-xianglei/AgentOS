"""向实际服务端计数，给模型流补充窗口用量；计数失败不影响生成。"""

import asyncio
import hashlib
import json
import logging
import time
from collections import OrderedDict
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import aclosing
from dataclasses import replace
from typing import Any
from weakref import WeakValueDictionary

from core.context_usage import ContextCategory, ContextMeasurement
from harness.app.ports import ModelEventKind, ModelStreamEvent
from harness.domain.context import Context, PromptBlock
from harness.domain.messages import UserMessage

logger = logging.getLogger(__name__)
_MEASUREMENT_TIMEOUT = 2.0
_CACHE_TTL = 600.0
_CACHE_SIZE = 512
_counts: OrderedDict[bytes, tuple[float, int]] = OrderedDict()
_count_support: OrderedDict[bytes, tuple[float, bool]] = OrderedDict()
_count_probes: WeakValueDictionary[tuple[asyncio.AbstractEventLoop, bytes], asyncio.Lock] = (
    WeakValueDictionary()
)


type RequestBody = dict[str, Any]
type CountTokens = Callable[[RequestBody], Awaitable[int | None]]
type EncodeInput = Callable[[Context[None]], RequestBody]
type MeasureContext = Callable[[], Awaitable[ContextMeasurement | None]]


class CountEndpointUnsupported(Exception):
    """供应商明确拒绝精确计数端点。"""


def _count_key(endpoint: tuple[str, str | None], request: RequestBody) -> bytes:
    encoded = json.dumps((endpoint, request), separators=(",", ":")).encode()
    return hashlib.sha256(encoded).digest()


def _cached_count_support(key: bytes) -> bool | None:
    cached = _count_support.get(key)
    if cached is None or cached[0] <= time.monotonic():
        return None
    _count_support.move_to_end(key)
    return cached[1]


async def count_with_capability_cache(
    endpoint: tuple[str, str | None],
    model_id: str,
    request: RequestBody,
    count: CountTokens,
) -> int | None:
    """短期记录明确的端点能力，其他计数失败交给调用方降级。"""
    key = _count_key(endpoint, {"model": model_id})

    async def query() -> int | None:
        try:
            tokens = await count(request)
        except CountEndpointUnsupported:
            supported = False
            tokens = None
        else:
            if type(tokens) is not int or tokens < 0:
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
    if supported is True:
        return await query()

    # 总量与基线可并行计算，首次只发一个请求确认端点支持计数。
    probe_key = (asyncio.get_running_loop(), key)
    lock = _count_probes.get(probe_key)
    if lock is None:
        lock = asyncio.Lock()
        _count_probes[probe_key] = lock
    async with lock:
        supported = _cached_count_support(key)
        if supported is False:
            return None
        if supported is None:
            return await query()
    return await query()


def _read_cached_count(key: bytes) -> int | None:
    cached = _counts.get(key)
    if cached is not None and cached[0] > time.monotonic():
        _counts.move_to_end(key)
        return cached[1]
    return None


def read_cached_token_count(endpoint: tuple[str, str | None], request: RequestBody) -> int | None:
    return _read_cached_count(_count_key(endpoint, request))


async def cached_token_count(
    endpoint: tuple[str, str | None],
    request: RequestBody,
    count: CountTokens,
) -> int | None:
    """短期复用稳定输入的计数。缓存键绑定端点、密钥和实际请求，仅保留摘要。"""
    key = _count_key(endpoint, request)
    cached = _read_cached_count(key)
    if cached is not None:
        return cached

    tokens = await count(request)
    if type(tokens) is not int or tokens < 0:
        return None
    _counts[key] = time.monotonic() + _CACHE_TTL, tokens
    _counts.move_to_end(key)
    if len(_counts) > _CACHE_SIZE:
        _counts.popitem(last=False)
    return tokens


def _without_instruction_sections(
    instruction: str | tuple[PromptBlock, ...] | None,
    excluded: set[ContextCategory],
) -> str | tuple[PromptBlock, ...] | None:
    if not isinstance(instruction, tuple):
        return instruction
    blocks = []
    for block in instruction:
        if not block.sections:
            blocks.append(block)
            continue
        kept = tuple((key, text) for key, text in block.sections if key not in excluded)
        if kept:
            blocks.append(replace(block, text="\n\n".join(text for _, text in kept), sections=kept))
    return tuple(blocks) or None


async def measure_breakdown(
    context: Context[None],
    endpoint: tuple[str, str | None],
    encode: EncodeInput,
    count: CountTokens,
) -> ContextMeasurement | None:
    """用相同的用户占位消息计算分项的边际开销。完整历史只参与总量计数。"""
    baseline = Context[None](instruction=None, messages=(UserMessage(text="."),))
    base = await cached_token_count(endpoint, encode(baseline), count)
    if base is None:
        return None

    system = _without_instruction_sections(
        context.instruction, {ContextCategory.MEMORY, ContextCategory.SKILLS}
    )
    system_with_skills = _without_instruction_sections(
        context.instruction, {ContextCategory.MEMORY}
    )
    memory_messages = baseline.messages
    if context.recalled_memory:
        memory_messages = (UserMessage(text=f"{context.recalled_memory}\n\n."),)
    all_instructions = context.instruction or None
    builtin_tools = tuple(
        tool for tool in context.tools if not (tool.source or "").startswith("mcp:")
    )
    prompt_probes = [
        (ContextCategory.SYSTEM_PROMPT, replace(baseline, instruction=system)),
        (ContextCategory.SKILLS, replace(baseline, instruction=system_with_skills)),
        (
            ContextCategory.MEMORY,
            replace(baseline, instruction=all_instructions, messages=memory_messages),
        ),
    ]
    tool_probes = [
        (ContextCategory.TOOLS, replace(baseline, tools=builtin_tools)),
        (ContextCategory.MCP, replace(baseline, tools=context.tools)),
    ]
    probes = (prompt_probes, tool_probes)
    # 每组保留加入新内容之前的基线。没有这一类内容时复用上一请求并得到 0。
    raw_counts: dict[ContextCategory, asyncio.Task[int | None]] = {}
    async with asyncio.TaskGroup() as group:
        for chain in probes:
            previous = baseline
            for key, probe in chain:
                if probe != previous:
                    raw_counts[key] = group.create_task(
                        cached_token_count(endpoint, encode(probe), count)
                    )
                previous = probe

    breakdown = []
    for chain in probes:
        previous_tokens = base
        for key, _ in chain:
            task = raw_counts.get(key)
            measured = task.result() if task is not None else previous_tokens
            if measured is None:
                return None
            breakdown.append((key, max(0, measured - previous_tokens)))
            previous_tokens = measured
    return ContextMeasurement(input_breakdown=tuple(breakdown))


async def _try_measure(measure: MeasureContext) -> ContextMeasurement | None:
    try:
        async with asyncio.timeout(_MEASUREMENT_TIMEOUT):
            return await measure()
    except Exception as exc:
        # 可选遥测不得中断主流。上游异常正文可能包含请求内容，不写入日志。
        if isinstance(exc, ExceptionGroup):
            exc = exc.exceptions[0]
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
    """在模型生成期间发送先完成的观测结果，并在终局事件前完成有时限的计数。"""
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
                    if event.kind is ModelEventKind.TURN_RESULT:
                        ready |= pending
                for task in pending & ready:
                    measured = await task
                    pending.remove(task)
                    if measured is not None:
                        yield ModelStreamEvent(
                            kind=ModelEventKind.CONTEXT_MEASUREMENT,
                            context_measurement=measured,
                        )
                if event is not None:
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
            unfinished = [*pending]
            if reading is not None:
                unfinished.append(reading)
            for task in unfinished:
                task.cancel()
            await asyncio.gather(*unfinished, return_exceptions=True)
