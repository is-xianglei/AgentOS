"""会话级事件总线:事件先写入 run 事件流(Redis Stream 或本地后端),SSE 从事件流读取。

StreamBus 是 emit 协议，主代理、子代理、队友与 Workflow 成员共用；RunStreamBus 写入一次执行的事件，
NullStreamBus 是运行时绑定执行之前的占位与测试替身。HTTP 请求路径不写运行事件流，执行恢复后由后台运行继续发出事件。

落库内容与事件对应同一件事时（如工具结果行与 tool_result），先 reserve 一个 offset，
数据库记录和事件共用该序号。续跑按消息水位过滤事件时，不会丢掉已经写入历史的内容。
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
from typing import Protocol

from core.delta_coalescer import DeltaCoalescer
from core.events import MODEL_ATTEMPT_DISCARDED, BusEvent, RunEvent
from core.run_events import RunEventStore
from core.run_state import TurnState, fold, snapshot_frame

logger = logging.getLogger(__name__)

# projection 写入节奏:每 PROJECTION_INTERVAL 个 offset,以及关键事件。
PROJECTION_INTERVAL = 64
_CHECKPOINT_TYPES = frozenset(
    {
        "run_started",
        "run_resumed",
        "run_end",
        "session_ready",
        "interaction_request",
        MODEL_ATTEMPT_DISCARDED,
    }
)
# 写入失败持续发生时,每隔这么多次才再记一条完整异常日志,避免刷屏。
_FAILURE_LOG_EVERY = 100


class StreamBus(Protocol):
    """事件总线的 emit 协议:调用方只管 emit,offset、合并与持久化由实现负责。

    事件已带 sequence 表示它的 offset 是 RunBus.reserve 预留的,按这个 offset 写出。
    """

    async def emit(self, event: BusEvent) -> None: ...


class RunBus(StreamBus, Protocol):
    """一次执行的事件出口。

    folded_offset 是事件流已折叠到的 offset，执行体写消息时把它记作落库水位（stream_offset）。
    reserve 为事件和对应的数据库内容分配同一序号；预留写出之前，之后分配的事件按 offset 排在它后面等待，
    事件流始终按 offset 有序。数据库写入失败时调用方 release 释放，已写出的预留释放为空操作。
    没有事件流时 reserve 返回 None。
    """

    @property
    def folded_offset(self) -> int | None: ...

    async def flush(self) -> None: ...

    async def model_attempt_watermark(self) -> int | None: ...

    async def discard_model_attempt(self, watermark: int) -> None: ...

    async def reserve(self) -> int | None: ...

    async def release(self, offset: int | None) -> None: ...


class OffsetSource(Protocol):
    """事件序号分配方。"""

    async def take(self) -> int: ...


class NullStreamBus:
    """丢弃全部事件:运行时实例绑定执行之前的占位(此时不会 emit),以及只关心控制流的测试。"""

    async def emit(self, event: BusEvent) -> None:
        return None

    @property
    def folded_offset(self) -> int | None:
        return None

    async def flush(self) -> None:
        return None

    async def model_attempt_watermark(self) -> int | None:
        return None

    async def discard_model_attempt(self, watermark: int) -> None:
        return None

    async def reserve(self) -> int | None:
        return None

    async def release(self, offset: int | None) -> None:
        return None


class RunStreamBus:
    """一次执行的写入端:合并增量 → 分配 offset → 折叠 projection → XADD(+HSET)。

    asyncio.Lock 保证「分配 offset 加写入」原子且顺序一致(并行 Workflow 成员会并发 emit);
    事件的 sequence 由 run_event_offsets 分配，是本次执行事件流中的全局 offset。
    reserve 预留的 offset 在对应事件写出(或 release)之前,之后分配到的事件在内存里排队等待,写出顺序始终等于
    offset 顺序:订阅方与 reducer 都丢弃 sequence 不大于已见最大值的事件,乱序写出会让先预留的事件被当成迟到丢掉。
    """

    def __init__(
        self,
        store: RunEventStore,
        turn_id: str,
        offsets: OffsetSource,
        state: TurnState,
    ) -> None:
        self._store = store
        self._turn_id = turn_id
        self._offsets = offsets
        self._state = state
        self._coalescer = DeltaCoalescer()
        self._lock = asyncio.Lock()
        self._timer: asyncio.Task[None] | None = None
        self._closed = False
        self._checkpoint_offset = state.last_offset
        # 快照间隔不超过 Stream 裁剪上限的一半,保证被裁掉的事件已折叠进某次 projection。
        self._interval = max(1, min(PROJECTION_INTERVAL, store.maxlen // 2))
        self._failures = 0
        # 已预留、对应事件还没写出的 offset;以及排在其中最小者之后、等它写出或释放的事件。
        self._slots: set[int] = set()
        self._held: list[tuple[int, BusEvent]] = []

    @property
    def state(self) -> TurnState:
        return self._state

    @property
    def folded_offset(self) -> int:
        """已折叠进 projection 的最大 offset:一次模型调用结束时它的建块事件都已写出(非增量事件不进合并缓冲)。"""
        return self._state.last_offset

    async def emit(self, event: BusEvent) -> None:
        if self._closed:
            return
        async with self._lock:
            if event.sequence is not None:
                await self._fill(event, event.sequence)
                return
            for ready in self._coalescer.feed(event):
                if not await self._write_live(ready):
                    break
        self._arm_timer()

    async def reserve(self) -> int | None:
        """为提交后才发出的事件预留下一个 offset;缓冲里的增量先刷出,它们排在预留之前。

        已关闭、已失租时返回 None;分配失败只记日志并返回 None,对应内容不带落库水位(事件流本已降级)。
        """
        if self._closed:
            return None
        async with self._lock:
            for ready in self._coalescer.drain():
                if not await self._write_live(ready):
                    return None
            try:
                offset = await self._offsets.take()
            except Exception:  # noqa: BLE001
                self._log_failure("预留事件offset失败，对应内容不带落库水位")
                return None
            self._slots.add(offset)
            return offset

    async def release(self, offset: int | None) -> None:
        """写库失败、预留的事件不会发出:释放它,排在后面的事件随即写出;已写出的预留释放是空操作。"""
        if offset is None:
            return
        async with self._lock:
            if offset not in self._slots:
                return
            self._slots.discard(offset)
            await self._release_held()

    async def write_terminal(self, event: RunEvent) -> None:
        """执行结束后分配序号并写入 run_end。"""
        async with self._lock:
            try:
                offset = await self._offsets.take()
            except Exception:  # noqa: BLE001
                self._log_failure("分配 run_end 序号失败")
                return
            await self._append(event, offset)

    async def flush(self) -> None:
        """立即写出尚在合并缓冲中的增量事件。"""
        async with self._lock:
            for ready in self._coalescer.drain():
                if not await self._write_live(ready):
                    break

    async def model_attempt_watermark(self) -> int:
        """以已分配的最大序号为界，保护等待预留事件写出的上一轮结果。"""
        async with self._lock:
            for ready in self._coalescer.drain():
                if not await self._write_live(ready):
                    break
            held_offset = max((offset for offset, _ in self._held), default=0)
            return max(self._state.last_offset, held_offset, max(self._slots, default=0))

    async def discard_model_attempt(self, watermark: int) -> None:
        await self.emit(RunEvent.model_attempt_discarded(self._turn_id, watermark))

    async def close(self) -> None:
        """刷出缓冲中的增量并停止计时器;之后的 emit 一律丢弃。幂等。

        先在锁内刷出再停计时器:计时器若正持锁写入,等它写完而不是从中打断。
        """
        async with self._lock:
            if not self._closed:
                for ready in self._coalescer.drain():
                    if not await self._write_live(ready):
                        break
                # 执行已结束:没写出的预留不会再写出(调用方漏了释放),放行排在它后面的事件。
                self._slots.clear()
                await self._release_held()
            self._closed = True
        if self._timer is not None:
            self._timer.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._timer
            self._timer = None

    def _arm_timer(self) -> None:
        if self._coalescer.deadline() is None or self._closed:
            return
        if self._timer is None or self._timer.done():
            self._timer = asyncio.create_task(self._flush_later())

    async def _flush_later(self) -> None:
        """缓冲尾巴到期后刷出,模型沉默时文本也不会滞留。"""
        while True:
            deadline = self._coalescer.deadline()
            if deadline is None:
                return
            delay = deadline - time.monotonic()
            if delay > 0:
                await asyncio.sleep(delay)
            async with self._lock:
                if self._closed:
                    return
                for ready in self._coalescer.flush_due():
                    if not await self._write_live(ready):
                        return

    async def _write_live(self, event: BusEvent) -> bool:
        """分配 offset 后写入。调用方须持有锁。"""
        try:
            offset = await self._offsets.take()
        except Exception:  # noqa: BLE001
            # 偶发分配失败只丢这一条事件,返回 True 让调用方继续写后续事件。
            self._log_failure("分配事件offset失败，本条事件已丢弃")
            return True
        await self._place(event, offset)
        return True

    async def _fill(self, event: BusEvent, offset: int) -> None:
        """写出预留过 offset 的事件。只认本总线预留、还没写出的 offset:别处带来的 sequence 写出会让事件流乱序。"""
        if offset not in self._slots:
            logger.error(
                "事件带的offset不是本次执行预留的，本条事件已丢弃",
                extra={"turn_id": self._turn_id, "offset": offset, "type": event.to_dict()["type"]},
            )
            return
        self._slots.discard(offset)
        await self._place(event, offset)
        await self._release_held()

    async def _place(self, event: BusEvent, offset: int) -> None:
        """offset 在某个未写出的预留之后就排队,否则立即写出。调用方须持有锁。"""
        if self._slots and offset > min(self._slots):
            self._held.append((offset, event))
            return
        await self._append(event, offset)

    async def _release_held(self) -> None:
        """按 offset 顺序写出不再被预留挡住的排队事件；已失租时丢弃（不再写入任何事件）。调用方须持有锁。"""
        floor = min(self._slots) if self._slots else None
        ready = sorted(
            (item for item in self._held if floor is None or item[0] < floor),
            key=lambda item: item[0],
        )
        if not ready:
            return
        self._held = [item for item in self._held if floor is not None and item[0] > floor]
        for offset, event in ready:
            await self._append(event, offset)

    async def _append(self, event: BusEvent, offset: int) -> None:
        event.sequence = offset
        data = json.dumps(event.to_dict(), ensure_ascii=False, default=str)
        # 折叠用反序列化后的副本,与订阅方从 Stream 读到的形状完全一致(UUID 等已转字符串)。
        payload = json.loads(data)
        # 内存 projection 先折叠:即使本次写入失败,后续 projection 也只会更完整。
        self._state = fold(self._state, payload)
        if event.type == MODEL_ATTEMPT_DISCARDED:
            # 固定在撤回位置的快照，在线订阅方可继续消费后续事件且无需协商新的 SSE 类型。
            payload["snapshot"] = snapshot_frame(self._turn_id, self._state)
            data = json.dumps(payload, ensure_ascii=False)
        # 关键事件或距上次快照满间隔时,随本条事件一并写入完整 projection。
        checkpoint = (
            payload["type"] in _CHECKPOINT_TYPES
            or offset - self._checkpoint_offset >= self._interval
        )
        if checkpoint:
            projection = json.dumps(self._state.to_dict(), ensure_ascii=False)
        else:
            projection = None
        try:
            await self._store.append(self._turn_id, data, projection)
        except Exception:  # noqa: BLE001
            # 数据库是最终事实来源:事件流写失败只影响实时展示,不中断执行。
            self._log_failure("写入run事件流失败，本条事件已丢弃")
            return
        if checkpoint:
            self._checkpoint_offset = offset

    def _log_failure(self, message: str) -> None:
        """记录写入失败:首次和此后每 _FAILURE_LOG_EVERY 次记一条带堆栈的日志。"""
        self._failures += 1
        if self._failures == 1 or self._failures % _FAILURE_LOG_EVERY == 0:
            logger.exception(
                message,
                extra={"turn_id": self._turn_id, "failure_count": self._failures},
            )
