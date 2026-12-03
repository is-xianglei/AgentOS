"""NATS JetStream 任务队列:数据集导入、迁移等后台任务的派发与消费(docs/data-integration-design.html)。

一个 stream(AGENTOS_NATS_STREAM,工作队列保留策略)覆盖 `{前缀}.>` 全部主题;本机 NATS 可能与
其他项目共用,stream 名与主题前缀都独立,不抢别人的消息。发布只在事务提交之后调用,带 Nats-Msg-Id
去重;未配置或发布失败抛 TaskQueueUnavailable,由接口转成 503。

消费者每个主题一个 durable pull 订阅,以后台任务运行(API 进程,或数据任务的独立执行进程):
处理函数正常返回即 ack(业务失败由处理函数自己落库),抛异常则 nak 并延迟重投;处理中每 20 秒报一次
in_progress 续期;同一主题最多并发 concurrency 条;连接断开时退避重连,不影响进程启动。
停止时取消拉取循环,在途处理最多等 25 秒再取消。
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from core.config import settings

logger = logging.getLogger(__name__)

_STREAM_MAX_AGE_SECONDS = 7 * 24 * 3600
_DUPLICATE_WINDOW_SECONDS = 10 * 60
# 导入大文件时单条消息可能处理数分钟;处理中也会定期报 in_progress 续期。
_ACK_WAIT_SECONDS = 600
_MAX_DELIVER = 10
_NAK_DELAY_SECONDS = 5
_RECONNECT_BACKOFF_MAX = 30
_HEARTBEAT_SECONDS = 20
_DRAIN_SECONDS = 25

type Handler = Callable[[dict[str, Any]], Awaitable[None]]


class TaskQueueUnavailable(RuntimeError):
    """任务队列未配置或不可用。"""


@dataclass(frozen=True)
class ConsumerSpec:
    """一个主题的消费者:name 是去掉前缀的主题名,durable 是持久消费者名,concurrency 是并发上限。"""

    name: str
    durable: str
    handler: Handler
    concurrency: int = 1


_nc: Any = None
_stream_ready = False
_connect_lock = asyncio.Lock()
_consumers: list[asyncio.Task[None]] = []


def task_queue_configured() -> bool:
    return bool(settings.nats_url)


def subject(name: str) -> str:
    return f"{settings.nats_subject_prefix}.{name}"


async def _connection() -> Any:
    """懒连接并确保 stream 存在;连接断开后下一次调用重建。"""
    global _nc, _stream_ready
    if not task_queue_configured():
        raise TaskQueueUnavailable("任务队列未配置（AGENTOS_NATS_URL）")
    async with _connect_lock:
        if _nc is None or _nc.is_closed:
            import nats

            _nc = await nats.connect(
                settings.nats_url,
                connect_timeout=3,
                max_reconnect_attempts=-1,
                reconnect_time_wait=2,
            )
            _stream_ready = False
        if not _stream_ready:
            await _ensure_stream(_nc.jetstream())
            _stream_ready = True
        return _nc


async def _ensure_stream(js: Any) -> None:
    """建 stream;已存在时只合并主题,保留策略不一致即拒绝派发,不静默改动持久性语义。"""
    from nats.js.api import RetentionPolicy, StreamConfig
    from nats.js.errors import NotFoundError

    wanted = f"{settings.nats_subject_prefix}.>"
    config = StreamConfig(
        name=settings.nats_stream,
        subjects=[wanted],
        retention=RetentionPolicy.WORK_QUEUE,
        max_age=_STREAM_MAX_AGE_SECONDS,
        duplicate_window=_DUPLICATE_WINDOW_SECONDS,
    )
    try:
        info = await js.stream_info(settings.nats_stream)
    except NotFoundError:
        await js.add_stream(config)
        return
    if info.config.retention != RetentionPolicy.WORK_QUEUE:
        raise TaskQueueUnavailable(
            f"stream {settings.nats_stream} 的保留策略不是工作队列，已停止派发"
        )
    existing = [str(item) for item in (info.config.subjects or [])]
    if wanted not in existing:
        config.subjects = sorted({*existing, wanted})
        await js.update_stream(config)


async def publish(name: str, payload: Mapping[str, Any], msg_id: str) -> None:
    """发布一条任务消息;只在写库事务提交之后调用。"""
    try:
        nc = await _connection()
        await nc.jetstream().publish(
            subject(name),
            json.dumps(dict(payload), ensure_ascii=False).encode("utf-8"),
            headers={"Nats-Msg-Id": msg_id},
            timeout=5,
        )
    except TaskQueueUnavailable:
        raise
    except Exception as exc:
        logger.warning("任务消息派发失败，主题=%s，异常=%s", name, type(exc).__name__, exc_info=exc)
        raise TaskQueueUnavailable(f"任务消息派发失败：{type(exc).__name__}") from exc


def message_id(name: str, key: str) -> str:
    return f"{name}:{key}:{time.time_ns()}"


async def _consume(spec: ConsumerSpec) -> None:
    from nats.errors import TimeoutError as NatsTimeoutError
    from nats.js.api import AckPolicy, ConsumerConfig

    backoff = 1
    limit = max(1, spec.concurrency)
    inflight: set[asyncio.Task[None]] = set()
    try:
        while True:
            try:
                nc = await _connection()
                sub = await nc.jetstream().pull_subscribe(
                    subject(spec.name),
                    durable=spec.durable,
                    stream=settings.nats_stream,
                    config=ConsumerConfig(
                        ack_policy=AckPolicy.EXPLICIT,
                        ack_wait=_ACK_WAIT_SECONDS,
                        max_deliver=_MAX_DELIVER,
                    ),
                )
                backoff = 1
                while True:
                    free = limit - len(inflight)
                    if free <= 0:
                        await asyncio.wait(inflight, return_when=asyncio.FIRST_COMPLETED)
                        continue
                    try:
                        messages = await sub.fetch(free, timeout=5)
                    except NatsTimeoutError:
                        continue
                    for message in messages:
                        task = asyncio.create_task(_handle(spec, message))
                        inflight.add(task)
                        task.add_done_callback(inflight.discard)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("任务消费者异常，%s 秒后重连，主题=%s", backoff, spec.name)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, _RECONNECT_BACKOFF_MAX)
    finally:
        if inflight:
            _, pending = await asyncio.wait(set(inflight), timeout=_DRAIN_SECONDS)
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)


async def _handle(spec: ConsumerSpec, message: Any) -> None:
    try:
        payload = json.loads(message.data.decode("utf-8"))
    except ValueError:
        logger.error("任务消息不是合法 JSON，已丢弃，主题=%s", spec.name)
        await message.ack()
        return
    beat = asyncio.create_task(_heartbeat(message))
    try:
        await spec.handler(payload)
    except asyncio.CancelledError:
        raise
    except Exception:
        logger.exception("任务处理失败，稍后重投，主题=%s", spec.name)
        await message.nak(delay=_NAK_DELAY_SECONDS)
        return
    finally:
        beat.cancel()
    await message.ack()


async def _heartbeat(message: Any) -> None:
    """处理时间可能超过 ack 等待时长:定期报 in_progress,避免被重投给别的消费者。"""
    while True:
        await asyncio.sleep(_HEARTBEAT_SECONDS)
        try:
            await message.in_progress()
        except Exception:
            logger.warning("任务消息续期失败", exc_info=True)


def start_consumers(specs: Sequence[ConsumerSpec]) -> None:
    """lifespan 启动时调用;未配置 NATS 时跳过,依赖它的接口返回 503。"""
    if _consumers:
        return
    if not task_queue_configured():
        logger.info("未配置 AGENTOS_NATS_URL，跳过任务消费者")
        return
    for spec in specs:
        _consumers.append(asyncio.create_task(_consume(spec), name=f"task-consumer:{spec.name}"))


async def stop_consumers() -> None:
    global _nc, _stream_ready
    tasks = list(_consumers)
    _consumers.clear()
    for task in tasks:
        task.cancel()
    for task in tasks:
        try:
            await task
        except asyncio.CancelledError:
            pass
    nc, _nc = _nc, None
    _stream_ready = False
    if nc is not None and not nc.is_closed:
        try:
            await nc.drain()
        except Exception:
            logger.warning("关闭 NATS 连接失败", exc_info=True)
