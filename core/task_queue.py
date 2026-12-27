"""NATS JetStream 工作队列。全进程共享连接，按主题注册持久拉取消费者。

事务提交后等待 JetStream 发布确认。消费成功才确认，临时失败交由服务器延迟重投，
长任务用 in_progress 续期。关停时停止拉取，并限时等待在途处理结束。
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any

import nats
from nats.aio.msg import Msg
from nats.errors import NoRespondersError
from nats.errors import TimeoutError as NatsTimeoutError
from nats.js.api import AckPolicy, ConsumerConfig, Header, RetentionPolicy, StreamConfig
from nats.js.client import JetStreamContext
from nats.js.errors import NotFoundError

from core.config import settings
from core.errors import AgentException, safe_exception_info
from database.tasks import TaskRequest

logger = logging.getLogger(__name__)

_STREAM_MAX_AGE_SECONDS = 7 * 24 * 3600
_DUPLICATE_WINDOW_SECONDS = 10 * 60
# 导入大文件时单条消息可能处理数分钟，处理中也会定期报 in_progress 续期。
ACK_WAIT_SECONDS = 600
DEFAULT_MAX_DELIVER = 10
_NAK_DELAY_SECONDS = 5
_RECONNECT_BACKOFF_MAX = 30
_HEARTBEAT_SECONDS = 20
_DRAIN_SECONDS = 25
_STATUS_TIMEOUT_SECONDS = 2
_PROBE_TIMEOUT_SECONDS = 1

type Handler = Callable[[dict[str, Any]], Awaitable[None]]


class TaskQueueUnavailable(RuntimeError):
    """任务队列未配置或不可用。"""


class RetryTask(Exception):
    """业务记录尚未到期或正在被认领，由 JetStream 延迟重投。"""

    def __init__(self, delay: float) -> None:
        self.delay = delay
        super().__init__(f"任务将在 {delay} 秒后重试")


_attempt = ContextVar("task_delivery_attempt", default=1)


def delivery_attempt() -> int:
    """当前消息的投递次数，首次为 1。"""
    return _attempt.get()


@dataclass(frozen=True)
class ConsumerSpec:
    """一个主题的持久消费者，name 不含部署前缀，concurrency 限制进程内并发。"""

    name: str
    durable: str
    handler: Handler
    concurrency: int = 1
    max_deliver: int = DEFAULT_MAX_DELIVER


@dataclass(frozen=True)
class ConsumerStatus:
    """持久消费者的全局指标。未确认消息包含等待重投的任务，不能视作正在执行数。"""

    available: bool
    worker_alive: bool
    num_pending: int | None = None
    num_ack_pending: int | None = None
    num_redelivered: int | None = None
    num_waiting: int | None = None
    error: str | None = None


_nc: nats.NATS | None = None
_stream_ready = False
_connect_lock = asyncio.Lock()
_consumers: list[asyncio.Task[None]] = []


def task_queue_configured() -> bool:
    return bool(settings.nats_url)


def subject(name: str) -> str:
    return f"{settings.nats_subject_prefix}.{name}"


async def _connection(*, ensure_stream: bool = True) -> nats.NATS:
    """按需建立连接。只读监测不能创建或更新工作队列。"""
    global _nc, _stream_ready
    if not settings.nats_url:
        raise TaskQueueUnavailable("任务队列未配置（AGENTOS_NATS_URL）")
    async with _connect_lock:
        if _nc is None or _nc.is_closed:
            # SDK 的无限重连也覆盖首次建连，限制首次等待，避免派发请求一直占用连接锁。
            async with asyncio.timeout(5):
                _nc = await nats.connect(
                    settings.nats_url,
                    connect_timeout=3,
                    max_reconnect_attempts=-1,
                    reconnect_time_wait=2,
                )
            _stream_ready = False
        if ensure_stream and not _stream_ready:
            await _ensure_stream(_nc.jetstream())
            _stream_ready = True
        return _nc


def _probe_subject(name: str, durable: str) -> str:
    """探活使用独立首段，避免被任务流的部署前缀通配符持久化。"""
    return f"_AGENTOS_PROBE_{settings.nats_subject_prefix}.{settings.nats_stream}.{durable}.{name}"


async def consumer_status(name: str, durable: str) -> ConsumerStatus:
    """读取 JetStream 指标，并探测是否至少有一个进程正在消费该主题。"""
    if not task_queue_configured():
        return ConsumerStatus(False, False, error="任务队列未配置")
    try:
        async with asyncio.timeout(_STATUS_TIMEOUT_SECONDS):
            nc = await _connection(ensure_stream=False)
            if not nc.is_connected:
                return ConsumerStatus(False, False, error="任务队列连接中断")
            info = await nc.jetstream().consumer_info(settings.nats_stream, durable)
    except NotFoundError:
        return ConsumerStatus(False, False, error="未找到任务流或持久消费者")
    except TimeoutError:
        return ConsumerStatus(False, False, error="读取任务队列状态超时")
    except Exception as exc:
        logger.warning(
            "读取消费者状态失败，主题=%s", name, exc_info=safe_exception_info(exc)
        )
        return ConsumerStatus(False, False, error="读取任务队列状态失败")

    if info.config.filter_subject != subject(name):
        return ConsumerStatus(False, False, error="持久消费者的订阅主题不匹配")
    # 持久消费者会在进程退出后保留；工作槽占满时也可以没有等待拉取的请求。
    alive = False
    error = None
    try:
        probe = _probe_subject(name, durable)
        reply = await nc.request(probe, b"ping", timeout=_PROBE_TIMEOUT_SECONDS)
        alive = reply.data == b"pong"
        if not alive:
            error = "任务消费者探活响应无效"
    except NoRespondersError:
        error = "没有运行中的任务消费者"
    except TimeoutError:
        error = "任务消费者探活超时"
    except Exception as exc:
        logger.warning(
            "任务消费者探活失败，主题=%s", name, exc_info=safe_exception_info(exc)
        )
        error = "任务消费者探活失败"
    return ConsumerStatus(
        available=nc.is_connected and not info.paused,
        worker_alive=alive,
        num_pending=info.num_pending,
        num_ack_pending=info.num_ack_pending,
        num_redelivered=info.num_redelivered,
        num_waiting=info.num_waiting,
        error="持久消费者已暂停" if info.paused else error,
    )


async def _ensure_stream(js: JetStreamContext) -> None:
    """已有流只合并主题，保留策略不一致时拒绝派发。"""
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
        info.config.subjects = sorted({*existing, wanted})
        await js.update_stream(info.config)


async def publish(name: str, payload: Mapping[str, Any], msg_id: str) -> None:
    """等待 JetStream 确认，涉及写库时只在事务提交之后调用。"""
    try:
        nc = await _connection()
        await nc.jetstream().publish(
            subject(name),
            json.dumps(dict(payload), ensure_ascii=False).encode("utf-8"),
            headers={Header.MSG_ID.value: msg_id},
            timeout=5,
        )
    except TaskQueueUnavailable:
        raise
    except Exception as exc:
        logger.warning("任务消息派发失败，主题=%s，异常=%s", name, type(exc).__name__, exc_info=exc)
        raise TaskQueueUnavailable(f"任务消息派发失败：{type(exc).__name__}") from exc


async def dispatch_committed(requests: list[TaskRequest]) -> None:
    """按登记顺序派发，同一批中某条失败仍继续尝试其他任务。"""
    failed: TaskQueueUnavailable | None = None
    for request in requests:
        try:
            await publish(request.name, request.payload, request.msg_id)
        except TaskQueueUnavailable as exc:
            logger.exception(
                "业务已提交，任务派发未确认，主题=%s，消息ID=%s，允许自动恢复=%s",
                request.name,
                request.msg_id,
                request.recoverable,
            )
            if not request.recoverable:
                failed = exc
    if failed is not None:
        raise AgentException.message(
            "业务数据已保存，后台任务派发未确认，请检查任务状态",
            status_code=503,
            error_code="task_queue_unavailable",
        ) from failed


async def _consume(spec: ConsumerSpec) -> None:
    backoff = 1
    limit = max(1, spec.concurrency)
    inflight: set[asyncio.Task[None]] = set()
    ready = False

    async def answer_probe(message: Msg) -> None:
        if not ready or not nc.is_connected:
            return
        if message.data == b"ping" and message.reply.startswith("_INBOX."):
            await nc.publish(message.reply, b"pong")

    def finished(task: asyncio.Task[None]) -> None:
        inflight.discard(task)
        if not task.cancelled() and (error := task.exception()) is not None:
            # ACK/NAK 发送失败时不能假设服务端已收到，让原消息按确认时限重投。
            logger.error("任务消息处理或确认异常，主题=%s", spec.name, exc_info=error)

    try:
        while True:
            sub = None
            probe = None
            try:
                nc = await _connection()
                sub = await nc.jetstream().pull_subscribe(
                    subject(spec.name),
                    durable=spec.durable,
                    stream=settings.nats_stream,
                    config=ConsumerConfig(
                        ack_policy=AckPolicy.EXPLICIT,
                        ack_wait=ACK_WAIT_SECONDS,
                        max_deliver=spec.max_deliver,
                    ),
                )
                # 拉取订阅就绪后才应答。探活权限或订阅异常不得阻塞实际消费。
                try:
                    monitor = _probe_subject(spec.name, spec.durable)
                    probe = await nc.subscribe(monitor, cb=answer_probe)
                    ready = True
                except Exception as exc:
                    logger.warning(
                        "订阅任务探活失败，主题=%s", spec.name, exc_info=safe_exception_info(exc)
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
                        task.add_done_callback(finished)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("任务消费者异常，%s 秒后重连，主题=%s", backoff, spec.name)
            finally:
                ready = False
                if probe is not None:
                    try:
                        await probe.unsubscribe()
                    except Exception:
                        logger.warning("取消任务探活订阅失败，主题=%s", spec.name, exc_info=True)
                if sub is not None:
                    try:
                        await sub.unsubscribe()
                    except Exception:
                        logger.warning("取消拉取订阅失败，主题=%s", spec.name, exc_info=True)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, _RECONNECT_BACKOFF_MAX)
    finally:
        if inflight:
            _, pending = await asyncio.wait(set(inflight), timeout=_DRAIN_SECONDS)
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)


async def _handle(spec: ConsumerSpec, message: Msg) -> None:
    try:
        payload = json.loads(message.data)
        if not isinstance(payload, dict):
            raise TypeError("任务消息必须是对象")
    except (ValueError, TypeError) as exc:
        logger.error("任务消息无效，主题=%s，异常=%s", spec.name, type(exc).__name__)
        await message.term()
        return
    attempt = message.metadata.num_delivered
    token = _attempt.set(attempt)
    beat = asyncio.create_task(_heartbeat(message))
    try:
        await spec.handler(payload)
    except RetryTask as exc:
        delay = exc.delay
    except Exception:
        logger.exception("任务处理失败，主题=%s，投递次数=%s", spec.name, attempt)
        delay = _NAK_DELAY_SECONDS
    else:
        await message.ack()
        return
    finally:
        _attempt.reset(token)
        beat.cancel()
        await asyncio.gather(beat, return_exceptions=True)
    if spec.max_deliver > 0 and attempt >= spec.max_deliver:
        logger.error(
            "任务已达投递上限，主题=%s，流序号=%s，需检查并重放",
            spec.name,
            message.metadata.sequence.stream,
        )
    await message.nak(delay=delay)


async def _heartbeat(message: Msg) -> None:
    """长任务定期报 in_progress，避免处理中途重投给别的消费者。"""
    while True:
        await asyncio.sleep(_HEARTBEAT_SECONDS)
        try:
            await message.in_progress()
        except Exception:
            logger.warning("任务消息续期失败", exc_info=True)


def start_consumers(specs: Sequence[ConsumerSpec]) -> None:
    """在进程启动时统一注册消费者。"""
    if _consumers:
        return
    if not task_queue_configured():
        logger.error("未配置 AGENTOS_NATS_URL，无法派发或消费后台任务")
        return
    for spec in specs:
        _consumers.append(asyncio.create_task(_consume(spec), name=f"task-consumer:{spec.name}"))


async def stop_consumers() -> None:
    """停止拉取并等待在途任务，后台调度器完全退出前仍允许发布。"""
    tasks = list(_consumers)
    _consumers.clear()
    for task in tasks:
        task.cancel()
    for task in tasks:
        try:
            await task
        except asyncio.CancelledError:
            pass


async def close_connection() -> None:
    """所有生产者停止后再排空并关闭共享连接。"""
    global _nc, _stream_ready
    nc, _nc = _nc, None
    _stream_ready = False
    if nc is not None and not nc.is_closed:
        try:
            await nc.drain()
        except Exception:
            logger.warning("关闭 NATS 连接失败", exc_info=True)
            await nc.close()
