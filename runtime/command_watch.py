"""JetStream 派发沙箱看护、销毁和快照清理。定时任务只恢复失联命令并核对驱动清单。"""

import asyncio
import logging
import re
from collections.abc import Callable
from typing import Any
from uuid import UUID

from pydantic import ValidationError

from core import task_queue
from core.config import settings
from database.engine import AsyncSessionLocal
from harness.app.sandbox import SessionSandboxes, command_outcome
from harness.domain.sandbox import (
    CommandState,
    OutputCursor,
    SandboxError,
    SandboxGone,
    SandboxRef,
)
from harness.domain.tool import WakeSink
from sandbox.schemas import CommandOutcome, LiveSandbox, SandboxCleanup, WatchedCommand
from sandbox.service import (
    RELEASE_TOPIC,
    WATCH_TOPIC,
    SandboxService,
    claim_command_watch,
    read_live_sandboxes,
    record_command_progress,
)
from sandbox.watch_service import finish_watched_command, mark_sandbox_lost
from session.models import TURN_ACTIVE_STATUSES
from session.service import SessionService

logger = logging.getLogger(__name__)

# 长命令可以并发等待，实际访问驱动时再限流。
_WATCH_CONCURRENCY = 32
_DRIVER_CONCURRENCY = 8
_RECOVERY_BATCH = 128
_RECONCILE_EVERY_SECONDS = 300
_BACKOFF_BASE_SECONDS = 30
_BACKOFF_MAX_SECONDS = 3600
_LOST_OUTCOME = CommandOutcome(
    state=CommandState.LOST,
    exit_code=None,
    stop_reason=None,
    stdout_tail="",
    stderr_tail="",
    omitted_bytes=0,
    cursor=OutputCursor(),
)


class SandboxMaintenance:
    """每条看护消息独立持有命令租约，进程内共享驱动并发上限。"""

    def __init__(
        self,
        *,
        sandboxes: SessionSandboxes,
        owner: Callable[[], str],
        wake: WakeSink,
        poll_seconds: float,
        lease_seconds: int,
    ) -> None:
        self._sandboxes = sandboxes
        self._owner = owner
        self._gate = asyncio.Semaphore(_DRIVER_CONCURRENCY)
        self._wake = wake
        self._poll_seconds = poll_seconds
        self._lease_seconds = lease_seconds
        self._task: asyncio.Task[None] | None = None

    def consumers(self) -> list[task_queue.ConsumerSpec]:
        return [
            task_queue.ConsumerSpec(
                name=WATCH_TOPIC,
                durable="agentos-sandbox-watch",
                handler=self.handle_watch,
                concurrency=_WATCH_CONCURRENCY,
                max_deliver=-1,
            ),
            task_queue.ConsumerSpec(
                name=RELEASE_TOPIC,
                durable="agentos-sandbox-release",
                handler=self.handle_release,
                max_deliver=-1,
            ),
        ]

    def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._task = asyncio.create_task(self._loop(), name="sandbox-maintenance")

    async def stop(self) -> None:
        """停止循环；认领到的命令随租约过期由其他进程接手。"""
        task = self._task
        self._task = None
        if task is None:
            return
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    async def _loop(self) -> None:
        loop = asyncio.get_running_loop()
        recover_at = reconcile_at = 0.0
        while True:
            now = loop.time()
            if now >= recover_at:
                interval = settings.task_recovery_interval_seconds
                recover_at = now + interval
                try:
                    async with AsyncSessionLocal() as db:
                        await SandboxService(db).recover_watches(interval, _RECOVERY_BATCH)
                        await db.commit()
                except Exception:
                    logger.exception("恢复沙箱命令看护失败")
            if now >= reconcile_at:
                reconcile_at = now + _RECONCILE_EVERY_SECONDS
                try:
                    await self.reconcile_once()
                except Exception:
                    logger.exception("沙箱清单对账失败")
            await asyncio.sleep(max(0, min(recover_at, reconcile_at) - loop.time()))

    async def handle_watch(self, payload: dict[str, Any]) -> None:
        try:
            command_id = UUID(payload["command_id"])
        except (KeyError, TypeError, ValueError, AttributeError):
            logger.error("看护消息缺少有效的命令 ID，已丢弃")
            return
        owner = self._owner()
        async with AsyncSessionLocal() as db:
            item = await claim_command_watch(db, command_id, owner, self._lease_seconds)
            await db.commit()
        if item is None:
            return
        if isinstance(item, (int, float)):
            raise task_queue.RetryTask(delay=item)
        binding = item.binding
        if binding.state != "active":
            raise task_queue.RetryTask(delay=self._lease_seconds)
        try:
            async with self._gate:
                ref = await self._resume_sandbox(binding.row_id, binding.ref())
            if ref is None:
                return
            # 消息保持在途，由队列续期。只轮询该命令的外部状态，写回时校验租约。
            while True:
                async with self._gate:
                    if not await self._watch_command(ref, item, owner):
                        return
                await asyncio.sleep(self._poll_seconds)
        except SandboxError as exc:
            logger.warning(
                "看护命令失败，租约到期后重试，命令 ID=%s",
                command_id,
                exc_info=True,
                extra={"command_id": str(command_id)},
            )
            raise task_queue.RetryTask(delay=self._lease_seconds) from exc

    async def _watch_command(self, ref: SandboxRef, item: WatchedCommand, owner: str) -> bool:
        driver = self._sandboxes.driver()
        command_id = item.command.command_id
        status = await driver.inspect_command(ref, command_id)
        if status is None:
            # 启动前进程退出或沙箱已被替换，账本里的命令按丢失处理。
            outcome = _LOST_OUTCOME
        else:
            limit = self._sandboxes.config().output_limit_chars
            progress = await driver.poll_command(
                ref, command_id, OutputCursor(), max_bytes=limit * 4, tail=True,
            )
            outcome = command_outcome(progress, limit)
        if not outcome.state.terminal:
            async with AsyncSessionLocal() as db:
                owned = await record_command_progress(
                    db, command_id, owner, outcome, self._lease_seconds,
                )
                await db.commit()
            return owned
        async with AsyncSessionLocal() as db:
            row, wakes = await finish_watched_command(db, command_id, owner, outcome)
            await db.commit()
        if row is not None:
            self._wake(wakes)
            logger.info(
                "后台命令已结束，命令 ID=%s 状态=%s",
                command_id,
                outcome.state.value,
                extra={"session_id": item.command.session_id, "command_id": str(command_id)},
            )
        return False

    async def handle_release(self, payload: dict[str, Any]) -> None:
        """驱动销毁接口幂等。未确认完成前交给 JetStream 延迟重投。"""
        try:
            task = SandboxCleanup.model_validate(payload)
        except ValidationError as exc:
            logger.error("沙箱回收消息格式错误，已丢弃", extra={"error_count": exc.error_count()})
            return
        # host 驱动将标识用作目录名，只接受创建时生成的十六进制 UUID。
        if task.driver == "host" and not re.fullmatch(r"[a-f0-9]{32}", task.external_id):
            logger.error("本机沙箱回收消息中的目录标识无效，已丢弃")
            return
        driver = self._sandboxes.driver()
        try:
            if task.driver != driver.name:
                raise SandboxError("沙箱回收任务与当前驱动不匹配")
            if task.kind == "destroy_sandbox":
                await driver.destroy(SandboxRef(task.driver, task.external_id))
            else:
                await driver.delete_snapshot(task.external_id)
        except SandboxGone:
            return
        except SandboxError as exc:
            attempt = task_queue.delivery_attempt()
            backoff = min(_BACKOFF_BASE_SECONDS * 2 ** min(attempt - 1, 7), _BACKOFF_MAX_SECONDS)
            logger.warning(
                "沙箱回收失败，%s 秒后重试，动作=%s",
                backoff,
                task.kind,
                exc_info=True,
                extra={"driver": task.driver, "external_id": task.external_id, "attempt": attempt},
            )
            raise task_queue.RetryTask(delay=backoff) from exc

    # ---- 孤儿对账 ----

    async def reconcile_once(self) -> None:
        driver = self._sandboxes.driver()
        if not driver.capabilities.inventory:
            return
        tag = self._sandboxes.config().deployment_tag
        try:
            inventory = await driver.inventory({"agentos-deployment": tag})
        except SandboxError:
            logger.warning("沙箱清单查询失败，本轮不对账", exc_info=True)
            return
        async with AsyncSessionLocal() as db:
            live = await read_live_sandboxes(db, driver.name)
            sessions = SessionService(db)
            verifying = set()
            for item in inventory:
                turn = item.label("agentos-verification-turn")
                if not turn or item.label("agentos-verification-deployment") != tag:
                    continue
                try:
                    turn_id = UUID(turn)
                except ValueError:
                    continue
                execution = await sessions.get_turn_execution(turn_id)
                # 恢复审批时，当前批次执行完才会从等待交互切回运行中。
                if execution is not None and execution.status in TURN_ACTIVE_STATUSES:
                    verifying.add(item.external_id)
        known = {row.external_id for row in live if row.external_id is not None}
        # 父回合结束后，进程退出或即时销毁失败留下的副本沿用孤儿回收队列。
        known.update(verifying)
        rows = {row.row_id: row for row in live}
        for item in inventory:
            row_label = item.label("agentos-sandbox-row")
            if item.external_id in known or _creating_owner(rows, row_label):
                continue
            logger.warning(
                "发现孤儿沙箱，派发销毁任务，沙箱 ID=%s",
                item.external_id,
                extra={"external_id": item.external_id},
            )
            task = SandboxCleanup(
                kind="destroy_sandbox", driver=driver.name, external_id=item.external_id,
            )
            await task_queue.publish(RELEASE_TOPIC, task.model_dump(), task.message_id)
        listed = {item.external_id for item in inventory}
        for row in live:
            if row.state != "active" or row.external_id is None or row.external_id in listed:
                continue
            try:
                await self._resume_sandbox(row.row_id, SandboxRef(driver.name, row.external_id))
            except SandboxError:
                logger.warning("对账时恢复沙箱失败，记录 ID=%s", row.row_id, exc_info=True)

    async def _resume_sandbox(self, row_id: UUID, ref: SandboxRef) -> SandboxRef | None:
        """看护和对账都在事务外恢复沙箱；仅在确认丢失时单独提交，再唤醒接收方。"""
        try:
            return await self._sandboxes.driver().resume(ref)
        except SandboxGone:
            async with AsyncSessionLocal() as db:
                wakes = await mark_sandbox_lost(db, row_id, ref.external_id)
                await db.commit()
            self._wake(wakes)
            return None


def _creating_owner(rows: dict[UUID, LiveSandbox], row_label: str | None) -> bool:
    """标签指向的行还在建、且没过期限：这台沙箱可能是建成了还没绑上的，不当孤儿。"""
    if row_label is None:
        return False
    try:
        row_id = UUID(row_label)
    except ValueError:
        return False
    row = rows.get(row_id)
    if row is None or row.state != "creating" or row.creation_deadline is None:
        return False
    return row.creation_deadline > row.clock
