"""会话沙箱的维护循环（docs/sandbox-design.md 9.1、10.5 节）：每进程一个，随 lifespan 启停。

- 看护后台命令：认领（SKIP LOCKED，租约）已转后台的、以及前台超过等待窗口加宽限仍没写终态的命令（发起它的执行
  已经不在了），轮询沙箱；仍在运行就写尾部、游标并续租，结束就经请求事务写终态，有接收方的置待通知并交出唤醒提示。
  轮询本身是数据面请求，也让平台不会把正在跑命令的沙箱当成空闲暂停（V9）。
- 执行销毁 outbox：会话删除、重置留下的销毁沙箱与删除快照，退避重试直到驱动确认（不存在也算确认）。
- 孤儿对账：驱动清单里带本部署标签、却不在存活行里的沙箱写进 outbox 销毁；存活行的沙箱清单里没有时，
  先 resume 核实，驱动确认不存在才转 lost。清单查询失败时本轮什么都不做：只有「明确不存在」才算证据。
"""

import asyncio
import logging
import time
from collections import defaultdict
from collections.abc import Callable

from database.engine import AsyncSessionLocal
from harness.app.sandbox import SessionSandboxes, command_outcome
from harness.domain.tool import WakeSink
from harness.domain.sandbox import (
    CommandState,
    OutputCursor,
    SandboxError,
    SandboxGone,
    SandboxRef,
)
from sandbox.schemas import CommandOutcome, LiveSandbox, SandboxRelease, WatchedCommand
from sandbox.service import (
    claim_command_watch,
    claim_sandbox_releases,
    complete_sandbox_release,
    finish_watched_command,
    mark_orphan_sandbox,
    mark_sandbox_lost,
    read_live_sandboxes,
    record_command_progress,
    retry_sandbox_release,
)

logger = logging.getLogger(__name__)

_WATCH_BATCH = 32
# 同时轮询的命令数上限，免得一个进程把驱动线程池占满。
_WATCH_CONCURRENCY = 8
_RELEASE_BATCH = 16
_RELEASE_LEASE_SECONDS = 120
_RELEASE_EVERY_SECONDS = 15
_RECONCILE_EVERY_SECONDS = 300
# outbox 重试的退避：30 秒起倍增，上限 1 小时。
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
    """每进程一个的沙箱维护循环；看护租约的持有者是本进程的一个固定标识。"""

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
        self._owner = owner()
        self._wake = wake
        self._poll_seconds = poll_seconds
        self._lease_seconds = lease_seconds
        self._task: asyncio.Task[None] | None = None
        self._next_release = 0.0
        self._next_reconcile = 0.0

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
        while True:
            try:
                await self.run_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("沙箱维护循环出错，下个周期重试")
            await asyncio.sleep(self._poll_seconds)

    async def run_once(self) -> None:
        """一个周期：看护命令；到点时再执行 outbox 与孤儿对账。"""
        await self.watch_once()
        now = time.monotonic()
        if now >= self._next_release:
            self._next_release = now + _RELEASE_EVERY_SECONDS
            await self.release_once()
        if now >= self._next_reconcile:
            self._next_reconcile = now + _RECONCILE_EVERY_SECONDS
            await self.reconcile_once()

    # ---- 看护 ----

    async def watch_once(self) -> int:
        """认领一批命令并逐个处理；返回认领到的条数。"""
        async with AsyncSessionLocal() as db:
            claimed = await claim_command_watch(
                db, self._owner, self._lease_seconds, _WATCH_BATCH
            )
            await db.commit()
        if not claimed:
            return 0
        by_sandbox: dict[int, list[WatchedCommand]] = defaultdict(list)
        for item in claimed:
            by_sandbox[item.binding.row_id].append(item)
        gate = asyncio.Semaphore(_WATCH_CONCURRENCY)

        async def watch(items: list[WatchedCommand]) -> None:
            async with gate:
                await self._watch_sandbox(items)

        await asyncio.gather(*(watch(items) for items in by_sandbox.values()))
        return len(claimed)

    async def _watch_sandbox(self, items: list[WatchedCommand]) -> None:
        binding = items[0].binding
        try:
            ref = await self._sandboxes.handle(binding)
        except SandboxGone:
            # handle 已把沙箱与其中运行中的命令标为 lost 并通知接收方。
            return
        except SandboxError:
            logger.warning(
                "沙箱暂时不可用，命令看护留到租约过期后重试，沙箱记录 ID=%s",
                binding.row_id,
                extra={"session_id": binding.session_id, "sandbox_row_id": binding.row_id},
            )
            return
        for item in items:
            try:
                await self._watch_command(ref, item)
            except SandboxError:
                logger.warning(
                    "轮询沙箱命令失败，留到租约过期后重试，命令 ID=%s",
                    item.command.command_id,
                    extra={"command_id": str(item.command.command_id)},
                )

    async def _watch_command(self, ref: SandboxRef, item: WatchedCommand) -> None:
        driver = self._sandboxes.driver()
        command_id = item.command.command_id
        status = await driver.inspect_command(ref, command_id)
        if status is None:
            # 账本里有、沙箱里没有：启动之前就崩溃了（launching），或沙箱被换过；都按丢失收尾并通知。
            async with AsyncSessionLocal() as db:
                await finish_watched_command(db, command_id, self._owner, _LOST_OUTCOME)
                await db.commit()
            return
        limit = self._sandboxes.config().output_limit_chars
        progress = await driver.poll_command(
            ref, command_id, OutputCursor(), max_bytes=limit * 4, tail=True
        )
        outcome = command_outcome(progress, limit)
        if progress.state.terminal:
            async with AsyncSessionLocal() as db:
                _, wakes = await finish_watched_command(
                    db, command_id, self._owner, outcome
                )
                await db.commit()
            self._wake(wakes)
            logger.info(
                "后台命令已结束，命令 ID=%s 状态=%s",
                command_id,
                progress.state.value,
                extra={"session_id": item.command.session_id, "command_id": str(command_id)},
            )
            return
        async with AsyncSessionLocal() as db:
            await record_command_progress(
                db, command_id, self._owner, outcome, self._lease_seconds
            )
            await db.commit()

    # ---- 销毁 outbox ----

    async def release_once(self) -> int:
        async with AsyncSessionLocal() as db:
            releases = await claim_sandbox_releases(
                db, _RELEASE_LEASE_SECONDS, _RELEASE_BATCH
            )
            await db.commit()
        for release in releases:
            await self._release(release)
        return len(releases)

    async def _release(self, release: SandboxRelease) -> None:
        driver = self._sandboxes.driver()
        try:
            if release.driver != driver.name:
                raise SandboxError(f"本进程的沙箱驱动是 {driver.name}，处理不了 {release.driver} 的记录")
            if release.kind == "destroy_sandbox":
                await driver.destroy(SandboxRef(release.driver, release.external_id))
            else:
                await driver.delete_snapshot(release.external_id)
        except SandboxError as exc:
            backoff = min(_BACKOFF_BASE_SECONDS * 2 ** max(release.attempts - 1, 0), _BACKOFF_MAX_SECONDS)
            logger.warning(
                "沙箱销毁未完成，%s 秒后重试，记录 ID=%s 动作=%s",
                backoff,
                release.release_id,
                release.kind,
                extra={"release_id": release.release_id, "error": exc.message},
            )
            async with AsyncSessionLocal() as db:
                await retry_sandbox_release(db, release.release_id, exc.message, backoff)
                await db.commit()
            return
        async with AsyncSessionLocal() as db:
            await complete_sandbox_release(db, release.release_id)
            await db.commit()

    # ---- 孤儿对账 ----

    async def reconcile_once(self) -> None:
        driver = self._sandboxes.driver()
        if not driver.capabilities.inventory:
            return
        tag = self._sandboxes.config().deployment_tag
        try:
            inventory = await driver.inventory({"agentos-deployment": tag})
        except SandboxError:
            logger.warning("沙箱清单查询失败，本轮不对账")
            return
        async with AsyncSessionLocal() as db:
            live = await read_live_sandboxes(db, driver.name)
        known = {row.external_id for row in live if row.external_id is not None}
        rows = {row.row_id: row for row in live}
        for item in inventory:
            if item.external_id in known or _creating_owner(rows, item.label("agentos-sandbox-row")):
                continue
            logger.warning(
                "发现孤儿沙箱，写入销毁 outbox，沙箱 ID=%s",
                item.external_id,
                extra={"external_id": item.external_id},
            )
            async with AsyncSessionLocal() as db:
                await mark_orphan_sandbox(db, driver.name, item.external_id)
                await db.commit()
        listed = {item.external_id for item in inventory}
        for row in live:
            if row.state == "active" and row.external_id is not None and row.external_id not in listed:
                await self._confirm_lost(row)

    async def _confirm_lost(self, row: LiveSandbox) -> None:
        """清单里没有的存活沙箱：resume 核实，驱动确认不存在才转 lost。"""
        assert row.external_id is not None
        driver = self._sandboxes.driver()
        try:
            await driver.resume(SandboxRef(driver.name, row.external_id))
        except SandboxGone:
            async with AsyncSessionLocal() as db:
                wakes = await mark_sandbox_lost(db, row.row_id, row.external_id)
                await db.commit()
            self._wake(wakes)
        except SandboxError:
            return


def _creating_owner(rows: dict[int, LiveSandbox], row_label: str | None) -> bool:
    """标签指向的行还在建、且没过期限：这台沙箱可能是建成了还没绑上的，不当孤儿。"""
    if row_label is None or not row_label.isdigit():
        return False
    row = rows.get(int(row_label))
    if row is None or row.state != "creating" or row.creation_deadline is None:
        return False
    return row.creation_deadline > row.clock
