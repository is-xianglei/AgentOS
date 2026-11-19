"""运行调度器：唤醒只是提示，每进程一个（docs/short-transaction-design.md §9）。

写脚本提交后把唤醒提示交给本进程的调度器（hint 只置位、不建任务）；调度器等提示或轮询超时，按本进程剩余额度
经不属于任何执行的网关认领待执行的运行（SKIP LOCKED，按创建先后），再逐个启动本地执行：queued 的 lead 回合
（准入、入队握手或终态脚本建出的，从头跑）、租约过期的 lead 回合（持有者崩溃、失联或进程关闭交还，按最后提交的
阶段续跑，§6.3），queued 与租约过期的队友激活。提示丢了只多一个轮询周期的延迟；任一进程都可能认领，事件流按
运行 ID 跟随，与执行在哪个进程无关。
"""

import asyncio
import logging
from collections.abc import Callable
from typing import Protocol

from core.wake import WakeHint
from harness.app.uow_port import DetachedUnitOfWork
from runtime.execution import local_execution_count, write_detached_run_end
from runtime.scripts.activation import claim_activations
from runtime.scripts.turn import claim_turns
from session.service import TurnClaim
from team.service import ActivationClaim

logger = logging.getLogger(__name__)


class RunStarter(Protocol):
    """调度器认领到运行之后启动本地执行；实现是 runtime/team.py 的 TeamRuntime（lead / Workflow 回合按会话分派）。"""

    async def launch_activation(self, claim: ActivationClaim) -> None: ...

    async def launch_turn(self, claim: TurnClaim) -> None: ...


class RunScheduler:
    """本进程的调度器：SchedulerHints 的实现，随 lifespan 启停。

    uow 是不属于任何执行的网关（认领不代表任何运行）；new_owner 为每次认领生成执行租约持有者；
    max_local 是本进程同时执行的运行上限，认领额度 = 上限 − 本进程执行中的数量（背压）。
    """

    def __init__(
        self,
        *,
        uow: DetachedUnitOfWork,
        new_owner: Callable[[], str],
        poll_seconds: float,
        max_local: int,
        lease_seconds: Callable[[], float],
        max_attempts: int,
    ) -> None:
        self._uow = uow
        self._new_owner = new_owner
        self._poll_seconds = poll_seconds
        self._max_local = max_local
        self._lease_seconds = lease_seconds
        self._max_attempts = max_attempts
        self._event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    def hint(self, wake: WakeHint) -> None:
        """只置位，不做 I/O、不建任务。"""
        self._event.set()

    def start(self, starter: RunStarter) -> None:
        if self._task is not None and not self._task.done():
            return
        self._task = asyncio.create_task(self._loop(starter), name="run-scheduler")

    async def stop(self) -> None:
        """先停认领：本地执行由执行包装层停止并交还租约，其他进程随即可以接手。"""
        task = self._task
        self._task = None
        if task is None:
            return
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    async def _loop(self, starter: RunStarter) -> None:
        while True:
            try:
                await asyncio.wait_for(self._event.wait(), self._poll_seconds)
            except TimeoutError:
                pass
            self._event.clear()
            try:
                await self.run_once(starter)
            except Exception:
                # 单轮失败只记日志，下一轮照常认领；数据库是事实来源，没有丢失的工作。
                logger.exception("调度器本轮认领失败，下一轮重试")

    async def run_once(self, starter: RunStarter) -> int:
        """一轮：认领并启动回合与激活，返回认领数。测试与诊断也直接调它。

        认领脚本就地收尾的运行（回合与激活尝试到上限、回合不可续跑或恢复中途失联）在这里补写 run_end；收尾建出了
        后继回合（有未消费输入）或给 lead 留了通知时置位提示，下一轮立即认领。
        """
        capacity = self._max_local - local_execution_count()
        if capacity <= 0:
            return 0
        turns = await self._uow.write(
            claim_turns,
            tuple(self._new_owner() for _ in range(capacity)),
            self._lease_seconds(),
            self._max_attempts,
        )
        for termination in turns.terminations:
            await write_detached_run_end(termination.turn_id, termination, cancelled=False)
            for wake in termination.wake:
                self.hint(wake)
        for turn in turns.claims:
            await starter.launch_turn(turn)
        capacity -= len(turns.claims)
        if capacity <= 0:
            return len(turns.claims)
        owners = tuple(self._new_owner() for _ in range(capacity))
        claimed = await self._uow.write(
            claim_activations, owners, self._lease_seconds(), self._max_attempts
        )
        for stopped in claimed.terminations:
            # 尝试到上限的激活已在认领脚本里收尾、为 run_end 分配了 offset：与 lead 回合一样补写 run_end。
            await write_detached_run_end(stopped.activation_id, stopped, cancelled=False)
        for wake in claimed.wake:
            # 尝试到上限的激活已收尾并给 lead 发了通知，入队握手建出的 lead 回合下一轮认领。
            self.hint(wake)
        for claim in claimed.claims:
            if claim.attempt > 1:
                logger.warning(
                    "续跑租约过期的队友激活",
                    extra={"activation_id": str(claim.activation_id), "attempt": claim.attempt},
                )
            await starter.launch_activation(claim)
        return len(turns.claims) + len(claimed.claims)
