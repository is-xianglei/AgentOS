"""运行调度器：唤醒只是提示，每进程一个（docs/short-transaction-design.md §9）。

写脚本提交后把唤醒提示交给本进程的调度器（hint 只置位、不建任务）；调度器等提示或轮询超时，按本进程剩余额度
经不属于任何执行的网关认领待执行的运行（SKIP LOCKED，按创建先后），再逐个启动本地执行：租约过期的 lead 回合
（持有者崩溃或失联，按最后提交的阶段续跑），queued 与租约过期的队友激活。提示丢了只多一个轮询周期的延迟；
任一进程都可能认领，事件流按运行 ID 跟随，与执行在哪个进程无关。

第 6 步起认领租约过期的 lead 回合；新回合仍由准入直接启动、给 lead 的提示（LeadWake）仍转给现有的 wake_lead，
第 7 步准入改建 queued 回合、回合全部进入调度后删除这条转发。
"""

import asyncio
import logging
from collections.abc import Callable
from typing import Protocol

from core.wake import LeadWake, Wake
from harness.app.ports import LeadWaker
from harness.app.uow_port import DetachedUnitOfWork
from runtime.execution import local_execution_count, write_detached_run_end
from runtime.scripts.activation import claim_activations
from runtime.scripts.turn import claim_turns
from session.service import TurnClaim
from team.service import ActivationClaim

logger = logging.getLogger(__name__)


class RunStarter(Protocol):
    """调度器认领到运行之后启动本地执行；实现是 runtime/team.py 的 TeamRuntime。"""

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
        self._lead_sessions: set[int] = set()
        self._task: asyncio.Task[None] | None = None

    def hint(self, wake: Wake) -> None:
        """只置位，不做 I/O、不建任务；给 lead 的提示记下会话，下一轮转给 wake_lead。"""
        if isinstance(wake, LeadWake):
            self._lead_sessions.add(wake.session_id)
        self._event.set()

    def start(self, activations: RunStarter, leads: LeadWaker) -> None:
        if self._task is not None and not self._task.done():
            return
        self._task = asyncio.create_task(self._loop(activations, leads), name="run-scheduler")

    async def stop(self) -> None:
        """先停认领：本地执行由执行包装层停止并交还租约，其他进程随即可以接手。"""
        task = self._task
        self._task = None
        if task is None:
            return
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    async def _loop(self, activations: RunStarter, leads: LeadWaker) -> None:
        while True:
            try:
                await asyncio.wait_for(self._event.wait(), self._poll_seconds)
            except TimeoutError:
                pass
            self._event.clear()
            try:
                await self.run_once(activations, leads)
            except Exception:
                # 单轮失败只记日志，下一轮照常认领；数据库是事实来源，没有丢失的工作。
                logger.exception("调度器本轮认领失败，下一轮重试")

    async def run_once(self, activations: RunStarter, leads: LeadWaker) -> int:
        """一轮：转发 lead 提示，认领并启动续跑的回合与激活，返回认领数。测试与诊断也直接调它。"""
        lead_sessions = sorted(self._lead_sessions)
        self._lead_sessions.clear()
        for session_id in lead_sessions:
            await leads.wake_lead(session_id)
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
            # 尝试到上限的回合已在认领脚本里收尾：补写 run_end，订阅方据此结束。
            await write_detached_run_end(termination.turn_id, termination, cancelled=False)
        for turn in turns.claims:
            await activations.launch_turn(turn)
        capacity -= len(turns.claims)
        if capacity <= 0:
            return len(turns.claims)
        owners = tuple(self._new_owner() for _ in range(capacity))
        claimed = await self._uow.write(
            claim_activations, owners, self._lease_seconds(), self._max_attempts
        )
        for wake in claimed.lead_wakes:
            await leads.wake_lead(wake.session_id)
        for claim in claimed.claims:
            if claim.attempt > 1:
                logger.warning(
                    "续跑租约过期的队友激活",
                    extra={"activation_id": str(claim.activation_id), "attempt": claim.attempt},
                )
            await activations.launch_activation(claim)
        return len(turns.claims) + len(claimed.claims)
