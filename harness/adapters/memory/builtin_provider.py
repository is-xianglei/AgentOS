"""内置记忆 Provider：把应用层的记忆端口接到 memory 域的召回与提取任务上。

召回包装 MemoryRecallRunner（按回合冻结召回结果，子代理只读继承），事务脚本经本执行的工作单元网关执行；
回合写入在回合终态脚本的事务里同步登记提取任务（MemoryJobService，SAVEPOINT 隔离失败），提交后就地执行
（MemoryJobRunner，逐段经不属于任何执行的网关提交）。memory 域内部的 Worker、Dream、保留清理与管理接口属于内置实现自己的功能，不经过这里；
提交后只负责唤醒本进程的 Memory Worker（随 lifespan 启动），不管理它的生命周期。
"""

import asyncio
import logging
from uuid import UUID

from sqlalchemy.orm import Session

from core.config import settings
from harness.adapters.models.factory import resolve_scenario_model
from harness.app.memory_port import MemoryProvider
from harness.app.ports import ModelResolver
from harness.app.uow_port import DetachedUnitOfWork, RunFence, UnitOfWork
from harness.domain.memory import MemoryRecall, MemoryWriteTicket, TurnRef
from memory.jobs.actions import MemoryJobRunner, wake_memory_worker
from memory.jobs.service import MemoryJobService
from memory.recall.actions import MemoryRecallRunner
from memory.recall.service import FrozenMemory

logger = logging.getLogger(__name__)


def _recall(memory: FrozenMemory | None) -> MemoryRecall | None:
    if memory is None:
        return None
    return MemoryRecall(
        instruction=memory.rendered_catalog, message_prefix=memory.rendered_memories
    )


class BuiltinMemoryProvider(MemoryProvider):
    """内置记忆实现：召回与继承经本执行的工作单元网关，选择器端点经 models 解析；提交后就地执行的提取任务
    经 jobs（不属于任何执行的网关）逐段提交。"""

    def __init__(self, uow: UnitOfWork, jobs: DetachedUnitOfWork, models: ModelResolver) -> None:
        self.recall_runner = MemoryRecallRunner(uow, models)
        self.jobs = jobs
        self.models = models

    async def recall(self, turn: TurnRef, fence: RunFence) -> MemoryRecall | None:
        """读取或冻结本轮的召回结果：目录进系统指令，正文进本轮用户消息前缀。"""
        memory = await self.recall_runner.get_or_create_context(
            turn.workspace_id,
            turn.user_id,
            turn.turn_id,
            session_id=turn.session_id,
            fence=fence,
        )
        return _recall(memory)

    async def inherited(self, turn: TurnRef) -> MemoryRecall | None:
        """只读父回合已冻结的召回结果；父回合须属于同一租户和子代理所在的会话。"""
        memory = await self.recall_runner.get_frozen_context(
            turn.workspace_id,
            turn.user_id,
            turn.turn_id,
            session_id=turn.session_id,
        )
        return _recall(memory)

    def on_turn_completed(self, db: Session, turn: TurnRef) -> MemoryWriteTicket | None:
        """按提取开关幂等登记提取任务；入队与回合终态同一事务，失败只回滚 SAVEPOINT。"""
        if not settings.memory_extraction_enabled:
            return None
        # Memory 是旁路子系统，入队失败不得回滚 Turn 完成与 Session 恢复。
        # 失败语句会让事务进入 aborted，故用 SAVEPOINT 隔离后回滚，
        # 保证终态脚本随后的提交仍能写入主链路状态；本轮记忆则直接放弃。
        try:
            with db.begin_nested():
                job = MemoryJobService(db).enqueue_extract(
                    turn.session_id,
                    turn.turn_id,
                    env_model=resolve_scenario_model,
                )
        except Exception:
            logger.exception(
                "创建Memory提取任务失败，本轮不提取记忆",
                extra={"session_id": str(turn.session_id), "turn_id": str(turn.turn_id)},
            )
            return None
        logger.info(
            "Memory提取任务已入队",
            extra={
                "session_id": str(turn.session_id),
                "turn_id": str(turn.turn_id),
                "job_id": str(job.id),
                "mode": (job.payload or {}).get("mode"),
            },
        )
        return MemoryWriteTicket(turn=turn, ref=str(job.id))

    async def after_commit(self, ticket: MemoryWriteTicket) -> None:
        """回合终态提交后就地执行提取；失败时由持久 Job 和 Memory Worker 接管。

        无论是否就地执行都唤醒本进程的 Worker：未就地执行的提取、就地执行顺带入队的 Dream
        都要靠它认领，唤醒后不必等轮询间隔。
        """
        try:
            if settings.memory_extraction_inline:
                await self._extract_inline(ticket)
        finally:
            wake_memory_worker()

    async def _extract_inline(self, ticket: MemoryWriteTicket) -> None:
        job_id = UUID(ticket.ref)
        logger.info(
            "开始就地执行Memory提取任务",
            extra={"job_id": str(job_id)},
        )
        try:
            # 就地执行只认领本回合所属用户的 Job；每段经不属于任何执行的网关提交。
            scope = (ticket.turn.workspace_id, ticket.turn.user_id)
            if None in scope:
                raise RuntimeError("就地执行Memory任务缺少可信作用域")
            runner = MemoryJobRunner(uow=self.jobs, models=self.models, claim_scope=scope)
            await runner.run_once(job_id=job_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception(
                "就地执行Memory提取任务失败，等待Memory Worker接管",
                extra={"job_id": str(job_id)},
            )
