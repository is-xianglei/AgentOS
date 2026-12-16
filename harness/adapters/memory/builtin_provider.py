"""内置记忆 Provider 负责回合召回、继承与提取。

回合终态事务内用保存点登记提取任务，提交后按配置就地执行或派发给 JetStream。
就地执行需要重试时交给同一个消费者，提取和整理任务的恢复由记忆域负责。
"""

import logging
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core import task_queue
from core.config import settings
from harness.adapters.models.factory import resolve_scenario_model
from harness.app.memory_port import MemoryProvider
from harness.app.ports import ModelResolver
from harness.domain.memory import MemoryRecall, MemoryWriteTicket, TurnRef
from memory.jobs.actions import MemoryJobRunner
from memory.jobs.service import EXTRACT_TOPIC, MemoryJobService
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
    """召回与继承各用一次数据库事务，提交后的提取任务分段提交。"""

    def __init__(self, models: ModelResolver) -> None:
        self.recall_runner = MemoryRecallRunner(models)
        self.models = models

    async def recall(
        self,
        db: AsyncSession,
        turn: TurnRef,
    ) -> MemoryRecall | None:
        """读取或冻结本轮的召回结果：目录进系统指令，正文进本轮用户消息前缀。"""
        memory = await self.recall_runner.get_or_create_context(
            db,
            turn.workspace_id,
            turn.user_id,
            turn.turn_id,
            session_id=turn.session_id,
        )
        return _recall(memory)

    async def inherited(self, db: AsyncSession, turn: TurnRef) -> MemoryRecall | None:
        """只读父回合已冻结的召回结果；父回合须属于同一租户和子代理所在的会话。"""
        memory = await self.recall_runner.get_frozen_context(
            db,
            turn.workspace_id,
            turn.user_id,
            turn.turn_id,
            session_id=turn.session_id,
        )
        return _recall(memory)

    async def on_turn_completed(self, db: AsyncSession, turn: TurnRef) -> MemoryWriteTicket | None:
        """按提取开关幂等登记提取任务；入队与回合终态同一事务，失败只回滚 SAVEPOINT。"""
        if not settings.memory_extraction_enabled:
            return None
        # Memory 是旁路子系统，入队失败不得回滚 Turn 完成与 Session 恢复。
        # 失败语句会让事务进入 aborted，故用 SAVEPOINT 隔离后回滚，
        # 保证终态操作随后的提交仍能写入主链路状态；本轮记忆则直接放弃。
        try:
            async with db.begin_nested():
                job = await MemoryJobService(db).enqueue_extract(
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
        """复用回合提交回调。优先就地提取，未启用或需重试时才派发给后台。"""
        try:
            job_id = UUID(ticket.ref)
        except (AttributeError, TypeError, ValueError):
            logger.exception("记忆提取回执无效，回合 ID=%s", ticket.turn.turn_id)
            return
        if settings.memory_extraction_inline:
            scope = (ticket.turn.workspace_id, ticket.turn.user_id)
            if None in scope:
                logger.error("就地执行记忆任务缺少可信作用域，任务 ID=%s", job_id)
                return
            logger.info("开始就地提取记忆，任务 ID=%s", job_id)
            try:
                runner = MemoryJobRunner(models=self.models, claim_scope=scope)
                if await runner.run_job(job_id, "extract") is None:
                    return
            except Exception:
                logger.exception("就地提取记忆失败，交给后台接管，任务 ID=%s", job_id)
        payload = {"job_id": str(job_id)}
        try:
            await task_queue.publish(EXTRACT_TOPIC, payload, f"{EXTRACT_TOPIC}:{job_id}")
        except task_queue.TaskQueueUnavailable:
            logger.exception("派发记忆提取失败，等待恢复，任务 ID=%s", job_id)
