"""记忆任务的入队、整理门控、消息补发、认领、收尾和失败记录。

由调用方提交事务，模型解析与调用在 memory/jobs/actions.py 中执行。
"""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from uuid import UUID

from sqlalchemy import func
from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from core.errors import AgentException
from database.tasks import defer_task
from memory.jobs.dream import (
    DreamApplyResult,
    DreamModelRef,
    MemoryDreamFailure,
    MemoryDreamResult,
    MemoryDreamService,
    PreparedDream,
)
from memory.jobs.extraction import (
    ExtractionSource,
    MemoryApplyResult,
    MemoryExtractionFailure,
    MemoryExtractionResult,
    MemoryExtractionService,
)
from memory.jobs.repository import MemoryJobRepository
from memory.jobs.retention import MemoryRetentionResult, MemoryRetentionService
from memory.models import MemoryJobRecord
from memory.repository import MemoryRepository
from memory.rollout_service import MemoryRolloutService
from session.service import SessionService

EXTRACT_TOPIC = "memory.extract"
DREAM_TOPIC = "memory.dream"

# 第 N 次失败后等待 _RETRY_DELAYS_SECONDS[N-1] 秒再重试，超出部分沿用最后一档。
_RETRY_DELAYS_SECONDS = (5, 30, 120, 600, 1800)

# 按场景解析 .env 端点的模型名（动作层传入 harness.adapters.models.factory.resolve_scenario_model）。
# 数据层不导入模型适配器，工作区没有配置模型服务时才调用；解析不出时它抛中文 AgentException。
EnvModel = Callable[[str], str]


class MemoryJobService:
    """在业务事务中可靠创建 Memory Job，并承载 Runner 各段数据库事务里的数据读写。"""

    def __init__(self, db: AsyncSession):
        self.db = db
        self.job_repo = MemoryJobRepository(db)
        self.memory_repo = MemoryRepository(db)

    async def enqueue_extract(
        self,
        session_id: UUID,
        turn_id: UUID,
        *,
        env_model: EnvModel,
    ) -> MemoryJobRecord:
        """为真正完成的 Turn 幂等入队一次提取任务。

        会话与轮次经会话域按 ID 读取，须在提交回合终态的同一事务里调用，才能读到已完成的轮次。
        """
        sessions = SessionService(self.db)
        session = await sessions.get_required(session_id)
        turn = await sessions.get_turn_required(turn_id)
        if (
            turn.status != "completed"
            or turn.completed_message_id is None
            or turn.session_id != session.id
            or session.user_id != turn.user_id
            or session.workspace_id != turn.workspace_id
        ):
            # Memory 是可降级旁路，业务校验失败必须用 AgentException，避免打断主对话事务。
            raise AgentException.message(
                "只有归属一致且已完成的交互轮次才能创建提取Job",
                {
                    "session_id": session.id,
                    "turn_id": str(turn.id),
                    "turn_status": turn.status,
                },
            )

        space = await self.memory_repo.get_or_create_space_for_update(
            turn.workspace_id,
            turn.user_id,
        )
        prompt_version = settings.memory_extractor_prompt_version
        mode = MemoryRolloutService.extraction_mode()
        idempotency_key = f"extract:{session.id}:{turn.id}:{prompt_version}"
        if mode == "shadow":
            # 有意偏离文档 §9.1 的幂等键格式：shadow Job 只记录对比摘要、不写 Memory 数据，
            # 追加后缀使灰度切换窗口内同一 Turn 的 active 提取不被 shadow 记录挡住而丢失。
            idempotency_key = f"{idempotency_key}:shadow"

        # 入队即冻结实际生效的模型:工作区配置了模型服务时用其模型并记下 provider,
        # 否则回落到 .env 的场景模型。解析不出会抛中文 AgentException,
        # 由调用方的 SAVEPOINT 隔离,不影响主链路。
        from model_service.service import ModelService

        provider = await ModelService(self.db).select_provider(
            turn.workspace_id,
            turn.user_id,
            scenario="memory_extractor",
        )
        payload: dict[str, str] = {"mode": mode}
        if provider is not None:
            model = provider.model_name
            payload["model_provider_id"] = str(provider.provider_id)
        else:
            model = env_model("memory_extractor")
        return await self.job_repo.enqueue_extract(
            space_id=space.id,
            session_id=session.id,
            turn_id=turn.id,
            idempotency_key=idempotency_key,
            max_attempts=settings.memory_job_max_attempts,
            model=model,
            prompt_version=prompt_version,
            base_catalog_version=space.catalog_version,
            payload=payload,
        )

    async def record_extract_success_and_maybe_enqueue_dream(
        self,
        job: MemoryJobRecord,
        *,
        completed_at: datetime,
        env_model: EnvModel,
    ) -> MemoryJobRecord | None:
        """按不同 Session 计数，并在同一事务内执行 Dream 五项门控。"""
        if job.job_type != "extract" or job.session_id is None:
            raise RuntimeError("只有来源完整的提取Job才能推进Dream门控")

        space = await self.memory_repo.get_space_for_worker(job.space_id, for_update=True)
        if space is None:
            raise RuntimeError("提取Job所属Memory空间不存在")
        # 计数单位是「会话」：同一会话在上次 Dream 之后已有成功提取时不重复计数。
        # 本 Job 尚未标记成功，不会被这次查询统计到。
        since = space.last_dream_at or datetime.min.replace(tzinfo=UTC)
        already_counted = await self.job_repo.has_succeeded_extract_for_session_since(
            space.id,
            job.session_id,
            since,
        )
        if not already_counted:
            await self.memory_repo.increment_sessions_since_dream(
                space.workspace_id,
                space.user_id,
                space.id,
            )

        if not settings.memory_dream_enabled:
            return None
        if not MemoryRolloutService.dream_enabled(space.user_id):
            return None
        active_count = await self.memory_repo.count_active_items(
            space.workspace_id,
            space.user_id,
            space.id,
        )
        if active_count < settings.memory_dream_min_items:
            return None
        if space.sessions_since_dream < settings.memory_dream_min_sessions:
            return None
        if (
            space.last_dream_at is not None
            and (completed_at - space.last_dream_at).total_seconds()
            < settings.memory_dream_interval_seconds
        ):
            return None
        if (
            space.last_scan_at is not None
            and (completed_at - space.last_scan_at).total_seconds()
            < settings.memory_dream_scan_interval_seconds
        ):
            return None

        # 门控全部通过即记为一次扫描，即使下面因已有 Dream 而不入队，
        # 也要按扫描间隔节流，避免每次提取成功都重复检查。
        await self.memory_repo.mark_dream_scan(
            space.workspace_id,
            space.user_id,
            space,
            scanned_at=completed_at,
        )
        if await self.job_repo.has_live_dream(space.id):
            return None

        # 幂等键带上扫描时间窗编号，同一窗口内的重复触发只会入队一次。
        scan_window_seconds = max(settings.memory_dream_scan_interval_seconds, 1)
        scan_window = int(completed_at.timestamp()) // scan_window_seconds
        prompt_version = settings.memory_dream_prompt_version
        idempotency_key = f"dream:{space.id}:{space.catalog_version}:{prompt_version}:{scan_window}"

        # Dream 直接按自身场景解析,不再继承 Extractor 的模型配置。
        from model_service.service import ModelService

        provider = await ModelService(self.db).select_provider(
            space.workspace_id,
            space.user_id,
            scenario="memory_dream",
        )
        payload: dict[str, str] = {}
        if provider is not None:
            model = provider.model_name
            payload["model_provider_id"] = str(provider.provider_id)
        else:
            model = env_model("memory_dream")
        dream = await self.job_repo.enqueue_dream(
            space_id=space.id,
            idempotency_key=idempotency_key,
            max_attempts=settings.memory_job_max_attempts,
            model=model,
            prompt_version=prompt_version,
            base_catalog_version=space.catalog_version,
            payload=payload,
        )
        task = {"job_id": str(dream.id)}
        defer_task(self.db, DREAM_TOPIC, task, f"{DREAM_TOPIC}:{dream.id}", recoverable=True)
        return dream

    # ----- MemoryJobRunner 各段数据库事务的数据部分（提交与回滚在 memory/jobs/actions.py） -----

    async def recover_jobs(self, interval: int) -> None:
        """仅补发长时间未启动或已失租的任务。多个进程在同一周期使用相同消息 ID。"""
        period = int(datetime.now(UTC).timestamp()) // interval
        scenarios = []
        if settings.memory_extraction_enabled:
            scenarios.append(("extract", EXTRACT_TOPIC))
        if settings.memory_dream_enabled:
            scenarios.append(("dream", DREAM_TOPIC))
        for job_type, topic in scenarios:
            job_ids = await self.job_repo.due_job_ids(
                job_type, timedelta(seconds=interval), settings.memory_job_claim_batch_size
            )
            for job_id in job_ids:
                task = {"job_id": str(job_id)}
                msg_id = f"{topic}:{job_id}:recover:{period}"
                defer_task(self.db, topic, task, msg_id, recoverable=True)

    async def claim(
        self,
        job_id: UUID,
        job_type: str,
        worker_id: str,
        scope: tuple[UUID, UUID] | None,
    ) -> bool:
        """按任务类型确定租约时长，提交认领之后才允许进入模型调用阶段。"""
        lease_seconds = settings.memory_job_lease_seconds
        if job_type == "dream":
            lease_seconds = settings.memory_dream_lease_seconds
        return await self.job_repo.claim_job(
            job_id, job_type, worker_id=worker_id, lease_seconds=lease_seconds, scope=scope
        )

    async def retry_delay(
        self, job_id: UUID, job_type: str, scope: tuple[UUID, UUID] | None
    ) -> float | None:
        """查询未完成任务的下一次可认领时间，已处理或不属于此消息的任务无需重投。"""
        if scope is None:
            job = await self.job_repo.get_by_id(job_id)
        else:
            job = await self.job_repo.get_by_id_for_scope(*scope, job_id)
        if job is None or job.job_type != job_type:
            return None
        if job.status not in ("pending", "retry", "running"):
            return None
        next_attempt = job.available_at
        if job.lease_until is not None:
            next_attempt = max(next_attempt, job.lease_until)
        return max(1.0, (next_attempt - datetime.now(UTC)).total_seconds())

    async def release_worker_leases(self, worker_id: str) -> int:
        """把 worker_id 认领中的 Job 交还队列，返回交还数量。"""
        return await self.job_repo.release_worker_leases(worker_id)

    async def finish_extraction(
        self,
        job_id: UUID,
        worker_id: str,
        result: MemoryExtractionResult,
        *,
        mode: str,
        env_model: EnvModel,
    ) -> MemoryApplyResult:
        """应用提取结果、推进 Dream 门控并标记成功，三者在调用方的同一事务内。"""
        # 影子模式只记录候选数量供灰度对比，不写任何 Memory 数据。
        if mode == "shadow":
            job = await self.job_repo.require_owned_lease(job_id, worker_id)
            if (job.payload or {}).get("mode") != "shadow":
                raise MemoryExtractionFailure(
                    "mode_changed",
                    "影子提取模式与Job冻结配置不一致",
                    retryable=False,
                )
            applied = MemoryApplyResult(
                created_ids=(),
                updated_ids=(),
                unchanged_ids=(),
                rejected_count=0,
                catalog_version=job.base_catalog_version,
                mode="shadow",
            )
            job.payload = {
                **(job.payload or {}),
                "result": {
                    "candidate_count": len(result.memories),
                    "catalog_version": job.base_catalog_version,
                },
            }
            await self.job_repo.mark_succeeded(job, worker_id)
            return applied

        applied = await MemoryExtractionService(self.db).apply(job_id, worker_id, result)
        job = await self.job_repo.require_owned_lease(job_id, worker_id)
        if (job.payload or {}).get("mode", "active") != mode:
            raise MemoryExtractionFailure(
                "mode_changed",
                "提取模式在模型执行期间发生变化",
                retryable=False,
            )
        job.payload = {**(job.payload or {}), "result": applied.to_payload()}
        completed_at = datetime.now(UTC)
        await self.record_extract_success_and_maybe_enqueue_dream(
            job,
            completed_at=completed_at,
            env_model=env_model,
        )
        await self.job_repo.mark_succeeded(
            job,
            worker_id,
            finished_at=completed_at,
        )
        return applied

    async def finish_dream(
        self,
        job_id: UUID,
        worker_id: str,
        prepared: PreparedDream,
        result: MemoryDreamResult,
    ) -> DreamApplyResult:
        """应用 Dream 操作集并标记成功，两者在调用方的同一事务内。"""
        applied = await MemoryDreamService(self.db).apply(
            job_id,
            worker_id,
            prepared,
            result,
        )
        job = await self.job_repo.require_owned_lease(job_id, worker_id)
        job.payload = {**(job.payload or {}), "result": applied.to_payload()}
        await self.job_repo.mark_succeeded(job, worker_id)
        return applied

    async def record_failure(
        self,
        job_id: UUID,
        worker_id: str,
        failure: MemoryExtractionFailure | MemoryDreamFailure,
    ) -> None:
        """按失败语义记录 Job：可重试的按退避时间重新排队，否则进入终态。"""
        job = await self.job_repo.require_owned_lease(job_id, worker_id)
        # attempts 在认领时已加一，第 1 次失败对应第一档退避。
        delay_index = min(max(job.attempts - 1, 0), len(_RETRY_DELAYS_SECONDS) - 1)
        # 重试退避基于 DB 时钟，与认领条件的 func.now() 使用同一时间源。
        retry_at = func.now() + timedelta(seconds=_RETRY_DELAYS_SECONDS[delay_index])
        # 截断到列宽 String(64) / String(1000)。
        await self.job_repo.mark_failed(
            job,
            worker_id,
            retryable=failure.retryable,
            available_at=retry_at,
            error_code=failure.code[:64],
            error_message=str(failure)[:1000],
        )


# ---------- 数据库操作：Memory Worker 与就地执行经不属于任何执行的事务逐段提交 ----------
# 每段一个数据库事务：认领、读取来源、冻结 Dream 快照、应用结果、记录失败、交还租约与保留清理；模型端点的解析与模型调用
# 都在脚本之外。Job 租约由认领写入，之后每段都在锁内或读时校验租约仍属本 Worker。


async def release_worker_leases(db: AsyncSession, worker_id: str) -> int:
    """把本 Worker 认领中的 Job 交还队列（Worker 关闭时），返回交还数量。"""
    return await MemoryJobService(db).release_worker_leases(worker_id)


async def load_extraction_source(
    db: AsyncSession,
    job_id: UUID,
    worker_id: str,
) -> ExtractionSource:
    """读取操作：提取来源（租约只读校验），模型端点由动作层在事务之外按 Job 冻结的模型解析。"""
    return await MemoryExtractionService(db).load_source(job_id, worker_id)


async def read_dream_model(db: AsyncSession, job_id: UUID, worker_id: str) -> DreamModelRef:
    """读取操作：Dream 的预检（租约、Job、输入上限）与解析模型端点要的值。"""
    return await MemoryDreamService(db).model_ref(job_id, worker_id)


async def freeze_dream(db: AsyncSession, job_id: UUID, worker_id: str, model: str) -> PreparedDream:
    """锁住 Job 校验租约，重读来源并冻结 Catalog 版本与 Revision 集合（模型端点已在事务之外解析）。"""
    return await MemoryDreamService(db).freeze(job_id, worker_id, model=model)


async def finish_extraction(
    db: AsyncSession,
    job_id: UUID,
    worker_id: str,
    result: MemoryExtractionResult,
    mode: str,
    env_model: EnvModel,
) -> MemoryApplyResult:
    """应用提取结果、推进 Dream 门控并标记成功，一次提交。"""
    return await MemoryJobService(db).finish_extraction(
        job_id, worker_id, result, mode=mode, env_model=env_model
    )


async def finish_dream(
    db: AsyncSession,
    job_id: UUID,
    worker_id: str,
    prepared: PreparedDream,
    result: MemoryDreamResult,
) -> DreamApplyResult:
    """应用 Dream 操作集并标记成功，一次提交。"""
    return await MemoryJobService(db).finish_dream(job_id, worker_id, prepared, result)


async def record_job_failure(
    db: AsyncSession,
    job_id: UUID,
    worker_id: str,
    failure: MemoryExtractionFailure | MemoryDreamFailure,
) -> None:
    """按失败语义记录 Job：可重试的退避后重新排队，否则进入终态。"""
    await MemoryJobService(db).record_failure(job_id, worker_id, failure)


async def cleanup_retention(db: AsyncSession, after_space_id: UUID | None) -> MemoryRetentionResult:
    """保留清理一批（一次提交），返回值带下一批的起点。"""
    return await MemoryRetentionService(db).cleanup_batch(after_space_id=after_space_id)
