"""Memory Job 的数据层：入队、Dream 门控、认领、交还、收尾与失败记录（同步，只 flush 不提交）。

模型调用与 Memory Worker 在 memory/jobs/actions.py（docs/short-transaction-design.md §3.1 F12）；
MemoryJobRunner 的每一段是本模块末尾的一个事务脚本，经不属于任何执行的网关提交。
"""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from uuid import UUID

from sqlalchemy import func
from sqlalchemy.orm import Session

from core.config import settings
from core.errors import AgentException
from harness.app.uow_port import script_limits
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

# 第 N 次失败后等待 _RETRY_DELAYS_SECONDS[N-1] 秒再重试，超出部分沿用最后一档。
_RETRY_DELAYS_SECONDS = (5, 30, 120, 600, 1800)

# 按场景解析 .env 端点的模型名（动作层传入 harness.adapters.models.factory.resolve_scenario_model）。
# 数据层不导入模型适配器，工作区没有配置模型服务时才调用；解析不出时它抛中文 AgentException。
EnvModel = Callable[[str], str]


class MemoryJobService:
    """在业务事务中可靠创建 Memory Job，并承载 Runner 各段短事务里的数据读写。"""

    def __init__(self, db: Session):
        self.db = db
        self.job_repo = MemoryJobRepository(db)
        self.memory_repo = MemoryRepository(db)

    def enqueue_extract(
        self,
        session_id: int,
        turn_id: UUID,
        *,
        env_model: EnvModel,
    ) -> MemoryJobRecord:
        """为真正完成的 Turn 幂等入队一次提取任务。

        会话与轮次经会话域按 ID 读取，须在提交回合终态的同一事务里调用，才能读到已完成的轮次。
        """
        sessions = SessionService(self.db)
        session = sessions.get_required(session_id)
        turn = sessions.get_turn_required(turn_id)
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

        space = self.memory_repo.get_or_create_space_for_update(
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

        provider = ModelService(self.db).select_provider(
            turn.workspace_id,
            turn.user_id,
            scenario="memory_extractor",
        )
        payload: dict[str, str] = {"mode": mode}
        if provider is not None:
            model = provider.model_name
            payload["model_provider_id"] = provider.provider_id
        else:
            model = env_model("memory_extractor")
        return self.job_repo.enqueue_extract(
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

    def record_extract_success_and_maybe_enqueue_dream(
        self,
        job: MemoryJobRecord,
        *,
        completed_at: datetime,
        env_model: EnvModel,
    ) -> MemoryJobRecord | None:
        """按不同 Session 计数，并在同一事务内执行 Dream 五项门控。"""
        if job.job_type != "extract" or job.session_id is None:
            raise RuntimeError("只有来源完整的提取Job才能推进Dream门控")

        space = self.memory_repo.get_space_for_worker(job.space_id, for_update=True)
        if space is None:
            raise RuntimeError("提取Job所属Memory空间不存在")
        # 计数单位是「会话」：同一会话在上次 Dream 之后已有成功提取时不重复计数。
        # 本 Job 尚未标记成功，不会被这次查询统计到。
        since = space.last_dream_at or datetime.min.replace(tzinfo=UTC)
        already_counted = self.job_repo.has_succeeded_extract_for_session_since(
            space.id,
            job.session_id,
            since,
        )
        if not already_counted:
            self.memory_repo.increment_sessions_since_dream(
                space.workspace_id,
                space.user_id,
                space.id,
            )

        if not settings.memory_dream_enabled:
            return None
        if not MemoryRolloutService.dream_enabled(space.user_id):
            return None
        active_count = self.memory_repo.count_active_items(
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
        self.memory_repo.mark_dream_scan(
            space.workspace_id,
            space.user_id,
            space,
            scanned_at=completed_at,
        )
        if self.job_repo.has_live_dream(space.id):
            return None

        # 幂等键带上扫描时间窗编号，同一窗口内的重复触发只会入队一次。
        scan_window_seconds = max(settings.memory_dream_scan_interval_seconds, 1)
        scan_window = int(completed_at.timestamp()) // scan_window_seconds
        prompt_version = settings.memory_dream_prompt_version
        idempotency_key = f"dream:{space.id}:{space.catalog_version}:{prompt_version}:{scan_window}"

        # Dream 直接按自身场景解析,不再继承 Extractor 的模型配置。
        from model_service.service import ModelService

        provider = ModelService(self.db).select_provider(
            space.workspace_id,
            space.user_id,
            scenario="memory_dream",
        )
        payload: dict[str, str] = {}
        if provider is not None:
            model = provider.model_name
            payload["model_provider_id"] = provider.provider_id
        else:
            model = env_model("memory_dream")
        return self.job_repo.enqueue_dream(
            space_id=space.id,
            idempotency_key=idempotency_key,
            max_attempts=settings.memory_job_max_attempts,
            model=model,
            prompt_version=prompt_version,
            base_catalog_version=space.catalog_version,
            payload=payload,
        )

    # ----- MemoryJobRunner 各段短事务的数据部分（提交与回滚在 memory/jobs/actions.py） -----

    def claim(
        self,
        *,
        worker_id: str,
        lease_seconds: float,
        limit: int,
        job_id: UUID | None,
        job_type: str,
        payload_mode: str | None,
        workspace_id: int | None,
        user_id: int | None,
    ) -> tuple[tuple[UUID, str], ...]:
        """认领一批可执行的 Job，返回 (Job ID, 类型)；提交之后才允许进入读取和模型调用阶段。"""
        jobs = self.job_repo.claim_available(
            worker_id=worker_id,
            lease_seconds=lease_seconds,
            limit=limit,
            job_id=job_id,
            job_type=job_type,
            payload_mode=payload_mode,
            workspace_id=workspace_id,
            user_id=user_id,
        )
        return tuple((job.id, job.job_type) for job in jobs)

    def release_worker_leases(self, worker_id: str) -> int:
        """把 worker_id 认领中的 Job 交还队列，返回交还数量。"""
        return self.job_repo.release_worker_leases(worker_id)

    def finish_extraction(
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
            job = self.job_repo.require_owned_lease(job_id, worker_id)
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
            self.job_repo.mark_succeeded(job, worker_id)
            return applied

        applied = MemoryExtractionService(self.db).apply(job_id, worker_id, result)
        job = self.job_repo.require_owned_lease(job_id, worker_id)
        if (job.payload or {}).get("mode", "active") != mode:
            raise MemoryExtractionFailure(
                "mode_changed",
                "提取模式在模型执行期间发生变化",
                retryable=False,
            )
        job.payload = {**(job.payload or {}), "result": applied.to_payload()}
        completed_at = datetime.now(UTC)
        self.record_extract_success_and_maybe_enqueue_dream(
            job,
            completed_at=completed_at,
            env_model=env_model,
        )
        self.job_repo.mark_succeeded(
            job,
            worker_id,
            finished_at=completed_at,
        )
        return applied

    def finish_dream(
        self,
        job_id: UUID,
        worker_id: str,
        prepared: PreparedDream,
        result: MemoryDreamResult,
    ) -> DreamApplyResult:
        """应用 Dream 操作集并标记成功，两者在调用方的同一事务内。"""
        applied = MemoryDreamService(self.db).apply(
            job_id,
            worker_id,
            prepared,
            result,
        )
        job = self.job_repo.require_owned_lease(job_id, worker_id)
        job.payload = {**(job.payload or {}), "result": applied.to_payload()}
        self.job_repo.mark_succeeded(job, worker_id)
        return applied

    def record_failure(
        self,
        job_id: UUID,
        worker_id: str,
        failure: MemoryExtractionFailure | MemoryDreamFailure,
    ) -> None:
        """按失败语义记录 Job：可重试的按退避时间重新排队，否则进入终态。"""
        job = self.job_repo.require_owned_lease(job_id, worker_id)
        # attempts 在认领时已加一，第 1 次失败对应第一档退避。
        delay_index = min(max(job.attempts - 1, 0), len(_RETRY_DELAYS_SECONDS) - 1)
        # 重试退避基于 DB 时钟，与认领条件的 func.now() 使用同一时间源。
        retry_at = func.now() + timedelta(seconds=_RETRY_DELAYS_SECONDS[delay_index])
        # 截断到列宽 String(64) / String(1000)。
        self.job_repo.mark_failed(
            job,
            worker_id,
            retryable=failure.retryable,
            available_at=retry_at,
            error_code=failure.code[:64],
            error_message=str(failure)[:1000],
        )


# ---------- 事务脚本：Memory Worker 与就地执行经不属于任何执行的网关逐段提交（docs/short-transaction-design.md §12） ----------
# 每段一个短事务：认领、读取来源、冻结 Dream 快照、应用结果、记录失败、交还租约与保留清理；模型端点的解析与模型调用
# 都在脚本之外。Job 租约由认领写入，之后每段都在锁内或读时校验租约仍属本 Worker。


def claim_jobs(
    db: Session,
    *,
    worker_id: str,
    lease_seconds: float,
    limit: int,
    job_id: UUID | None,
    job_type: str,
    payload_mode: str | None,
    workspace_id: int | None,
    user_id: int | None,
) -> tuple[tuple[UUID, str], ...]:
    """认领一批可执行的 Job（SKIP LOCKED + 租约），提交之后才进入读取与模型调用。"""
    return MemoryJobService(db).claim(
        worker_id=worker_id,
        lease_seconds=lease_seconds,
        limit=limit,
        job_id=job_id,
        job_type=job_type,
        payload_mode=payload_mode,
        workspace_id=workspace_id,
        user_id=user_id,
    )


def release_worker_leases(db: Session, worker_id: str) -> int:
    """把本 Worker 认领中的 Job 交还队列（Worker 关闭时），返回交还数量。"""
    return MemoryJobService(db).release_worker_leases(worker_id)


def load_extraction_source(db: Session, job_id: UUID, worker_id: str) -> ExtractionSource:
    """读脚本：提取来源（租约只读校验），模型端点由动作层在事务之外按 Job 冻结的模型解析。"""
    return MemoryExtractionService(db).load_source(job_id, worker_id)


def read_dream_model(db: Session, job_id: UUID, worker_id: str) -> DreamModelRef:
    """读脚本：Dream 的预检（租约、Job、输入上限）与解析模型端点要的值。"""
    return MemoryDreamService(db).model_ref(job_id, worker_id)


def freeze_dream(db: Session, job_id: UUID, worker_id: str, model: str) -> PreparedDream:
    """锁住 Job 校验租约，重读来源并冻结 Catalog 版本与 Revision 集合（模型端点已在事务之外解析）。"""
    return MemoryDreamService(db).freeze(job_id, worker_id, model=model)


def finish_extraction(
    db: Session,
    job_id: UUID,
    worker_id: str,
    result: MemoryExtractionResult,
    mode: str,
    env_model: EnvModel,
) -> MemoryApplyResult:
    """应用提取结果、推进 Dream 门控并标记成功，一次提交。"""
    return MemoryJobService(db).finish_extraction(
        job_id, worker_id, result, mode=mode, env_model=env_model
    )


def finish_dream(
    db: Session,
    job_id: UUID,
    worker_id: str,
    prepared: PreparedDream,
    result: MemoryDreamResult,
) -> DreamApplyResult:
    """应用 Dream 操作集并标记成功，一次提交。"""
    return MemoryJobService(db).finish_dream(job_id, worker_id, prepared, result)


def record_job_failure(
    db: Session,
    job_id: UUID,
    worker_id: str,
    failure: MemoryExtractionFailure | MemoryDreamFailure,
) -> None:
    """按失败语义记录 Job：可重试的退避后重新排队，否则进入终态。"""
    MemoryJobService(db).record_failure(job_id, worker_id, failure)


# 保留清理一批的数据库时限（docs/short-transaction-design.md §14）：一条 DELETE 最多删
# memory_retention_batch_size（上限 1 万）条 Item 并级联 Revision 与 Source，扫描按 Space 分页直到额度用完，
# 语句数随 Space 数增长。全局时限按毫秒级的事务脚本定，这里在脚本上显式放宽，不全局放宽。
@script_limits(statement_seconds=120, transaction_seconds=300)
def cleanup_retention(db: Session, after_space_id: int) -> MemoryRetentionResult:
    """保留清理一批（一次提交），返回值带下一批的起点。"""
    return MemoryRetentionService(db).cleanup_batch(after_space_id=after_space_id)
