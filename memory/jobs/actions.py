"""记忆任务的执行、恢复和保留清理。

提取和整理按消息 ID 认领，认领、读取、写入各自使用独立事务，模型调用期间不占用数据库会话。
Worker 低频检查逾期或失租记录并补发消息，按 Redis 周期锁执行保留清理。
停机时先由 JetStream 等待在途任务结束，再由 Worker 停止维护、交还租约。
"""

import asyncio
import contextlib
import json
import logging
import os
import socket
import time
from dataclasses import replace
from functools import partial
from typing import Any, Protocol
from uuid import UUID, uuid4

from pydantic import ValidationError

from core.config import settings
from core.errors import AgentException
from core.redis_client import RedisClients, build_redis_clients
from core.storage_names import memory_retention_keys
from core.task_queue import ConsumerSpec, RetryTask
from database.engine import AsyncSessionLocal
from harness.adapters.models.factory import create_model_client, resolve_scenario_model
from harness.app.model_timeout import model_timeout
from harness.app.ports import (
    ModelClient,
    ModelConnectionError,
    ModelResolver,
    ModelSettings,
    ModelStatusError,
    error_type_name,
)
from harness.domain.context import Context
from harness.domain.messages import UserMessage
from harness.domain.prompts.memory_jobs import DREAM_PROMPT, EXTRACTION_PROMPT
from memory.jobs.dream import (
    DreamApplyResult,
    DreamOperation,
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
    PreparedMemoryExtraction,
)
from memory.jobs.retention import MemoryRetentionResult
from memory.jobs.service import (
    DREAM_TOPIC,
    EXTRACT_TOPIC,
    MemoryJobService,
    cleanup_retention,
    finish_dream,
    finish_extraction,
    freeze_dream,
    load_extraction_source,
    read_dream_model,
    record_job_failure,
    release_worker_leases,
)

logger = logging.getLogger(__name__)


# ---------- 模型调用：不持有数据库会话 ----------


def _classify_extractor_error(exc: Exception) -> tuple[str, bool]:
    """把 Extractor 调用异常归一为 (失败码, 是否可重试)。

    失败码会写入 Job 记录用于排障，故按传输不可用、HTTP 状态、输出不合规三类区分；
    429 与 5xx 属于服务端瞬时问题可重试，输出不合规重试无意义。
    SDK 异常已由各家客户端转成中立异常，此处不区分 provider。
    """
    match exc:
        case ModelConnectionError() | ModelStatusError(status_code=429) | TimeoutError():
            return "extractor_unavailable", True
        case ModelStatusError():
            return f"extractor_http_{exc.status_code}", exc.status_code >= 500
        case ValidationError() | ValueError():
            return "invalid_extractor_output", False
        case _:
            return "extractor_error", False


async def extract_with_llm(
    prepared: PreparedMemoryExtraction,
    llm: ModelClient | None = None,
) -> MemoryExtractionResult:
    """不持有数据库 Session，调用模型并执行严格二次校验。"""
    client = llm or prepared.client or create_model_client(scenario="memory_extractor")
    source = prepared.source
    payload = {
        "messages": [message.to_dict(source.turn_id) for message in source.messages],
        "memory_catalog": [
            {
                "memory_key": entry.memory_key,
                "type": entry.memory_type,
                "scope": entry.scope.kind,
                "name": entry.name,
                "description": entry.description,
            }
            for entry in source.catalog_entries
        ],
    }
    try:
        # 模型名用入队时冻结的取值;思考强度沿用端点默认(工作区端点即 fast)。
        return await client.complete_structured(
            Context(
                instruction=EXTRACTION_PROMPT.format(
                    prompt_version=source.prompt_version,
                ),
                messages=(UserMessage(text=json.dumps(payload, ensure_ascii=False)),),
                output_type=MemoryExtractionResult,
            ),
            ModelSettings(
                model_id=prepared.model,
                max_tokens=settings.llm_memory_extractor_max_tokens,
                timeout=settings.memory_extractor_timeout_seconds,
                usage=prepared.usage,
            ),
        )
    except Exception as exc:
        code, retryable = _classify_extractor_error(exc)
        raise MemoryExtractionFailure(code, error_type_name(exc), retryable=retryable) from exc


async def dream_with_llm(
    prepared: PreparedDream,
    llm: ModelClient | None = None,
) -> MemoryDreamResult:
    """逐范围调用模型，共用整批时限和操作数预算，全部校验通过后再一次性落库。"""
    prompts = MemoryDreamService.scoped_prompts(prepared.entries)
    if not prompts:
        return MemoryDreamResult()
    client = llm or prepared.client or create_model_client(scenario="memory_dream")
    options = ModelSettings(
        model_id=prepared.model,
        max_tokens=settings.llm_memory_dream_max_tokens,
        timeout=settings.memory_dream_timeout_seconds,
        usage=prepared.usage,
    )
    operations: list[DreamOperation] = []
    try:
        async with model_timeout(settings.memory_dream_timeout_seconds) as bind:
            options = bind(options)
            for allowed_ids, prompt in prompts:
                remaining = settings.memory_dream_max_operations - len(operations)
                if remaining <= 0:
                    break
                instruction = DREAM_PROMPT.format(
                    prompt_version=prepared.prompt_version,
                    max_operations=remaining,
                )
                context = Context(
                    instruction=instruction,
                    messages=(UserMessage(text=prompt),),
                    output_type=MemoryDreamResult,
                )
                result = await client.complete_structured(context, options)
                if not result.referenced_item_ids.issubset(allowed_ids):
                    raise MemoryDreamFailure(
                        "operation_scope_invalid",
                        "Dream操作引用了当前整理范围之外的记忆",
                        retryable=False,
                    )
                operations.extend(result.operations)
        return MemoryDreamResult(operations=operations)
    except MemoryDreamFailure:
        raise
    except (ModelConnectionError, TimeoutError) as exc:
        raise MemoryDreamFailure(
            "dream_unavailable",
            error_type_name(exc),
            retryable=True,
        ) from exc
    except ModelStatusError as exc:
        # 429 限流与传输不可用同归 dream_unavailable,与 Extractor 的失败码口径一致。
        if exc.status_code == 429:
            raise MemoryDreamFailure(
                "dream_unavailable",
                exc.sdk_error_type,
                retryable=True,
            ) from exc
        raise MemoryDreamFailure(
            f"dream_http_{exc.status_code}",
            exc.sdk_error_type,
            retryable=exc.status_code >= 500,
        ) from exc
    except (ValidationError, ValueError, json.JSONDecodeError) as exc:
        raise MemoryDreamFailure(
            "invalid_dream_output",
            type(exc).__name__,
            retryable=False,
        ) from exc
    except Exception as exc:
        raise MemoryDreamFailure(
            "dream_error",
            error_type_name(exc),
            retryable=False,
        ) from exc


# ---------- 读取段：读取操作取来源 → 事务外解析 Job 冻结的模型端点 ----------


async def prepare_extraction(
    models: ModelResolver,
    job_id: UUID,
    worker_id: str,
    llm: ModelClient | None = None,
) -> PreparedMemoryExtraction:
    """读取操作取提取来源，再在事务之外按 Job 冻结的模型解析端点，得到不含 ORM 对象的提取输入。"""
    async with AsyncSessionLocal() as db:
        source = await load_extraction_source(db, job_id, worker_id)
    # 优先沿用 Job 冻结的模型;新入队 Job 按 memory_extractor 场景解析。
    # 配置缺失属不可重试失败,转成 Job 语义错误而非让中文 AgentException 裸抛。
    client = llm
    usage = None
    if client is None:
        try:
            async with AsyncSessionLocal() as db:
                resolved = await models.for_frozen_job(
                    db,
                    source.workspace_id,
                    source.user_id,
                    "memory_extractor",
                    model=source.job_model,
                    provider_id=source.provider_id,
                )
        except AgentException as exc:
            raise MemoryExtractionFailure(
                "model_missing",
                exc.message,
                retryable=False,
            ) from exc
        client = resolved.client
        usage = resolved.settings.for_usage(
            "memory_extractor",
            session_id=source.session_id,
            turn_id=source.turn_id,
            task_id=job_id,
        ).usage
    model = source.job_model or getattr(client, "model", None)
    if not model:
        try:
            model = resolve_scenario_model("memory_extractor")
        except AgentException as exc:
            raise MemoryExtractionFailure(
                "model_missing",
                exc.message,
                retryable=False,
            ) from exc
    return PreparedMemoryExtraction(source=source, model=model, client=client, usage=usage)


async def prepare_dream(
    models: ModelResolver,
    job_id: UUID,
    worker_id: str,
    llm: ModelClient | None = None,
) -> PreparedDream:
    """读取操作预检（租约、Job、输入上限）→ 事务外解析 Job 冻结的模型端点 → 一次写加锁重读并冻结 Catalog 版本与
    Revision 集合。模型端点的解析不夹在冻结的事务里；预检与冻结之间租约若已易主，冻结时报错，与模型调用前失租同类。"""
    async with AsyncSessionLocal() as db:
        ref = await read_dream_model(db, job_id, worker_id)
    # 优先沿用 Job 冻结的模型;新入队 Job 按 memory_dream 场景解析,
    # 不再继承 Extractor 的模型配置(2 层回落:场景覆盖 > provider 主模型)。
    client = llm
    usage = None
    if client is None:
        try:
            async with AsyncSessionLocal() as db:
                resolved = await models.for_frozen_job(
                    db,
                    ref.workspace_id,
                    ref.user_id,
                    "memory_dream",
                    model=ref.model,
                    provider_id=ref.provider_id,
                )
        except AgentException as exc:
            raise MemoryDreamFailure("model_missing", exc.message, retryable=False) from exc
        client = resolved.client
        usage = resolved.settings.for_usage("memory_dream", task_id=job_id).usage
    model = ref.model or getattr(client, "model", None)
    if not model:
        try:
            model = resolve_scenario_model("memory_dream")
        except AgentException as exc:
            raise MemoryDreamFailure("model_missing", exc.message, retryable=False) from exc
    async with AsyncSessionLocal() as db:
        prepared = await freeze_dream(db, job_id, worker_id, model)
        await db.commit()
    return replace(prepared, client=client, usage=usage)


# ---------- Job 执行 ----------


class MemoryJobRunner:
    """逐段执行可恢复 Memory Job：每段一个数据库事务，模型端点的解析与模型调用在事务之外。"""

    def __init__(
        self,
        *,
        models: ModelResolver,
        llm: ModelClient | None = None,
        worker_id: str | None = None,
        claim_scope: tuple[UUID, UUID] | None = None,
    ) -> None:
        """models 是组装根注入的模型解析器（按 Job 冻结的模型选端点）。"""
        self.models = models
        # 不再默认创建共享客户端:extraction 与 dream 的模型档位和超时不同,
        # 保持 None 让各下游服务按自身 scenario 建客户端;注入非 None 时统一覆盖(测试用)。
        self.llm = llm
        self.worker_id = worker_id or self._default_worker_id()
        # (workspace_id, user_id)：就地执行时限定只认领当前用户的 Job；Memory Worker 不限定。
        self.claim_scope = claim_scope

    async def run_job(self, job_id: UUID, job_type: str) -> float | None:
        """只处理指定任务；若任务需要重试或被其他执行占用，返回延迟秒数。"""
        async with AsyncSessionLocal() as db:
            claimed = await MemoryJobService(db).claim(
                job_id, job_type, self.worker_id, self.claim_scope
            )
            await db.commit()
        if claimed and await self._execute_claimed(job_id, job_type):
            return None
        async with AsyncSessionLocal() as db:
            return await MemoryJobService(db).retry_delay(job_id, job_type, self.claim_scope)

    async def release_leases(self) -> int:
        """把本 Runner 认领中的 Job 交还队列；只在执行任务已经停止后调用，返回交还数量。"""
        async with AsyncSessionLocal() as db:
            released = await release_worker_leases(db, self.worker_id)
            await db.commit()
        return released

    async def _execute_claimed(self, job_id: UUID, job_type: str) -> bool:
        """按「读取 → 模型调用 → 落库」三段执行；普通异常记录到 Job 后返回 False，不向上抛出。"""
        if job_type == "dream":
            return await self._execute_dream_claimed(job_id)

        started_at = time.monotonic()
        try:
            prepared = await self._prepare(job_id)
            result = await self._extract_without_transaction(prepared)
            applied = await self._apply(prepared.source, result)
            logger.info(
                "Memory提取任务执行成功",
                extra={
                    "job_id": str(job_id),
                    "session_id": prepared.source.session_id,
                    "turn_id": str(prepared.source.turn_id),
                    "created_count": len(applied.created_ids),
                    "updated_count": len(applied.updated_ids),
                    "rejected_count": applied.rejected_count,
                    "duration_seconds": round(time.monotonic() - started_at, 6),
                },
            )
            return True
        except MemoryExtractionFailure as exc:
            await self._record_failure(job_id, exc)
            logger.warning(
                "Memory提取任务执行失败",
                extra={
                    "job_id": str(job_id),
                    "error_code": exc.code,
                    "retryable": exc.retryable,
                    "duration_seconds": round(time.monotonic() - started_at, 6),
                },
            )
            return False
        except Exception as exc:
            failure = MemoryExtractionFailure(
                "unexpected_error",
                type(exc).__name__,
                retryable=True,
            )
            await self._record_failure(job_id, failure)
            logger.exception(
                "Memory提取任务发生未预期异常",
                extra={
                    "job_id": str(job_id),
                    "error_type": type(exc).__name__,
                    "duration_seconds": round(time.monotonic() - started_at, 6),
                },
            )
            return False

    async def _execute_dream_claimed(self, job_id: UUID) -> bool:
        started_at = time.monotonic()
        try:
            prepared = await self._prepare_dream(job_id)
            result = await self._dream_without_transaction(prepared)
            applied = await self._apply_dream(job_id, prepared, result)
            logger.info(
                "Memory Dream任务执行成功",
                extra={
                    "job_id": str(job_id),
                    "changed_count": len(applied.changed_item_ids),
                    "operation_count": applied.operation_count,
                    "duration_seconds": round(time.monotonic() - started_at, 6),
                },
            )
            return True
        except MemoryDreamFailure as exc:
            await self._record_failure(job_id, exc)
            logger.warning(
                "Memory Dream任务执行失败",
                extra={
                    "job_id": str(job_id),
                    "error_code": exc.code,
                    "retryable": exc.retryable,
                    "duration_seconds": round(time.monotonic() - started_at, 6),
                },
            )
            return False
        except Exception as exc:
            failure = MemoryDreamFailure(
                "unexpected_error",
                type(exc).__name__,
                retryable=True,
            )
            await self._record_failure(job_id, failure)
            logger.exception(
                "Memory Dream任务发生未预期异常",
                extra={
                    "job_id": str(job_id),
                    "error_type": type(exc).__name__,
                    "duration_seconds": round(time.monotonic() - started_at, 6),
                },
            )
            return False

    async def _prepare(self, job_id: UUID) -> PreparedMemoryExtraction:
        return await prepare_extraction(self.models, job_id, self.worker_id, self.llm)

    async def _extract_without_transaction(
        self,
        prepared: PreparedMemoryExtraction,
    ) -> MemoryExtractionResult:
        """此方法运行时不存在打开的数据库 Session 或行锁。"""
        return await extract_with_llm(prepared, self.llm)

    async def _prepare_dream(self, job_id: UUID) -> PreparedDream:
        return await prepare_dream(self.models, job_id, self.worker_id, self.llm)

    async def _dream_without_transaction(self, prepared: PreparedDream) -> MemoryDreamResult:
        """此方法运行时不存在打开的数据库 Session 或行锁。"""
        return await dream_with_llm(prepared, self.llm)

    async def _apply(
        self,
        source: ExtractionSource,
        result: MemoryExtractionResult,
    ) -> MemoryApplyResult:
        # 写入 Memory、推进 Dream 门控和标记成功在同一事务内提交。
        async with AsyncSessionLocal() as db:
            applied = await finish_extraction(
                db, source, self.worker_id, result, resolve_scenario_model
            )
            await db.commit()
        return applied

    async def _apply_dream(
        self,
        job_id: UUID,
        prepared: PreparedDream,
        result: MemoryDreamResult,
    ) -> DreamApplyResult:
        # 客户端只在模型调用时用，不交给脚本。
        frozen = replace(prepared, client=None)
        async with AsyncSessionLocal() as db:
            applied = await finish_dream(db, job_id, self.worker_id, frozen, result)
            await db.commit()
        return applied

    async def _record_failure(
        self,
        job_id: UUID,
        failure: MemoryExtractionFailure | MemoryDreamFailure,
    ) -> None:
        try:
            async with AsyncSessionLocal() as db:
                await record_job_failure(db, job_id, self.worker_id, failure)
                await db.commit()
        except Exception as exc:
            # 此处兜底涵盖 Lease 失效、DB 连接故障和提交失败等所有异常，
            # 只能如实记录后放弃；Job 将等待 Lease 到期由其他 Worker 接管。
            logger.exception(
                "记录Memory任务失败状态时发生异常，任务将等待Lease到期后重新认领",
                extra={
                    "job_id": str(job_id),
                    "worker_id": self.worker_id,
                    "record_error_type": type(exc).__name__,
                    "original_error_code": failure.code,
                    "original_retryable": failure.retryable,
                },
            )

    @staticmethod
    def _default_worker_id() -> str:
        instance = settings.instance_id or socket.gethostname()
        return f"{instance}:{os.getpid()}:{uuid4().hex[:8]}"[:120]


# ---------- 保留清理 ----------


class MemoryRetentionRunner:
    """为 Memory Worker 提供一次一事务的保留策略执行入口。

    扫描游标由调用方保存：多个进程轮流执行清理，游标要跨进程共享（见下方 RetentionCoordinator）。
    """

    async def run_once(self, *, after_space_id: UUID | None) -> MemoryRetentionResult:
        """从 after_space_id 之后的 Space 清理一批并提交；返回值带下一批的起点。"""
        async with AsyncSessionLocal() as db:
            result = await cleanup_retention(db, after_space_id)
            await db.commit()
        return result


# ---------- 保留清理的跨进程互斥与扫描游标 ----------
# 保留清理的跨进程互斥：同一时刻只让一个进程执行，并共享扫描游标。
#
# 保留清理按 Space 分页扫描、分批物理删除，重复执行只浪费资源，不会破坏数据，属于效率型互斥，
# 单个 Redis 实例的 SET NX EX 已经足够，不需要 fencing token。
# 锁的过期时间等于清理间隔：抢到的进程执行完不主动释放，整个周期内其他进程都抢不到，
# 这样每个周期全集群只清理一次。持锁进程崩溃时，锁到期自动释放，下个周期由其他进程接手。
# disable_redis_events=true 时改用进程内实现，只适合单进程本地调试，与 run 事件流的取舍一致。

# 维护锁只发普通命令，用不到阻塞读；阻塞池按 0 秒 BLOCK 配置，不会被占用。
_BLOCK_MS = 0


class RetentionCoordinator(Protocol):
    """保留清理的周期锁与扫描游标。"""

    async def try_acquire(self, ttl_seconds: int) -> bool:
        """抢本周期的执行权；锁在 ttl_seconds 后过期，期间其他进程都抢不到。"""
        ...

    async def load_cursor(self) -> UUID | None:
        """读上一批清理停下的 Space ID；没有记录时从头开始。"""
        ...

    async def save_cursor(self, after_space_id: UUID | None) -> None:
        """记下本批清理停下的 Space ID，下一批从这里继续。"""
        ...

    async def aclose(self) -> None: ...


class RedisRetentionCoordinator:
    """Redis 后端：锁用 SET NX EX，游标是一个普通字符串键。"""

    def __init__(self, clients: RedisClients, *, key_prefix: str | None = None) -> None:
        self._clients = clients
        self._redis = clients.command
        self._lock_key, self._cursor_key = memory_retention_keys(key_prefix)

    async def try_acquire(self, ttl_seconds: int) -> bool:
        return bool(await self._redis.set(self._lock_key, "1", nx=True, ex=ttl_seconds))

    async def load_cursor(self) -> UUID | None:
        raw = await self._redis.get(self._cursor_key)
        if raw is None:
            return None
        try:
            return UUID(raw.decode() if isinstance(raw, bytes) else raw)
        except ValueError:
            # 游标只影响扫描起点，读到脏值时从头扫描即可。
            return None

    async def save_cursor(self, after_space_id: UUID | None) -> None:
        if after_space_id is None:
            await self._redis.delete(self._cursor_key)
            return
        await self._redis.set(self._cursor_key, str(after_space_id))

    async def aclose(self) -> None:
        await self._clients.aclose()


class LocalRetentionCoordinator:
    """进程内后端（disable_redis_events=true）：只在本进程内互斥，适合单进程本地调试。"""

    def __init__(self) -> None:
        self._locked_until = 0.0
        self._cursor: UUID | None = None

    async def try_acquire(self, ttl_seconds: int) -> bool:
        now = time.monotonic()
        if now < self._locked_until:
            return False
        self._locked_until = now + ttl_seconds
        return True

    async def load_cursor(self) -> UUID | None:
        return self._cursor

    async def save_cursor(self, after_space_id: UUID | None) -> None:
        self._cursor = after_space_id

    async def aclose(self) -> None:
        return None


def build_retention_coordinator() -> RetentionCoordinator:
    """按配置选择后端；未配置 AGENTOS_REDIS_URL 时抛中文异常，不静默退回进程内实现。"""
    if settings.disable_redis_events:
        return LocalRetentionCoordinator()
    if not settings.redis_url:
        raise AgentException.message(
            "未配置 AGENTOS_REDIS_URL，Memory保留清理无法跨进程互斥；"
            "如需单进程本地调试，请设置 AGENTOS_DISABLE_REDIS_EVENTS=true",
        )
    return RedisRetentionCoordinator(build_redis_clients(block_ms=_BLOCK_MS))


# ---------- Memory Worker ----------

# 关闭时等待恢复和保留清理结束的上限。
STOP_GRACE_SECONDS = 5.0


class MemoryWorker:
    """消费提取与整理消息，按各自周期执行恢复和保留清理。"""

    def __init__(
        self,
        *,
        runner: MemoryJobRunner,
        retention_runner: MemoryRetentionRunner,
        coordinator: RetentionCoordinator,
    ) -> None:
        self.runner = runner
        self.retention_runner = retention_runner
        self.coordinator = coordinator
        self._next_retention_at = 0.0
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        if self._task is not None:
            raise RuntimeError("Memory Worker已经启动")
        self._task = asyncio.create_task(self._run(), name="memory-worker")

    async def handle(self, job_type: str, payload: dict[str, Any]) -> None:
        try:
            job_id = UUID(payload["job_id"])
        except (KeyError, TypeError, AttributeError, ValueError):
            logger.error("记忆任务消息缺少有效的 job_id，已丢弃，类型=%s", job_type)
            return
        delay = await self.runner.run_job(job_id, job_type)
        if delay is not None:
            raise RetryTask(delay)

    async def stop(self, grace_seconds: float = STOP_GRACE_SECONDS) -> None:
        """消费停止后，限时等待维护任务退出，交还本进程的租约并关闭 Redis 连接。"""
        try:
            task = self._task
            if task is None:
                return
            self._stop_event.set()
            done, _ = await asyncio.wait({task}, timeout=grace_seconds)
            if not done:
                task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
            # 执行任务已经停止，交还之后本 Worker 不会再写这些 Job。
            await self._release_leases()
        finally:
            await self.coordinator.aclose()

    async def _release_leases(self) -> None:
        worker_id = self.runner.worker_id
        try:
            released = await self.runner.release_leases()
        except Exception:
            logger.exception(
                "Memory Worker交还在途任务失败，任务将等待Lease到期后重新认领",
                extra={"worker_id": worker_id},
            )
            return
        if released:
            logger.info(
                "Memory Worker已交还在途任务",
                extra={"worker_id": worker_id, "released_count": released},
            )

    async def _run(self) -> None:
        worker_id = self.runner.worker_id
        logger.info("Memory Worker已启动", extra={"worker_id": worker_id})
        interval = settings.task_recovery_interval_seconds
        next_recovery = 0.0
        while not self._stop_event.is_set():
            await self._run_retention_if_due()
            if time.monotonic() >= next_recovery:
                try:
                    async with AsyncSessionLocal() as db:
                        await MemoryJobService(db).recover_jobs(interval)
                        await db.commit()
                except Exception:
                    logger.exception("恢复记忆任务失败", extra={"worker_id": worker_id})
                next_recovery = time.monotonic() + interval
            deadline = next_recovery
            if settings.memory_retention_enabled:
                deadline = min(deadline, self._next_retention_at)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=deadline - time.monotonic())
        logger.info("Memory Worker已停止", extra={"worker_id": worker_id})

    async def _run_retention_if_due(self) -> None:
        """到点后抢周期锁，抢到才清理一批；失败只记日志，不阻断 Job 消费。"""
        if not settings.memory_retention_enabled:
            return
        now = time.monotonic()
        if now < self._next_retention_at:
            return
        interval = settings.memory_retention_interval_seconds
        # 先推进下次检查时间：没抢到锁或本次失败，都等满一个周期再试。
        self._next_retention_at = now + interval
        try:
            # 锁的过期时间等于清理间隔，执行完不释放，本周期内其他进程都抢不到。
            if not await self.coordinator.try_acquire(interval):
                logger.debug("本周期的Memory保留清理已由其他进程执行")
                return
            after_space_id = await self.coordinator.load_cursor()
            result = await self.retention_runner.run_once(after_space_id=after_space_id)
            # 清理批次提交成功后才推进游标，失败时下个周期重扫同一批 Space。
            await self.coordinator.save_cursor(result.next_space_id)
        except Exception:
            logger.exception("Memory保留策略清理失败", extra={"worker_id": self.runner.worker_id})
            return
        counts = result.counts
        logger.info(
            "Memory保留策略清理完成",
            extra={
                "spaces_scanned": result.spaces_scanned,
                "items_deleted": counts.items,
                "revisions_deleted": counts.revisions,
                "sources_deleted": counts.sources,
                "jobs_deleted": counts.jobs,
            },
        )


_worker: MemoryWorker | None = None


def start_memory_worker(models: ModelResolver) -> None:
    """lifespan 启动时调用：在本进程起一个 Memory Worker；模型解析器由组装根给出（main.py 经它取）。"""
    global _worker
    if _worker is not None:
        raise RuntimeError("本进程的Memory Worker已经启动")
    worker = MemoryWorker(
        runner=MemoryJobRunner(models=models),
        retention_runner=MemoryRetentionRunner(),
        coordinator=build_retention_coordinator(),
    )
    worker.start()
    _worker = worker


async def stop_memory_worker() -> None:
    """lifespan 退出时调用；本进程没有启动过 Worker 时什么也不做。"""
    global _worker
    worker, _worker = _worker, None
    if worker is not None:
        await worker.stop()


def memory_consumers() -> list[ConsumerSpec]:
    """按启用的场景注册消费者；关闭的场景不从 JetStream 取消息。"""
    if _worker is None:
        raise RuntimeError("记忆任务消费者需要先启动 Memory Worker")
    specs: list[ConsumerSpec] = []
    if settings.memory_extraction_enabled:
        extract = ConsumerSpec(
            name=EXTRACT_TOPIC,
            durable="agentos-memory-extract",
            handler=partial(_worker.handle, "extract"),
        )
        specs.append(extract)
    if settings.memory_dream_enabled:
        dream = ConsumerSpec(
            name=DREAM_TOPIC,
            durable="agentos-memory-dream",
            handler=partial(_worker.handle, "dream"),
        )
        specs.append(dream)
    return specs
