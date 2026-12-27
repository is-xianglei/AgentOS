from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any, cast
from uuid import UUID

from sqlalchemy import ColumnElement, CursorResult, and_, case, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from memory.models import MemoryJobRecord, MemorySpaceRecord


class MemoryJobRepository:
    """持久 Memory Job 的入队、认领和状态迁移。"""

    def __init__(self, db: AsyncSession):
        self.db = db

    async def enqueue_extract(
        self,
        *,
        space_id: UUID,
        session_id: UUID,
        turn_id: UUID,
        idempotency_key: str,
        max_attempts: int,
        model: str | None,
        prompt_version: str,
        base_catalog_version: int,
        payload: dict[str, Any] | None = None,
        available_at: datetime | None = None,
    ) -> MemoryJobRecord:
        """幂等创建提取 Job，并返回本次创建或先前已存在的记录。

        available_at 未显式传入时使用 DB 时钟，与认领条件的 func.now() 同源，
        避免应用时钟偏快导致刚入队的 Job 无法被就地认领。
        """
        stmt = (
            insert(MemoryJobRecord)
            .values(
                job_type="extract",
                space_id=space_id,
                session_id=session_id,
                turn_id=turn_id,
                idempotency_key=idempotency_key,
                status="pending",
                attempts=0,
                max_attempts=max_attempts,
                available_at=available_at if available_at is not None else func.now(),
                model=model,
                prompt_version=prompt_version,
                base_catalog_version=base_catalog_version,
                payload=payload or {},
            )
            .on_conflict_do_nothing(
                index_elements=[MemoryJobRecord.idempotency_key],
            )
            .returning(MemoryJobRecord)
        )
        job = (await self.db.scalars(stmt)).first()
        if job is not None:
            return job

        existing_stmt = select(MemoryJobRecord).where(
            MemoryJobRecord.idempotency_key == idempotency_key,
        )
        existing = (await self.db.scalars(existing_stmt)).first()
        if existing is None:
            raise RuntimeError("幂等创建Memory Job后无法重新读取")
        return existing

    async def enqueue_dream(
        self,
        *,
        space_id: UUID,
        idempotency_key: str,
        max_attempts: int,
        model: str | None,
        prompt_version: str,
        base_catalog_version: int,
        payload: dict[str, Any] | None = None,
        available_at: datetime | None = None,
    ) -> MemoryJobRecord:
        """幂等创建 Dream Job，并返回本次创建或先前已存在的记录。"""
        stmt = (
            insert(MemoryJobRecord)
            .values(
                job_type="dream",
                space_id=space_id,
                session_id=None,
                turn_id=None,
                idempotency_key=idempotency_key,
                status="pending",
                attempts=0,
                max_attempts=max_attempts,
                # 与提取入队一致：未显式传入时用 DB 时钟作为唯一时间源。
                available_at=available_at if available_at is not None else func.now(),
                model=model,
                prompt_version=prompt_version,
                base_catalog_version=base_catalog_version,
                payload=payload or {},
            )
            .on_conflict_do_nothing(
                index_elements=[MemoryJobRecord.idempotency_key],
            )
            .returning(MemoryJobRecord)
        )
        job = (await self.db.scalars(stmt)).first()
        if job is not None:
            return job

        existing_stmt = select(MemoryJobRecord).where(
            MemoryJobRecord.idempotency_key == idempotency_key,
        )
        existing = (await self.db.scalars(existing_stmt)).first()
        if existing is None:
            raise RuntimeError("幂等创建Dream Job后无法重新读取")
        return existing

    async def has_live_dream(self, space_id: UUID) -> bool:
        """判断 Space 是否已有仍可执行或正在执行的 Dream Job。"""
        stmt = (
            select(MemoryJobRecord.id)
            .where(
                MemoryJobRecord.space_id == space_id,
                MemoryJobRecord.job_type == "dream",
                MemoryJobRecord.status.in_(("pending", "retry", "running")),
                MemoryJobRecord.attempts < MemoryJobRecord.max_attempts,
                MemoryJobRecord.is_deleted.is_(False),
            )
            .limit(1)
        )
        return await self.db.scalar(stmt) is not None

    async def has_succeeded_extract_for_session_since(
        self,
        space_id: UUID,
        session_id: UUID,
        since: datetime,
    ) -> bool:
        """判断本次整理周期内，此会话是否已成功提取过记忆。"""
        stmt = (
            select(MemoryJobRecord.id)
            .where(
                MemoryJobRecord.space_id == space_id,
                MemoryJobRecord.session_id == session_id,
                MemoryJobRecord.job_type == "extract",
                MemoryJobRecord.status == "succeeded",
                MemoryJobRecord.finished_at.is_not(None),
                MemoryJobRecord.finished_at >= since,
                MemoryJobRecord.is_deleted.is_(False),
            )
            .limit(1)
        )
        return await self.db.scalar(stmt) is not None

    async def update_dream_snapshot(
        self,
        job: MemoryJobRecord,
        *,
        base_catalog_version: int,
        revision_ids: list[UUID],
    ) -> MemoryJobRecord:
        """保存 Dream 读取时的 Catalog 版本和 Revision ID 集合。"""
        if job.job_type != "dream":
            raise RuntimeError("只有Dream Job可以保存Dream快照")
        job.base_catalog_version = base_catalog_version
        job.payload = {
            **(job.payload or {}),
            "revision_ids": [str(revision_id) for revision_id in revision_ids],
        }
        await self.db.flush()
        await self.db.refresh(job)
        return job

    async def merge_payload(
        self,
        job: MemoryJobRecord,
        values: dict[str, Any],
    ) -> MemoryJobRecord:
        """合并只含引用和审计摘要的 Job Payload。"""
        job.payload = {**(job.payload or {}), **values}
        await self.db.flush()
        await self.db.refresh(job)
        return job

    async def get_by_id(
        self,
        job_id: UUID,
        *,
        for_update: bool = False,
    ) -> MemoryJobRecord | None:
        """按 Job ID 读取记录，供受信 Worker 使用。"""
        stmt = select(MemoryJobRecord).where(
            MemoryJobRecord.id == job_id,
            MemoryJobRecord.is_deleted.is_(False),
        )
        if for_update:
            stmt = stmt.with_for_update(of=MemoryJobRecord)
        return (await self.db.scalars(stmt)).first()

    async def get_by_id_for_scope(
        self,
        workspace_id: UUID,
        user_id: UUID,
        job_id: UUID,
        *,
        for_update: bool = False,
    ) -> MemoryJobRecord | None:
        """在可信工作区和用户边界内读取 Job。"""
        stmt = (
            select(MemoryJobRecord)
            .join(MemorySpaceRecord, MemoryJobRecord.space_id == MemorySpaceRecord.id)
            .where(
                MemoryJobRecord.id == job_id,
                MemoryJobRecord.is_deleted.is_(False),
                MemorySpaceRecord.workspace_id == workspace_id,
                MemorySpaceRecord.user_id == user_id,
                MemorySpaceRecord.is_deleted.is_(False),
            )
        )
        if for_update:
            stmt = stmt.with_for_update(of=MemoryJobRecord)
        return (await self.db.scalars(stmt)).first()

    @staticmethod
    def _due_condition(min_age: timedelta) -> ColumnElement[bool]:
        """使用数据库时钟判断可认领时间。恢复时给正常消息留出处理时间。"""
        waiting = and_(
            MemoryJobRecord.status.in_(("pending", "retry")),
            MemoryJobRecord.available_at <= func.now() - min_age,
            or_(
                MemoryJobRecord.lease_until.is_(None),
                MemoryJobRecord.lease_until <= func.now(),
            ),
        )
        expired = and_(
            MemoryJobRecord.status == "running",
            MemoryJobRecord.lease_until <= func.now(),
        )
        return or_(waiting, expired)

    async def due_job_ids(self, job_type: str, min_age: timedelta, limit: int) -> list[UUID]:
        """只读待补发的任务 ID，认领和过期处理都由消息消费者完成。"""
        stmt = (
            select(MemoryJobRecord.id)
            .where(
                MemoryJobRecord.job_type == job_type,
                MemoryJobRecord.is_deleted.is_(False),
                self._due_condition(min_age),
            )
            .order_by(MemoryJobRecord.available_at, MemoryJobRecord.id)
            .limit(limit)
        )
        return list(await self.db.scalars(stmt))

    async def claim_job(
        self,
        job_id: UUID,
        job_type: str,
        *,
        worker_id: str,
        lease_seconds: float,
        scope: tuple[UUID, UUID] | None,
    ) -> bool:
        """仅认领消息指定的任务。就地提取时还要校验可信的工作区和用户。"""
        stmt = select(MemoryJobRecord).where(
            MemoryJobRecord.id == job_id,
            MemoryJobRecord.job_type == job_type,
            MemoryJobRecord.is_deleted.is_(False),
            self._due_condition(timedelta(0)),
        )
        if scope is not None:
            workspace_id, user_id = scope
            stmt = stmt.join(MemorySpaceRecord, MemoryJobRecord.space_id == MemorySpaceRecord.id)
            stmt = stmt.where(
                MemorySpaceRecord.workspace_id == workspace_id,
                MemorySpaceRecord.user_id == user_id,
                MemorySpaceRecord.is_deleted.is_(False),
            )
        job = await self.db.scalar(stmt.with_for_update(of=MemoryJobRecord, skip_locked=True))
        if job is None:
            return False
        # 已到上限的任务可能在最后一次尝试时失租，不能一直停在 running。
        if job.attempts >= job.max_attempts:
            job.status = "dead"
            job.finished_at = func.now()
            job.worker_id = None
            job.lease_until = None
            job.last_error_code = "attempts_exhausted"
            job.last_error_message = "Lease到期且已达到最大尝试次数"
            await self.db.flush()
            return False
        job.status = "running"
        job.worker_id = worker_id
        job.lease_until = func.now() + timedelta(seconds=lease_seconds)
        job.attempts += 1
        if job.started_at is None:
            job.started_at = func.now()
        job.finished_at = None
        job.last_error_code = None
        job.last_error_message = None
        await self.db.flush()
        return True

    async def release_worker_leases(self, worker_id: str) -> int:
        """把指定 Worker 认领中的 Job 交还队列，返回交还数量。

        只在该 Worker 的执行任务已经停止后调用（进程正常关闭）。这次尝试被打断不是 Job 本身的问题，
        所以退回认领时加的那次 attempts，状态回到 pending（从未失败过）或 retry，立即可被重新认领。
        租约是否已过期不影响交还：只要 worker_id 仍是自己，就没有别的 Worker 接手过。
        """
        result = await self.db.execute(
            update(MemoryJobRecord)
            .where(
                MemoryJobRecord.status == "running",
                MemoryJobRecord.worker_id == worker_id,
                MemoryJobRecord.is_deleted.is_(False),
            )
            .values(
                status=case(
                    (MemoryJobRecord.attempts <= 1, "pending"),
                    else_="retry",
                ),
                attempts=MemoryJobRecord.attempts - 1,
                available_at=func.now(),
                worker_id=None,
                lease_until=None,
            )
        )
        return cast(CursorResult[Any], result).rowcount or 0

    async def get_owned_lease(
        self,
        job_id: UUID,
        worker_id: str,
        *,
        for_update: bool = True,
    ) -> MemoryJobRecord | None:
        """重新读取由指定 Worker 持有且尚未过期的 Job。"""
        stmt = select(MemoryJobRecord).where(
            MemoryJobRecord.id == job_id,
            MemoryJobRecord.status == "running",
            MemoryJobRecord.worker_id == worker_id,
            MemoryJobRecord.lease_until.is_not(None),
            MemoryJobRecord.lease_until > func.now(),
            MemoryJobRecord.is_deleted.is_(False),
        )
        if for_update:
            stmt = stmt.with_for_update(of=MemoryJobRecord)
        return (await self.db.scalars(stmt)).first()

    async def require_owned_lease(
        self,
        job_id: UUID,
        worker_id: str,
    ) -> MemoryJobRecord:
        """锁定并校验 Lease；过期或易主时拒绝继续落库。"""
        job = await self.get_owned_lease(job_id, worker_id, for_update=True)
        if job is None:
            raise RuntimeError("Memory Job Lease已过期或不属于当前Worker")
        return job

    async def mark_succeeded(
        self,
        job: MemoryJobRecord,
        worker_id: str,
        *,
        finished_at: datetime | None = None,
    ) -> MemoryJobRecord:
        """将持有 Lease 的 Job 标记为成功并清理 Lease。

        finished_at 未显式传入时用 DB 时钟落库；Lease 归属的权威校验在
        require_owned_lease 的 SQL 中完成，此处仅做进程内预检。
        """
        self._assert_lease_owner(job, worker_id, datetime.now(UTC))
        job.status = "succeeded"
        job.finished_at = finished_at if finished_at is not None else func.now()
        job.last_error_code = None
        job.last_error_message = None
        job.worker_id = None
        job.lease_until = None
        await self.db.flush()
        await self.db.refresh(job)
        return job

    async def mark_failed(
        self,
        job: MemoryJobRecord,
        worker_id: str,
        *,
        retryable: bool,
        available_at: datetime | ColumnElement[datetime],
        error_code: str,
        error_message: str,
        failed_at: datetime | None = None,
    ) -> MemoryJobRecord:
        """按可重试性和尝试上限进入 retry 或 dead，并释放 Lease。

        available_at 支持传入 func.now() + interval 形式的 DB 时钟表达式；
        failed_at 未显式传入时同样用 DB 时钟落库。
        """
        self._assert_lease_owner(job, worker_id, datetime.now(UTC))
        # attempts 在认领时已加一，等于 max_attempts 说明这次就是最后一次尝试。
        should_retry = retryable and job.attempts < job.max_attempts
        if should_retry:
            job.status = "retry"
            job.finished_at = None
        else:
            job.status = "dead"
            job.finished_at = failed_at if failed_at is not None else func.now()
        job.available_at = available_at
        job.last_error_code = error_code
        job.last_error_message = error_message
        job.worker_id = None
        job.lease_until = None
        await self.db.flush()
        await self.db.refresh(job)
        return job

    @staticmethod
    def _assert_lease_owner(
        job: MemoryJobRecord,
        worker_id: str,
        now: datetime,
    ) -> None:
        """拒绝非所有者、非运行态或 Lease 已过期的状态更新。"""
        owns_active_lease = (
            job.status == "running"
            and job.worker_id == worker_id
            and job.lease_until is not None
            and job.lease_until > now
        )
        if not owns_active_lease:
            raise RuntimeError("Memory Job Lease已过期或不属于当前Worker")
