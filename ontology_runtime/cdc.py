"""哨兵评估的事务发件箱。业务事务只写库，投递和认领分别提交，完成记录与评估结果一起提交。"""

import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid7

from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from core.task_queue import ACK_WAIT_SECONDS, DEFAULT_MAX_DELIVER
from ontology.errors import ontology_error
from ontology.service import OntologyService
from ontology_runtime.models import OntologySentinelCdcRecord
from ontology_runtime.repository import OntologyRuntimeRepository
from ontology_runtime.schemas import CdcCounts, CdcError, CdcReplayResponse, CdcSnapshot
from ontology_runtime.triggers import SentinelTrigger

logger = logging.getLogger(__name__)

# 发布在独立事务外进行，进程在确认前退出时允许其他实例重新派发。
_PUBLISH_LEASE = timedelta(seconds=60)
_PROCESS_LEASE = timedelta(seconds=ACK_WAIT_SECONDS)


@dataclass(frozen=True)
class CdcDispatch:
    event_id: UUID
    lease_id: UUID
    message_id: UUID


@dataclass(frozen=True)
class CdcClaim:
    event: SentinelTrigger
    lease_id: UUID


def _finish(row: OntologySentinelCdcRecord, status: str, error: str | None) -> None:
    row.status = status
    row.lease_id = None
    row.message_id = None
    row.last_error = error
    if row.event_kind == "scheduled_scan":
        # 死信或归档跳过不能永久占住这一轮。重放与后续扫描由锁内水位校验防止双跑。
        row.dedupe_key = f"scheduled_scan:terminal:{row.id}"
    if status == "dead":
        logger.error("哨兵事件已转死信，事件ID=%s，原因=%s", row.id, error)


def _retry_or_stop(row: OntologySentinelCdcRecord, attempts: int, error: str) -> None:
    if attempts >= DEFAULT_MAX_DELIVER:
        _finish(row, "dead", error)
        return
    row.lease_id = None
    row.last_error = error
    row.status = "retry"
    delay = min(300, 5 * 2 ** (attempts - 1))
    row.available_at = datetime.now(UTC) + timedelta(seconds=delay)


def _evaluation_warning(errors: int) -> str | None:
    if not errors:
        return None
    return f"评估已提交，有 {errors} 项哨兵或动作执行异常，请查看触发日志"


def _error_view(row: OntologySentinelCdcRecord) -> CdcError:
    return CdcError(
        event_id=row.id,
        chain_id=row.chain_id,
        event_kind=row.event_kind,
        status=row.status,
        attempts=max(row.attempts, row.publish_attempts),
        error=row.last_error or "哨兵事件执行失败",
        updated_at=row.updated_at,
    )


class CdcService:
    def __init__(self, db: AsyncSession) -> None:
        self.db = db
        self.repo = OntologyRuntimeRepository(db)
        self.ontologies = OntologyService(db)

    async def enqueue(
        self, event: SentinelTrigger, *, completed: bool = False, errors: int = 0
    ) -> bool:
        """记录评估范围。同步灌入已持有本体锁，直接记录完成，不能再由队列评估一次。"""
        values = {
            "id": event.id,
            "ontology_id": event.ontology_id,
            "release_id": event.release_id,
            "chain_id": event.chain_id,
            "event_kind": event.event_kind,
            "dedupe_key": event.dedupe_key(),
            "payload": event.model_dump(mode="json"),
            "status": "completed" if completed else "pending",
            "attempts": 1 if completed else 0,
            "last_error": _evaluation_warning(errors),
            "available_at": datetime.now(UTC),
        }
        return await self.repo.insert_cdc(values)

    async def accept_queued_trigger(self, event: SentinelTrigger) -> None:
        """接住升级时仍留在 JetStream 的完整触发消息，丢弃已删除或切换发布的任务。"""
        ontology = await self.ontologies.find_ontology_by_id(event.ontology_id, for_update=True)
        if (
            ontology is not None
            and ontology.status != "archived"
            and ontology.current_release_id == event.release_id
        ):
            await self.enqueue(event)

    async def reserve(self, limit: int = 20) -> tuple[CdcDispatch, ...]:
        """跳过其他进程持锁的任务，同时接管失联的发布者、未消费的消息和超时认领。"""
        now = datetime.now(UTC)
        batch = []
        for row in await self.repo.due_cdc(now, limit):
            if row.status == "processing":
                row.last_error = "哨兵评估超时，执行租约已失效"
            elif row.status == "held":
                row.last_error = "任务投递超时，未收到消息队列确认"
            elif row.status == "pending" and row.publish_attempts:
                row.last_error = "消息已投递，超过等待时间仍未被认领，请检查消费者和队列积压"
            if max(row.attempts, row.publish_attempts) >= DEFAULT_MAX_DELIVER:
                _finish(row, "dead", row.last_error or "哨兵事件多次超时")
                continue
            row.status = "held"
            lease_id = uuid7()
            row.lease_id = lease_id
            # 每次投递独立持租约，认领前重发复用消息键，由 JetStream 在窗口内去重。
            if row.message_id is None:
                row.message_id = uuid7()
            row.publish_attempts += 1
            row.available_at = now + _PUBLISH_LEASE
            batch.append(CdcDispatch(row.id, lease_id, row.message_id))
        await self.db.flush()
        return tuple(batch)

    async def published(self, dispatch: CdcDispatch) -> None:
        """消费可能早于发布确认，只有仍持有原投递租约的发布者能回写。"""
        row = await self.repo.lock_cdc(
            dispatch.event_id, statuses=("held",), lease_id=dispatch.lease_id
        )
        if row is None:
            return
        row.status = "pending"
        row.lease_id = None
        # 消费停顿时逐步拉长补发间隔。只有真正认领才清零投递计数。
        factor = min(2 ** (row.publish_attempts - 1), 16)
        recovery = timedelta(seconds=settings.task_recovery_interval_seconds * factor)
        row.available_at = datetime.now(UTC) + recovery
        await self.db.flush()

    async def publish_failed(self, dispatch: CdcDispatch) -> None:
        row = await self.repo.lock_cdc(
            dispatch.event_id, statuses=("held",), lease_id=dispatch.lease_id
        )
        if row is None:
            return
        _retry_or_stop(row, row.publish_attempts, "消息队列未确认投递，请检查 NATS 连接和流配置")
        await self.db.flush()

    async def claim(self, event_id: UUID) -> CdcClaim | None:
        """重投只携带事件 ID，以库中保存的评估范围为准。重试时间由发件箱统一控制。"""
        row = await self.repo.lock_cdc(event_id, statuses=("held", "pending"))
        if row is None:
            return None
        try:
            event = SentinelTrigger.model_validate(row.payload)
            if (
                event.id != row.id
                or event.ontology_id != row.ontology_id
                or event.release_id != row.release_id
                or event.chain_id != row.chain_id
                or event.event_kind != row.event_kind
            ):
                raise ValueError("评估范围与事件不一致")
        except ValueError as exc:
            logger.error("哨兵事件数据无效，事件ID=%s，异常=%s", event_id, type(exc).__name__)
            _finish(row, "dead", "事件数据无效，请检查哨兵事件记录")
            await self.db.flush()
            return None
        row.status = "processing"
        row.attempts += 1
        row.publish_attempts = 0
        row.message_id = None
        lease_id = uuid7()
        row.lease_id = lease_id
        row.available_at = datetime.now(UTC) + _PROCESS_LEASE
        await self.db.flush()
        return CdcClaim(event, lease_id)

    async def complete(self, claim: CdcClaim, *, errors: int = 0) -> bool:
        """调用方在评估事务提交前检查租约，失租必须连同本轮产生的动作一起回滚。"""
        row = await self.repo.lock_cdc(
            claim.event.id, statuses=("processing",), lease_id=claim.lease_id
        )
        if row is None:
            return False
        _finish(row, "completed", _evaluation_warning(errors))
        await self.db.flush()
        return True

    async def fail(self, claim: CdcClaim) -> None:
        """评估事务已回滚，独立记录重试，不将异常堆栈或对象值暴露给面板。"""
        row = await self.repo.lock_cdc(
            claim.event.id, statuses=("processing",), lease_id=claim.lease_id
        )
        if row is None:
            return
        _retry_or_stop(row, row.attempts, "哨兵评估事务失败，请按事件 ID 查看服务端日志")
        await self.db.flush()

    async def snapshot(
        self, workspace_id: UUID, ontology_id: UUID, release_id: UUID | None
    ) -> CdcSnapshot:
        ontology = await self.ontologies.get_ontology(workspace_id, ontology_id)
        current = ontology.current_release_id
        if ontology.status == "archived" or (release_id is not None and release_id != current):
            raise ontology_error("release_context_changed", "当前发布已变化或本体已归档")
        if current is None:
            raise ontology_error("current_release_missing")
        # 正常的轮询间隙不报超时。已过投递或执行租约的任务也能在派发进程故障时被发现。
        cutoff = datetime.now(UTC) - timedelta(seconds=30)
        totals, warnings, overdue = await self.repo.cdc_counts(ontology_id, current, cutoff)
        counts = CdcCounts.model_validate(totals)
        errors = await self.repo.cdc_errors(ontology_id, current, dead_only=False)
        dead = []
        if counts.dead:
            dead = await self.repo.cdc_errors(ontology_id, current, dead_only=True)
        return CdcSnapshot(
            ontology_id=ontology_id,
            ontology_release_id=current,
            durable=counts,
            completed_with_errors=warnings,
            overdue=overdue,
            last_errors=[_error_view(row) for row in errors],
            dead_letters=[_error_view(row) for row in dead],
        )

    async def replay(
        self, workspace_id: UUID, ontology_id: UUID, event_id: UUID, expected_release_id: UUID
    ) -> CdcReplayResponse:
        """重放只重置当前发布的单条死信，沿用事件与因果链 ID，拒绝重复点击。"""
        ontology = await self.ontologies.get_ontology(workspace_id, ontology_id, for_update=True)
        if ontology.current_release_id != expected_release_id or ontology.status == "archived":
            raise ontology_error("release_context_changed", "当前发布已变化或已归档，无法重放")
        row = await self.repo.lock_cdc(
            event_id, ontology_id=ontology_id, release_id=expected_release_id
        )
        if row is None:
            raise ontology_error("sentinel_event_not_found")
        if row.status != "dead":
            raise ontology_error("sentinel_state_conflict", "事件已不在死信列表，请刷新后重试")
        row.attempts = 0
        row.publish_attempts = 0
        row.message_id = None
        row.lease_id = None
        row.last_error = None
        row.status = "pending"
        row.available_at = datetime.now(UTC)
        await self.db.flush()
        return CdcReplayResponse(event_id=event_id)
