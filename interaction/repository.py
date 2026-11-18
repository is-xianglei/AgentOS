from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.orm import Session, selectinload

from interaction.models import (
    InteractionRequestRecord,
    RuntimeSuspensionRecord,
)


class InteractionRepository:
    def __init__(self, db: Session):
        self.db = db

    def create_suspension(
        self,
        session_id: int,
        turn_id: UUID,
        continuation_payload: dict[str, Any],
        resolution_policy: dict[str, Any],
    ) -> RuntimeSuspensionRecord:
        record = RuntimeSuspensionRecord(
            session_id=session_id,
            turn_id=turn_id,
            continuation_payload=continuation_payload,
            resolution_policy=resolution_policy,
            status="pending",
        )
        self.db.add(record)
        self.db.flush()
        self.db.refresh(record)
        return record

    def create_request(
        self,
        suspension: RuntimeSuspensionRecord,
        *,
        kind: str,
        request_payload: dict[str, Any],
        tool_call_id: int | None,
        tool_use_id: str | None,
        schema_version: int,
        sequence: int,
    ) -> InteractionRequestRecord:
        record = InteractionRequestRecord(
            suspension_id=suspension.id,
            session_id=suspension.session_id,
            turn_id=suspension.turn_id,
            tool_call_id=tool_call_id,
            tool_use_id=tool_use_id,
            kind=kind,
            schema_version=schema_version,
            sequence=sequence,
            status="pending",
            request_payload=request_payload,
        )
        self.db.add(record)
        self.db.flush()
        self.db.refresh(record)
        return record

    def get_suspension(self, suspension_id: UUID) -> RuntimeSuspensionRecord | None:
        stmt = (
            select(RuntimeSuspensionRecord)
            .where(RuntimeSuspensionRecord.id == suspension_id)
            .options(selectinload(RuntimeSuspensionRecord.requests))
        )
        return self.db.scalars(stmt).first()

    def get_suspension_for_update(
        self, suspension_id: UUID
    ) -> RuntimeSuspensionRecord | None:
        """加行锁读取暂停点；populate_existing 让锁内读到库中最新状态而非会话缓存。"""
        stmt = (
            select(RuntimeSuspensionRecord)
            .where(RuntimeSuspensionRecord.id == suspension_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return self.db.scalars(stmt).first()

    def get_active_suspension_for_update(
        self, session_id: int
    ) -> RuntimeSuspensionRecord | None:
        """加锁读取会话最近一个未结束（pending 或 resuming）的暂停点。"""
        stmt = (
            select(RuntimeSuspensionRecord)
            .where(
                RuntimeSuspensionRecord.session_id == session_id,
                RuntimeSuspensionRecord.status.in_(("pending", "resuming")),
            )
            .order_by(RuntimeSuspensionRecord.created_at.desc())
            .limit(1)
            .with_for_update()
        )
        return self.db.scalars(stmt).first()

    def get_pending_by_session(
        self, session_id: int
    ) -> RuntimeSuspensionRecord | None:
        stmt = (
            select(RuntimeSuspensionRecord)
            .where(
                RuntimeSuspensionRecord.session_id == session_id,
                RuntimeSuspensionRecord.status.in_(("pending", "resuming")),
            )
            .options(selectinload(RuntimeSuspensionRecord.requests))
            .order_by(RuntimeSuspensionRecord.created_at.desc())
            .limit(1)
        )
        return self.db.scalars(stmt).first()

    def list_requests(
        self,
        suspension_id: UUID,
        status: str | None = None,
        *,
        for_update: bool = False,
    ) -> list[InteractionRequestRecord]:
        stmt = select(InteractionRequestRecord).where(
            InteractionRequestRecord.suspension_id == suspension_id
        )
        if status is not None:
            stmt = stmt.where(InteractionRequestRecord.status == status)
        stmt = stmt.order_by(InteractionRequestRecord.sequence)
        if for_update:
            stmt = stmt.with_for_update()
        return list(self.db.scalars(stmt))

    def get_request(self, request_id: UUID) -> InteractionRequestRecord | None:
        return self.db.get(InteractionRequestRecord, request_id)

    def resolve_pending_request(
        self,
        request_id: UUID,
        response_payload: dict[str, Any],
        responded_by: int | None,
    ) -> bool:
        """决定的 CAS（§11.2）：只在请求仍是 pending 时写入响应，返回是否命中；0 行即已被决定或已失效。"""
        stmt = (
            update(InteractionRequestRecord)
            .where(
                InteractionRequestRecord.id == request_id,
                InteractionRequestRecord.status == "pending",
            )
            .values(
                status="resolved",
                response_payload=response_payload,
                responded_by=responded_by,
                responded_at=datetime.now(UTC),
            )
            .execution_options(synchronize_session=False)
        )
        return (self.db.execute(stmt).rowcount or 0) > 0

    def refresh_request(self, request_id: UUID) -> InteractionRequestRecord | None:
        """按库里最新状态重读请求（条件 UPDATE 之后，会话缓存里的对象已过期）。"""
        stmt = (
            select(InteractionRequestRecord)
            .where(InteractionRequestRecord.id == request_id)
            .execution_options(populate_existing=True)
        )
        return self.db.scalars(stmt).first()

    def get_turn_suspension(
        self, turn_id: UUID, statuses: tuple[str, ...]
    ) -> RuntimeSuspensionRecord | None:
        """轮次最近一个处于这些状态的暂停点。"""
        stmt = (
            select(RuntimeSuspensionRecord)
            .where(
                RuntimeSuspensionRecord.turn_id == turn_id,
                RuntimeSuspensionRecord.status.in_(statuses),
            )
            .order_by(RuntimeSuspensionRecord.created_at.desc())
            .limit(1)
            .execution_options(populate_existing=True)
        )
        return self.db.scalars(stmt).first()

    def end_open_suspensions(self, turn_id: UUID, status: str) -> int:
        """轮次走到终态时把它还没完结的暂停点（pending、resuming）改为终态，请求一并失效；返回改了几个。"""
        now = datetime.now(UTC)
        open_ids = select(RuntimeSuspensionRecord.id).where(
            RuntimeSuspensionRecord.turn_id == turn_id,
            RuntimeSuspensionRecord.status.in_(("pending", "resuming")),
        )
        self.db.execute(
            update(InteractionRequestRecord)
            .where(
                InteractionRequestRecord.suspension_id.in_(open_ids),
                InteractionRequestRecord.status == "pending",
            )
            .values(status="expired", responded_at=now)
            .execution_options(synchronize_session=False)
        )
        result = self.db.execute(
            update(RuntimeSuspensionRecord)
            .where(
                RuntimeSuspensionRecord.turn_id == turn_id,
                RuntimeSuspensionRecord.status.in_(("pending", "resuming")),
            )
            .values(
                status=status,
                version=RuntimeSuspensionRecord.version + 1,
                resolved_at=now,
            )
            .execution_options(synchronize_session=False)
        )
        return result.rowcount or 0

    def count_pending_requests(self, suspension_id: UUID) -> int:
        stmt = select(func.count()).select_from(InteractionRequestRecord).where(
            InteractionRequestRecord.suspension_id == suspension_id,
            InteractionRequestRecord.status == "pending",
        )
        return int(self.db.scalar(stmt) or 0)

    def cancel_request(
        self,
        request: InteractionRequestRecord,
        responded_by: int | None,
    ) -> InteractionRequestRecord:
        request.status = "cancelled"
        request.responded_by = responded_by
        request.responded_at = datetime.now(UTC)
        self.db.flush()
        self.db.refresh(request)
        return request

    def update_suspension_status(
        self,
        suspension: RuntimeSuspensionRecord,
        status: str,
        *,
        terminal: bool = False,
    ) -> RuntimeSuspensionRecord:
        """更新暂停点状态并递增版本号；进入终态时记录结束时间，否则清空。"""
        suspension.status = status
        suspension.version += 1
        suspension.resolved_at = datetime.now(UTC) if terminal else None
        self.db.flush()
        self.db.refresh(suspension)
        return suspension

    def update_continuation(
        self,
        suspension: RuntimeSuspensionRecord,
        continuation_payload: dict[str, Any],
    ) -> RuntimeSuspensionRecord:
        suspension.continuation_payload = continuation_payload
        suspension.version += 1
        self.db.flush()
        self.db.refresh(suspension)
        return suspension
