from datetime import UTC, datetime
from typing import Any, cast
from uuid import UUID

from sqlalchemy import CursorResult, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from interaction.models import (
    InteractionRequestRecord,
    RuntimeSuspensionRecord,
)


class InteractionRepository:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def create_suspension(
        self,
        session_id: UUID,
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
        await self.db.flush()
        await self.db.refresh(record)
        return record

    async def create_request(
        self,
        suspension: RuntimeSuspensionRecord,
        *,
        kind: str,
        request_payload: dict[str, Any],
        tool_call_id: UUID | None,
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
        await self.db.flush()
        await self.db.refresh(record)
        return record

    async def get_suspension(self, suspension_id: UUID) -> RuntimeSuspensionRecord | None:
        stmt = (
            select(RuntimeSuspensionRecord)
            .where(RuntimeSuspensionRecord.id == suspension_id)
            .options(selectinload(RuntimeSuspensionRecord.requests))
        )
        return (await self.db.scalars(stmt)).first()

    async def get_suspension_for_update(
        self, suspension_id: UUID
    ) -> RuntimeSuspensionRecord | None:
        """加行锁读取暂停点；populate_existing 让锁内读到库中最新状态而非会话缓存。"""
        stmt = (
            select(RuntimeSuspensionRecord)
            .where(RuntimeSuspensionRecord.id == suspension_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return (await self.db.scalars(stmt)).first()

    async def get_active_suspension_for_update(
        self, session_id: UUID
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
        return (await self.db.scalars(stmt)).first()

    async def get_pending_by_session(
        self, session_id: UUID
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
        return (await self.db.scalars(stmt)).first()

    async def list_requests(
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
        return list(await self.db.scalars(stmt))

    async def get_request(self, request_id: UUID) -> InteractionRequestRecord | None:
        return await self.db.get(InteractionRequestRecord, request_id)

    async def resolve_pending_request(
        self,
        request_id: UUID,
        response_payload: dict[str, Any],
        responded_by: UUID | None,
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
        result = await self.db.execute(stmt)
        return (cast(CursorResult[Any], result).rowcount or 0) > 0

    async def refresh_request(self, request_id: UUID) -> InteractionRequestRecord | None:
        """按库里最新状态重读请求（条件 UPDATE 之后，会话缓存里的对象已过期）。"""
        stmt = (
            select(InteractionRequestRecord)
            .where(InteractionRequestRecord.id == request_id)
            .execution_options(populate_existing=True)
        )
        return (await self.db.scalars(stmt)).first()

    async def get_turn_suspension(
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
        return (await self.db.scalars(stmt)).first()

    async def end_open_suspensions(self, turn_id: UUID, status: str) -> int:
        """轮次走到终态时把它还没完结的暂停点（pending、resuming）改为终态，请求一并失效；返回改了几个。"""
        now = datetime.now(UTC)
        open_ids = select(RuntimeSuspensionRecord.id).where(
            RuntimeSuspensionRecord.turn_id == turn_id,
            RuntimeSuspensionRecord.status.in_(("pending", "resuming")),
        )
        await self.db.execute(
            update(InteractionRequestRecord)
            .where(
                InteractionRequestRecord.suspension_id.in_(open_ids),
                InteractionRequestRecord.status == "pending",
            )
            .values(status="expired", responded_at=now)
            .execution_options(synchronize_session=False)
        )
        result = await self.db.execute(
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
        return cast(CursorResult[Any], result).rowcount or 0

    async def count_pending_requests(self, suspension_id: UUID) -> int:
        stmt = select(func.count()).select_from(InteractionRequestRecord).where(
            InteractionRequestRecord.suspension_id == suspension_id,
            InteractionRequestRecord.status == "pending",
        )
        return int(await self.db.scalar(stmt) or 0)

    async def cancel_request(
        self,
        request: InteractionRequestRecord,
        responded_by: UUID | None,
    ) -> InteractionRequestRecord:
        request.status = "cancelled"
        request.responded_by = responded_by
        request.responded_at = datetime.now(UTC)
        await self.db.flush()
        await self.db.refresh(request)
        return request

    async def update_suspension_status(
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
        await self.db.flush()
        await self.db.refresh(suspension)
        return suspension

    async def update_continuation(
        self,
        suspension: RuntimeSuspensionRecord,
        continuation_payload: dict[str, Any],
    ) -> RuntimeSuspensionRecord:
        suspension.continuation_payload = continuation_payload
        suspension.version += 1
        await self.db.flush()
        await self.db.refresh(suspension)
        return suspension
