"""interaction 域的动作层（docs/short-transaction-design.md §3.1）：运行时读写暂停点与交互请求的转发器。

数据层 InteractionService 是同步的；运行时持有 AsyncSession，InteractionRecords 在调用方的事务里经 run_sync
原样转发，校验、加锁顺序与写入规则都在 InteractionService，事务边界与提交时点不变。
第 2 步过渡层，运行时改走网关后删除（§18）。
"""

from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from interaction.models import InteractionRequestRecord, RuntimeSuspensionRecord
from interaction.schemas import InteractionRequestCreate
from interaction.service import InteractionService


class InteractionRecords:
    """运行时挂起、响应、取消与恢复人工交互的数据入口，绑定传入的数据库会话。"""

    def __init__(self, db: AsyncSession) -> None:
        self.db = db

    async def create_suspension_with_request(
        self,
        session_id: int,
        turn_id: UUID,
        continuation_payload: dict[str, Any],
        resolution_policy: dict[str, Any],
        request: InteractionRequestCreate,
    ) -> tuple[RuntimeSuspensionRecord, InteractionRequestRecord]:
        return await self.db.run_sync(
            lambda sync_db: InteractionService(sync_db).create_suspension_with_request(
                session_id,
                turn_id,
                continuation_payload,
                resolution_policy,
                request,
            )
        )

    async def continue_suspension_with_request(
        self,
        suspension_id: UUID,
        continuation_payload: dict[str, Any],
        request: InteractionRequestCreate,
    ) -> tuple[RuntimeSuspensionRecord, InteractionRequestRecord]:
        return await self.db.run_sync(
            lambda sync_db: InteractionService(sync_db).continue_suspension_with_request(
                suspension_id,
                continuation_payload,
                request,
            )
        )

    async def get_pending(
        self, session_id: int
    ) -> tuple[RuntimeSuspensionRecord, list[InteractionRequestRecord]] | None:
        return await self.db.run_sync(
            lambda sync_db: InteractionService(sync_db).get_pending(session_id)
        )

    async def get_request_required(
        self,
        request_id: UUID,
        *,
        session_id: int | None = None,
    ) -> InteractionRequestRecord:
        return await self.db.run_sync(
            lambda sync_db: InteractionService(sync_db).get_request_required(
                request_id,
                session_id=session_id,
            )
        )

    async def get_suspension_required(
        self,
        suspension_id: UUID,
        *,
        session_id: int | None = None,
    ) -> RuntimeSuspensionRecord:
        return await self.db.run_sync(
            lambda sync_db: InteractionService(sync_db).get_suspension_required(
                suspension_id,
                session_id=session_id,
            )
        )

    async def lock_suspension_required(
        self,
        suspension_id: UUID,
        *,
        session_id: int | None = None,
    ) -> RuntimeSuspensionRecord:
        return await self.db.run_sync(
            lambda sync_db: InteractionService(sync_db).lock_suspension_required(
                suspension_id,
                session_id=session_id,
            )
        )

    async def resolve_request(
        self,
        request_id: UUID,
        response_payload: dict[str, Any],
        responded_by: int | None,
        *,
        session_id: int | None = None,
        expected_kind: str | None = None,
    ) -> tuple[InteractionRequestRecord, RuntimeSuspensionRecord]:
        return await self.db.run_sync(
            lambda sync_db: InteractionService(sync_db).resolve_request(
                request_id,
                response_payload,
                responded_by,
                session_id=session_id,
                expected_kind=expected_kind,
            )
        )

    async def cancel_suspension(
        self,
        suspension_id: UUID,
        responded_by: int | None = None,
        *,
        session_id: int | None = None,
    ) -> tuple[RuntimeSuspensionRecord, list[InteractionRequestRecord]]:
        return await self.db.run_sync(
            lambda sync_db: InteractionService(sync_db).cancel_suspension(
                suspension_id,
                responded_by,
                session_id=session_id,
            )
        )

    async def mark_suspension_resolved(self, suspension_id: UUID) -> RuntimeSuspensionRecord:
        return await self.db.run_sync(
            lambda sync_db: InteractionService(sync_db).mark_suspension_resolved(suspension_id)
        )
