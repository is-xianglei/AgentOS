"""session 域对 harness 会话存储端口的生产实现（动作层，docs/short-transaction-design.md §3.1）。

数据层 SessionService 是同步的，harness/app/session_port.py 的 SessionStore 与 TurnLeaseStore 是 async 的，
DatabaseSessionStore 把两者接起来：持有调用方给出的 AsyncSession，每个方法经 run_sync 原样转发给
SessionService。读写规则都在 SessionService，这里不做校验；事务边界与提交时点仍由调用方决定
（运行时的回合事务、执行包装层的短会话），与转换前 SessionService 直接充当端口实现时完全相同。

第 2 步过渡层：端口在第 10 步退役时一并删除（§18）。
"""

from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from harness.app.session_port import (
    MessageDraft,
    PartialLoader,
    TurnExecutionState,
    TurnTermination,
)
from core.wake import WakeHint
from session.models import SessionMessage, SessionRecord, SessionTurnRecord
from session.service import Admission, SessionService


class DatabaseSessionStore:
    """会话存储的数据库实现，结构化满足 SessionStore 与 TurnLeaseStore；绑定传入的数据库会话。"""

    def __init__(self, db: AsyncSession) -> None:
        self.db = db

    # ---- MessageWriter ----

    async def add_message(
        self,
        session_id: int,
        role: str,
        content: Any,
        turn_id: UUID | None = None,
        provider: str | None = None,
        model: str | None = None,
        stream_offset: int | None = None,
    ) -> SessionMessage:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).add_message(
                session_id,
                role,
                content,
                turn_id=turn_id,
                provider=provider,
                model=model,
                stream_offset=stream_offset,
            )
        )

    # ---- TurnStateStore ----

    async def runtime_model_options(self, session_id: int) -> SessionRecord:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).runtime_model_options(session_id)
        )

    async def get(self, session_id: int) -> SessionRecord | None:
        return await self.db.run_sync(lambda sync_db: SessionService(sync_db).get(session_id))

    async def get_required(self, session_id: int) -> SessionRecord:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).get_required(session_id)
        )

    async def lock_required(self, session_id: int) -> SessionRecord:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).lock_required(session_id)
        )

    async def ensure_interaction_resumable(self, session_id: int) -> SessionRecord:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).ensure_interaction_resumable(session_id)
        )

    async def admit_message(
        self,
        session_id: int | None,
        content: str,
        user_id: int,
        workspace_id: int,
        agent_id: int | None = None,
        workflow_id: int | None = None,
        model_options: dict[str, Any] | None = None,
        team_definition_id: int | None = None,
        additional_context: str | None = None,
    ) -> Admission:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).admit_message(
                session_id,
                content,
                user_id,
                workspace_id,
                agent_id,
                workflow_id,
                model_options,
                team_definition_id,
                additional_context,
            )
        )

    async def message_mode(
        self,
        session_id: int | None,
        user_id: int,
        workspace_id: int,
        agent_id: int | None = None,
        team_definition_id: int | None = None,
        model_options: dict[str, Any] | None = None,
    ) -> str:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).message_mode(
                session_id, user_id, workspace_id, agent_id, team_definition_id, model_options
            )
        )

    async def latest_turn_id(self, session_id: int) -> UUID | None:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).latest_turn_id(session_id)
        )

    async def get_turn(self, turn_id: UUID) -> SessionTurnRecord | None:
        return await self.db.run_sync(lambda sync_db: SessionService(sync_db).get_turn(turn_id))

    async def get_turn_required(self, turn_id: UUID) -> SessionTurnRecord:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).get_turn_required(turn_id)
        )

    async def started_text(self, turn_id: UUID) -> str:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).started_text(turn_id)
        )

    async def claim_turn_lease(self, turn_id: UUID, owner: str, lease_seconds: float) -> int:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).claim_turn_lease(turn_id, owner, lease_seconds)
        )

    async def lock_owned_turn(
        self,
        session_id: int,
        turn_id: UUID,
        owner: str,
    ) -> tuple[SessionRecord, SessionTurnRecord]:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).lock_owned_turn(session_id, turn_id, owner)
        )

    async def complete_workflow_turn(
        self,
        session_id: int,
        turn_id: UUID,
        owner: str,
        completed_message_id: int,
    ) -> tuple[WakeHint, ...]:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).complete_workflow_turn(
                session_id, turn_id, owner, completed_message_id
            )
        )

    async def fail_workflow_turn(
        self, session_id: int, turn_id: UUID, owner: str
    ) -> tuple[WakeHint, ...]:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).fail_workflow_turn(session_id, turn_id, owner)
        )

    async def cancel_interaction_turn(self, turn_id: UUID) -> tuple[WakeHint, ...]:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).cancel_interaction_turn(turn_id)
        )

    async def release_turn_for_detached_end(
        self,
        session: SessionRecord,
        turn: SessionTurnRecord,
    ) -> TurnTermination:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).release_turn_for_detached_end(session, turn)
        )

    # ---- TurnLeaseStore ----

    async def renew_turn_lease(self, turn_id: UUID, owner: str, lease_seconds: float) -> bool:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).renew_turn_lease(turn_id, owner, lease_seconds)
        )

    async def reserve_turn_offsets(self, turn_id: UUID, owner: str, count: int) -> int:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).reserve_turn_offsets(turn_id, owner, count)
        )

    async def verify_turn_lease(self, turn_id: UUID, owner: str) -> None:
        await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).verify_turn_lease(turn_id, owner)
        )

    async def finish_turn_execution(
        self,
        session_id: int,
        turn_id: UUID,
        owner: str,
        *,
        partial: list[MessageDraft] | None = None,
        interrupted_session_status: str = "failed",
        hand_back: bool = False,
    ) -> TurnTermination | None:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).finish_turn_execution(
                session_id,
                turn_id,
                owner,
                partial=partial,
                interrupted_session_status=interrupted_session_status,
                hand_back=hand_back,
            )
        )

    async def release_turn_lease(self, turn_id: UUID, owner: str) -> None:
        await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).release_turn_lease(turn_id, owner)
        )

    async def cancel_turn_execution(
        self,
        session_id: int,
        turn_id: UUID,
        *,
        partial_loader: PartialLoader | None = None,
    ) -> TurnTermination:
        """加锁校验 → 锁内读取半截回答 → 收尾，三步在同一事务里，锁一直持有到调用方提交。

        半截回答来自事件流（非数据库 I/O），不能进同步数据层，所以在两段同步调用之间读取；
        只有轮次仍是 running 时才读，与拆分前一致。
        """
        session, turn = await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).lock_turn_for_cancel(session_id, turn_id)
        )
        partial: list[MessageDraft] = []
        if turn.status == "running" and partial_loader is not None:
            partial = await partial_loader()
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).finish_turn_cancel(session, turn, partial)
        )

    async def input_turn(self, input_id: int) -> UUID | None:
        return await self.db.run_sync(lambda sync_db: SessionService(sync_db).input_turn(input_id))

    async def get_turn_execution(self, turn_id: UUID) -> TurnExecutionState | None:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).get_turn_execution(turn_id)
        )

    async def get_session_turn_execution(
        self,
        session_id: int,
        turn_id: UUID,
    ) -> TurnExecutionState:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).get_session_turn_execution(session_id, turn_id)
        )
