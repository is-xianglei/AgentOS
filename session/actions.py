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
from session.models import SessionMessage, SessionRecord, SessionSnapshot, SessionTurnRecord
from session.service import SessionService


class DatabaseSessionStore:
    """会话存储的数据库实现，结构化满足 SessionStore 与 TurnLeaseStore；绑定传入的数据库会话。"""

    def __init__(self, db: AsyncSession) -> None:
        self.db = db

    # ---- TurnContextStore ----

    async def add_message(
        self,
        session_id: int,
        role: str,
        content: Any,
        turn_id: UUID | None = None,
        provider: str | None = None,
        model: str | None = None,
    ) -> SessionMessage:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).add_message(
                session_id,
                role,
                content,
                turn_id=turn_id,
                provider=provider,
                model=model,
            )
        )

    async def save_compact_snapshot(
        self,
        session_id: int,
        messages: list[dict[str, Any]],
        summary: str,
        through_message_id: int,
    ) -> SessionSnapshot:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).save_compact_snapshot(
                session_id,
                messages,
                summary,
                through_message_id,
            )
        )

    async def load_context_for_turn(
        self,
        turn: SessionTurnRecord,
        additional_context: str | None = None,
        rendered_memories: str | None = None,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int | None]:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).load_context_for_turn(
                turn,
                additional_context,
                rendered_memories,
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

    async def prepare_for_message(
        self,
        session_id: int | None,
        content: str,
        user_id: int,
        workspace_id: int,
        agent_id: int | None = None,
        workflow_id: int | None = None,
        model_options: dict[str, Any] | None = None,
        team_definition_id: int | None = None,
    ) -> SessionRecord:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).prepare_for_message(
                session_id,
                content,
                user_id,
                workspace_id,
                agent_id,
                workflow_id,
                model_options,
                team_definition_id,
            )
        )

    async def set_status(self, session: SessionRecord, status: str) -> SessionRecord:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).set_status(session, status)
        )

    async def start_turn(
        self,
        session: SessionRecord,
        user_id: int,
        workspace_id: int,
        content: str,
    ) -> tuple[SessionTurnRecord, SessionMessage]:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).start_turn(
                session,
                user_id,
                workspace_id,
                content,
            )
        )

    async def lock_for_team_turn(
        self,
        session_id: int,
        max_auto_turns: int,
    ) -> SessionRecord | None:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).lock_for_team_turn(session_id, max_auto_turns)
        )

    async def start_team_turn(self, session: SessionRecord, content: str) -> SessionTurnRecord:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).start_team_turn(session, content)
        )

    async def running_team_turn(self, session_id: int) -> UUID | None:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).running_team_turn(session_id)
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

    async def mark_turn_status(
        self,
        turn: SessionTurnRecord,
        status: str,
        completed_message_id: int | None = None,
    ) -> SessionTurnRecord:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).mark_turn_status(
                turn,
                status,
                completed_message_id,
            )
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
    ) -> TurnTermination:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).finish_turn_execution(
                session_id,
                turn_id,
                owner,
                partial=partial,
                interrupted_session_status=interrupted_session_status,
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

    async def list_reapable_turn_ids(self, *, include_unleased_running: bool) -> list[UUID]:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).list_reapable_turn_ids(
                include_unleased_running=include_unleased_running,
            )
        )

    async def reap_turn(
        self,
        turn_id: UUID,
        *,
        include_unleased_running: bool,
    ) -> TurnTermination | None:
        return await self.db.run_sync(
            lambda sync_db: SessionService(sync_db).reap_turn(
                turn_id,
                include_unleased_running=include_unleased_running,
            )
        )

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
