from dataclasses import dataclass
from uuid import UUID

from sqlalchemy import func, literal, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from harness.domain.messages import UserMessage
from memory.models import (
    MemoryItemRecord,
    MemoryRevisionRecord,
    MemorySpaceRecord,
    TurnMemoryContextRecord,
)
from memory.repository import MemoryCatalogEntry
from session.models import SessionMessage, SessionTurnRecord


@dataclass(frozen=True)
class MemoryLexicalCandidate:
    """PostgreSQL 词法降级候选及其 trigram 相似度。"""

    entry: MemoryCatalogEntry
    trigram_similarity: float


class MemoryRecallRepository:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def get_context(
        self,
        workspace_id: UUID,
        user_id: UUID,
        turn_id: UUID,
        *,
        session_id: UUID,
    ) -> TurnMemoryContextRecord | None:
        """按可信租户边界读取已冻结的 Turn Memory Context。"""
        conditions = [
            SessionTurnRecord.id == turn_id,
            SessionTurnRecord.session_id == session_id,
            SessionTurnRecord.workspace_id == workspace_id,
            SessionTurnRecord.user_id == user_id,
            SessionTurnRecord.is_deleted.is_(False),
            TurnMemoryContextRecord.is_deleted.is_(False),
        ]
        stmt = (
            select(TurnMemoryContextRecord)
            .join(
                SessionTurnRecord,
                TurnMemoryContextRecord.turn_id == SessionTurnRecord.id,
            )
            .where(*conditions)
        )
        return (await self.db.scalars(stmt)).first()

    async def list_recent_user_texts(
        self,
        workspace_id: UUID,
        user_id: UUID,
        session_id: UUID,
        through_message_id: UUID,
        *,
        limit: int,
        context_id: UUID | None = None,
    ) -> list[str]:
        """读取最近原始用户请求，不包含 Hook continuation、Recall 注入，
        也不包含队友消息触发的自动回合起始消息（那是队友消息摘要，不是用户的话）。"""
        through_sequence = (
            select(SessionMessage.sequence)
            .where(
                SessionMessage.session_id == session_id,
                SessionMessage.id == through_message_id,
            )
            .scalar_subquery()
        )
        stmt = (
            select(SessionMessage.content)
            .join(
                SessionTurnRecord,
                SessionTurnRecord.started_message_id == SessionMessage.id,
            )
            .where(
                SessionTurnRecord.session_id == session_id,
                SessionTurnRecord.context_id == context_id,
                SessionTurnRecord.workspace_id == workspace_id,
                SessionTurnRecord.user_id == user_id,
                SessionTurnRecord.origin == "user",
                SessionTurnRecord.is_deleted.is_(False),
                SessionMessage.session_id == session_id,
                SessionMessage.turn_id == SessionTurnRecord.id,
                SessionMessage.sequence <= through_sequence,
                SessionMessage.role == "user",
                SessionMessage.is_deleted.is_(False),
            )
            .order_by(SessionMessage.sequence.desc())
            .limit(limit)
        )
        values = (await self.db.scalars(stmt)).all()
        texts: list[str] = []
        for value in reversed(values):
            # 带附件的提问以中立块数组保存，选择器只需要正文。
            text = UserMessage.from_content(value).text
            if text.strip():
                texts.append(text)
        return texts

    async def get_catalog_revisions(
        self,
        workspace_id: UUID,
        user_id: UUID,
        entries: list[MemoryCatalogEntry],
    ) -> list[MemoryRevisionRecord]:
        """按冻结 Catalog 的 ID 和版本读取不可变 Revision。"""
        if not entries:
            return []
        expected_pairs = [
            (MemoryRevisionRecord.memory_id == entry.id)
            & (MemoryRevisionRecord.revision == entry.version)
            & (MemoryItemRecord.scope_kind == entry.scope.kind)
            & (MemoryItemRecord.scope_id == entry.scope.target_id)
            for entry in entries
        ]
        stmt = (
            select(MemoryRevisionRecord)
            .join(MemoryItemRecord, MemoryRevisionRecord.memory_id == MemoryItemRecord.id)
            .join(MemorySpaceRecord, MemoryItemRecord.space_id == MemorySpaceRecord.id)
            .where(
                MemorySpaceRecord.workspace_id == workspace_id,
                MemorySpaceRecord.user_id == user_id,
                MemorySpaceRecord.is_deleted.is_(False),
                MemoryItemRecord.status == "active",
                MemoryItemRecord.is_deleted.is_(False),
                MemoryItemRecord.version == MemoryRevisionRecord.revision,
                or_(*expected_pairs),
            )
        )
        records = list(await self.db.scalars(stmt))
        # 按入参 entries 的顺序返回，查不到的条目直接跳过。
        by_pair = {(record.memory_id, record.revision): record for record in records}
        return [
            by_pair[(entry.id, entry.version)]
            for entry in entries
            if (entry.id, entry.version) in by_pair
        ]

    async def list_surfaced_revision_ids(
        self,
        workspace_id: UUID,
        user_id: UUID,
        session_id: UUID,
        *,
        exclude_turn_id: UUID,
    ) -> list[UUID]:
        """列出同一 Session 先前已呈现过的 Revision ID，保序去重由 Service 完成。"""
        stmt = (
            select(TurnMemoryContextRecord.selected_revision_ids)
            .join(
                SessionTurnRecord,
                TurnMemoryContextRecord.turn_id == SessionTurnRecord.id,
            )
            .where(
                SessionTurnRecord.session_id == session_id,
                SessionTurnRecord.workspace_id == workspace_id,
                SessionTurnRecord.user_id == user_id,
                SessionTurnRecord.id != exclude_turn_id,
                SessionTurnRecord.is_deleted.is_(False),
                TurnMemoryContextRecord.is_deleted.is_(False),
            )
            .order_by(TurnMemoryContextRecord.id)
        )
        # JSONB 保存 UUID 文本，查询边界还原为领域 ID。
        result: list[UUID] = []
        for values in await self.db.scalars(stmt):
            if not isinstance(values, list):
                continue
            for value in values:
                result.append(UUID(value))
        return result

    async def get_revisions_by_ids(
        self,
        workspace_id: UUID,
        user_id: UUID,
        revision_ids: list[UUID],
    ) -> list[MemoryRevisionRecord]:
        """按租户边界读取历史 Revision，包括已经归档的 Item。"""
        if not revision_ids:
            return []
        stmt = (
            select(MemoryRevisionRecord)
            .join(MemoryItemRecord, MemoryRevisionRecord.memory_id == MemoryItemRecord.id)
            .join(MemorySpaceRecord, MemoryItemRecord.space_id == MemorySpaceRecord.id)
            .where(
                MemorySpaceRecord.workspace_id == workspace_id,
                MemorySpaceRecord.user_id == user_id,
                MemoryRevisionRecord.id.in_(revision_ids),
            )
            .execution_options(include_deleted=True)
        )
        records = list(await self.db.scalars(stmt))
        # 按入参 revision_ids 的顺序返回，查不到的 ID 直接跳过。
        by_id = {record.id: record for record in records}
        return [by_id[revision_id] for revision_id in revision_ids if revision_id in by_id]

    async def search_lexical_candidates(
        self,
        workspace_id: UUID,
        user_id: UUID,
        query: str,
        catalog_entries: tuple[MemoryCatalogEntry, ...],
        *,
        limit: int,
    ) -> list[MemoryLexicalCandidate]:
        """在本 Turn 的 Catalog ID 和版本内计算 pg_trgm 相似度。"""
        if not catalog_entries:
            return []
        catalog_pairs = [
            (MemoryItemRecord.id == entry.id) & (MemoryItemRecord.version == entry.version)
            for entry in catalog_entries
        ]
        entries_by_id = {entry.id: entry for entry in catalog_entries}
        searchable = func.lower(MemoryItemRecord.name + literal(" ") + MemoryItemRecord.description)
        similarity = func.similarity(searchable, query.lower()).label("trigram_similarity")
        stmt = (
            select(
                MemoryItemRecord.id,
                similarity,
            )
            .join(MemorySpaceRecord, MemoryItemRecord.space_id == MemorySpaceRecord.id)
            .where(
                MemorySpaceRecord.workspace_id == workspace_id,
                MemorySpaceRecord.user_id == user_id,
                MemorySpaceRecord.is_deleted.is_(False),
                MemoryItemRecord.status == "active",
                MemoryItemRecord.is_deleted.is_(False),
                or_(*catalog_pairs),
            )
            .order_by(similarity.desc(), MemoryItemRecord.memory_key, MemoryItemRecord.id)
            .limit(limit)
        )
        rows = (await self.db.execute(stmt)).all()
        return [
            MemoryLexicalCandidate(
                entry=entries_by_id[row[0]],
                trigram_similarity=float(row[1] or 0),
            )
            for row in rows
        ]

    async def freeze_context(
        self,
        workspace_id: UUID,
        user_id: UUID,
        turn_id: UUID,
        *,
        session_id: UUID,
        space_id: UUID | None,
        catalog_version: int,
        selected_revision_ids: list[UUID],
        rendered_memories: str,
        selector_status: str,
        degraded_reason: str | None,
    ) -> tuple[TurnMemoryContextRecord, bool]:
        """事务中锁定 Turn；并发冻结时返回最先成功写入的 Context。"""
        turn_stmt = (
            select(SessionTurnRecord)
            .where(
                SessionTurnRecord.id == turn_id,
                SessionTurnRecord.session_id == session_id,
                SessionTurnRecord.workspace_id == workspace_id,
                SessionTurnRecord.user_id == user_id,
                SessionTurnRecord.is_deleted.is_(False),
            )
            .with_for_update(of=SessionTurnRecord)
        )
        turn = (await self.db.scalars(turn_stmt)).first()
        if turn is None:
            raise RuntimeError("冻结Memory上下文时找不到可信交互轮次")

        # 持有 Turn 行锁后再查一次：并发冻结时后到者直接复用先写入的 Context。
        existing = await self.get_context(workspace_id, user_id, turn_id, session_id=session_id)
        if existing is not None:
            return existing, False

        context = TurnMemoryContextRecord(
            turn_id=turn_id,
            space_id=space_id,
            catalog_version=catalog_version,
            selected_revision_ids=[str(revision_id) for revision_id in selected_revision_ids],
            rendered_memories=rendered_memories,
            selector_status=selector_status,
            degraded_reason=degraded_reason,
            byte_count=len(rendered_memories.encode("utf-8")),
        )
        self.db.add(context)
        # 第一次 flush 拿到 Context ID，再回填到 Turn 上。
        await self.db.flush()
        turn.memory_context_id = context.id
        await self.db.flush()
        await self.db.refresh(context)
        return context, True
