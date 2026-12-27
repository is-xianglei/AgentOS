"""记忆召回的数据层：读取已冻结结果、准备选择器输入、词法降级与冻结写入（同步，只 flush 不提交）。

选择器模型调用夹在「准备输入」与「冻结写入」之间，由 memory/recall/actions.py 的 MemoryRecallRunner 编排：
读取操作取已冻结结果与选择器输入 → 事务外调选择器模型 → 带轮次执行权检查的冻结写（条件：本轮还没冻结），
冻结后同一轮次再召回直接读回，续跑幂等。脚本在本模块末尾。
"""

import html
import logging
import re
import unicodedata
from dataclasses import dataclass
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from core.errors import AgentException
from harness.domain.memory import TurnRef
from memory.models import MemoryRevisionRecord, TurnMemoryContextRecord
from memory.recall.repository import (
    MemoryLexicalCandidate,
    MemoryRecallRepository,
)
from memory.repository import MemoryCatalogEntry, MemoryRepository
from memory.scope import USER_SCOPE, MemoryScope
from memory.service import MemoryService, RenderedMemoryCatalog
from session.service import SessionService

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class MemorySelection:
    """选择器给出的 Memory ID（按相关性从高到低）；降级为词法选择时带原因。"""

    memory_ids: tuple[UUID, ...]
    degraded_reason: str | None = None


@dataclass(frozen=True)
class RecallInput:
    """选择器的输入：本轮渲染的 Catalog，与截至本轮起始消息的最近用户请求（已按字符上限截取）。"""

    turn: TurnRef
    catalog: RenderedMemoryCatalog
    recent_texts: tuple[str, ...]


@dataclass(frozen=True)
class FrozenMemory:
    """仅向本轮请求提供通过范围和相关性筛选的正文。"""

    rendered_memories: str

    @classmethod
    def of(cls, context: TurnMemoryContextRecord) -> FrozenMemory:
        # 旧版带目录的快照没有做范围筛选，保留审计原文，续跑和子代理都不复用。
        if context.rendered_catalog:
            return cls("")
        return cls(context.rendered_memories)


@dataclass(frozen=True)
class FrozenRecall:
    """冻结写入的结果：冻结的上下文，以及本次选中的条数与选择器状态（供动作层记日志）。"""

    memory: FrozenMemory
    selected_count: int
    selector_status: str


def deduplicate_ids(values: list[UUID]) -> list[UUID]:
    """按首次出现的顺序去重。"""
    return list(dict.fromkeys(values))


class MemoryRecallService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = MemoryRecallRepository(db)
        self.memory_repo = MemoryRepository(db)
        self.memory_service = MemoryService(db)

    async def get_frozen_context(
        self,
        workspace_id: UUID,
        user_id: UUID,
        turn_id: UUID,
        *,
        session_id: UUID,
    ) -> FrozenMemory | None:
        """只读取 Turn 已冻结的 Memory 上下文，不触发召回；轮次须属于给定租户和会话。

        子代理据此继承父 Turn 的召回结果；父 Turn 未冻结或不在该会话下时返回 None。
        """
        context = await self.repo.get_context(workspace_id, user_id, turn_id, session_id=session_id)
        if context is None:
            return None
        return FrozenMemory.of(context)

    async def load_input(
        self,
        workspace_id: UUID,
        user_id: UUID,
        turn_id: UUID,
        *,
        session_id: UUID,
    ) -> RecallInput:
        """先限定本轮的应用或会话，再给选择器提供候选摘要和同一绑定下的最近请求。"""
        sessions = SessionService(self.db)
        turn = await sessions.get_turn_required(turn_id)
        if (
            turn.workspace_id != workspace_id
            or turn.user_id != user_id
            or turn.session_id != session_id
        ):
            raise AgentException.message("记忆召回的轮次归属不一致")
        application_id = await sessions.application_id_for_turn(turn)
        scope = MemoryScope.for_turn(session_id, turn.context_id, application_id)
        catalog = await self.memory_service.get_rendered_catalog(
            workspace_id, user_id, local_scope=scope,
        )
        recent_texts = await self.repo.list_recent_user_texts(
            workspace_id,
            user_id,
            session_id,
            turn.started_message_id,
            limit=3,
            context_id=turn.context_id,
        )
        ref = TurnRef(workspace_id, user_id, session_id, turn_id)
        return RecallInput(ref, catalog, tuple(self._limit_recent_texts(recent_texts)))

    async def fallback_select(
        self,
        workspace_id: UUID,
        user_id: UUID,
        entries: tuple[MemoryCatalogEntry, ...],
        recent_texts: tuple[str, ...],
    ) -> list[UUID]:
        """选择器不可用时的词法降级：trigram 候选按词重叠与相似度排序。"""
        query = "\n".join(recent_texts)
        # pg_trgm 查询失败会让事务进入 aborted，用 SAVEPOINT 隔离，失败时本轮不注入正文。
        try:
            async with self.db.begin_nested():
                candidates = await self.repo.search_lexical_candidates(
                    workspace_id,
                    user_id,
                    query,
                    entries,
                    limit=len(entries),
                )
        except Exception:
            logger.exception("Memory词法降级失败，当前Turn不注入相关正文")
            return []
        return self._rank_lexical_candidates(query, candidates)

    async def freeze(
        self,
        workspace_id: UUID,
        user_id: UUID,
        turn_id: UUID,
        *,
        session_id: UUID,
        recall_input: RecallInput,
        selection: MemorySelection,
    ) -> FrozenRecall:
        """按选择结果取回正文、套用会话预算并冻结本轮上下文；只写入、不提交。

        冻结结果由调用方提交，独立数据库会话里的子代理提交后才能读到。
        """
        if recall_input.turn != TurnRef(workspace_id, user_id, session_id, turn_id):
            raise AgentException.message("记忆选择结果不属于当前轮次")
        catalog = recall_input.catalog
        # 按选择顺序取回冻结 Catalog 中对应版本的 Revision 正文。
        entries_by_id = {entry.id: entry for entry in catalog.snapshot.entries}
        selected_entries = [
            entries_by_id[memory_id]
            for memory_id in dict.fromkeys(selection.memory_ids)
            if memory_id in entries_by_id
        ]
        if any(entry.scope != USER_SCOPE for entry in selected_entries):
            # 选择器在事务外执行。此时应用可能已被删除、关闭或撤权。
            sessions = SessionService(self.db)
            turn = await sessions.get_turn_required(turn_id)
            application_id = await sessions.application_id_for_turn(turn)
            scope = MemoryScope.for_turn(session_id, turn.context_id, application_id)
            selected_entries = [
                entry for entry in selected_entries if entry.scope in (USER_SCOPE, scope)
            ]
        revisions = await self.repo.get_catalog_revisions(
            workspace_id,
            user_id,
            selected_entries,
        )
        selected_revisions, rendered_memories = await self._apply_session_budget(
            workspace_id,
            user_id,
            session_id,
            turn_id,
            revisions,
        )
        if selection.degraded_reason is not None:
            selector_status = "degraded"
        elif selected_revisions:
            selector_status = "selected"
        else:
            selector_status = "empty"
        context, created = await self.repo.freeze_context(
            workspace_id,
            user_id,
            turn_id,
            session_id=session_id,
            space_id=catalog.snapshot.space_id,
            catalog_version=catalog.snapshot.catalog_version,
            selected_revision_ids=[revision.id for revision in selected_revisions],
            rendered_memories=rendered_memories,
            selector_status=selector_status,
            degraded_reason=selection.degraded_reason,
        )
        # 仅在真正新建冻结上下文时回写使用热度，命中已有上下文时不重复累加。
        # 热度是统计信息，失败不得影响主链路；但失败语句会让整个事务进入 aborted，
        # 故必须包在 SAVEPOINT 内回滚，否则外层提交上下文时仍会一起失败。
        if created and selected_revisions:
            item_ids = list({revision.memory_id for revision in selected_revisions})
            try:
                async with self.db.begin_nested():
                    await self.memory_repo.touch_used_items(
                        workspace_id,
                        user_id,
                        item_ids,
                    )
            except Exception:
                logger.exception(
                    "回写Memory使用热度失败，不影响主链路",
                    extra={"turn_id": str(turn_id), "item_ids": item_ids},
                )
        return FrozenRecall(
            FrozenMemory.of(context), len(context.selected_revision_ids), context.selector_status,
        )

    async def _apply_session_budget(
        self,
        workspace_id: UUID,
        user_id: UUID,
        session_id: UUID,
        turn_id: UUID,
        revisions: list[MemoryRevisionRecord],
    ) -> tuple[list[MemoryRevisionRecord], str]:
        if not revisions:
            return [], ""
        previous_ids = deduplicate_ids(
            await self.repo.list_surfaced_revision_ids(
                workspace_id,
                user_id,
                session_id,
                exclude_turn_id=turn_id,
            )
        )
        previous_revisions = await self.repo.get_revisions_by_ids(
            workspace_id,
            user_id,
            previous_ids,
        )
        # 会话预算按「本会话呈现过的不同 Revision」累计字节数，重复呈现不重复计费。
        surfaced_ids = {revision.id for revision in previous_revisions}
        used_bytes = sum(
            len(self._render_memory_block(revision).encode("utf-8"))
            for revision in previous_revisions
        )

        selected: list[MemoryRevisionRecord] = []
        blocks: list[str] = []
        for revision in revisions[: settings.memory_recall_max_items]:
            block = self._render_memory_block(revision)
            block_bytes = len(block.encode("utf-8"))
            if revision.id in surfaced_ids:
                # 之前呈现过的 Revision 已计入预算，直接再次注入。
                selected.append(revision)
                blocks.append(block)
                continue
            if used_bytes + block_bytes > settings.memory_session_max_bytes:
                # 放不下的跳过，后面体积更小的 Revision 仍可能放得下。
                continue
            selected.append(revision)
            blocks.append(block)
            surfaced_ids.add(revision.id)
            used_bytes += block_bytes

        if not blocks:
            return selected, ""
        rendered = (
            '<relevant_memories data-trust="historical-reference">\n'
            + "\n".join(blocks)
            + "\n</relevant_memories>"
        )
        return selected, rendered

    @staticmethod
    def _render_memory_block(revision: MemoryRevisionRecord) -> str:
        """渲染单条 Memory：先按行数截断、去掉控制字符，再转义并按字节截断。"""
        lines = revision.body.splitlines()[: settings.memory_recall_item_max_lines]
        body = "\n".join(lines)
        # 只保留换行和制表符，其余控制字符（Cc 类）一律去掉。
        body = "".join(
            char for char in body if char in {"\n", "\t"} or unicodedata.category(char) != "Cc"
        )
        escaped = MemoryRecallService._escape_truncate_utf8(
            body,
            settings.memory_recall_item_max_bytes,
        )
        return (
            f'  <memory id="{revision.memory_id}" type="{revision.memory_type}" '
            f'revision="{revision.revision}">\n'
            f"{escaped}\n"
            "  </memory>"
        )

    @staticmethod
    def _escape_truncate_utf8(value: str, max_bytes: int) -> str:
        """在完整字符边界转义和截断，避免产生残缺 XML 实体。"""
        parts: list[str] = []
        used_bytes = 0
        for char in value:
            escaped = "&#96;" if char == "`" else html.escape(char, quote=False)
            escaped_bytes = len(escaped.encode("utf-8"))
            if used_bytes + escaped_bytes > max_bytes:
                break
            parts.append(escaped)
            used_bytes += escaped_bytes
        return "".join(parts)

    @staticmethod
    def _limit_recent_texts(values: list[str]) -> list[str]:
        """从最近一条往前取，总字符数不超过上限；超长的那条只保留末尾部分。"""
        remaining = settings.memory_selector_query_max_chars
        selected: list[str] = []
        for value in reversed(values):
            if remaining <= 0:
                break
            text = value if len(value) <= remaining else value[-remaining:]
            selected.append(text)
            remaining -= len(text)
        return list(reversed(selected))

    @staticmethod
    def _rank_lexical_candidates(
        query: str,
        candidates: list[MemoryLexicalCandidate],
    ) -> list[UUID]:
        """标题命中词权重 3、摘要命中词权重 1，再加 trigram 相似度；同分按 key、ID 排序。"""
        query_tokens = MemoryRecallService._tokens(query)
        scored: list[tuple[float, str, UUID]] = []
        for candidate in candidates:
            name_overlap = len(query_tokens & MemoryRecallService._tokens(candidate.entry.name))
            description_overlap = len(
                query_tokens & MemoryRecallService._tokens(candidate.entry.description)
            )
            score = 3 * name_overlap + description_overlap + candidate.trigram_similarity
            if score > 0:
                scored.append((score, candidate.entry.memory_key, candidate.entry.id))
        scored.sort(key=lambda item: (-item[0], item[1], item[2]))
        return [item[2] for item in scored[: settings.memory_recall_max_items]]

    @staticmethod
    def _tokens(value: str) -> set[str]:
        """英文数字按词（含下划线拆分）切分；中文切成单字和相邻二字组合。"""
        normalized = unicodedata.normalize("NFKC", value).lower()
        chunks = re.findall(r"[a-z0-9_]+|[\u3400-\u9fff]+", normalized)
        tokens: set[str] = set()
        for chunk in chunks:
            if re.fullmatch(r"[\u3400-\u9fff]+", chunk):
                tokens.update(chunk)
                tokens.update(chunk[index : index + 2] for index in range(len(chunk) - 1))
            else:
                tokens.add(chunk)
                tokens.update(part for part in chunk.split("_") if part)
        return tokens


# ---------- 数据库操作：由 AsyncSession 执行（召回自管，§12） ----------


async def read_frozen_memory(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    turn_id: UUID,
    session_id: UUID,
) -> FrozenMemory | None:
    """主代理续跑和子代理继承都必须匹配原会话与轮次。"""
    return await MemoryRecallService(db).get_frozen_context(
        workspace_id, user_id, turn_id, session_id=session_id,
    )


async def read_recall_input(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    turn_id: UUID,
    session_id: UUID,
) -> RecallInput:
    return await MemoryRecallService(db).load_input(workspace_id, user_id, turn_id, session_id=session_id)


async def read_fallback_selection(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    entries: tuple[MemoryCatalogEntry, ...],
    recent_texts: tuple[str, ...],
) -> list[UUID]:
    return await MemoryRecallService(db).fallback_select(workspace_id, user_id, entries, recent_texts)


async def freeze_recall(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    turn_id: UUID,
    session_id: UUID,
    recall_input: RecallInput,
    selection: MemorySelection,
) -> FrozenRecall:
    """冻结写：轮次行加锁后再查一次，已冻结（并发或续跑）就读回先写入的那份，热度回写同一事务。"""
    return await MemoryRecallService(db).freeze(
        workspace_id,
        user_id,
        turn_id,
        session_id=session_id,
        recall_input=recall_input,
        selection=selection,
    )
