from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid7

import pytest

from harness.app.ports import ResolvedModel
from memory.recall import actions
from memory.recall.service import FrozenMemory, FrozenRecall, MemorySelection, RecallInput
from memory.repository import MemoryCatalogEntry, MemoryCatalogSnapshot
from memory.service import RenderedMemoryCatalog


@pytest.mark.anyio
@pytest.mark.parametrize("selector_fails", [False, True])
async def test_recall_closes_session_before_selector_and_commits_freeze(
    monkeypatch: pytest.MonkeyPatch,
    selector_fails: bool,
) -> None:
    workspace_id, user_id, turn_id, session_id = uuid7(), uuid7(), uuid7(), uuid7()
    entry = MemoryCatalogEntry(uuid7(), 1, "reference", "project", "Reference", "Project notes")
    catalog = RenderedMemoryCatalog(MemoryCatalogSnapshot(uuid7(), 1, (entry,)), "catalog", 7)
    recall_input = RecallInput(catalog, ("请找项目说明",))
    frozen = FrozenMemory("catalog", "notes")
    active_sessions: list[Mock] = []
    phases: list[str] = []

    @asynccontextmanager
    async def open_session() -> AsyncIterator[Mock]:
        db = Mock(commit=AsyncMock(side_effect=lambda: phases.append("commit")))
        active_sessions.append(db)
        try:
            yield db
        finally:
            active_sessions.remove(db)

    async def select(*args: object) -> actions._MemorySelection:
        phases.append("select")
        assert not active_sessions
        if selector_fails:
            raise TimeoutError
        return actions._MemorySelection(selected_memory_ids=[entry.id])

    async def resolve(db: Mock, *args: object) -> ResolvedModel:
        phases.append("resolve")
        assert active_sessions == [db]
        assert args == (workspace_id, user_id, "memory_selector")
        return ResolvedModel.from_client(client)

    client = Mock(model="selector", complete_structured=AsyncMock(side_effect=select))
    resolver = Mock(resolve=AsyncMock(side_effect=resolve))

    async def fallback(db: Mock, *args: object) -> list[UUID]:
        phases.append("fallback")
        assert active_sessions == [db]
        assert args == (workspace_id, user_id, (entry,), recall_input.recent_texts)
        return [entry.id]

    async def freeze(db: Mock, *args: object) -> FrozenRecall:
        phases.append("freeze")
        assert active_sessions == [db]
        reason = "selector_timeout" if selector_fails else None
        assert args == (
            workspace_id,
            user_id,
            turn_id,
            session_id,
            recall_input,
            MemorySelection((entry.id,), reason),
        )
        return FrozenRecall(frozen, 1, "degraded" if selector_fails else "selected")

    monkeypatch.setattr(actions, "AsyncSessionLocal", open_session)
    monkeypatch.setattr(actions.MemoryRolloutService, "recall_enabled", lambda _: True)
    monkeypatch.setattr(actions, "read_frozen_memory", AsyncMock(return_value=None))
    monkeypatch.setattr(actions, "read_recall_input", AsyncMock(return_value=recall_input))
    monkeypatch.setattr(actions, "read_fallback_selection", fallback)
    monkeypatch.setattr(actions, "freeze_recall", freeze)

    result = await actions.MemoryRecallRunner(resolver).get_or_create_context(
        workspace_id,
        user_id,
        turn_id,
        session_id=session_id,
    )

    assert result == frozen
    assert not active_sessions
    if selector_fails:
        assert phases == ["resolve", "select", "fallback", "freeze", "commit"]
    else:
        assert phases == ["resolve", "select", "freeze", "commit"]
