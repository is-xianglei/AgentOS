"""使用真实召回链路验证选择器、词法降级和冻结结果的可见范围。"""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from core.config import settings
from harness.app.ports import ModelClient, ModelResolver
from memory.models import (
    MemoryItemRecord,
    MemoryRevisionRecord,
    MemorySpaceRecord,
    TurnMemoryContextRecord,
)
from memory.recall import actions
from memory.recall.actions import MemoryRecallRunner
from memory.repository import MemoryRepository
from memory.scope import UNASSIGNED_SCOPE, USER_SCOPE, MemoryScope
from session.models import SessionMessage, SessionTurnRecord
from tests.memory_db import memory_db

TABLES = (
    SessionTurnRecord,
    SessionMessage,
    MemorySpaceRecord,
    MemoryItemRecord,
    MemoryRevisionRecord,
    TurnMemoryContextRecord,
)
WORKSPACE_ID, USER_ID, SESSION_ID, TURN_ID = (uuid4() for _ in range(4))


async def _prepare(
    db: AsyncSession, monkeypatch: pytest.MonkeyPatch, *, include_visible: bool = True
) -> tuple[MemoryRecallRunner, Mock, dict[str, UUID]]:
    sessions = async_sessionmaker(
        bind=db.bind,
        autoflush=False,
        expire_on_commit=False,
        join_transaction_mode="create_savepoint",
    )
    monkeypatch.setattr(actions, "AsyncSessionLocal", sessions)
    monkeypatch.setattr(settings, "memory_recall_rollout_percent", 100)
    monkeypatch.setattr(settings, "memory_recall_max_items", 5)
    space = MemorySpaceRecord(id=uuid4(), workspace_id=WORKSPACE_ID, user_id=USER_ID)
    start = SessionMessage(
        id=uuid4(), session_id=SESSION_ID, turn_id=TURN_ID, role="user", content="dashboard",
    )
    turn = SessionTurnRecord(
        id=TURN_ID,
        session_id=SESSION_ID,
        workspace_id=WORKSPACE_ID,
        user_id=USER_ID,
        started_message_id=start.id,
    )
    db.add_all([space, start, turn])
    # 刻意让应用与当前会话使用同一个 UUID，且每条都能命中降级查询。
    scopes = {
        "application": MemoryScope("application", SESSION_ID),
        "other-session": MemoryScope("session", uuid4()),
        "unassigned": UNASSIGNED_SCOPE,
    }
    if include_visible:
        scopes["user"] = USER_SCOPE
        scopes["current"] = MemoryScope("session", SESSION_ID)

    ids: dict[str, UUID] = {}
    repository = MemoryRepository(db)
    for key, scope in scopes.items():
        item = MemoryItemRecord(
            space_id=space.id,
            scope_kind=scope.kind,
            scope_id=scope.target_id,
            memory_key=key,
            memory_type="user" if scope == USER_SCOPE else "project",
            name="dashboard",
            description=f"{key} 摘要",
            body=f"{key} 正文",
        )
        db.add(item)
        await db.flush()
        await repository.create_revision(
            WORKSPACE_ID, USER_ID, space, item, actor_type="user", actor_id=str(USER_ID),
        )
        ids[key] = item.id
    await db.commit()
    client = Mock(spec=ModelClient)
    client.complete_structured.return_value = SimpleNamespace(selected_memory_ids=[])
    runner = MemoryRecallRunner(models=Mock(spec=ModelResolver), llm=client)
    return runner, client, ids


@pytest.mark.parametrize("include_visible", [True, False], ids=["select-none", "no-candidates"])
def test_selector_only_receives_visible_summaries_and_freezes_no_catalog(
    monkeypatch: pytest.MonkeyPatch, include_visible: bool
) -> None:
    async def run() -> None:
        async with memory_db(*TABLES) as db:
            runner, client, ids = await _prepare(db, monkeypatch, include_visible=include_visible)
            frozen = await runner.get_or_create_context(
                WORKSPACE_ID, USER_ID, TURN_ID, session_id=SESSION_ID,
            )
            if include_visible:
                client.complete_structured.assert_awaited_once()
                context, _ = client.complete_structured.await_args.args
                (message,) = context.messages
                payload = json.loads(message.text)
                assert payload["recent_user_messages"] == ["dashboard"]
                assert payload["memory_catalog"] == [
                    {"id": str(ids[key]), "name": "dashboard", "description": f"{key} 摘要"}
                    for key in ("current", "user")
                ]
            else:
                client.complete_structured.assert_not_awaited()
            assert frozen is not None and frozen.rendered_memories == ""
            row = (await db.scalars(select(TurnMemoryContextRecord))).one()
            assert row.selector_status == "empty" and row.degraded_reason is None
            assert row.selected_revision_ids == [] and row.byte_count == 0
            assert row.rendered_catalog == row.rendered_memories == ""

    asyncio.run(run())


@pytest.mark.parametrize("failure", ["application", "other-session", "error"])
def test_selector_fallback_cannot_expand_scope(
    monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    async def run() -> None:
        async with memory_db(*TABLES) as db:
            runner, client, ids = await _prepare(db, monkeypatch)
            if failure == "error":
                client.complete_structured.side_effect = RuntimeError("模拟选择器故障")
                reason = "selector_error:RuntimeError"
            else:
                selected = [ids["current"], ids[failure]]
                response = SimpleNamespace(selected_memory_ids=selected)
                client.complete_structured.return_value = response
                reason = "selector_out_of_catalog"
            fallback = AsyncMock(wraps=actions.read_fallback_selection)
            monkeypatch.setattr(actions, "read_fallback_selection", fallback)
            frozen = await runner.get_or_create_context(
                WORKSPACE_ID, USER_ID, TURN_ID, session_id=SESSION_ID,
            )
            client.complete_structured.assert_awaited_once()
            fallback.assert_awaited_once()
            visible = {ids["current"], ids["user"]}
            assert {entry.id for entry in fallback.await_args.args[3]} == visible
            row = (await db.scalars(select(TurnMemoryContextRecord))).one()
            assert row.selector_status == "degraded" and row.degraded_reason == reason
            assert row.rendered_catalog == ""
            assert frozen is not None and frozen.rendered_memories == row.rendered_memories
            for key in ("application", "other-session", "unassigned"):
                assert f"{key} 正文" not in row.rendered_memories
            # 未安装 pg_trgm 的专用测试库会按生产降级契约安全跳过正文。
            available = text("SELECT to_regprocedure('similarity(text,text)') IS NOT NULL")
            if await db.scalar(available):
                revisions = select(MemoryRevisionRecord.id).where(
                    MemoryRevisionRecord.memory_id.in_(visible)
                )
                expected_ids = {str(revision_id) for revision_id in await db.scalars(revisions)}
                assert set(row.selected_revision_ids) == expected_ids
                assert "current 正文" in row.rendered_memories
                assert "user 正文" in row.rendered_memories
            else:
                assert row.selected_revision_ids == [] and row.rendered_memories == ""

    asyncio.run(run())
