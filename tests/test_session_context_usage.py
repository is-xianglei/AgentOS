"""主 Agent 窗口用量的事务、历史快照与 PostgreSQL 迁移。"""

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import ValidationError
from sqlalchemy import Table, text
from sqlalchemy.engine import Connection, make_url
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, create_async_engine
from sqlalchemy.schema import CreateTable

from api import deps
from core.config import settings
from core.context_usage import compact_threshold
from core.errors import AgentException
from core.events import MODEL_ATTEMPT_DISCARDED
from core.run_events import START_CURSOR, LocalRunEventStore
from core.run_state import restore, snapshot_frame
from database.engine import connect_args
from runtime.operations.turn import append_turn_message, save_turn_snapshot
from runtime.turn_follow import _tail
from session import api, service
from session.models import (
    SessionInputRecord,
    SessionMessage,
    SessionRecord,
    SessionSnapshot,
    SessionTurnRecord,
)
from session.schemas import ContextWindowResponse
from session.service import SessionService, TurnExecutionState
from workspace.service import WorkspaceService


@asynccontextmanager
async def _test_connection() -> AsyncIterator[AsyncConnection]:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if settings.database_url and url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")
    engine = create_async_engine(url, connect_args=connect_args(settings))
    try:
        async with engine.connect() as connection:
            await connection.execution_options(schema_translate_map={"runtime": "pg_temp"})
            yield connection
    finally:
        await engine.dispose()


@asynccontextmanager
async def _session_db() -> AsyncIterator[tuple[AsyncSession, SessionTurnRecord]]:
    async with _test_connection() as connection:
        models = (
            SessionRecord,
            SessionTurnRecord,
            SessionMessage,
            SessionSnapshot,
            SessionInputRecord,
        )
        for model in models:
            definition = model.__table__
            assert isinstance(definition, Table)
            table = CreateTable(definition, include_foreign_key_constraints=[])
            await connection.execute(table)
        # 允许在测试内提交、回滚多个短事务，全部临时表随外层连接关闭而回滚。
        async with AsyncSession(
            bind=connection, autoflush=False, expire_on_commit=False,
            join_transaction_mode="create_savepoint",
        ) as db:
            session = SessionRecord(id=uuid4(), user_id=uuid4(), workspace_id=uuid4())
            start = SessionMessage(id=uuid4(), session_id=session.id, role="user", content="提问")
            turn = SessionTurnRecord(
                id=uuid4(), session_id=session.id, user_id=session.user_id,
                workspace_id=session.workspace_id, started_message_id=start.id,
            )
            start.turn_id = turn.id
            db.add_all([session, start, turn])
            await db.commit()
            yield db, turn


def _window(tokens: int, *, preview: bool = False) -> ContextWindowResponse:
    output = 0 if preview else 20
    return ContextWindowResponse(
        model_id="test-model",
        capacity_tokens=80_000,
        capacity_source="endpoint_metadata",
        compact_threshold_tokens=60_000,
        input_tokens=tokens,
        output_tokens_so_far=output,
        total_tokens=tokens + output,
        is_estimated=preview,
        phase="completed",
        categories=[],
        updated_at=datetime.now(UTC),
    )


def test_context_usage_migration(monkeypatch: pytest.MonkeyPatch) -> None:
    def verify(connection: Connection) -> None:
        scripts = ScriptDirectory.from_config(Config("alembic.ini"))
        revision = scripts.get_revision("0015_turn_context_usage")
        assert revision is not None and revision.down_revision == "0014_task_run_row_limit"
        migration = revision.module
        monkeypatch.setattr(migration, "_SCHEMA", "pg_temp")
        monkeypatch.setattr(migration, "op", Operations(MigrationContext.configure(connection)))
        connection.execute(text("CREATE TEMP TABLE session_turns (id int PRIMARY KEY)"))
        connection.execute(text("INSERT INTO pg_temp.session_turns VALUES (1)"))
        migration.upgrade()
        connection.execute(text("INSERT INTO pg_temp.session_turns (id) VALUES (2)"))
        rows = text("SELECT id FROM pg_temp.session_turns WHERE context_usage IS NULL ORDER BY id")
        assert connection.scalars(rows).all() == [1, 2]
        column_type = text("SELECT pg_typeof(context_usage)::text FROM pg_temp.session_turns")
        assert connection.scalar(column_type) == "jsonb"
        migration.downgrade()
        remaining = connection.execute(text("SELECT * FROM pg_temp.session_turns ORDER BY id"))
        assert list(remaining.keys()) == ["id"]
        assert remaining.scalars().all() == [1, 2]

    async def run() -> None:
        async with _test_connection() as connection:
            await connection.run_sync(verify)

    asyncio.run(run())


@pytest.mark.parametrize("source", ["endpoint_config", "official_docs", "other", None])
def test_active_turn_discards_untrusted_capacity_only(source: str | None) -> None:
    async def run() -> None:
        async with _session_db() as (db, turn):
            window = _window(340, preview=True).model_dump(mode="json")
            stored = {**window, "capacity_source": source}
            turn.context_usage = {"window": stored, "compacted": True}
            await db.commit()

            state = await SessionService(db).get_active_turn(turn.session_id)
            assert state is not None and state.context_compacted
            assert state.context_window is not None
            assert state.context_window.model_dump(mode="json") == {
                **window,
                "capacity_tokens": None,
                "capacity_source": None,
                "compact_threshold_tokens": compact_threshold(None),
            }
            assert turn.context_usage == {"window": stored, "compacted": True}
            assert not db.dirty
            await db.refresh(turn)
            assert turn.context_usage == {"window": stored, "compacted": True}

    asyncio.run(run())


@pytest.mark.parametrize(
    "source,tokens,expected",
    [
        ("official_api", 80_000, 80_000),
        ("endpoint_metadata", 80_000, 80_000),
        ("endpoint_metadata", True, None),
        ("official_api", 0, None),
        ("official_docs", 80_000, None),
        ("endpoint_config", 80_000, None),
        ("other", 80_000, None),
    ],
)
def test_replay_recovers_usage_and_threshold_from_projection_or_events(
    source: str, tokens: int, expected: int | None,
) -> None:
    window = _window(340).model_dump(mode="json")
    window.update(capacity_source=source, capacity_tokens=tokens)
    del window["compact_threshold_tokens"]
    projection = {"context_usage": window, "context_usage_sequence": 1, "last_offset": 1}
    event = {"type": "context_usage", "context_window": window, "sequence": 1}
    for state in (restore(projection, []), restore(None, [event])):
        snapshot = snapshot_frame("turn", state)["state"]
        assert snapshot["context_usage_sequence"] == 1
        assert snapshot["context_usage"] == {
            **window,
            "capacity_tokens": expected,
            "capacity_source": source if expected else None,
            "compact_threshold_tokens": 60_000 if expected else compact_threshold(None),
        }
    assert window["capacity_source"] == source
    assert "compact_threshold_tokens" not in window


def test_follow_normalizes_old_frames_without_mutating_stored_stream() -> None:
    async def run() -> None:
        turn_id = uuid4()
        store = LocalRunEventStore(maxlen=16)
        window = {**_window(340).model_dump(mode="json"), "capacity_source": "official_docs"}
        state = {"context_usage": window, "context_usage_sequence": 1}
        snapshot = {"type": "run_snapshot", "state": state, "sequence": 2}
        events = [
            {"type": "context_usage", "context_window": window, "sequence": 1},
            {"type": MODEL_ATTEMPT_DISCARDED, "snapshot": snapshot, "sequence": 2},
            {"type": "run_end", "status": "completed", "sequence": 3},
        ]
        for event in events:
            await store.append(str(turn_id), json.dumps(event))
        frames = [frame async for frame in _tail(store, turn_id, START_CURSOR, 0, AsyncMock())]
        expected = {
            **window,
            "capacity_tokens": None,
            "capacity_source": None,
            "compact_threshold_tokens": compact_threshold(None),
        }
        assert frames[0]["context_window"] == frames[1]["state"]["context_usage"] == expected
        assert frames[1]["state"]["context_usage_sequence"] == 1
        assert frames[2] == events[2]
        stored = await store.capture(str(turn_id))
        assert [event for _, event in stored.entries] == events

    asyncio.run(run())


def test_assistant_window_is_committed_and_rolled_back_with_message() -> None:
    async def run() -> None:
        async with _session_db() as (db, turn):
            sessions = SessionService(db)
            session_id, turn_id = turn.session_id, turn.id
            initial = await sessions.get_active_turn(session_id)
            assert initial is not None and initial.context_window is None
            assert not initial.context_compacted
            first = _window(500)
            await append_turn_message(
                db, session_id, turn_id, "assistant", "第一段", "tools", "openai", first.model_id,
                context_window=first.model_dump(mode="json"),
            )
            await sessions.append_turn_message(session_id, turn_id, "user", "继续", phase="model")
            await db.commit()
            check = text(
                "SELECT jsonb_typeof(context_usage), jsonb_typeof(context_usage->'window'), "
                "phase FROM pg_temp.session_turns"
            )
            assert (await db.execute(check)).one() == ("object", "object", "model")
            second = _window(800)
            cancelled = await sessions.append_turn_message(
                session_id, turn_id, "assistant", "撤回", phase="finalizing",
                context_window=second.model_dump(mode="json"),
            )
            await db.rollback()
            assert await sessions.repo.get_message(cancelled) is None
            state = await sessions.get_active_turn(session_id)
            assert state is not None and state.context_window == first
            await sessions.append_turn_message(
                session_id, turn_id, "assistant", "第二段", phase="finalizing",
                context_window=second.model_dump(mode="json"),
            )
            await db.commit()
            state = await sessions.get_active_turn(session_id)
            assert state is not None and state.context_window == second
            assert not state.context_compacted

    asyncio.run(run())


@pytest.mark.parametrize("change", ["none", "turn", "message", "snapshot"])
def test_manual_compaction_invalidates_usage_and_guards_preview(
    monkeypatch: pytest.MonkeyPatch, change: str,
) -> None:
    monkeypatch.setattr(WorkspaceService, "is_active_member", AsyncMock(return_value=True))

    async def run() -> None:
        async with _session_db() as (db, turn):
            sessions = SessionService(db)
            session_id = turn.session_id
            latest = await sessions.append_turn_message(
                session_id, turn.id, "assistant", "回复", phase="finalizing",
                context_window=_window(800).model_dump(mode="json"),
            )
            await sessions.repo.update_turn_status(turn, "completed", latest)
            await db.commit()
            history = [{"role": "user", "content": "摘要"}]
            result = await sessions.finish_manual_compaction(
                session_id, turn.user_id, turn.workspace_id, base_snapshot_id=None,
                through_message_id=latest, messages=history, summary="摘要",
            )
            await db.commit()
            state = await sessions.get_active_turn(session_id)
            assert state is not None and state.context_compacted and state.context_window is None
            assert await sessions.load_context(session_id) == history
            if change == "message":
                await sessions.add_message(session_id, "user", "追加")
            elif change == "turn":
                successor = SessionTurnRecord(
                    session_id=session_id, user_id=turn.user_id, workspace_id=turn.workspace_id,
                    started_message_id=uuid4(),
                )
                db.add(successor)
            elif change == "snapshot":
                saved = await save_turn_snapshot(
                    db, session_id, result.snapshot_id, history, "其他摘要", latest,
                )
                assert saved
            await db.commit()
            preview = _window(50, preview=True)
            saved = await sessions.save_compaction_preview(result, preview)
            assert saved == (change == "none")
            await db.commit()
            state = await sessions.get_active_turn(session_id)
            assert state is not None
            assert state.context_compacted == (change != "turn")
            assert state.context_window == (preview if saved else None)
            if saved:
                assert not await sessions.save_compaction_preview(result, _window(40, preview=True))
            else:
                await db.refresh(turn)
                assert turn.context_usage == {"window": None, "compacted": True}

    asyncio.run(run())


@pytest.mark.parametrize("status,reason", [("failed", "failed"), ("interrupted", "user_cancelled")])
@pytest.mark.parametrize("with_tool_call", [False, True])
def test_terminated_turn_only_exposes_its_own_successful_window(
    status: str, reason: str, with_tool_call: bool,
) -> None:
    async def run() -> None:
        async with _session_db() as (db, previous):
            sessions = SessionService(db)
            session_id = previous.session_id
            preview = _window(50, preview=True)
            previous.context_usage = {"window": preview.model_dump(mode="json"), "compacted": True}
            await sessions.repo.end_turn(previous, "interrupted", "user_cancelled")
            start = await sessions.add_message(session_id, "user", "新一轮")
            current = SessionTurnRecord(
                session_id=session_id, user_id=previous.user_id, workspace_id=previous.workspace_id,
                started_message_id=start.id, status="queued", phase="queued",
            )
            db.add(current)
            await db.flush()
            await sessions.repo.bind_message_to_turn(start, current.id)
            await db.commit()
            state = await sessions.get_active_turn(session_id)
            assert state is not None and state.turn_id == current.id
            assert state.context_window is None and not state.context_compacted

            await sessions.repo.update_turn_status(current, "running")
            window = None
            if with_tool_call:
                window = _window(200).model_copy(update={"phase": "tool_running"})
                await sessions.append_turn_message(
                    session_id, current.id, "assistant", "调用工具", phase="tools",
                    context_window=window.model_dump(mode="json"),
                )
                await db.commit()
            await sessions.repo.end_turn(current, status, reason)
            await db.commit()
            state = await sessions.get_active_turn(session_id)
            assert state is not None and state.status == status and not state.executing
            assert state.context_window == window and not state.context_compacted

    asyncio.run(run())


def test_turn_only_offers_new_history_for_compaction() -> None:
    async def run() -> None:
        async with _session_db() as (db, turn):
            sessions = SessionService(db)
            session_id = turn.session_id
            await sessions.repo.update_turn_status(turn, "interrupted")
            message = await sessions.add_message(session_id, "user", "本轮")
            current = SessionTurnRecord(
                session_id=session_id, user_id=turn.user_id, workspace_id=turn.workspace_id,
                started_message_id=message.id,
            )
            db.add(current)
            await db.flush()
            await sessions.repo.bind_message_to_turn(message, current.id)
            before = await sessions.turn_context(current.id, None)
            assert before.through_message_id == turn.started_message_id
            history = [{"role": "user", "content": "已有摘要"}]
            saved = await save_turn_snapshot(
                db, session_id, None, history, "已有摘要", turn.started_message_id,
            )
            assert saved
            after = await sessions.turn_context(current.id, None)
            assert after.history == history
            assert after.current == [{"role": "user", "content": "本轮"}]
            assert after.snapshot_id and after.through_message_id is None
            assert not await save_turn_snapshot(
                db, session_id, None, history, "过期摘要", turn.started_message_id,
            )

    asyncio.run(run())


def test_stale_manual_compaction_preserves_window(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(WorkspaceService, "is_active_member", AsyncMock(return_value=True))

    async def run() -> None:
        async with _session_db() as (db, turn):
            sessions = SessionService(db)
            session_id, window = turn.session_id, _window(500)
            latest = await sessions.append_turn_message(
                session_id, turn.id, "assistant", "回复", phase="finalizing",
                context_window=window.model_dump(mode="json"),
            )
            await sessions.repo.update_turn_status(turn, "completed", latest)
            await db.commit()
            with pytest.raises(AgentException) as error:
                await sessions.finish_manual_compaction(
                    session_id, turn.user_id, turn.workspace_id, base_snapshot_id=None,
                    through_message_id=turn.started_message_id,
                    messages=[{"role": "user", "content": "过期"}], summary="过期",
                )
            assert error.value.error_code == "session_compaction_stale"
            state = await sessions.get_active_turn(session_id)
            assert state is not None and state.context_window == window
            assert not state.context_compacted
            assert await sessions.repo.latest_snapshot(session_id) is None

    asyncio.run(run())


def test_active_turn_api_exposes_window_and_compaction_marker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session_id, user_id, workspace_id = uuid4(), uuid4(), uuid4()
    app = FastAPI()
    app.include_router(api.router, prefix="/api/sessions")
    app.dependency_overrides[deps.get_db] = object
    app.dependency_overrides[deps.get_current_active_user] = lambda: SimpleNamespace(id=user_id)
    app.dependency_overrides[deps.get_current_workspace_id] = lambda: workspace_id
    preview = _window(50, preview=True)
    state = TurnExecutionState(
        turn_id=uuid4(), session_id=session_id, status="completed", executing=False,
        context_compacted=True, context_window=preview,
    )
    read = AsyncMock(return_value=state)
    monkeypatch.setattr(service, "read_active_turn", read)
    path = f"/api/sessions/{session_id}/active-turn"
    with TestClient(app) as client:
        data = client.get(path).json()["data"]
        assert data["context_compacted"] is True
        assert data["context_window"] == preview.model_dump(mode="json")
        read.return_value = None
        assert client.get(path).json()["data"] is None
    invalid = {**preview.model_dump(), "compact_threshold_tokens": 0}
    with pytest.raises(ValidationError):
        ContextWindowResponse.model_validate(invalid)
