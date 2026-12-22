import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from application import context, runtime_context
from application.runtime_service import ApplicationRuntimeService
from application.service import ApplicationService
from core.config import settings
from database.engine import connect_args
from session.models import (
    APPLICATION_DEVELOPMENT_KIND,
    APPLICATION_RUNTIME_KIND,
    APPLICATION_TARGET_KIND,
    SessionInputRecord,
    SessionRecord,
)
from session.repository import SessionRepository
from session.service import ClaimedInputs, SessionService

USER_ID = uuid4()
WORKSPACE_ID = uuid4()
APPLICATION_ID = uuid4()
VERSION_ID = uuid4()
SESSION = SimpleNamespace(id=uuid4())


def test_create_development_session_uses_default_title(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run_test() -> None:
        target = SimpleNamespace(
            application_id=APPLICATION_ID,
            application_version_id=VERSION_ID,
            name="测试应用",
            edit_sequence=0,
        )
        create = AsyncMock(return_value=SESSION)
        bind_context = AsyncMock()
        monkeypatch.setattr(
            ApplicationService, "get_development_context", AsyncMock(return_value=target)
        )
        monkeypatch.setattr(SessionRepository, "create", create)
        monkeypatch.setattr(SessionService, "bind_context", bind_context)
        monkeypatch.setattr(SessionService, "response", AsyncMock())

        await context.create_development_session(
            AsyncMock(), USER_ID, WORKSPACE_ID, APPLICATION_ID, VERSION_ID
        )

        create.assert_awaited_once()
        assert create.await_args.kwargs["title"] == "新会话"
        bind_context.assert_awaited_once()
        assert bind_context.await_args.kwargs["kind"] == APPLICATION_DEVELOPMENT_KIND
        assert bind_context.await_args.kwargs["target_id"] == VERSION_ID

    asyncio.run(run_test())


def test_create_runtime_session_uses_default_title(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run_test() -> None:
        production_target = AsyncMock(return_value=(VERSION_ID, "测试应用"))
        create = AsyncMock(return_value=SESSION)
        bind_context = AsyncMock()
        monkeypatch.setattr(ApplicationRuntimeService, "production_target", production_target)
        monkeypatch.setattr(SessionRepository, "create", create)
        monkeypatch.setattr(SessionService, "bind_context", bind_context)
        monkeypatch.setattr(SessionService, "response", AsyncMock())

        await runtime_context.create_runtime_session(
            AsyncMock(), USER_ID, WORKSPACE_ID, APPLICATION_ID, VERSION_ID
        )

        create.assert_awaited_once()
        assert create.await_args.kwargs["title"] == "新会话"
        assert create.await_args.kwargs["metadata"] == {
            "application_id": str(APPLICATION_ID),
            "application_version_id": str(VERSION_ID),
            "mode": "production",
        }
        production_target.assert_awaited_once_with(
            WORKSPACE_ID, USER_ID, APPLICATION_ID, VERSION_ID
        )
        bind_context.assert_awaited_once_with(
            SESSION.id,
            USER_ID,
            WORKSPACE_ID,
            kind=APPLICATION_RUNTIME_KIND,
            target_kind=APPLICATION_TARGET_KIND,
            target_id=VERSION_ID,
            state={},
        )

    asyncio.run(run_test())


@pytest.mark.parametrize(
    ("original_title", "first_text", "expected_title"),
    [
        (
            "新会话",
            "  请帮我\n 分析这份销售数据 11223344556677889900",
            "请帮我 分析这份销售数据 11223344556...",
        ),
        ("新会话", "  \n", None),
        ("手工标题", "请帮我分析这份销售数据", None),
    ],
)
def test_claimed_inputs_generate_title_from_first_user_text(
    original_title: str, first_text: str, expected_title: str | None
) -> None:
    async def run_test() -> None:
        service = SessionService(AsyncMock())
        session = SessionRecord(id=uuid4(), title=original_title)
        turn_id, message_id = uuid4(), uuid4()
        first = SessionInputRecord(content=first_text)
        second = SessionInputRecord(content="另外一条发言")
        claimed = ClaimedInputs(
            inputs=(first, second), mails=(), text="合并后的入史正文", artifacts=()
        )
        operations = Mock()
        operations.consume = service.repo.mark_inputs_consumed = AsyncMock()
        operations.set_title = service.repo.set_first_application_title = AsyncMock()

        await service._consume(session, claimed, turn_id, message_id)

        expected = [call.consume([first, second], turn_id, message_id)]
        if expected_title is not None:
            expected.append(call.set_title(session.id, message_id, expected_title))
        assert operations.mock_calls == expected

    asyncio.run(run_test())


def test_postgresql_sets_application_title_only_for_first_user_input() -> None:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")

    async def run_test() -> None:
        engine = create_async_engine(url, connect_args=connect_args(settings))
        cases = [
            (APPLICATION_DEVELOPMENT_KIND, "新会话", False, "首条发言"),
            (APPLICATION_RUNTIME_KIND, "新会话", False, "首条发言"),
            (APPLICATION_RUNTIME_KIND, "新会话", True, "新会话"),
            (APPLICATION_RUNTIME_KIND, "手工标题", False, "手工标题"),
            (None, "新会话", False, "新会话"),
        ]
        try:
            async with engine.connect() as connection, connection.begin():
                create_sessions = text(
                    "CREATE TEMP TABLE sessions (id uuid PRIMARY KEY, title text, "
                    "is_deleted boolean DEFAULT false, updated_at timestamptz)"
                )
                create_contexts = text(
                    "CREATE TEMP TABLE session_contexts (id uuid, session_id uuid, "
                    "target_kind text, kind text, is_deleted boolean DEFAULT false)"
                )
                create_inputs = text(
                    "CREATE TEMP TABLE session_inputs "
                    "(id uuid, session_id uuid, consumed_message_id uuid, "
                    "consumed_at timestamptz, is_deleted boolean DEFAULT false)"
                )
                await connection.execute(create_sessions)
                await connection.execute(create_contexts)
                await connection.execute(create_inputs)
                await connection.execution_options(schema_translate_map={"runtime": "pg_temp"})
                async with AsyncSession(bind=connection) as db:
                    repo = SessionRepository(db)
                    for kind, title, has_previous, expected in cases:
                        session_id, message_id = uuid4(), uuid4()
                        await db.execute(
                            text("INSERT INTO pg_temp.sessions (id, title) VALUES (:id, :title)"),
                            {"id": session_id, "title": title},
                        )
                        if kind is not None:
                            query = text(
                                "INSERT INTO pg_temp.session_contexts "
                                "(id, session_id, target_kind, kind) "
                                "VALUES (:context_id, :id, :target, :kind)"
                            )
                            params = {
                                "context_id": uuid4(),
                                "id": session_id,
                                "target": APPLICATION_TARGET_KIND,
                                "kind": kind,
                            }
                            await db.execute(query, params)
                        insert_input = text(
                            "INSERT INTO pg_temp.session_inputs "
                            "(id, session_id, consumed_message_id, consumed_at) "
                            "VALUES (:input_id, :id, :msg, now())"
                        )
                        await db.execute(
                            insert_input, {"input_id": uuid4(), "id": session_id, "msg": message_id}
                        )
                        if has_previous:
                            await db.execute(
                                insert_input,
                                {"input_id": uuid4(), "id": session_id, "msg": uuid4()},
                            )

                        await repo.set_first_application_title(session_id, message_id, "首条发言")

                        select_title = text("SELECT title FROM pg_temp.sessions WHERE id = :id")
                        assert await db.scalar(select_title, {"id": session_id}) == expected
        finally:
            await engine.dispose()

    asyncio.run(run_test())
