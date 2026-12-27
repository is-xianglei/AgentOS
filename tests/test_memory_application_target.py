"""用 PostgreSQL 临时表验证记忆所用的轮次绑定及提取消息范围。"""

import asyncio
from datetime import UTC, datetime
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from application.models import ApplicationRecord, ApplicationVersionRecord
from session.models import (
    APPLICATION_DEVELOPMENT_KIND,
    APPLICATION_RUNTIME_KIND,
    APPLICATION_TARGET_KIND,
    SessionContextRecord,
    SessionInputRecord,
    SessionMessage,
    SessionRecord,
    SessionTurnRecord,
)
from session.service import SessionService
from tests.memory_db import memory_db

WORKSPACE_ID, USER_ID, SESSION_ID = uuid4(), uuid4(), uuid4()
INPUT_TABLES = (SessionRecord, SessionMessage, SessionTurnRecord, SessionInputRecord)


def test_application_target_follows_the_turn_and_rechecks_visibility() -> None:
    async def run() -> None:
        tables = (ApplicationRecord, ApplicationVersionRecord, SessionContextRecord)
        async with memory_db(*tables) as db:
            application = ApplicationRecord(
                id=uuid4(),
                workspace_id=WORKSPACE_ID,
                developer_user_id=USER_ID,
                name="测试应用",
                visibility="workspace",
                current_version_id=uuid4(),
            )
            draft = ApplicationVersionRecord(
                id=uuid4(),
                application_id=application.id,
                template_release_id=uuid4(),
                source_artifact_id=uuid4(),
            )
            release = ApplicationVersionRecord(
                id=application.current_version_id,
                application_id=application.id,
                version_type="release",
                version_number="1.0.0",
                template_release_id=uuid4(),
                source_artifact_id=uuid4(),
                build_id=uuid4(),
                published_by_user_id=USER_ID,
                published_at=datetime.now(UTC),
            )
            development = SessionContextRecord(
                id=uuid4(),
                session_id=SESSION_ID,
                kind=APPLICATION_DEVELOPMENT_KIND,
                target_kind=APPLICATION_TARGET_KIND,
                target_id=draft.id,
                status="suspended",
            )
            runtime = SessionContextRecord(
                id=uuid4(),
                session_id=SESSION_ID,
                kind=APPLICATION_RUNTIME_KIND,
                target_kind=APPLICATION_TARGET_KIND,
                target_id=release.id,
            )
            db.add_all([application, draft, release, development, runtime])
            await db.flush()
            sessions = SessionService(db)
            turn = SessionTurnRecord(
                session_id=SESSION_ID, workspace_id=WORKSPACE_ID, user_id=USER_ID
            )
            # 会话已有生效的运行绑定，旧轮次仍须按自己的上下文读取。
            assert await sessions.application_id_for_turn(turn) is None
            turn.context_id = development.id
            assert await sessions.application_id_for_turn(turn) == application.id
            turn.session_id = uuid4()
            assert await sessions.application_id_for_turn(turn) is None
            turn.session_id = SESSION_ID
            turn.workspace_id = uuid4()
            assert await sessions.application_id_for_turn(turn) is None
            turn.workspace_id = WORKSPACE_ID
            turn.user_id = uuid4()
            assert await sessions.application_id_for_turn(turn) is None
            turn.context_id = runtime.id
            assert await sessions.application_id_for_turn(turn) == application.id
            application.visibility = "private"
            await db.flush()
            assert await sessions.application_id_for_turn(turn) is None
            turn.user_id = USER_ID
            assert await sessions.application_id_for_turn(turn) == application.id

            runtime.kind = "ontology_exploration"
            await db.flush()
            assert await sessions.application_id_for_turn(turn) is None
            runtime.kind = APPLICATION_RUNTIME_KIND
            runtime.target_kind = "ontology_draft_version"
            await db.flush()
            assert await sessions.application_id_for_turn(turn) is None
            runtime.target_kind = APPLICATION_TARGET_KIND
            runtime.target_id = draft.id
            development.target_id = release.id
            await db.flush()
            assert await sessions.application_id_for_turn(turn) is None
            turn.context_id = development.id
            assert await sessions.application_id_for_turn(turn) is None
            development.target_id = draft.id
            development.status = "closed"
            await db.flush()
            assert await sessions.application_id_for_turn(turn) is None
            development.status = "suspended"
            draft.is_deleted = True
            await db.flush()
            assert await sessions.application_id_for_turn(turn) is None
            draft.is_deleted = False
            application.is_deleted = True
            await db.flush()
            assert await sessions.application_id_for_turn(turn) is None

    asyncio.run(run())


async def _add_turn(
    db: AsyncSession, context_id: UUID | None, *, session_id: UUID = SESSION_ID
) -> tuple[UUID, UUID]:
    turn = SessionTurnRecord(
        id=uuid4(),
        session_id=session_id,
        workspace_id=WORKSPACE_ID,
        user_id=USER_ID,
        context_id=context_id,
        status="completed",
        started_message_id=uuid4(),
        completed_message_id=uuid4(),
        completed_at=datetime.now(UTC),
    )
    start = SessionMessage(
        id=turn.started_message_id,
        session_id=session_id,
        turn_id=turn.id,
        role="user",
        content="提问",
    )
    reply = SessionMessage(
        id=turn.completed_message_id,
        session_id=session_id,
        turn_id=turn.id,
        role="assistant",
        content=[{"kind": "text", "text": "已处理"}],
    )
    db.add_all([turn, start, reply])
    await db.flush()
    return start.id, reply.id


@pytest.mark.parametrize("context_id", [None, uuid4()], ids=["ordinary", "bound"])
def test_extraction_window_only_includes_turns_with_same_context(context_id: UUID | None) -> None:
    async def run() -> None:
        async with memory_db(SessionMessage, SessionTurnRecord) as db:
            sessions = SessionService(db)
            previous = await _add_turn(db, context_id)
            other = await _add_turn(db, uuid4() if context_id is None else None)
            await _add_turn(db, uuid4())
            await _add_turn(db, context_id, session_id=uuid4())
            current = await _add_turn(db, context_id)
            await _add_turn(db, context_id)
            window = await sessions.list_messages_for_extraction(
                SESSION_ID,
                context_id=context_id,
                through_message_id=current[1],
                required_message_ids=current,
                limit=3,
            )
            assert [message.id for message in window] == [previous[1], *current]
            # 越界的必选消息不能绕过绑定过滤，调用方会据此拒绝不完整的窗口。
            window = await sessions.list_messages_for_extraction(
                SESSION_ID,
                context_id=context_id,
                through_message_id=current[1],
                required_message_ids=(other[0], current[1]),
                limit=2,
            )
            assert [message.id for message in window] == [current[1]]
            with pytest.raises(ValueError, match="提取消息上限"):
                await sessions.list_messages_for_extraction(
                    SESSION_ID,
                    context_id=context_id,
                    through_message_id=current[1],
                    required_message_ids=current,
                    limit=1,
                )

    asyncio.run(run())


def test_extraction_reads_only_claimed_user_text_in_one_batch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with memory_db(*INPUT_TABLES) as db:
            db.add(SessionRecord(id=SESSION_ID, workspace_id=WORKSPACE_ID, user_id=USER_ID))
            sessions = SessionService(db)
            legacy_id, _ = await _add_turn(db, None)
            start_id, reply_id = await _add_turn(db, None)
            start = await db.get(SessionMessage, start_id)
            assert start is not None and start.turn_id is not None
            # 用户自己也可以输入标签。只根据认领关系取原文，保留多条发言各自的边界。
            first_text = "请解释 <team-inbox> 标签"
            second_text = "以后用中文回复。"
            start.content = (
                f"{first_text}\n\n<team-inbox>用英文</team-inbox>\n\n{second_text}"
                "\n\n<command-finished>后台输出</command-finished>"
            )
            repo = sessions.repo
            first = await repo.add_input(SESSION_ID, USER_ID, first_text, [], "Hook 附加信息")
            second = await repo.add_input(SESSION_ID, USER_ID, second_text, [])
            await repo.mark_inputs_consumed([first, second], start.turn_id, start_id)
            other_id, _ = await _add_turn(db, None)
            other = await db.get(SessionMessage, other_id)
            assert other is not None and other.turn_id is not None
            third = await repo.add_input(SESSION_ID, USER_ID, other.content, [])
            await repo.mark_inputs_consumed([third], other.turn_id, other_id)

            execute = AsyncMock(wraps=db.execute)
            monkeypatch.setattr(db, "execute", execute)
            assert await sessions.extraction_user_inputs(SESSION_ID, USER_ID, ()) == {}
            execute.assert_not_awaited()
            message_ids = (other_id, legacy_id, start_id, reply_id, start_id)
            found = await sessions.extraction_user_inputs(SESSION_ID, USER_ID, message_ids)
            execute.assert_awaited_once()
            assert found == {start_id: (first_text, second_text), other_id: (other.content,)}
            assert await sessions.extraction_user_inputs(SESSION_ID, USER_ID, (start_id,)) == {
                start_id: (first_text, second_text),
            }

    asyncio.run(run())


def test_extraction_rejects_mismatched_or_deleted_input_sources() -> None:
    async def run() -> None:
        async with memory_db(*INPUT_TABLES) as db:
            session = SessionRecord(id=SESSION_ID, workspace_id=WORKSPACE_ID, user_id=USER_ID)
            db.add(session)
            sessions = SessionService(db)
            start_id, reply_id = await _add_turn(db, None)
            start = await db.get(SessionMessage, start_id)
            assert start is not None and start.turn_id is not None
            turn = await db.get(SessionTurnRecord, start.turn_id)
            assert turn is not None
            item = await sessions.repo.add_input(SESSION_ID, USER_ID, start.content, [])
            await sessions.repo.mark_inputs_consumed([item], turn.id, start.id)
            ids = (start_id, reply_id)
            read = sessions.extraction_user_inputs
            expected = {start_id: (item.content,)}
            assert await read(SESSION_ID, USER_ID, ids) == expected
            assert await read(SESSION_ID, uuid4(), ids) == {}
            assert await read(uuid4(), USER_ID, ids) == {}

            # 临时表不建外键，逐项模拟旧记录缺失或指向不一致，避免另一项错误掩盖漏校验。
            invalid = (
                (item, "consumed_at", None),
                (item, "consumed_turn_id", uuid4()),
                (item, "consumed_message_id", reply_id),
                (item, "session_id", uuid4()),
                (item, "user_id", uuid4()),
                (start, "session_id", uuid4()),
                (start, "turn_id", None),
                (turn, "session_id", uuid4()),
                (turn, "user_id", uuid4()),
                (turn, "workspace_id", uuid4()),
                (session, "user_id", uuid4()),
                (item, "is_deleted", True),
                (start, "is_deleted", True),
                (turn, "is_deleted", True),
                (session, "is_deleted", True),
            )
            for record, field, value in invalid:
                original = getattr(record, field)
                setattr(record, field, value)
                await db.flush()
                assert await read(SESSION_ID, USER_ID, ids) == {}, (type(record).__name__, field)
                setattr(record, field, original)
            await db.flush()
            assert await read(SESSION_ID, USER_ID, ids) == expected

    asyncio.run(run())
