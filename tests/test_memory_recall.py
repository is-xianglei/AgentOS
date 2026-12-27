"""记忆选择器只读取当前用户最近几次原始提问的文字。"""

import asyncio
from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from harness.domain.messages import ArtifactReference, UserMessage
from memory.recall.repository import MemoryRecallRepository
from session.models import SessionMessage, SessionTurnRecord
from tests.memory_db import memory_db

WORKSPACE_ID, USER_ID, SESSION_ID = uuid4(), uuid4(), uuid4()
ATTACHMENT = ArtifactReference(uuid4(), "计划.pdf", "application/pdf")


async def _add_turn(
    db: AsyncSession,
    request: UserMessage,
    *,
    origin: str = "user",
    session_id: UUID = SESSION_ID,
) -> UUID:
    turn_id = uuid4()
    start = SessionMessage(
        id=uuid4(),
        session_id=session_id,
        turn_id=turn_id,
        role="user",
        content=request.to_content(),
    )
    reply = SessionMessage(
        id=uuid4(),
        session_id=session_id,
        turn_id=turn_id,
        role="assistant",
        content=[{"kind": "text", "text": "已处理"}],
    )
    turn = SessionTurnRecord(
        id=turn_id,
        session_id=session_id,
        user_id=USER_ID,
        workspace_id=WORKSPACE_ID,
        origin=origin,
        status="completed",
        started_message_id=start.id,
        completed_message_id=reply.id,
        completed_at=datetime.now(UTC),
    )
    db.add_all([turn, start, reply])
    await db.flush()
    return start.id


def test_recall_includes_attachment_text_in_recent_user_requests() -> None:
    async def run() -> None:
        async with memory_db(SessionMessage, SessionTurnRecord) as db:
            await _add_turn(db, UserMessage("窗口外的请求"))
            await _add_turn(db, UserMessage("普通提问"))
            await _add_turn(db, UserMessage("队友通知"), origin="team")
            await _add_turn(db, UserMessage("其他会话"), session_id=uuid4())
            current = await _add_turn(db, UserMessage("按我的偏好审阅附件", (ATTACHMENT,)))
            await _add_turn(db, UserMessage("后续请求"))

            repo = MemoryRecallRepository(db)
            texts = await repo.list_recent_user_texts(
                WORKSPACE_ID, USER_ID, SESSION_ID, current, limit=2,
            )
            assert texts == ["普通提问", "按我的偏好审阅附件"]
            for workspace, user in ((uuid4(), USER_ID), (WORKSPACE_ID, uuid4())):
                assert await repo.list_recent_user_texts(
                    workspace, user, SESSION_ID, current, limit=2,
                ) == []

    asyncio.run(run())


def test_recall_omits_attachment_metadata_and_blank_text() -> None:
    async def run() -> None:
        async with memory_db(SessionMessage, SessionTurnRecord) as db:
            await _add_turn(db, UserMessage("  "))
            await _add_turn(db, UserMessage("", (ATTACHMENT,)))
            current = await _add_turn(db, UserMessage("  ", (ATTACHMENT,)))
            texts = await MemoryRecallRepository(db).list_recent_user_texts(
                WORKSPACE_ID, USER_ID, SESSION_ID, current, limit=3,
            )
            assert texts == []

    asyncio.run(run())
