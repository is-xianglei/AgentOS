import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

from session.service import SessionService
from tools.service import ToolService


def test_turn_summaries_expose_wall_clock_duration_and_null_for_incomplete(
    monkeypatch,
) -> None:
    started_at = datetime(2026, 12, 20, 1, 0, tzinfo=UTC)
    completed_at = started_at + timedelta(seconds=2, milliseconds=345)
    completed = SimpleNamespace(
        id=uuid4(),
        status="completed",
        started_message_id=uuid4(),
        created_at=started_at,
        started_at=started_at,
        completed_at=completed_at,
        execution_target=None,
    )
    running = SimpleNamespace(
        id=uuid4(),
        status="awaiting_interaction",
        started_message_id=uuid4(),
        created_at=started_at,
        started_at=started_at,
        completed_at=None,
        execution_target=None,
    )

    service = SessionService(object())
    service.repo.list_session_turns = AsyncMock(return_value=[completed, running])
    monkeypatch.setattr(ToolService, "unknown_calls", AsyncMock(return_value={}))

    summaries = asyncio.run(service.turn_summaries(uuid4()))

    assert summaries[0].duration_ms == 2345
    assert summaries[1].duration_ms is None
