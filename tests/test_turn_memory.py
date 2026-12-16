from unittest.mock import Mock
from uuid import uuid7

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from core.wake import WakeHint
from harness.app.memory_port import MemoryProvider
from harness.domain.memory import MemoryWriteTicket, TurnRef
from runtime.operations import turn as turn_operations


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.mark.anyio
@pytest.mark.parametrize("writes_memory", [True, False])
async def test_complete_turn_awaits_memory_write_ticket(
    monkeypatch: pytest.MonkeyPatch,
    writes_memory: bool,
) -> None:
    completed_message_id = uuid7()
    turn = TurnRef(
        workspace_id=uuid7(),
        user_id=uuid7(),
        session_id=uuid7(),
        turn_id=uuid7(),
    )
    expected_ticket = MemoryWriteTicket(turn=turn, ref=str(uuid7())) if writes_memory else None
    wakes = (WakeHint("turn", uuid7()),)
    session_service = Mock(spec=turn_operations.SessionService)
    session_service.complete_turn.return_value = wakes
    service_factory = Mock(return_value=session_service)
    monkeypatch.setattr(turn_operations, "SessionService", service_factory)
    memory = Mock(spec=MemoryProvider)
    memory.on_turn_completed.return_value = expected_ticket

    async with AsyncSession() as db:
        completed = await turn_operations.complete_turn(
            db,
            turn.session_id,
            turn.turn_id,
            completed_message_id=completed_message_id,
            memory=memory,
            memory_turn=turn,
        )

    service_factory.assert_called_once_with(db)
    session_service.complete_turn.assert_awaited_once_with(turn.session_id, turn.turn_id, completed_message_id)
    memory.on_turn_completed.assert_awaited_once_with(db, turn)
    assert completed.ticket is expected_ticket
    assert completed.wake == wakes
