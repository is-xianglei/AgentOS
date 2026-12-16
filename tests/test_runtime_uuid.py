"""运行时的 UUID 在消息、事件和数据库边界往返。"""

import json
from collections.abc import AsyncIterator
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid7

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from core.events import MAIN, RunEvent, RuntimeEvent, StreamEvent, SubRun, subagent_run_key
from core.run_state import TurnState, fold
from core.wake import WakeHint
from harness.app.agent_service import ExecutionHandle
from harness.domain.messages import AssistantMessage
from runtime import execution, turn_follow
from runtime.operations.admission import Admitted
from runtime.stream_assembler import TurnEventAssembler
from runtime.teammate import ActivationRef, TeammateRunner
from session.models import SessionRecord
from session.service import ClientInputReplay
from team.models import TeamActivationRecord, TeamMemberRecord, TeamMessageRecord
from team.service import CycleOutcome, TeamService


@pytest.mark.anyio
async def test_run_snapshot_preserves_subagent_and_input_ids(monkeypatch: pytest.MonkeyPatch) -> None:
    session_id, turn_id, input_id, message_id = uuid7(), uuid7(), uuid7(), uuid7()
    agent_id, run_id = uuid7(), uuid7()
    run_key = subagent_run_key(run_id)
    origin = SubRun("call-1", run_key, agent_id, "helper")
    events = (
        RunEvent.run_started(str(turn_id), session_id),
        RuntimeEvent.session_ready(session_id, "测试", "running"),
        RuntimeEvent.input_claimed(session_id, str(turn_id), message_id, [input_id], [None]),
        StreamEvent.turn_start(origin, session_id, task="整理"),
        StreamEvent.text_delta(origin, session_id, 0, "已完成"),
    )
    state = TurnState()
    for sequence, event in enumerate(events, start=1):
        event.sequence = sequence
        state = fold(state, event.to_dict())
    restored = TurnState.from_dict(json.loads(json.dumps(state.to_dict())))
    assert restored == state
    assert restored.session_id == str(session_id)
    assert restored.inputs[0]["input_ids"] == [str(input_id)]
    assert restored.inputs[0]["message_id"] == str(message_id)
    assert restored.sub_runs[0].agent_id == str(agent_id)

    async with AsyncSession() as db:
        team = TeamService(db)
        offsets = AsyncMock(return_value={run_id: 5})
        monkeypatch.setattr(team.run_repo, "stream_watermarks", offsets)
        watermarks = await team.sub_run_stream_watermarks(turn_id)
    assert watermarks == {run_key: 5}


@pytest.mark.anyio
async def test_queued_input_follows_successor_with_serializable_ids(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session_id, initial, successor, input_id = uuid7(), uuid7(), uuid7(), uuid7()
    handle = ExecutionHandle(initial, session_id, "0-0", input_id=input_id)

    async def subscribe(turn_id: UUID) -> AsyncIterator[dict[str, Any]]:
        yield RunEvent.run_end(str(turn_id), "completed").to_dict()

    monkeypatch.setattr(turn_follow, "AsyncSessionLocal", AsyncSession)
    monkeypatch.setattr(turn_follow, "subscribe_turn", subscribe)
    monkeypatch.setattr(turn_follow, "input_turn", AsyncMock(return_value=successor))
    frames = [event async for event in turn_follow.follow_execution(handle)]
    queued, _, switched, _ = json.loads(json.dumps(frames))
    assert queued["type"] == "input_queued"
    assert queued["turn_id"] == switched["previous_turn_id"] == str(initial)
    assert switched["type"] == "run_switched"
    assert switched["turn_id"] == str(successor)
    assert queued["input_id"] == switched["input_id"] == str(input_id)
    assert queued["session_id"] == switched["session_id"] == str(session_id)


@pytest.mark.anyio
async def test_resumed_activation_hands_over_to_one_successor(postgres: AsyncSession) -> None:
    """已入史的最终答复直接收尾，重复交接时沿用首次创建的后继激活。"""
    session = SessionRecord()
    postgres.add(session)
    await postgres.flush()
    member = TeamMemberRecord(session_id=session.id, name="helper", role="助手")
    postgres.add(member)
    await postgres.flush()
    current = TeamActivationRecord(
        session_id=session.id, member_id=member.id, status="running", phase="finalizing",
    )
    message = TeamMessageRecord(
        session_id=session.id, recipient=member.name, sender="lead", content="请继续",
    )
    postgres.add_all([current, message])
    await postgres.flush()

    bus = AsyncMock()
    wakes: list[WakeHint] = []
    runner = TeammateRunner(
        bus=bus, db=postgres, reviewer=Mock(), sandboxes=Mock(), wake=wakes.extend,
    )
    work = Mock()
    work.ref = ActivationRef(session.id, member.id, current.id)
    work.member = member
    work.assembler = TurnEventAssembler(MAIN, session.id, turn_id=current.id)
    content = AssistantMessage.from_turn("已完成", []).to_content()
    work.messages = [{"role": "assistant", "content": content}]
    outcome = await runner._cycle(work, last_cycle=True, resume="finalizing")
    assert outcome is CycleOutcome.HANDOVER
    assert bus.emit.await_args.args[0].usage is None

    team = TeamService(postgres)
    replay = await team.end_cycle(member.id, current.id, report="已完成", last_cycle=True)
    successor, previous = await team.repo.list_activations(session.id, limit=3)
    assert successor.id.version == 7
    assert successor.predecessor_id == previous.id == current.id
    assert successor.status == "queued"
    assert previous.status == "completed"
    assert tuple(wakes) == replay.wake == (WakeHint("activation", successor.id),)
    assert member.autonomous_cycles == 1


@pytest.mark.anyio
async def test_duplicate_input_follows_the_original_turn_without_another_wake(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session_id, turn_id = uuid7(), uuid7()
    wake = WakeHint("turn", turn_id)
    admitted = Admitted(session_id, turn_id, None, "first", (wake,))
    replay = ClientInputReplay(uuid7(), "first", session_id, turn_id, started=True)
    dispatch = AsyncMock()
    monkeypatch.setattr(execution, "dispatch_wakes", dispatch)
    async with AsyncSession() as db:
        first = await execution.commit_admission(db, admitted)
        repeated = await execution.commit_admission(db, replay)
    dispatch.assert_awaited_once_with((wake,))
    assert repeated.turn_id == first.turn_id == turn_id
    assert repeated.session_id == first.session_id == session_id
    assert first.follow == "start"
    assert repeated.follow == "subscribe"
    assert repeated.input_id is None
