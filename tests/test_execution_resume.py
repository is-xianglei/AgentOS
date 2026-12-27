"""用独立 PostgreSQL 事务验证快速审批、旧执行收尾与同一回合的续跑顺序。"""

import asyncio
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from core.event_bus import RunStreamBus
from core.run_events import LocalRunEventStore
from harness import bootstrap
from harness.app.agent_service import ExecutionHandle
from interaction.models import InteractionRequestRecord, RuntimeSuspensionRecord
from runtime import execution, turn_follow
from session.models import SessionInputRecord, SessionMessage, SessionRecord, SessionTurnRecord
from session.service import SessionService, TurnLaunch
from team.models import SubAgentRunRecord
from team_definition.service import TeamLaunchRoster, TeamRosterMember
from tests import test_mailbox_execution
from tests.test_team_roster_switch import _database
from tools.models import ToolCallRecord
from workflow.models import WorkflowTurnRecord

single_slot_store = test_mailbox_execution.store
_TABLES = (
    SessionRecord, SessionTurnRecord, SessionMessage, SessionInputRecord,
    WorkflowTurnRecord, SubAgentRunRecord, RuntimeSuspensionRecord,
    InteractionRequestRecord, ToolCallRecord,
)


@pytest.mark.parametrize("stage", ["before_finish", "self", "offset", "cancel", "stop_early"])
def test_fast_approval_waits_for_previous_execution_before_claiming_the_turn(
    monkeypatch: pytest.MonkeyPatch, single_slot_store: LocalRunEventStore, stage: str,
) -> None:
    async def run() -> None:
        session_id, turn_id = uuid4(), uuid4()
        member = TeamRosterMember("产品", "分析", uuid4())
        roster = TeamLaunchRoster(uuid4(), "销售组", (member,))
        target = {"type": "team", "id": str(roster.definition_id), **roster.to_snapshot()}
        waiting = asyncio.Event()
        release = asyncio.Event()
        handed_off = asyncio.Event()
        resumed: list[asyncio.Task[None]] = []
        harness = Mock()
        starter = harness.team_runtime.return_value
        monkeypatch.setattr(bootstrap, "default_harness", Mock(return_value=harness))
        persist = execution._persist_last_event_offset

        async with _database(*_TABLES) as sessions:
            monkeypatch.setattr(execution, "AsyncSessionLocal", sessions)
            monkeypatch.setattr(turn_follow, "AsyncSessionLocal", sessions)
            async with sessions.begin() as db:
                session = SessionRecord(id=session_id, user_id=uuid4(), workspace_id=uuid4())
                turn = SessionTurnRecord(
                    id=turn_id, session_id=session_id, user_id=session.user_id,
                    workspace_id=session.workspace_id, started_message_id=uuid4(),
                    execution_target=target, status="running", phase="tools",
                )
                db.add_all([session, turn])

            async def approve() -> None:
                async with sessions.begin() as db:
                    service = SessionService(db)
                    locked = await service.lock_interaction_turn(
                        turn_id, session_id, session.user_id, session.workspace_id, terminal=False,
                    )
                    hints = await service.queue_decided_turn(locked)
                # 同一条唤醒即使再次送达，也只能有一次认领。
                await execution.dispatch_wakes((*hints, *hints))

            async def suspend(bus: RunStreamBus, db: AsyncSession) -> None:
                await SessionService(db).suspend_turn(session_id, turn_id)
                if stage in ("before_finish", "stop_early"):
                    await execution.commit_tool_batch(db)
                    waiting.set()
                    await release.wait()
                elif stage == "self":
                    execution.defer_after_commit(approve)

            async def delayed_offset(model: type, run_id: UUID, offset: int) -> None:
                if not waiting.is_set():
                    waiting.set()
                    await release.wait()
                await persist(model, run_id, offset)

            async def complete(bus: RunStreamBus, db: AsyncSession) -> None:
                service = SessionService(db)
                await service.finish_interaction_batch(turn_id)
                await service.complete_turn(session_id, turn_id, uuid4())

            async def launch_turn(launch: TurnLaunch) -> None:
                assert previous.done() and launch.interaction
                assert launch.delegated_team == roster
                # 执行开始前，另一个连接应已看到状态提交。
                async with sessions() as db:
                    state = await SessionService(db).get_turn_execution(turn_id)
                    assert state.status == "running"
                await execution.launch_turn_execution(
                    turn_id=turn_id, session_id=session_id, body=complete,
                )
                task = execution.local_execution_task(turn_id)
                assert task is not None
                resumed.append(task)
                handed_off.set()

            monkeypatch.setattr(execution, "_persist_last_event_offset", delayed_offset)
            starter.launch_turn = AsyncMock(side_effect=launch_turn)
            await execution.launch_turn_execution(
                turn_id=turn_id, session_id=session_id, body=suspend,
            )
            previous = execution.local_execution_task(turn_id)
            assert previous is not None
            await waiting.wait()
            cursor = await execution.stream_cursor(turn_id)
            if stage != "self":
                await approve()
            async with sessions() as db:
                state = await SessionService(db).get_turn_execution(turn_id)
                assert state.status == "queued"
            starter.launch_turn.assert_not_awaited()
            if stage == "stop_early":
                async with sessions() as db:
                    await execution.cancel_turn(db, session_id, turn_id, execution.wake)
                assert previous.done()
                starter.launch_turn.assert_not_awaited()
                async with sessions() as db:
                    state = await SessionService(db).get_turn_execution(turn_id)
                    assert state.status == "interrupted" and not state.live
                return
            if stage == "cancel":
                # 另一个进程已按数据库状态停止排队中的续跑，旧进程仍须复查再启动。
                async with sessions.begin() as db:
                    service = SessionService(db)
                    owner, locked = await service.lock_turn_for_cancel(session_id, turn_id)
                    stopped = await service.finish_turn_cancel(owner, locked)
                await execution.write_detached_run_end(turn_id, stopped, cancelled=True)
                original = SessionService.start_queued_turn

                async def claim(db_service: SessionService, run_id: UUID) -> TurnLaunch | None:
                    result = await original(db_service, run_id)
                    assert result is None
                    handed_off.set()
                    return result

                monkeypatch.setattr(SessionService, "start_queued_turn", claim)
            release.set()
            await previous
            await handed_off.wait()
            if stage == "cancel":
                starter.launch_turn.assert_not_awaited()
                expected = "interrupted"
            else:
                starter.launch_turn.assert_awaited_once()
                await resumed[0]
                expected = "completed"
            async with sessions() as db:
                state = await SessionService(db).get_turn_execution(turn_id)
                assert state.status == expected
            handle = ExecutionHandle(turn_id, session_id, cursor, follow="next_run")
            events = [item async for item in turn_follow.follow_execution(handle)]
            assert events[-1]["type"] == "run_end" and events[-1]["status"] == expected
            stream = await single_slot_store.capture(str(turn_id))
            ends = [event["status"] for _, event in stream.entries if event["type"] == "run_end"]
            assert ends == ["awaiting_interaction", expected]
            assert not execution._slot_holders

    asyncio.run(asyncio.wait_for(run(), timeout=10))
