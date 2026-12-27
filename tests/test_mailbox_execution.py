"""测试单执行槽下的邮箱激活、收件提交边界与异常收尾。"""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from functools import partial
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from core import run_events
from core.event_bus import RunStreamBus
from core.run_events import LocalRunEventStore
from core.storage_names import team_stream_key
from core.wake import WakeHint
from harness.app.ports import ModelEventKind, ModelSettings, ModelStreamEvent, ModelTurnResult
from harness.bootstrap import builtin_harness
from harness.domain.context import Context
from harness.domain.messages import ToolCall
from harness.domain.roles.subagent import AgentType, SubAgentSpec
from runtime import execution, team, teammate
from runtime.subagent import ActivationEnd, TeammateLaunch
from runtime.team import TeamRuntime
from runtime.teammate import ActivationRef
from session.models import (
    SessionContextRecord,
    SessionInputRecord,
    SessionMessage,
    SessionRecord,
    SessionTurnRecord,
)
from team import service as team_service
from team.models import TeamActivationRecord
from team.service import (
    ActivationLaunch,
    ActivationState,
    CycleEnd,
    CycleOutcome,
    MemberView,
    RoundStart,
    TeamService,
)
from tests.test_team_roster_switch import _database
from tools.models import ToolCallRecord


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> LocalRunEventStore:
    """保留实际流和执行包装层，序号只在本测试中分配。"""
    offsets: dict[UUID, int] = {}

    async def take(source: execution._DatabaseOffsetSource) -> int:
        # 请求路径的取消收尾会新建分配器，同一运行的序号必须仍然递增。
        source.reserved_through = offsets.get(source._run_id, 0) + 1
        offsets[source._run_id] = source.reserved_through
        return source.reserved_through

    stream = LocalRunEventStore(maxlen=128)
    monkeypatch.setattr(run_events, "_store", stream)
    monkeypatch.setattr(execution._DatabaseOffsetSource, "take", take)
    monkeypatch.setattr(execution, "_execution_slots", asyncio.BoundedSemaphore(1))
    return stream


@pytest.fixture
def fake_sessions(monkeypatch: pytest.MonkeyPatch) -> Mock:
    def session() -> AsyncMock:
        db = AsyncMock(spec=AsyncSession)
        db.__aenter__.return_value = db
        return db

    factory = Mock(side_effect=session)
    factory.begin.side_effect = session
    monkeypatch.setattr(execution, "AsyncSessionLocal", factory)
    monkeypatch.setattr(execution, "_run_status", AsyncMock(return_value="completed"))
    return factory


def test_single_slot_allows_activation_and_restores_lead_ownership(
    store: LocalRunEventStore, fake_sessions: Mock,
) -> None:
    async def run() -> None:
        slots = execution._execution_slots
        session_id, turn_id, activation_id = uuid4(), uuid4(), uuid4()
        timeline: list[str] = []

        async def member(bus: RunStreamBus, db: AsyncSession) -> None:
            assert slots.locked()
            timeline.append("member")

        async def other_task() -> None:
            async with execution.release_execution_slot():
                assert slots.locked()
                timeline.append("child")

        async def lead(bus: RunStreamBus, db: AsyncSession) -> None:
            assert slots.locked()
            await asyncio.create_task(other_task())
            async with execution.release_execution_slot():
                assert not slots.locked()
                async with execution.release_execution_slot():
                    await execution.launch_activation_execution(
                        activation_id=activation_id, session_id=session_id, body=member,
                    )
                    task = execution.local_execution_task(activation_id)
                    assert task is not None
                    await task
                assert not slots.locked()
            assert slots.locked()
            timeline.append("lead")

        async with slots, execution.release_execution_slot():
            assert slots.locked()
        await execution.launch_turn_execution(turn_id=turn_id, session_id=session_id, body=lead)
        task = execution.local_execution_task(turn_id)
        assert task is not None
        await asyncio.wait_for(task, timeout=3)
        assert timeline == ["child", "member", "lead"]
        assert not slots.locked() and not execution._slot_holders
        for run_id in (turn_id, activation_id):
            events = await store.capture(str(run_id))
            assert events.entries[-1][1]["status"] == "completed"

    asyncio.run(run())


@pytest.mark.parametrize("reacquiring", [False, True])
def test_cancel_while_waiting_never_over_releases_or_waits_for_member(
    store: LocalRunEventStore, reacquiring: bool,
) -> None:
    async def run() -> None:
        slots = execution._execution_slots
        ready = asyncio.Event()
        leave = asyncio.Event()
        resuming = asyncio.Event()

        async def lead() -> None:
            async with execution._hold_execution_slot(), execution.release_execution_slot():
                ready.set()
                await leave.wait()
                resuming.set()

        task = asyncio.create_task(lead())
        await asyncio.wait_for(ready.wait(), timeout=2)
        async with slots:
            if reacquiring:
                leave.set()
                await asyncio.wait_for(resuming.wait(), timeout=2)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, timeout=2)
            assert slots.locked()
        assert not slots.locked() and not execution._slot_holders

    asyncio.run(run())


@pytest.mark.parametrize("cancelled", [True, False])
def test_activation_cleanup_uses_new_transaction_and_forwards_only_committed_wakes(
    monkeypatch: pytest.MonkeyPatch,
    store: LocalRunEventStore,
    fake_sessions: Mock,
    cancelled: bool,
) -> None:
    activation_id = uuid4()
    committed = WakeHint("activation", uuid4())
    abandoned = WakeHint("activation", uuid4())
    closing = WakeHint("turn", uuid4())
    status = "interrupted" if cancelled else "failed"
    operation = AsyncMock(return_value=(closing,))
    lookup = AsyncMock(return_value=SimpleNamespace(status=status))
    service = SimpleNamespace(stop_activation=operation, get_activation_execution=lookup)
    monkeypatch.setattr(team_service, "TeamService", Mock(return_value=service))
    dispatch = AsyncMock()
    monkeypatch.setattr(execution, "dispatch_wakes", dispatch)

    async def body(bus: RunStreamBus, db: AsyncSession) -> None:
        execution.wake((committed,))
        await execution.commit_tool_batch(db)
        execution.wake((abandoned,))
        if cancelled:
            raise asyncio.CancelledError()
        raise SQLAlchemyError("模拟写入失败")

    async def run() -> None:
        await execution.launch_activation_execution(
            activation_id=activation_id, session_id=uuid4(), body=body,
        )
        task = execution.local_execution_task(activation_id)
        assert task is not None
        await task
        fake_sessions.begin.assert_called_once()
        operation.assert_awaited_once_with(activation_id, cancelled=cancelled)
        hints = [hint for call in dispatch.await_args_list for hint in call.args[0]]
        assert hints.count(committed) == hints.count(closing) == 1
        assert abandoned not in hints
        events = await store.capture(str(activation_id))
        terminal = events.entries[-1][1]
        assert terminal["type"] == "run_end" and terminal["status"] == status
        assert terminal.get("cancelled", False) is cancelled

    asyncio.run(run())


def test_missing_terminal_state_is_recovered_before_ending_activation_stream(
    monkeypatch: pytest.MonkeyPatch, store: LocalRunEventStore, fake_sessions: Mock,
) -> None:
    monkeypatch.setattr(execution, "_run_status", AsyncMock(return_value="running"))
    stop = AsyncMock(return_value="failed")
    monkeypatch.setattr(execution, "stop_activation_execution", stop)

    async def run() -> None:
        activation_id = uuid4()
        await execution.launch_activation_execution(
            activation_id=activation_id, session_id=uuid4(), body=AsyncMock(),
        )
        task = execution.local_execution_task(activation_id)
        assert task is not None
        await task
        stop.assert_awaited_once_with(activation_id, cancelled=False)
        events = await store.capture(str(activation_id))
        assert events.entries[-1][1]["status"] == "failed"

    asyncio.run(run())


@pytest.mark.parametrize("before_start", [False, True])
def test_activation_cancelled_before_execution_is_stopped(
    monkeypatch: pytest.MonkeyPatch,
    store: LocalRunEventStore,
    fake_sessions: Mock,
    before_start: bool,
) -> None:
    stop = AsyncMock(return_value="interrupted")
    body = AsyncMock()
    monkeypatch.setattr(execution, "stop_activation_execution", stop)

    async def run() -> None:
        started = asyncio.Event()

        async def persist(key: str) -> None:
            started.set()
            await asyncio.Event().wait()

        monkeypatch.setattr(store, "persist", persist)
        activation_id = uuid4()
        await execution.launch_activation_execution(
            activation_id=activation_id, session_id=uuid4(), body=body,
        )
        task = execution.local_execution_task(activation_id)
        assert task is not None
        if not before_start:
            await asyncio.wait_for(started.wait(), timeout=2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        cleanup = execution.local_execution_task(activation_id)
        if cleanup is not None:
            await cleanup
        stop.assert_awaited_once_with(activation_id, cancelled=True)
        body.assert_not_awaited()
        events = await store.capture(str(activation_id))
        terminal, = [item for _, item in events.entries]
        assert terminal["status"] == "interrupted" and terminal["cancelled"]
        assert terminal["type"] == "run_end"

    asyncio.run(run())


def test_shutdown_waits_for_never_started_activation_recovery(
    monkeypatch: pytest.MonkeyPatch, store: LocalRunEventStore, fake_sessions: Mock,
) -> None:
    async def run() -> None:
        started = asyncio.Event()
        finish = asyncio.Event()

        async def stop(activation_id: UUID, *, cancelled: bool) -> str:
            assert cancelled
            started.set()
            await finish.wait()
            return "interrupted"

        monkeypatch.setattr(execution, "stop_activation_execution", stop)
        activation_id = uuid4()
        body = AsyncMock()

        async def allow_shutdown() -> None:
            await started.wait()
            finish.set()

        helper = asyncio.create_task(allow_shutdown())
        await execution.launch_activation_execution(
            activation_id=activation_id, session_id=uuid4(), body=body,
        )
        await execution.shutdown_executions(timeout=2)
        assert helper.done() and execution.local_execution_task(activation_id) is None
        body.assert_not_awaited()
        events = await store.capture(str(activation_id))
        assert events.entries[-1][1]["status"] == "interrupted"

    asyncio.run(run())


def test_only_collaboration_start_failure_is_propagated_to_the_coordinator(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    error = RuntimeError("启动失败")
    stop = AsyncMock()
    monkeypatch.setattr(team, "launch_activation_execution", AsyncMock(side_effect=error))
    monkeypatch.setattr(team, "stop_activation_execution", stop)
    runtime = builtin_harness().team_runtime()
    regular = ActivationLaunch(uuid4(), uuid4(), uuid4(), "产品", "general-purpose")
    asyncio.run(runtime.launch_activation(regular))
    stop.assert_awaited_once_with(regular.activation_id, cancelled=False)
    scoped = replace(regular, activation_id=uuid4(), turn_id=uuid4(), assignment_id=uuid4())
    with pytest.raises(RuntimeError, match="启动失败"):
        asyncio.run(runtime.launch_activation(scoped))
    assert stop.await_count == 1


def _launch() -> TeammateLaunch:
    spec = SubAgentSpec(AgentType.GENERAL_PURPOSE, "核对需求", allowed_tools=())
    return TeammateLaunch(
        spec=spec, user_id=uuid4(), workspace_id=uuid4(), parent_turn_id=None,
        parent_allowed_tool_names=frozenset(), allowed_skill_names=None, scoped=None,
    )


@pytest.mark.parametrize("outcome", ["ok", "blank", "failure", "exhausted"])
def test_coordinated_member_keeps_its_own_identity_and_requires_a_real_report(
    monkeypatch: pytest.MonkeyPatch, outcome: str,
) -> None:
    harness = builtin_harness()
    db = AsyncMock(spec=AsyncSession)
    ref = ActivationRef(uuid4(), uuid4(), uuid4(), turn_id=uuid4())
    member = MemberView(ref.member_id, ref.session_id, "开发者", "开发")
    state = ActivationState(member, (), "preparing")
    claimed = RoundStart((("user", "检查页面"),))
    cycle = CycleOutcome.FAILED if outcome == "blank" else CycleOutcome.IDLE
    end = AsyncMock(return_value=CycleEnd(cycle))
    failed = AsyncMock(return_value=())
    tools = AsyncMock()
    shutdown = AsyncMock(return_value="shutdown")
    monkeypatch.setattr(teammate, "load_activation", AsyncMock(return_value=state))
    monkeypatch.setattr(teammate, "begin_activation_round", AsyncMock(return_value=claimed))
    monkeypatch.setattr(teammate, "append_activation_step", AsyncMock())
    monkeypatch.setattr(teammate, "end_activation_cycle", end)
    monkeypatch.setattr(teammate, "fail_activation", failed)
    monkeypatch.setattr(teammate, "read_member_status", shutdown)
    monkeypatch.setattr(teammate, "execute_reviewed_tool_calls", tools)
    monkeypatch.setattr(teammate, "TEAMMATE_MAX_ROUNDS", 2)
    bus = AsyncMock(spec=RunStreamBus)
    commits: list[int] = []

    async def stream(context: Context, settings: ModelSettings) -> AsyncIterator[ModelStreamEvent]:
        commits.append(db.commit.await_count)
        if outcome == "failure":
            raise RuntimeError("内部异常详情")
        if outcome == "exhausted" or len(commits) == 1:
            result = ModelTurnResult(tool_calls=[ToolCall("call", "ListMessages", {})])
        else:
            result = ModelTurnResult(text=" " if outcome == "blank" else "已核实")
        yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result)

    async def run() -> None:
        model = SimpleNamespace(provider="openai", model="test", stream=stream)
        runners = harness.subagent_runner(bus=bus, db=db, llm=model)
        plan = await runners.prepare_activation(ref.session_id, _launch())
        runner = harness.teammate_runner(bus, db)
        result = await runner.run(ref, plan)
        shutdown.assert_not_awaited()
        if outcome != "failure":
            assert commits == [1, 4]
            assert tools.await_args.kwargs["results"]._independent_member
        if outcome in ("ok", "blank"):
            expected = ActivationEnd.FAILED if outcome == "blank" else ActivationEnd.IDLE
            assert result == expected
            assert end.await_args.args[3] == (" " if outcome == "blank" else "已核实")
            failed.assert_not_awaited()
        else:
            assert result == ActivationEnd.FAILED
            end.assert_not_awaited()
            failed.assert_awaited_once()
            assert "内部异常详情" not in failed.await_args.args[-1]
            error = bus.emit.await_args.args[0].error
            assert error.code == "TEAMMATE_RUN_FAILED"
            assert error.message == failed.await_args.args[-1]

    asyncio.run(run())


def test_second_mail_arrives_during_model_call_without_blocking_or_restarting(
    monkeypatch: pytest.MonkeyPatch, store: LocalRunEventStore,
) -> None:
    """模型运行中另一个连接可以投递，当前激活下个周期会收到这封信。"""
    tables = (
        SessionRecord, SessionMessage, SessionTurnRecord, SessionInputRecord,
        SessionContextRecord, ToolCallRecord,
    )
    launch = _launch()
    delegated = AsyncMock(return_value=launch)
    dispatch = AsyncMock()
    monkeypatch.setattr(execution, "dispatch_wakes", dispatch)

    async def run() -> None:
        session_id = uuid4()
        requests: list[Context] = []
        async with _database(*tables) as sessions:
            monkeypatch.setattr(execution, "AsyncSessionLocal", sessions)
            async with sessions.begin() as db:
                session = SessionRecord(
                    id=session_id, user_id=launch.user_id, workspace_id=launch.workspace_id,
                )
                db.add(session)
                await db.flush()
                service = TeamService(db)
                member, queued = await service.spawn_member(
                    session_id, name="产品", role="需求", prompt="核对首页",
                    agent_type="general-purpose", creator_type="agent", creator_id="lead",
                )
                hint, = queued.wake
                await service.send(
                    session_id, sender="lead", recipient=member.name,
                    content="第一封邮件", message_type="message",
                )
            async with sessions.begin() as db:
                activation = await TeamService(db).start_queued_activation(hint.run_id)
                assert activation is not None

            async def stream(
                context: Context, settings: ModelSettings,
            ) -> AsyncIterator[ModelStreamEvent]:
                requests.append(context)
                if len(requests) == 1:
                    async with sessions.begin() as writer:
                        service = TeamService(writer)
                        history = await service.repo.list_member_message_bodies(member.id)
                        assert "第一封邮件" in history[-1][1]
                        extra = await service.send(
                            session_id, sender="lead", recipient=member.name,
                            content="第二封邮件", message_type="message",
                        )
                        assert not extra.wake
                result = ModelTurnResult(text=f"第{len(requests)}次核实", stop_reason="stop")
                yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result)

            harness = builtin_harness()
            model = SimpleNamespace(provider="openai", model="test", stream=stream)
            lead = SimpleNamespace(teammate_launch=delegated)
            runtime = TeamRuntime(
                runners=partial(harness.subagent_runner, llm=model),
                teammates=harness.teammate_runner,
                lead=Mock(return_value=lead),
                workflow=Mock(),
            )
            await runtime.launch_activation(activation)
            task = execution.local_execution_task(activation.activation_id)
            assert task is not None
            await asyncio.wait_for(task, timeout=10)
            assert delegated.await_args.kwargs["activation"] == activation
            assert len(requests) == 2
            assert "第二封邮件" in requests[-1].messages[-1].text
            async with sessions() as db:
                row, = await db.scalars(select(TeamActivationRecord))
                assert row.id == activation.activation_id and row.status == "completed"
                messages = await TeamService(db).list_messages(session_id)
                assert len(messages) == 3 and all(item.read_at is not None for item in messages)
                assert messages[-1].message_type == "idle_notification"
                assert messages[-1].content == "第2次核实"
                resumed, = await db.scalars(select(SessionTurnRecord))
                dispatch.assert_awaited_once_with([WakeHint("turn", resumed.id)])
            notices = await store.capture(team_stream_key(session_id))
            notice = notices.entries[0][1]
            assert notice["activation_id"] == str(activation.activation_id)
            assert "turn_id" not in notice and "assignment_id" not in notice

    asyncio.run(run())
