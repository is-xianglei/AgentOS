"""用 PostgreSQL 验证主回合事务、失败收尾和队列交接。"""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, replace
from itertools import count
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid7

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker

from core.errors import AgentException
from core.event_bus import RunStreamBus
from core.events import MAIN, RuntimeEvent, StreamEvent
from core.run_events import LocalRunEventStore
from core.wake import WakeHint
from harness.app.memory_port import MemoryProvider
from harness.app.ports import (
    ModelClient,
    ModelEventKind,
    ModelSettings,
    ModelStreamEvent,
    ModelTurnResult,
)
from harness.bootstrap import default_harness
from harness.domain.context import Context
from harness.domain.messages import AssistantMessage, ToolCall, ToolResult
from harness.domain.tool import ToolCaller
from interaction.models import RuntimeSuspensionRecord
from runtime import agent, execution, lead, lead_loop, turn_config
from runtime.lead import turn_failure_info
from runtime.operations.config import TurnConfigSource
from runtime.operations.turn import RoundStarted, TurnCompleted
from session.models import SessionMessage, SessionRecord, SessionTurnRecord
from session.service import (
    RoundInputs,
    SessionService,
    SessionView,
    TurnContext,
    TurnLaunch,
    TurnStart,
    TurnView,
)
from team.models import TeamActivationRecord
from tools.models import ToolCallRecord
from user.models import UserRecord
from workspace.service import WorkspaceService

pytestmark = pytest.mark.anyio


@dataclass(frozen=True)
class WaitingTurn:
    session_id: UUID
    turn_id: UUID
    input_id: UUID
    suspension_id: UUID
    ledger_id: UUID


@pytest.fixture
async def sessions(
    postgres: AsyncSession, monkeypatch: pytest.MonkeyPatch,
) -> async_sessionmaker[AsyncSession]:
    sessions = async_sessionmaker(
        bind=postgres.bind,
        expire_on_commit=False,
        autoflush=False,
        join_transaction_mode="create_savepoint",
    )
    monkeypatch.setattr(execution, "AsyncSessionLocal", sessions)
    return sessions


async def test_runtime_offset_reservations(sessions: async_sessionmaker[AsyncSession]) -> None:
    """切换执行实例后从已预留的上限继续，轮次和队友激活各自计数。"""
    run_id = uuid7()
    first = execution._DatabaseOffsetSource(SessionTurnRecord, run_id)
    assert await first.take() == 1
    resumed = execution._DatabaseOffsetSource(SessionTurnRecord, run_id)
    assert await resumed.take() == execution.OFFSET_RESERVATION + 1
    activation = execution._DatabaseOffsetSource(TeamActivationRecord, run_id)
    assert await activation.take() == 1


async def test_message_windows_follow_database_order(postgres: AsyncSession) -> None:
    """模拟多进程逆序提交 UUID，快照与记忆提取都按实际入史顺序截取。"""
    session = SessionRecord()
    postgres.add(session)
    await postgres.flush()
    assert session.id.version == 7
    repo = SessionService(postgres).repo
    ids = sorted((uuid7() for _ in range(5)), reverse=True)
    for index, message_id in enumerate(ids):
        message = SessionMessage(
            id=message_id, session_id=session.id, role="user", content=str(index),
        )
        postgres.add(message)
        await postgres.flush()

    assert await repo.latest_message_id(session.id) == ids[-1]
    window = await repo.list_messages_range(
        session.id, after_message_id=ids[0], before_message_id=ids[3],
    )
    assert [item.id for item in window] == ids[1:3]
    required = (ids[0], ids[3])
    extraction = await repo.list_messages_for_extraction(
        session.id, through_message_id=ids[3], required_message_ids=required, limit=3,
    )
    assert [item.id for item in extraction] == [ids[0], ids[2], ids[3]]


@pytest.fixture
async def waiting_turn(sessions: async_sessionmaker[AsyncSession]) -> WaitingTurn:
    async with sessions.begin() as db:
        name = uuid7().hex
        user = UserRecord(email=f"{name}@example.test", username=name, password="unused")
        db.add(user)
        await db.flush()
        workspace = await WorkspaceService(db).create_personal_workspace(user.id, name, None)
        session = SessionRecord(user_id=user.id, workspace_id=workspace.id)
        db.add(session)
        await db.flush()

        service = SessionService(db)
        user_message = await service.add_message(session.id, "user", "首条发言")
        turn = await service.repo.insert_queued_turn(session, user_message.id, "user")
        assert turn.id.version == 7
        await service.repo.bind_message_to_turn(user_message, turn.id)
        await service.start_queued_turn(turn.id)
        await service.repo.set_turn_phase(turn.id, "awaiting_interaction")

        call = ToolCall(id="call-1", tool_name="test_tool", arguments={})
        reply = AssistantMessage.from_turn("", [call])
        message = await service.add_message(session.id, "assistant", reply.to_content(), turn.id)
        caller = ToolCaller.lead(turn.id)
        ledger = ToolCallRecord(
            session_id=session.id,
            message_id=message.id,
            tool_name=call.tool_name,
            run_id=turn.id,
            caller_key=caller.caller_key,
            tool_use_id=call.id,
            status="awaiting_interaction",
        )
        suspension = RuntimeSuspensionRecord(
            session_id=session.id, turn_id=turn.id, status="resuming",
        )
        db.add_all([ledger, suspension])
        pending = await service.repo.add_input(session.id, user.id, "排队发言", [])
        return WaitingTurn(session.id, turn.id, pending.id, suspension.id, ledger.id)


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> LocalRunEventStore:
    store = LocalRunEventStore(maxlen=200)
    monkeypatch.setattr(execution, "get_run_event_store", lambda: store)
    return store


@pytest.mark.parametrize("after_tool", [False, True], ids=["first_round", "after_tool"])
async def test_lead_model_stream_releases_database_transaction(
    postgres: AsyncSession,
    store: LocalRunEventStore,
    monkeypatch: pytest.MonkeyPatch,
    after_tool: bool,
) -> None:
    observer = postgres.bind
    assert isinstance(observer, AsyncConnection)
    sessions = async_sessionmaker(bind=observer.engine, expire_on_commit=False, autoflush=False)
    for module in (agent, execution, lead, lead_loop):
        monkeypatch.setattr(module, "AsyncSessionLocal", sessions)

    user_id, workspace_id, session_id, turn_id = uuid7(), uuid7(), uuid7(), uuid7()
    launch = TurnLaunch(turn_id, session_id, user_id, workspace_id, fresh=True, interaction=False)
    session = SessionView(
        id=session_id,
        title="测试会话",
        status="running",
        user_id=user_id,
        workspace_id=workspace_id,
        agent_id=None,
        team_definition_id=None,
        workflow_id=None,
        model_name=None,
        model_provider_id=None,
        thinking_effort="fast",
        extra=None,
        system_prompt=None,
    )
    turn = TurnView(turn_id, session_id, user_id, workspace_id, "running", "user", uuid7())
    start = TurnStart(session, turn, "preparing", ())

    # 替换业务表操作，仍用真实 SQL 启动事务并从另一条连接观察。
    backend_pids: set[int] = set()

    def probe[T](result: T) -> Callable[..., Awaitable[T]]:
        async def query(db: AsyncSession, *args: object, **kwargs: object) -> T:
            pid = await db.scalar(text("SELECT pg_backend_pid()"))
            assert isinstance(pid, int)
            backend_pids.add(pid)
            return result

        return query

    monkeypatch.setattr(agent, "load_turn_start", probe(start))
    monkeypatch.setattr(turn_config, "read_turn_config", probe(TurnConfigSource(None, (), None)))
    snapshot = RuntimeEvent.task_snapshot(session_id, [])
    monkeypatch.setattr(lead, "read_task_snapshot", probe(snapshot))
    monkeypatch.setattr(lead_loop, "read_skill_catalog", probe(""))
    monkeypatch.setattr(lead_loop, "read_active_plan", probe(None))
    monkeypatch.setattr(lead_loop, "begin_turn_round", probe(RoundStarted(RoundInputs(0, 0))))
    rows = [{"role": "user", "content": "测试发言"}]
    monkeypatch.setattr(lead_loop, "load_turn_context", probe(TurnContext([], rows, None, None)))
    append = AsyncMock(side_effect=probe(uuid7()))
    monkeypatch.setattr(lead_loop, "append_turn_message", append)
    monkeypatch.setattr(lead, "complete_turn", probe(TurnCompleted(ticket=None)))
    monkeypatch.setattr(execution, "_run_status", probe("completed"))
    offsets = count(1)
    monkeypatch.setattr(execution._DatabaseOffsetSource, "take", AsyncMock(side_effect=offsets))

    stream_started = asyncio.Event()
    release_stream = asyncio.Event()
    stream_rounds = count(1)
    record_tool_sql = AsyncMock(side_effect=probe(None))

    async def run_tool_calls(self: lead.LeadExecution, *args: object, **kwargs: object) -> None:
        await record_tool_sql(self.db)

    monkeypatch.setattr(lead.LeadExecution, "run_tool_calls", run_tool_calls)

    async def stream(
        context: Context[None], settings: ModelSettings,
    ) -> AsyncIterator[ModelStreamEvent]:
        if next(stream_rounds) == 1 and after_tool:
            call = ToolCall(id="call-1", tool_name="test_tool", arguments={})
            yield ModelStreamEvent(
                ModelEventKind.TURN_RESULT,
                result=ModelTurnResult(tool_calls=[call], stop_reason="tool_use"),
            )
            return
        stream_started.set()
        await release_stream.wait()
        yield ModelStreamEvent(
            ModelEventKind.TURN_RESULT,
            result=ModelTurnResult(text="模型答复", stop_reason="end_turn"),
        )

    model = MagicMock(spec=ModelClient)
    model.model = "test-model"
    model.provider = "openai"
    model.stream.side_effect = stream
    memory = MagicMock(spec=MemoryProvider)
    memory.recall.return_value = None
    memory.on_turn_completed.return_value = None
    harness = replace(default_harness(), scoped_tools=())
    runtime = harness.agent_runtime(
        user_id=user_id, workspace_id=workspace_id, llm=model, memory=memory,
    )
    await runtime.launch_turn(launch)
    task = execution.local_execution_task(turn_id)
    assert task is not None
    try:
        await asyncio.wait_for(stream_started.wait(), timeout=5)
        assert backend_pids
        active = await postgres.execute(
            text(
                "SELECT pid, state FROM pg_stat_activity "
                "WHERE pid = ANY(:pids) AND xact_start IS NOT NULL"
            ),
            {"pids": list(backend_pids)},
        )
        assert active.all() == [], "主模型等待期间不能留有运行时事务"
        assert record_tool_sql.await_count == int(after_tool)
        assert append.await_count == int(after_tool)
    finally:
        release_stream.set()
        await asyncio.wait_for(task, timeout=5)

    assert append.await_count == 1 + int(after_tool)
    assert append.await_args is not None
    _, _, _, role, content, phase, *_ = append.await_args.args
    assert role == "assistant"
    assert phase == "finalizing"
    assert AssistantMessage.from_content(content).text == "模型答复"
    events = (await store.capture(str(turn_id))).entries
    assert events[-1][1]["status"] == "completed"


@pytest.mark.parametrize("database_failure", [True, False])
async def test_failed_turn_releases_writer_slot_and_dispatches_successor(
    waiting_turn: WaitingTurn,
    sessions: async_sessionmaker[AsyncSession],
    store: LocalRunEventStore,
    monkeypatch: pytest.MonkeyPatch,
    database_failure: bool,
) -> None:
    case = waiting_turn
    dispatched: list[WakeHint] = []

    async def dispatch(wakes: list[WakeHint]) -> None:
        # 唤醒必须发生在失败及后继认领提交之后，且旧回合已经发出终态。
        async with sessions() as db:
            service = SessionService(db)
            assert (await service.get_turn_required(case.turn_id)).status == "failed"
            successor = await service.repo.get_successor_turn_id(case.turn_id)
            assert successor is not None and successor.version == 7
            assert await service.input_turn(case.input_id) == successor
            assert wakes == [WakeHint("turn", successor)]
        assert (await store.capture(str(case.turn_id))).entries[-1][1]["status"] == "failed"
        dispatched.extend(wakes)

    monkeypatch.setattr(execution, "dispatch_wakes", dispatch)

    async def body(bus: RunStreamBus, db: AsyncSession) -> None:
        service = SessionService(db)
        await service.add_message(case.session_id, "user", "本次执行已写入的消息", case.turn_id)
        if database_failure:
            execution.wake((WakeHint("turn", uuid7()),))
            await db.execute(text("SELECT 1 / 0"))
        raise AgentException.message("执行失败")

    def failure_event(exc: Exception) -> StreamEvent:
        return StreamEvent.error_event(MAIN, case.session_id, turn_failure_info(exc))

    await execution.launch_turn_execution(
        turn_id=case.turn_id,
        session_id=case.session_id,
        body=body,
        failure_event=failure_event,
    )
    task = execution.local_execution_task(case.turn_id)
    assert task is not None
    await task

    assert len(dispatched) == 1
    successor = dispatched[0].run_id
    assert successor.version == 7
    capture = await store.capture(str(case.turn_id))
    assert [event["type"] for _, event in capture.entries] == ["run_started", "error", "run_end"]
    async with sessions() as db:
        service = SessionService(db)
        turn = await service.get_turn_required(case.turn_id)
        assert turn.end_reason == "failed"
        assert (await service.get_turn_required(successor)).status == "queued"
        suspension = await db.get(RuntimeSuspensionRecord, case.suspension_id)
        assert suspension is not None and suspension.status == "failed"
        ledger = await db.get(ToolCallRecord, case.ledger_id)
        assert ledger is not None and ledger.status == "rejected"
        messages = await service.repo.list_turn_messages(turn.id)
        expected_roles = ["user", "assistant", "tool"]
        if not database_failure:
            expected_roles.insert(2, "user")
        assert [message.role for message in messages] == expected_roles
        assert ToolResult.from_content(messages[-1].content).tool_call_id == "call-1"


async def test_stop_cannot_cancel_the_wake_after_failure_commit(
    waiting_turn: WaitingTurn,
    sessions: async_sessionmaker[AsyncSession],
    store: LocalRunEventStore,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = waiting_turn
    closing = asyncio.Event()
    release_close = asyncio.Event()
    dispatched: list[WakeHint] = []
    close_bus = RunStreamBus.close

    async def close(bus: RunStreamBus) -> None:
        closing.set()
        await release_close.wait()
        await close_bus(bus)

    async def dispatch(wakes: list[WakeHint]) -> None:
        dispatched.extend(wakes)

    async def body(bus: RunStreamBus, db: AsyncSession) -> None:
        raise AgentException.message("执行失败")

    def failure_event(exc: Exception) -> StreamEvent:
        return StreamEvent.error_event(MAIN, case.session_id, turn_failure_info(exc))

    monkeypatch.setattr(RunStreamBus, "close", close)
    monkeypatch.setattr(execution, "dispatch_wakes", dispatch)
    await execution.launch_turn_execution(
        turn_id=case.turn_id, session_id=case.session_id, body=body, failure_event=failure_event,
    )
    task = execution.local_execution_task(case.turn_id)
    assert task is not None
    await asyncio.wait_for(closing.wait(), timeout=2)

    async with sessions() as db:
        stop = asyncio.create_task(
            execution.cancel_turn(db, case.session_id, case.turn_id, dispatched.extend)
        )
        # 停止请求先获得执行机会，旧回合随后继续执行终态事件及唤醒。
        release_close.set()
        with pytest.raises(AgentException) as error:
            await stop
        assert error.value.status_code == 409
    await asyncio.gather(task, return_exceptions=True)

    async with sessions() as db:
        successor = await SessionService(db).repo.get_successor_turn_id(case.turn_id)
    assert successor is not None and successor.version == 7
    assert dispatched == [WakeHint("turn", successor)]
    assert (await store.capture(str(case.turn_id))).entries[-1][1]["status"] == "failed"
    assert not task.cancelled() and task.exception() is None


async def test_stop_persisted_running_turn_when_failure_could_not_commit(
    waiting_turn: WaitingTurn,
    sessions: async_sessionmaker[AsyncSession],
    store: LocalRunEventStore,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = waiting_turn

    async def body(bus: RunStreamBus, db: AsyncSession) -> None:
        await db.execute(text("SELECT 1 / 0"))

    async def fail_turn(service: SessionService, session_id: UUID, turn_id: UUID) -> None:
        await service.db.execute(text("SELECT 1 / 0"))

    def failure_event(exc: Exception) -> StreamEvent:
        return StreamEvent.error_event(MAIN, case.session_id, turn_failure_info(exc))

    with monkeypatch.context() as patch:
        patch.setattr(SessionService, "fail_turn", fail_turn)
        await execution.launch_turn_execution(
            turn_id=case.turn_id, session_id=case.session_id, body=body, failure_event=failure_event,
        )
        task = execution.local_execution_task(case.turn_id)
        assert task is not None
        await task
    assert execution.local_execution_task(case.turn_id) is None
    capture = await store.capture(str(case.turn_id))
    assert [event["type"] for _, event in capture.entries] == ["run_started"]

    dispatched: list[WakeHint] = []
    async with sessions() as db:
        result = await execution.cancel_turn(db, case.session_id, case.turn_id, dispatched.extend)

    assert result.status == "interrupted"
    assert result.successor_turn_id is not None and result.successor_turn_id.version == 7
    async with sessions() as db:
        successor = await SessionService(db).repo.get_successor_turn_id(case.turn_id)
    assert result.successor_turn_id == successor
    assert dispatched == [WakeHint("turn", result.successor_turn_id)]
    async with sessions.begin() as db:
        service = SessionService(db)
        assert await service.fail_turn(case.session_id, case.turn_id) is None
        assert await service.input_turn(case.input_id) == result.successor_turn_id
    assert (await store.capture(str(case.turn_id))).entries[-1][1]["status"] == "interrupted"
