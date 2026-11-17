"""队友工作周期里唤醒 lead 不能等自己的事务（真实 PostgreSQL，多个真实连接，数据真实提交）。

复现 docs/team-wake-lead-deadlock.md：周期事务插入 tool_calls 后对会话行持 KEY SHARE，周期里
SendMessage 给 lead 若同步等唤醒（新事务锁会话行），等待环有一条边在 Python 里，数据库检测不到。
- 真实队友周期（真实子代理运行器 + 模型替身）回信 lead：lead 空闲、lead 回合执行中、关停握手；
- lead 回合里给成员发消息，后台唤醒认领出激活；
- 唤醒取会话行锁用 SKIP LOCKED，行被别的事务锁着立即放弃；
- 子表插入持 KEY SHARE 时，会话状态机对会话行的加锁不被挡住。
连接设 lock_timeout 兜底：回归时锁等待到点报错，不让测试连接一直挂着；结束时物理删除测试数据。
"""

import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable
from dataclasses import replace
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy import delete, exists, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

import database.engine  # noqa: F401  副作用注册全部映射与全局软删过滤
from core.config import settings
from core.run_events import LocalRunEventStore
from harness.app.agent_service import ExecutionHandle
from harness.app.ports import ModelEventKind, ModelStreamEvent, ModelTurnResult
from harness.bootstrap import default_harness
from harness.domain.messages import ToolCall
from runtime import agent as agent_module
from runtime import execution
from runtime import team as team_module
from runtime.team import TeamLeadInbox, TeamRuntime, wait_pending_wakes
from session.models import SessionMessage, SessionRecord, SessionTurnRecord
from session.actions import DatabaseSessionStore
from session.service import SessionService
from team.models import TeamMemberRecord, TeamMessageRecord
from team.service import TeamService
from tests.fixtures.harness_factory import make_agent_runtime, make_subagent_runner
from tests.fixtures.run_sync_session import RunSyncProxy
from tools.service import ToolService
from user.models import UserRecord
from workspace.models import WorkspaceRecord

pytestmark = pytest.mark.anyio

# 死锁时周期永远不提交；替身模型跑完一个周期远小于这个时限。
LIMIT_SECONDS = 10.0
# 不该等锁的加锁调用：被挡住即判失败。
LOCK_LIMIT_SECONDS = 2.0
LEAD_OWNER = "lead-owner"


class _ScriptedLLM:
    """模型替身：按脚本依次给出终局结果，脚本用完后回一段无工具调用的文本，周期随之结束。"""

    provider = "anthropic"
    model = "claude-team"

    def __init__(self, *results: ModelTurnResult) -> None:
        self._results = list(results)

    async def stream(self, context: Any, settings: Any) -> AsyncIterator[ModelStreamEvent]:
        result = ModelTurnResult(text="处理完了", stop_reason="end_turn")
        if self._results:
            result = self._results.pop(0)
        yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result)


def _reply_to_lead(content: str, **extra: Any) -> ModelTurnResult:
    """这一轮只调用 SendMessage 回复 lead。"""
    arguments = {"sender": "reviewer", "recipient": "lead", "content": content, **extra}
    call = ToolCall(id=f"call-{uuid.uuid4().hex[:8]}", tool_name="SendMessage", arguments=arguments)
    return ModelTurnResult(tool_calls=[call], stop_reason="tool_use")


async def _seed(db: AsyncSession) -> SimpleNamespace:
    suffix = uuid.uuid4().hex[:12]
    user = UserRecord(email=f"wake-{suffix}@test.local", username=f"wake-{suffix}", password="x")
    workspace = WorkspaceRecord(
        name=f"wake-{suffix}", slug=f"wake-{suffix}", display_name="唤醒死锁测试"
    )
    db.add_all([user, workspace])
    await db.flush()
    session = SessionRecord(title="团队", status="idle", user_id=user.id, workspace_id=workspace.id)
    db.add(session)
    await db.flush()
    return SimpleNamespace(session_id=session.id, user_id=user.id, workspace_id=workspace.id)


async def _stop_background(env: SimpleNamespace) -> None:
    """收掉用例留下的后台工作：卡住时（修复前）靠取消让连接回滚，正常时这里已经没有剩余。"""
    for task in env.tasks:
        task.cancel()
    await asyncio.gather(*env.tasks, return_exceptions=True)
    await execution.shutdown_executions()
    await wait_pending_wakes()


@pytest.fixture
async def env(monkeypatch: pytest.MonkeyPatch):
    # lock_timeout 远大于用例限时，只在回归时让锁等待到点报错，不改变判定。
    engine = create_async_engine(
        settings.database_url,
        poolclass=NullPool,
        connect_args={"options": "-c lock_timeout=20s"},
    )
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions() as db:
            seeded = await _seed(db)
            await db.commit()
    except Exception as exc:  # noqa: BLE001  任何连接错误都只用于决定跳过
        await engine.dispose()
        pytest.skip(f"PostgreSQL 不可达(AGENTOS_DATABASE_URL): {type(exc).__name__}")
    store = LocalRunEventStore(maxlen=5000)
    monkeypatch.setattr(execution, "AsyncSessionLocal", sessions)
    monkeypatch.setattr(execution, "get_run_event_store", lambda: store)
    monkeypatch.setattr(team_module, "get_run_event_store", lambda: store)
    lead_turns: list[uuid.UUID] = []

    async def _launch_turn(**kwargs: Any) -> ExecutionHandle:
        # 自动回合准入照常提交，只是不真的跑 lead：记下轮次即可。
        lead_turns.append(kwargs["turn_id"])
        return ExecutionHandle(kwargs["turn_id"], kwargs["session_id"], 0, "0-0")

    monkeypatch.setattr(agent_module, "launch_turn_execution", _launch_turn)
    env = SimpleNamespace(sessions=sessions, lead_turns=lead_turns, tasks=[], **vars(seeded))
    try:
        yield env
    finally:
        await _stop_background(env)
        async with sessions() as db:
            await db.execute(delete(SessionRecord).where(SessionRecord.id == env.session_id))
            await db.execute(delete(UserRecord).where(UserRecord.id == env.user_id))
            await db.execute(delete(WorkspaceRecord).where(WorkspaceRecord.id == env.workspace_id))
            await db.commit()
        await engine.dispose()


def _team_runtime(env: SimpleNamespace, llm: _ScriptedLLM) -> TeamRuntime:
    """真实团队运行时：真实子代理运行器跑队友周期，lead 运行时真实准入自动回合，执行被替身接住。"""
    harness = replace(
        default_harness(),
        scoped_tools=(),
        session_factory=env.sessions,
        team_mailbox=lambda _: runtime,
        lead_inbox=TeamLeadInbox,
    )

    def lead(db: AsyncSession, user_id: int, workspace_id: int) -> Any:
        return make_agent_runtime(
            db, user_id=user_id, workspace_id=workspace_id, harness=harness, llm=_ScriptedLLM()
        )

    runtime = TeamRuntime(
        session_factory=env.sessions,
        runners=lambda db, *, bus: make_subagent_runner(db, bus=bus, harness=harness, llm=llm),
        lead=lead,
        max_auto_turns=3,
    )
    return runtime


async def _within[T](awaitable: Awaitable[T], seconds: float, what: str) -> T:
    """限时等待；超时说明卡在锁上（修复前即死锁），直接判失败。"""
    try:
        return await asyncio.wait_for(awaitable, seconds)
    except TimeoutError:
        pytest.fail(f"{what}在 {seconds:g} 秒内没有完成，卡在锁上")


async def _spawn_reviewer(env: SimpleNamespace) -> None:
    async with env.sessions() as db:
        await RunSyncProxy(db, TeamService).spawn_member(
            env.session_id,
            name="reviewer",
            role="审稿",
            prompt="检查 writer 的问候语",
            agent_type="general-purpose",
            creator_type="agent",
            creator_id="lead",
        )
        await db.commit()


async def _activate(env: SimpleNamespace, runtime: TeamRuntime) -> uuid.UUID:
    """认领待认领的队友并启动激活（后台执行），返回激活 ID。"""
    await runtime.wake_members(env.session_id)
    async with env.sessions() as db:
        member = await RunSyncProxy(db, TeamService).get_member(env.session_id, "reviewer")
        assert member is not None and member.activation_id is not None
        return member.activation_id


async def _execution_done(activation_id: uuid.UUID) -> None:
    """等激活的后台执行结束；注册表里已经没有说明早已结束。"""
    task = execution.local_execution_task(activation_id)
    if task is not None:
        await asyncio.wait({task})


async def _start_lead_turn(env: SimpleNamespace) -> uuid.UUID:
    """lead 回合执行中：会话 running，轮次持有租约，均已提交。"""
    async with env.sessions() as db:
        store = DatabaseSessionStore(db)
        session = await db.run_sync(
            lambda sync_db: SessionService(sync_db).mark_running(env.session_id)
        )
        turn, _ = await store.start_turn(session, env.user_id, env.workspace_id, "派活")
        await store.claim_turn_lease(turn.id, LEAD_OWNER, 60.0)
        await db.commit()
        return turn.id


async def _wait_lead_mail(env: SimpleNamespace, content: str) -> None:
    """轮询到队友发给 lead 的这条消息已提交。"""
    found = exists().where(
        TeamMessageRecord.session_id == env.session_id,
        TeamMessageRecord.recipient == "lead",
        TeamMessageRecord.content == content,
    )
    while True:
        async with env.sessions() as db:
            if await db.scalar(select(found)):
                return
        await asyncio.sleep(0.05)


async def _lead_turn_until_reply(
    env: SimpleNamespace, runtime: TeamRuntime, turn_id: uuid.UUID, ready: asyncio.Event
) -> None:
    """模拟执行中的 lead 回合：长事务里写过消息（持 KEY SHARE），收到回信后收尾，提交后再唤醒。"""
    async with env.sessions() as db:
        store = DatabaseSessionStore(db)
        reply = await store.add_message(
            env.session_id, "assistant", [{"kind": "text", "text": "等回信"}], turn_id=turn_id
        )
        ready.set()
        await _wait_lead_mail(env, "得体")
        session, turn = await store.lock_owned_turn(env.session_id, turn_id, LEAD_OWNER)
        await store.mark_turn_status(turn, "completed", completed_message_id=reply.id)
        await store.set_status(session, "idle")
        await db.commit()
    await runtime.wake_lead(env.session_id)


async def _team_turns(env: SimpleNamespace) -> list[tuple[uuid.UUID, str]]:
    """会话里 origin=team 的自动回合及其起始消息正文。"""
    async with env.sessions() as db:
        stmt = (
            select(SessionTurnRecord.id, SessionMessage.content)
            .join(SessionMessage, SessionMessage.id == SessionTurnRecord.started_message_id)
            .where(
                SessionTurnRecord.session_id == env.session_id,
                SessionTurnRecord.origin == "team",
            )
        )
        return [(turn_id, content) for turn_id, content in (await db.execute(stmt)).all()]


async def _member(env: SimpleNamespace) -> TeamMemberRecord:
    async with env.sessions() as db:
        member = await RunSyncProxy(db, TeamService).get_member(env.session_id, "reviewer")
        assert member is not None
        return member


# ---------- 真实队友周期里 SendMessage 给 lead ----------


async def test_teammate_reply_inside_cycle_starts_auto_turn_for_idle_lead(env) -> None:
    await _spawn_reviewer(env)
    runtime = _team_runtime(env, _ScriptedLLM(_reply_to_lead("得体")))

    activation_id = await _activate(env, runtime)
    await _within(_execution_done(activation_id), LIMIT_SECONDS, "队友回信 lead 的工作周期")
    await wait_pending_wakes()

    member = await _member(env)
    assert (member.status, member.activation_id) == ("idle", activation_id)
    # 周期内的回信在后台唤醒 lead：会话空闲，起了一个自动回合，起始消息里有这条回信。
    ((turn_id, content),) = await _team_turns(env)
    assert "得体" in content
    assert env.lead_turns == [turn_id]


async def test_teammate_reply_while_lead_turn_runs_lets_both_finish(env) -> None:
    await _spawn_reviewer(env)
    runtime = _team_runtime(env, _ScriptedLLM(_reply_to_lead("得体")))
    turn_id = await _start_lead_turn(env)
    ready = asyncio.Event()
    lead = asyncio.create_task(_lead_turn_until_reply(env, runtime, turn_id, ready))
    env.tasks.append(lead)
    await ready.wait()

    activation_id = await _activate(env, runtime)
    await _within(
        asyncio.gather(_execution_done(activation_id), asyncio.shield(lead)),
        LIMIT_SECONDS,
        "lead 回合执行中队友回信",
    )
    await wait_pending_wakes()

    async with env.sessions() as db:
        turn = await db.get(SessionTurnRecord, turn_id)
        assert turn is not None and turn.status == "completed"
    # 回信到达时 lead 正忙，唤醒放弃；lead 收尾提交后再唤醒一次，起了自动回合。
    ((team_turn_id, content),) = await _team_turns(env)
    assert "得体" in content
    assert env.lead_turns == [team_turn_id]


async def test_teammate_shutdown_response_inside_cycle_does_not_hang(env) -> None:
    await _spawn_reviewer(env)
    async with env.sessions() as db:
        delivery = await RunSyncProxy(db, TeamService).send(
            env.session_id,
            sender="lead",
            recipient="reviewer",
            content="收尾吧",
            message_type="shutdown_request",
        )
        await db.commit()
    request_id = delivery.messages[0].request_id
    reply = _reply_to_lead(
        "已收尾", type="shutdown_response", request_id=str(request_id), approve=True
    )
    runtime = _team_runtime(env, _ScriptedLLM(reply))

    activation_id = await _activate(env, runtime)
    await _within(_execution_done(activation_id), LIMIT_SECONDS, "队友回关停握手的工作周期")
    await wait_pending_wakes()

    assert (await _member(env)).status == "shutdown"
    ((turn_id, content),) = await _team_turns(env)
    assert "同意关停：已收尾" in content
    assert env.lead_turns == [turn_id]


async def test_lead_message_inside_turn_wakes_member_in_background(env) -> None:
    await _spawn_reviewer(env)
    async with env.sessions() as db:
        await db.execute(
            update(TeamMemberRecord)
            .where(TeamMemberRecord.session_id == env.session_id)
            .values(status="idle")
        )
        await db.commit()
    runtime = _team_runtime(env, _ScriptedLLM())
    turn_id = await _start_lead_turn(env)

    async with env.sessions() as lead_db:
        # lead 回合的事务里执行工具：先插入 tool_calls，对会话行持 KEY SHARE 直到回合提交。
        await lead_db.run_sync(
            lambda db: ToolService(db).start_call(
                env.session_id, "SendMessage", {"recipient": "reviewer"}
            )
        )
        sent = await _within(
            runtime.send(
                env.session_id,
                sender="lead",
                recipient="reviewer",
                content="再看一遍",
                message_type="message",
                request_id=None,
                approve=None,
            ),
            LIMIT_SECONDS,
            "lead 回合里 SendMessage",
        )
        await lead_db.rollback()
    await wait_pending_wakes()

    member = await _member(env)
    assert (sent["recipient"], sent["content"]) == ("reviewer", "再看一遍")
    # 后台唤醒已认领成员并启动了激活。
    assert member.activation_id is not None
    await _within(_execution_done(member.activation_id), LIMIT_SECONDS, "被唤醒的队友激活")
    # lead 回合仍在执行：队友转空闲后的通知留给回合自己收，不起自动回合。
    assert env.lead_turns == []
    async with env.sessions() as db:
        assert (await DatabaseSessionStore(db).get_required(env.session_id)).status == "running"
        assert await DatabaseSessionStore(db).latest_turn_id(env.session_id) == turn_id


# ---------- 会话行加锁 ----------


async def test_team_turn_admission_skips_session_row_locked_elsewhere(env) -> None:
    async with env.sessions() as holder:
        # 别的事务正在改会话状态（如 lead 回合收尾），对会话行持 FOR NO KEY UPDATE。
        await holder.execute(
            select(SessionRecord.id)
            .where(SessionRecord.id == env.session_id)
            .with_for_update(key_share=True)
        )
        async with env.sessions() as db:
            skipped = await _within(
                DatabaseSessionStore(db).lock_for_team_turn(env.session_id, max_auto_turns=5),
                LOCK_LIMIT_SECONDS,
                "唤醒路径取会话行锁",
            )
            await db.rollback()
        await holder.rollback()
    async with env.sessions() as db:
        store = DatabaseSessionStore(db)
        admitted = await store.lock_for_team_turn(env.session_id, max_auto_turns=5)
        admitted_id = admitted.id if admitted is not None else None
        await db.rollback()

    assert skipped is None
    # 锁释放后照常准入。
    assert admitted_id == env.session_id


async def test_child_row_insert_does_not_block_session_state_locks(env) -> None:
    turn_id = await _start_lead_turn(env)
    async with env.sessions() as holder:
        # 另一个事务插入子表行未提交：外键检查对会话行持 KEY SHARE（队友周期执行工具时即如此）。
        await holder.run_sync(
            lambda db: ToolService(db).start_call(env.session_id, "Read", {"file_path": "a.txt"})
        )
        async with env.sessions() as db:
            locked = await _within(
                DatabaseSessionStore(db).lock_required(env.session_id),
                LOCK_LIMIT_SECONDS,
                "lock_required",
            )
            locked_id = locked.id
            await db.rollback()
        async with env.sessions() as db:
            _, owned = await _within(
                DatabaseSessionStore(db).lock_owned_turn(env.session_id, turn_id, LEAD_OWNER),
                LOCK_LIMIT_SECONDS,
                "lock_owned_turn",
            )
            owned_id = owned.id
            await db.rollback()
        await holder.rollback()

    assert (locked_id, owned_id) == (env.session_id, turn_id)
