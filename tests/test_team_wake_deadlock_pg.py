"""队友回信 lead 与 lead 派活都不能等别的事务（真实 PostgreSQL，多个真实连接，数据真实提交）。

复现 docs/team-wake-lead-deadlock.md：旧实现的周期事务插入 tool_calls 后对会话行持 KEY SHARE，周期里
SendMessage 给 lead 若同步等唤醒（新事务锁会话行），等待环有一条边在 Python 里，数据库检测不到。
第 5 步起队友激活的每一步是独立的工作单元，SendMessage 是事务型工具，唤醒以提示交给调度器：
- 真实队友激活（真实队友执行体 + 模型替身）回信 lead：lead 空闲、lead 回合执行中、关停握手；
- lead 回合的长事务里（已插 tool_calls）给成员发消息，调度器认领出激活；
- 唤醒取会话行锁用 SKIP LOCKED，行被别的事务锁着立即放弃；
- 子表插入持 KEY SHARE 时，会话状态机对会话行的加锁不被挡住。
连接设 lock_timeout 兜底：回归时锁等待到点报错，不让测试连接一直挂着；结束时物理删除测试数据。
"""

import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable
from typing import Any

import pytest
from sqlalchemy import exists, select

from core.event_bus import NullStreamBus
from harness.adapters.tools.builtin.team import SendMessageInput, SendMessageTool
from harness.app.ports import ModelEventKind, ModelStreamEvent, ModelTurnResult
from harness.domain.messages import ToolCall
from harness.domain.tool import ToolContext
from runtime.team import TeamRuntime
from session.actions import DatabaseSessionStore
from session.models import SessionMessage, SessionRecord, SessionTurnRecord
from session.service import SessionService
from team.models import TeamMemberRecord, TeamMessageRecord
from team.service import TeamService
from tests.fixtures.run_sync_session import RunSyncProxy
from tests.fixtures.team_pg import TeamPg, team_pg_env
from tools.service import ToolService, apply_tool

pytestmark = pytest.mark.anyio

# 死锁时永远不结束；替身模型跑完一次激活远小于这个时限。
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


@pytest.fixture
async def env(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[TeamPg]:
    async for value in team_pg_env(monkeypatch):
        yield value


async def _within[T](awaitable: Awaitable[T], seconds: float, what: str) -> T:
    """限时等待；超时说明卡在锁上（修复前即死锁），直接判失败。"""
    try:
        return await asyncio.wait_for(awaitable, seconds)
    except TimeoutError:
        pytest.fail(f"{what}在 {seconds:g} 秒内没有完成，卡在锁上")


async def _spawn_reviewer(env: TeamPg) -> None:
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


async def _start_lead_turn(env: TeamPg) -> uuid.UUID:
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


async def _wait_lead_mail(env: TeamPg, content: str) -> None:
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
    env: TeamPg, runtime: TeamRuntime, turn_id: uuid.UUID, ready: asyncio.Event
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


async def _team_turns(env: TeamPg) -> list[tuple[uuid.UUID, str]]:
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


async def _member(env: TeamPg) -> TeamMemberRecord:
    async with env.sessions() as db:
        member = await db.scalar(
            select(TeamMemberRecord).where(
                TeamMemberRecord.session_id == env.session_id, TeamMemberRecord.name == "reviewer"
            )
        )
        assert member is not None
        return member


# ---------- 真实队友激活里 SendMessage 给 lead ----------


async def test_teammate_reply_inside_cycle_starts_auto_turn_for_idle_lead(env) -> None:
    await _spawn_reviewer(env)
    runtime = env.team_runtime(_ScriptedLLM(_reply_to_lead("得体")))

    await _within(env.settle(runtime), LIMIT_SECONDS, "队友回信 lead 的激活")

    member = await _member(env)
    assert member.status == "idle"
    # 回信的唤醒提示经调度器转给 wake_lead：会话空闲，起了一个自动回合，起始消息里有这条回信。
    ((turn_id, content),) = await _team_turns(env)
    assert "得体" in content
    assert env.lead_turns == [turn_id]


async def test_teammate_reply_while_lead_turn_runs_lets_both_finish(env) -> None:
    await _spawn_reviewer(env)
    runtime = env.team_runtime(_ScriptedLLM(_reply_to_lead("得体")))
    turn_id = await _start_lead_turn(env)
    ready = asyncio.Event()
    lead = asyncio.create_task(_lead_turn_until_reply(env, runtime, turn_id, ready))
    await ready.wait()

    await _within(
        asyncio.gather(env.settle(runtime), asyncio.shield(lead)),
        LIMIT_SECONDS,
        "lead 回合执行中队友回信",
    )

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
    runtime = env.team_runtime(_ScriptedLLM(reply))

    await _within(env.settle(runtime), LIMIT_SECONDS, "队友回关停握手的激活")

    assert (await _member(env)).status == "shutdown"
    ((turn_id, content),) = await _team_turns(env)
    assert "同意关停：已收尾" in content
    assert env.lead_turns == [turn_id]


async def test_lead_message_inside_turn_starts_member_activation(env) -> None:
    await _spawn_reviewer(env)
    runtime = env.team_runtime(_ScriptedLLM())
    turn_id = await _start_lead_turn(env)
    # 派生时建的待认领激活先跑完，成员回到空闲；lead 正忙，空闲通知留给回合自己收。
    await env.settle(runtime)
    uow = env.harness().unit_of_work(NullStreamBus())
    ctx = ToolContext(
        session_id=env.session_id,
        principal_name="lead",
        profile="lead",
        user_id=env.user_id,
        workspace_id=env.workspace_id,
    )

    async with env.sessions() as lead_db:
        # lead 回合的长事务里执行工具：先插入 tool_calls，对会话行持 KEY SHARE 直到回合提交。
        await lead_db.run_sync(
            lambda db: ToolService(db).start_call(
                env.session_id, "SendMessage", {"recipient": "reviewer"}
            )
        )
        args = SendMessageInput(sender="lead", recipient="reviewer", content="再看一遍")
        sent = await _within(
            uow.write(None, apply_tool, SendMessageTool(), args, ctx),
            LIMIT_SECONDS,
            "lead 回合里 SendMessage",
        )
        await _within(env.settle(runtime), LIMIT_SECONDS, "被唤醒的队友激活")
        await lead_db.rollback()

    assert "再看一遍" in sent.text
    activations = await env.rows(
        "SELECT status FROM team_activations WHERE session_id = :s ORDER BY created_at",
        s=env.session_id,
    )
    assert [row.status for row in activations] == ["completed", "completed"]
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
