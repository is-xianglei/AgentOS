"""输入队列、后继回合与回合调度的真实 PostgreSQL 回归（docs/short-transaction-design.md §8.3～§8.5、§9、§18 第 7 步）。

team_pg 搭法（真实提交、结束物理删除、测试连接 lock_timeout 3 秒），lead 回合由本测试的调度器认领后真实执行：
- 入队与终态的锁序握手：两条连接构造「入队先 / 终态先」两种交错，输入都被认领、没有滞留；空闲会话两个并发入队
  只建一个回合；
- 注入（P1）：执行中的回合在下一个轮次边界认领发言；越过最后一个边界的由后继回合认领；一个边界至多 20 条；
  等待审批时发言排队，决定之后的第一个边界认领；停止按钮只取消回合，排队的发言由后继回合处理；
- 回收（§6.3）：执行在各阶段被杀掉（进程死掉：不收尾、不交还租约），租约过期后调度器按最后提交的阶段处理；
  尝试次数到上限转 failed；进程关闭交还租约，另一个调度器 2 秒内接手。
"""

import asyncio
import time
import uuid
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from sqlalchemy import func, update

import hooks as hooks_module

from core.config import settings
from core.events import BlockType
from core.wake import WakeHint
from harness.adapters.tools.builtin.echo import EchoTool
from harness.app.agent_service import ExecutionHandle
from harness.app.ports import ModelEventKind, ModelStreamEvent, ModelTurnResult
from harness.bootstrap import run_scheduler_for
from harness.domain.messages import AssistantMessage, ToolCall, UserMessage
from harness.domain.tool import ReplayPolicy, ToolCaller
from hooks import HookContext, HookEvent, HookOutcome, HookRegistry
from interaction.schemas import UserQuestionResponsePayload
from runtime import agent as agent_module
from runtime import execution, turn_follow
from runtime import lead as lead_module
from session.models import SessionTurnRecord
from session.service import (
    INPUT_CLAIM_LIMIT,
    Admission,
    SessionService,
    successor_turn_id,
)
from tests.fixtures.harness_factory import make_agent_runtime
from tests.fixtures.lead_turns import start_lead_turn
from tests.fixtures.run_sync_session import RunSyncProxy
from tests.fixtures.team_pg import TeamPg, team_pg_env
from tools.service import LedgerCall, ToolService
from workspace.models import WorkspaceMemberRecord

pytestmark = pytest.mark.anyio

# 被挡住的一方要等的时长（远小于测试连接的 lock_timeout）与整个用例的时限。
BLOCKED_SECONDS = 0.5
LIMIT_SECONDS = 10.0
CRASHED_OWNER = "crashed-process"


@pytest.fixture
async def env(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[TeamPg]:
    """lead 回合真的在后台执行；召回与记忆写入关闭；用户是工作区的正式成员。"""
    async for value in team_pg_env(monkeypatch, run_leads=True):
        monkeypatch.setattr(settings, "memory_recall_rollout_percent", 0)
        monkeypatch.setattr(settings, "memory_extraction_enabled", False)
        async with value.sessions() as db:
            db.add(
                WorkspaceMemberRecord(
                    workspace_id=value.workspace_id,
                    user_id=value.user_id,
                    role="owner",
                    joined_at=datetime.now(UTC),
                )
            )
            await db.commit()
        yield value


# ---------- 替身与辅助 ----------


class _Hang:
    """一次停在半路的模型调用：先流出一段文本，再等 release（不放行就一直等，直到被取消）。"""

    def __init__(self, text: str = "想一想") -> None:
        self.text = text
        self.reached = asyncio.Event()
        self.release = asyncio.Event()


class _ScriptedLLM:
    """模型替身：按脚本依次给出终局结果或停在半路；每次调用前执行 before；脚本用完回一段文本。"""

    provider = "anthropic"
    model = "claude-queue"

    def __init__(self, *steps: ModelTurnResult | _Hang, before: Any = None) -> None:
        self._steps = list(steps)
        self._before = before
        self.contexts: list[Any] = []

    async def stream(self, context: Any, settings: Any) -> AsyncIterator[ModelStreamEvent]:
        self.contexts.append(context)
        if self._before is not None:
            await self._before(len(self.contexts))
        step: ModelTurnResult | _Hang = ModelTurnResult(text="处理完了", stop_reason="end_turn")
        if self._steps:
            step = self._steps.pop(0)
        if isinstance(step, _Hang):
            yield ModelStreamEvent(
                ModelEventKind.BLOCK_START, block_ref=0, block_type=BlockType.TEXT
            )
            yield ModelStreamEvent(ModelEventKind.TEXT_DELTA, block_ref=0, text=step.text)
            step.reached.set()
            await step.release.wait()
            yield ModelStreamEvent(ModelEventKind.BLOCK_STOP, block_ref=0)
            step = ModelTurnResult(text=step.text, stop_reason="end_turn")
        yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=step)

    def user_texts(self, call: int) -> list[str]:
        """第 call 次（从 1 起）调用发给模型的全部 user 消息正文。"""
        return [
            message.text
            for message in self.contexts[call - 1].messages
            if isinstance(message, UserMessage)
        ]


def _calls(*calls: ToolCall) -> ModelTurnResult:
    return ModelTurnResult(tool_calls=list(calls), stop_reason="tool_use")


def _text(content: str) -> ModelTurnResult:
    return ModelTurnResult(text=content, stop_reason="end_turn")


def _echo(call_id: str, content: str) -> ToolCall:
    return ToolCall(id=call_id, tool_name="echo", arguments={"text": content})


async def _admit(env: TeamPg, content: str, llm: Any = None) -> ExecutionHandle:
    """发消息的准入（主运行时 start）：入队建 queued 回合或注入活跃回合，提交后提示调度器。"""
    async with env.sessions() as db:
        runtime = make_agent_runtime(
            db,
            user_id=env.user_id,
            workspace_id=env.workspace_id,
            harness=env.harness(),
            llm=llm or _ScriptedLLM(),
        )
        return await runtime.start(env.session_id, content)


def _admit_script(env: TeamPg, content: str) -> Callable[[Any], Admission]:
    """在调用方给的同步会话里执行准入（不提交），用于构造两条连接的交错。"""

    def admit(sync_db: Any) -> Admission:
        return SessionService(sync_db).admit_message(
            env.session_id, content, env.user_id, env.workspace_id
        )

    return admit


async def _launch(env: TeamPg, llm: Any) -> int:
    """调度器一轮：认领并启动本测试会话里待执行的回合（执行在后台跑，不等它结束）。"""
    return await env.scheduler.run_once(env.team_runtime(llm))


async def _settle(env: TeamPg, llm: Any) -> None:
    """调度器逐轮认领，直到本测试的执行全部结束、也没有新认领。"""
    await env.settle(env.team_runtime(llm), seconds=LIMIT_SECONDS)


async def _turns(env: TeamPg) -> list[Any]:
    return await env.rows(
        "SELECT id, status, origin, end_reason, phase, attempt, lease_owner, started_message_id "
        "FROM session_turns WHERE session_id = :s ORDER BY created_at, started_message_id",
        s=env.session_id,
    )


async def _turn(env: TeamPg, turn_id: uuid.UUID) -> Any:
    (row,) = await env.rows(
        "SELECT status, origin, end_reason, phase, attempt, lease_owner, lease_expires_at "
        "FROM session_turns WHERE id = :t",
        t=turn_id,
    )
    return row


async def _active_turns(env: TeamPg) -> int:
    return await env.scalar(
        "SELECT count(*) FROM session_turns WHERE session_id = :s "
        "AND status IN ('queued', 'running', 'awaiting_interaction')",
        s=env.session_id,
    )


async def _inputs(env: TeamPg) -> list[Any]:
    return await env.rows(
        "SELECT id, content, consumed_turn_id, consumed_message_id FROM session_inputs "
        "WHERE session_id = :s ORDER BY id",
        s=env.session_id,
    )


async def _user_messages(env: TeamPg, turn_id: uuid.UUID) -> list[str]:
    rows = await env.rows(
        "SELECT content FROM session_messages WHERE turn_id = :t AND role = 'user' ORDER BY id",
        t=turn_id,
    )
    return [row.content for row in rows]


async def _events(env: TeamPg, turn_id: uuid.UUID) -> list[dict[str, Any]]:
    return [event for _, event in (await env.store.capture(str(turn_id))).entries]


async def _finished(turn_id: uuid.UUID) -> None:
    """等本进程里这个回合的执行结束（含收尾）。"""
    running = execution._executions.get(turn_id)
    if running is not None and running.task is not None:
        await asyncio.wait_for(
            asyncio.gather(running.task, return_exceptions=True), LIMIT_SECONDS
        )


async def _kill(env: TeamPg, turn_id: uuid.UUID) -> None:
    """模拟进程死掉：执行停止写入、不收尾、不交还租约；再让租约过期，调度器才能接手。"""
    running = execution._executions[turn_id]
    execution._lose_lease(running)
    await asyncio.wait_for(asyncio.gather(running.task, return_exceptions=True), LIMIT_SECONDS)
    await _expire(env, turn_id)


async def _expire(env: TeamPg, turn_id: uuid.UUID) -> None:
    async with env.sessions() as db:
        await db.execute(
            update(SessionTurnRecord)
            .where(SessionTurnRecord.id == turn_id)
            .values(lease_expires_at=func.clock_timestamp() - timedelta(seconds=1))
        )
        await db.commit()


async def _running_turn(env: TeamPg, content: str = "第一问") -> uuid.UUID:
    """不经调度器的执行中回合：准入建 queued 回合，再像调度器那样认领租约，均已提交。"""
    async with env.sessions() as db:
        turn_id = await start_lead_turn(
            db, env.session_id, env.user_id, env.workspace_id, content, "owner-a"
        )
        await db.commit()
    return turn_id


async def _reply(env: TeamPg, turn_id: uuid.UUID) -> int:
    """回合的最终助手消息（已提交），终态要用它。"""
    async with env.sessions() as db:
        message = await RunSyncProxy(db, SessionService).add_message(
            env.session_id,
            "assistant",
            AssistantMessage.from_turn("答完了", []).to_content(),
            turn_id=turn_id,
        )
        await db.commit()
        return message.id


async def _complete(env: TeamPg, turn_id: uuid.UUID, reply_id: int) -> tuple[WakeHint, ...]:
    """在自己的连接里走终态（锁轮次、完成、认领未消费输入建后继）并提交。"""
    async with env.sessions() as db:
        wake = await RunSyncProxy(db, SessionService).complete_turn(
            env.session_id, turn_id, reply_id
        )
        await db.commit()
    return wake


async def _admit_alone(env: TeamPg, content: str) -> tuple[uuid.UUID, int | None]:
    """在自己的连接里准入并提交，返回负责这条发言的回合与（注入时的）输入 ID。"""
    async with env.sessions() as db:
        admission = await db.run_sync(_admit_script(env, content))
        await db.commit()
    return admission.turn_id, admission.input_id


# ---------- 入队与终态的握手（§8.3）：两条连接 ----------


async def test_enqueue_before_terminal_is_claimed_by_successor(env) -> None:
    """入队先拿到活跃轮次的 KEY SHARE：终态的 FOR UPDATE 等它提交，随后的认领看得到这条输入，建后继回合。"""
    turn_id = await _running_turn(env)
    reply_id = await _reply(env, turn_id)
    async with env.sessions() as enqueue:
        admission = await enqueue.run_sync(_admit_script(env, "补一句"))
        terminal = asyncio.create_task(_complete(env, turn_id, reply_id))
        await asyncio.sleep(BLOCKED_SECONDS)
        blocked = not terminal.done()
        await enqueue.commit()
    wake = await asyncio.wait_for(terminal, LIMIT_SECONDS)

    assert blocked
    assert admission.turn_id == turn_id and admission.input_id is not None
    successor = successor_turn_id(turn_id)
    assert wake == (WakeHint("turn", successor),)
    row = await _turn(env, successor)
    assert (row.status, row.origin, row.phase) == ("queued", "user", "queued")
    assert await _user_messages(env, successor) == ["补一句"]
    assert [row.consumed_turn_id for row in await _inputs(env)] == [turn_id, successor]


async def test_terminal_before_enqueue_lets_enqueue_open_its_own_turn(env) -> None:
    """终态先拿到 FOR UPDATE、没有建后继：入队的 KEY SHARE 等它提交，按提交后的行判定轮次已不活跃，自己建回合。"""
    turn_id = await _running_turn(env)
    reply_id = await _reply(env, turn_id)
    async with env.sessions() as terminal:
        wake = await RunSyncProxy(terminal, SessionService).complete_turn(
            env.session_id, turn_id, reply_id
        )
        enqueue = asyncio.create_task(_admit_alone(env, "补一句"))
        await asyncio.sleep(BLOCKED_SECONDS)
        blocked = not enqueue.done()
        await terminal.commit()
    new_turn, input_id = await asyncio.wait_for(enqueue, LIMIT_SECONDS)

    assert blocked and wake == ()
    assert input_id is None and new_turn != turn_id
    assert [(row.id, row.status) for row in await _turns(env)] == [
        (turn_id, "completed"),
        (new_turn, "queued"),
    ]
    assert [row.consumed_turn_id for row in await _inputs(env)] == [turn_id, new_turn]


async def test_successor_built_by_terminal_takes_late_enqueue(env) -> None:
    """终态先拿到锁并建了后继：入队按提交后的行看不到活跃轮次，建回合撞写者槽，回滚到 SAVEPOINT 再锁住后继，
    由后继认领；输入没有滞留，也没有第二个回合。"""
    turn_id = await _running_turn(env)
    earlier_turn, earlier = await _admit_alone(env, "早到的")
    reply_id = await _reply(env, turn_id)
    async with env.sessions() as terminal:
        wake = await RunSyncProxy(terminal, SessionService).complete_turn(
            env.session_id, turn_id, reply_id
        )
        enqueue = asyncio.create_task(_admit_alone(env, "晚到的"))
        await asyncio.sleep(BLOCKED_SECONDS)
        blocked = not enqueue.done()
        await terminal.commit()
    late_turn, late = await asyncio.wait_for(enqueue, LIMIT_SECONDS)

    successor = successor_turn_id(turn_id)
    assert blocked and (earlier_turn, earlier is not None) == (turn_id, True)
    assert wake == (WakeHint("turn", successor),)
    assert (late_turn, late is not None) == (successor, True)
    assert await _active_turns(env) == 1
    assert await _user_messages(env, successor) == ["早到的"]
    consumed = {row.content: row.consumed_turn_id for row in await _inputs(env)}
    assert consumed == {"第一问": turn_id, "早到的": successor, "晚到的": None}


async def test_two_enqueues_on_idle_session_open_one_turn(env) -> None:
    """空闲会话两个并发入队：写者槽只让一个插入成功，输家回滚 SAVEPOINT 后锁住赢家的回合，发言注入它。"""
    async with env.sessions() as first:
        winner = await first.run_sync(_admit_script(env, "甲"))
        second = asyncio.create_task(_admit_alone(env, "乙"))
        await asyncio.sleep(BLOCKED_SECONDS)
        blocked = not second.done()
        await first.commit()
    loser_turn, loser_input = await asyncio.wait_for(second, LIMIT_SECONDS)

    assert blocked and winner.input_id is None
    assert (loser_turn, loser_input is not None) == (winner.turn_id, True)
    assert await _active_turns(env) == 1
    assert [row.consumed_turn_id for row in await _inputs(env)] == [winner.turn_id, None]


# ---------- 注入（P1）：执行中、越过最后一个边界、限额、等待审批与停止 ----------


async def test_running_turn_claims_injected_message_at_next_boundary(env) -> None:
    """执行中再发言：准入注入活跃回合（句柄带 input_id，不建回合），回合在下一个轮次边界认领它入史。"""
    injected: list[ExecutionHandle] = []

    async def before(call: int) -> None:
        if call == 1:
            injected.append(await _admit(env, "顺便看看上海"))

    llm = _ScriptedLLM(_calls(_echo("e1", "北京")), _text("两地都晴"), before=before)
    first = await _admit(env, "北京天气怎么样", llm)
    await _settle(env, llm)

    (handle,) = injected
    assert first.input_id is None
    assert handle.turn_id == first.turn_id and handle.input_id is not None
    assert await _user_messages(env, first.turn_id) == ["北京天气怎么样", "顺便看看上海"]
    assert llm.user_texts(1) == ["北京天气怎么样"]
    assert llm.user_texts(2) == ["北京天气怎么样", "顺便看看上海"]
    assert [(row.id, row.status) for row in await _turns(env)] == [(first.turn_id, "completed")]
    assert {row.consumed_turn_id for row in await _inputs(env)} == {first.turn_id}


async def test_message_after_last_boundary_runs_in_successor(env) -> None:
    """越过最后一个轮次边界才到的发言：终态脚本认领它建后继回合（确定性 ID），调度器随即认领执行。"""
    injected: list[ExecutionHandle] = []

    async def before(call: int) -> None:
        if call == 1:
            injected.append(await _admit(env, "再补一句"))

    llm = _ScriptedLLM(_text("答完了"), _text("补充也答了"), before=before)
    first = await _admit(env, "问题", llm)
    await _settle(env, llm)

    successor = successor_turn_id(first.turn_id)
    assert injected[0].turn_id == first.turn_id and injected[0].input_id is not None
    assert [(row.id, row.status, row.origin) for row in await _turns(env)] == [
        (first.turn_id, "completed", "user"),
        (successor, "completed", "user"),
    ]
    assert await _user_messages(env, successor) == ["再补一句"]
    assert llm.user_texts(2)[-1] == "再补一句"


def _prompt_hook(monkeypatch: pytest.MonkeyPatch) -> list[tuple[int, str]]:
    """注册一个 UserPromptSubmit hook：记下每次执行收到的会话与发言，附加上下文是「[补充:原文]」。"""
    seen: list[tuple[int, str]] = []

    async def hook(ctx: HookContext) -> HookOutcome:
        seen.append((ctx.session_id, ctx.user_content or ""))
        return HookOutcome(additional_context=f"[补充:{ctx.user_content}]")

    registry = HookRegistry()
    registry.register(HookEvent.USER_PROMPT_SUBMIT, hook)
    monkeypatch.setattr(hooks_module, "_registry", registry)
    return seen


async def test_injected_message_runs_prompt_hook_and_context_reaches_request(
    env, monkeypatch: pytest.MonkeyPatch
) -> None:
    """UserPromptSubmit 对每条发言在提交时执行一次（含注入的发言）；附加上下文随输入落库，组装请求时追加在
    各自入史的消息之后，不改写已保存的发言（§8.1）。"""
    seen = _prompt_hook(monkeypatch)

    async def before(call: int) -> None:
        if call == 1:
            await _admit(env, "顺便看看上海")

    llm = _ScriptedLLM(_calls(_echo("e1", "北京")), _text("两地都晴"), before=before)
    first = await _admit(env, "北京天气怎么样", llm)
    await _settle(env, llm)

    assert seen == [(env.session_id, "北京天气怎么样"), (env.session_id, "顺便看看上海")]
    assert llm.user_texts(1) == ["北京天气怎么样\n\n[补充:北京天气怎么样]"]
    assert llm.user_texts(2) == [
        "北京天气怎么样\n\n[补充:北京天气怎么样]",
        "顺便看看上海\n\n[补充:顺便看看上海]",
    ]
    assert await _user_messages(env, first.turn_id) == ["北京天气怎么样", "顺便看看上海"]
    stored = await env.rows(
        "SELECT additional_context FROM session_inputs WHERE session_id = :s ORDER BY id",
        s=env.session_id,
    )
    assert [row.additional_context for row in stored] == [
        "[补充:北京天气怎么样]",
        "[补充:顺便看看上海]",
    ]


async def _admit_new(env: TeamPg, content: str) -> ExecutionHandle:
    """新会话的首条发言（session_id 为空）：建会话、执行 UserPromptSubmit、入队；新会话记进本测试的会话。"""
    async with env.sessions() as db:
        runtime = make_agent_runtime(
            db,
            user_id=env.user_id,
            workspace_id=env.workspace_id,
            harness=env.harness(),
            llm=_ScriptedLLM(),
        )
        handle = await runtime.start(None, content)
    env.extra_sessions.add(handle.session_id)
    return handle


async def _user_sessions(env: TeamPg) -> list[int]:
    rows = await env.rows(
        "SELECT id FROM sessions WHERE user_id = :u ORDER BY id", u=env.user_id
    )
    return [row.id for row in rows]


async def test_new_session_prompt_hook_sees_created_session(
    env, monkeypatch: pytest.MonkeyPatch
) -> None:
    """新会话的首条发言先由写脚本建会话并提交，再在事务外执行 UserPromptSubmit：hook 收到的是真实会话 ID
    （HookContext.session_id 恒为 int），附加上下文随这条输入落库，建出的回合认领它。"""
    seen = _prompt_hook(monkeypatch)

    handle = await _admit_new(env, "新会话第一句")

    assert handle.session_id != env.session_id and handle.input_id is None
    assert seen == [(handle.session_id, "新会话第一句")]
    stored = await env.rows(
        "SELECT additional_context, consumed_turn_id FROM session_inputs WHERE session_id = :s",
        s=handle.session_id,
    )
    assert [(row.additional_context, row.consumed_turn_id) for row in stored] == [
        ("[补充:新会话第一句]", handle.turn_id)
    ]


async def test_new_session_prompt_hook_failure_keeps_session_without_input(
    env, monkeypatch: pytest.MonkeyPatch
) -> None:
    """执行 hook 这一步失败（hook 回调自身出错按 fail-open 放行；这里注入的是这一步本身抛错，如请求在等 hook 时
    被取消）：请求以该错误失败；会话已建并提交（与「会话已建、首回合失败」同类），没有输入、没有回合，可见、
    可在其中重发。"""
    seen: list[tuple[int, str]] = []

    async def failing(session_id: int, content: str) -> str:
        seen.append((session_id, content))
        raise RuntimeError("hook 不可用（故障注入）")

    monkeypatch.setattr(agent_module, "apply_user_prompt_hooks", failing)
    before = await _user_sessions(env)

    with pytest.raises(RuntimeError, match="hook 不可用"):
        await _admit_new(env, "注定失败的一句")

    after = await _user_sessions(env)
    (created,) = [session_id for session_id in after if session_id not in before]
    env.extra_sessions.add(created)
    assert seen == [(created, "注定失败的一句")]
    inputs = await env.scalar(
        "SELECT count(*) FROM session_inputs WHERE session_id = :s", s=created
    )
    turns = await env.scalar("SELECT count(*) FROM session_turns WHERE session_id = :s", s=created)
    title = await env.scalar("SELECT title FROM sessions WHERE id = :s", s=created)
    assert (inputs, turns, title) == (0, 0, "注定失败的一句")


async def test_resumed_turn_does_not_rerun_prompt_hook(
    env, monkeypatch: pytest.MonkeyPatch
) -> None:
    """续跑不再执行 UserPromptSubmit：接手者从输入取出已落库的附加上下文，请求与第一次相同。"""
    seen = _prompt_hook(monkeypatch)
    hang = _Hang()
    first_llm = _ScriptedLLM(hang)
    first = await _admit(env, "问题", first_llm)
    await _launch(env, first_llm)
    await asyncio.wait_for(hang.reached.wait(), LIMIT_SECONDS)
    await _kill(env, first.turn_id)
    second = _ScriptedLLM(_text("重新答了"))
    await _settle(env, second)

    assert seen == [(env.session_id, "问题")]
    assert second.user_texts(1) == first_llm.user_texts(1) == ["问题\n\n[补充:问题]"]
    assert (await _turn(env, first.turn_id)).status == "completed"


async def _follow(env: TeamPg, handle: ExecutionHandle) -> list[dict[str, Any]]:
    """发言接口的流：收集到流结束为止的全部帧；跟随时的探测经本测试的请求网关读。"""
    read = env.harness().detached_uow().read
    return [frame async for frame in turn_follow.follow_execution(handle, read)]


def _frames_of(frames: list[dict[str, Any]]) -> list[tuple[str, str | None]]:
    """帧的类型与所属回合（run_switched 记新回合；执行事件不带 turn_id，记 None）。"""
    return [(frame["type"], frame.get("turn_id")) for frame in frames]


async def test_injected_stream_switches_to_successor_that_claims_input(
    env, monkeypatch: pytest.MonkeyPatch
) -> None:
    """发言越过了当前回合的最后一个轮次边界：发言接口的流跟随到当前回合结束，再推 run_switched 切到认领它的
    后继回合，直到后继结束；后继的回答在同一条流里。"""
    monkeypatch.setattr(turn_follow, "get_run_event_store", lambda: env.store)
    followers: list[asyncio.Task[list[dict[str, Any]]]] = []
    handles: list[ExecutionHandle] = []

    async def before(call: int) -> None:
        if call == 1:
            handle = await _admit(env, "再补一句")
            handles.append(handle)
            followers.append(asyncio.create_task(_follow(env, handle)))

    llm = _ScriptedLLM(_text("答完了"), _text("补充也答了"), before=before)
    first = await _admit(env, "问题", llm)
    await _settle(env, llm)
    frames = await asyncio.wait_for(followers[0], LIMIT_SECONDS)

    successor = successor_turn_id(first.turn_id)
    first_id, next_id = str(first.turn_id), str(successor)
    kinds = _frames_of(frames)
    assert kinds[:2] == [("input_queued", first_id), ("run_snapshot", first_id)]
    switch = kinds.index(("run_switched", next_id))
    assert kinds[switch - 1] == ("run_end", first_id)
    assert frames[switch] == {
        "type": "run_switched",
        "session_id": env.session_id,
        "turn_id": next_id,
        "input_id": handles[0].input_id,
        "previous_turn_id": first_id,
    }
    assert kinds[switch + 1] == ("run_snapshot", next_id)
    assert (frames[-1]["type"], frames[-1]["turn_id"], frames[-1]["status"]) == (
        "run_end",
        next_id,
        "completed",
    )
    assert [kind for kind, _ in kinds].count("run_switched") == 1
    # 后继回合的执行事件（run_started 之后的回合开始与结束）也在这条流里。
    assert "turn_end" in [kind for kind, _ in kinds[switch:]]


async def test_injected_stream_ends_with_turn_that_claims_input(
    env, monkeypatch: pytest.MonkeyPatch
) -> None:
    """执行中的回合在下一个轮次边界认领了发言：流跟随到这个回合结束为止，不切换。"""
    monkeypatch.setattr(turn_follow, "get_run_event_store", lambda: env.store)
    followers: list[asyncio.Task[list[dict[str, Any]]]] = []

    async def before(call: int) -> None:
        if call == 1:
            followers.append(asyncio.create_task(_follow(env, await _admit(env, "顺便看看上海"))))

    llm = _ScriptedLLM(_calls(_echo("e1", "北京")), _text("两地都晴"), before=before)
    first = await _admit(env, "北京天气怎么样", llm)
    await _settle(env, llm)
    frames = await asyncio.wait_for(followers[0], LIMIT_SECONDS)

    turn = str(first.turn_id)
    assert {turn_id for _, turn_id in _frames_of(frames)} - {None} == {turn}
    assert "run_switched" not in [kind for kind, _ in _frames_of(frames)]
    assert (frames[0]["type"], frames[-1]["type"], frames[-1]["status"]) == (
        "input_queued",
        "run_end",
        "completed",
    )


async def test_inputs_beyond_claim_limit_are_split_across_boundaries(env) -> None:
    """一个边界至多认领 20 条：21 条排队的发言分两批入史，第二批在下一个边界。"""
    llm = _ScriptedLLM(_calls(_echo("e1", "x")), _text("都看了"))
    first = await _admit(env, "开始", llm)
    extra = [f"补充{index}" for index in range(1, INPUT_CLAIM_LIMIT + 2)]
    for content in extra:
        handle = await _admit(env, content)
        assert handle.turn_id == first.turn_id and handle.input_id is not None
    await _settle(env, llm)

    batch = "\n\n".join(extra[:INPUT_CLAIM_LIMIT])
    assert await _user_messages(env, first.turn_id) == ["开始", batch, extra[-1]]
    assert llm.user_texts(1) == ["开始", batch]
    assert llm.user_texts(2) == ["开始", batch, extra[-1]]
    assert {row.consumed_turn_id for row in await _inputs(env)} == {first.turn_id}


_QUESTION = "去哪个城市？"
_ASK = ToolCall(
    id="q1",
    tool_name="AskUserQuestion",
    arguments={
        "questions": [
            {
                "question": _QUESTION,
                "header": "城市",
                "options": [
                    {"label": "北京", "description": "首都"},
                    {"label": "上海", "description": "魔都"},
                ],
            }
        ]
    },
)


async def test_message_while_awaiting_answer_queues_until_decision(env) -> None:
    """等待人工交互时发言排队、不替代交互：回合仍等人，发言不入史；用户回答之后恢复的同一回合在第一个
    轮次边界认领它。"""
    llm = _ScriptedLLM(_calls(_ASK), _text("北京晴，上海也晴"))
    first = await _admit(env, "查天气", llm)
    await _settle(env, llm)
    assert (await _turn(env, first.turn_id)).status == "awaiting_interaction"

    queued = await _admit(env, "顺便看看上海")
    waiting = await _turn(env, first.turn_id)
    pending = [row.consumed_turn_id for row in await _inputs(env)]
    request_id = await env.scalar(
        "SELECT id FROM interaction_requests WHERE session_id = :s", s=env.session_id
    )
    answer = UserQuestionResponsePayload(answers={_QUESTION: "北京"}).model_dump(
        mode="json", by_alias=True
    )
    async with env.sessions() as db:
        runtime = make_agent_runtime(
            db,
            user_id=env.user_id,
            workspace_id=env.workspace_id,
            harness=env.harness(),
            llm=llm,
        )
        resumed = await runtime.start_resume(env.session_id, request_id, "user_question", answer)
    # 决定只记录、不启动执行：调度器认领已决定的回合后接着跑。
    await _settle(env, llm)

    assert queued.turn_id == first.turn_id and queued.input_id is not None
    assert resumed.turn_id == first.turn_id
    assert (waiting.status, pending) == ("awaiting_interaction", [first.turn_id, None])
    assert (await _turn(env, first.turn_id)).status == "completed"
    assert await _user_messages(env, first.turn_id) == ["查天气", "顺便看看上海"]
    assert llm.user_texts(2)[-1] == "顺便看看上海"
    assert {row.consumed_turn_id for row in await _inputs(env)} == {first.turn_id}


async def test_cancelled_question_writes_snapshot_and_turn_end_before_run_end(env) -> None:
    """提问被取消：回合在决定脚本里中断、不再续跑；事件流在 run_end(interrupted, cancelled) 之前紧接会话快照与
    turn_end(user_cancelled)，三条的 offset 连续且都在挂起那次执行的事件之后（前端据此离开等待交互状态）。"""
    llm = _ScriptedLLM(_calls(_ASK))
    first = await _admit(env, "查天气", llm)
    await _settle(env, llm)
    assert (await _turn(env, first.turn_id)).status == "awaiting_interaction"
    before = await _events(env, first.turn_id)
    request_id = await env.scalar(
        "SELECT id FROM interaction_requests WHERE session_id = :s", s=env.session_id
    )
    async with env.sessions() as db:
        runtime = make_agent_runtime(
            db,
            user_id=env.user_id,
            workspace_id=env.workspace_id,
            harness=env.harness(),
            llm=llm,
        )
        await runtime.start_resume(
            env.session_id, request_id, "user_question", {"decision": "cancel"}
        )

    events = await _events(env, first.turn_id)
    tail = events[len(before) :]
    assert [event["type"] for event in tail] == ["session_ready", "turn_end", "run_end"]
    assert tail[0]["data"]["status"] == "idle"
    assert tail[1]["stop_reason"] == "user_cancelled"
    assert (tail[2]["status"], tail[2].get("cancelled")) == ("interrupted", True)
    sequences = [event["sequence"] for event in tail]
    assert sequences == list(range(sequences[0], sequences[0] + 3))
    assert sequences[0] > max(event["sequence"] for event in before)
    last = await env.scalar(
        "SELECT last_event_offset FROM session_turns WHERE id = :t", t=first.turn_id
    )
    assert last == sequences[-1]


async def test_stop_cancels_running_turn_and_queued_message_runs_in_successor(env) -> None:
    """停止按钮显式取消执行中的回合，不停放队列：排队的发言由收尾事务建的后继回合处理。"""
    hang = _Hang()
    first_llm = _ScriptedLLM(hang)
    first = await _admit(env, "写一篇长文", first_llm)
    await _launch(env, first_llm)
    await asyncio.wait_for(hang.reached.wait(), LIMIT_SECONDS)
    queued = await _admit(env, "改成短文")
    async with env.sessions() as db:
        harness = env.harness()
        service = harness.agent_service(
            db,
            requests=harness.request_uow(),
            user_id=env.user_id,
            workspace_id=env.workspace_id,
        )
        termination = await service.cancel_turn(env.session_id, first.turn_id)
    second = _ScriptedLLM(_text("短文"))
    await _settle(env, second)

    successor = successor_turn_id(first.turn_id)
    assert queued.turn_id == first.turn_id and queued.input_id is not None
    # 收尾建了后继回合，会话随即又进入执行。
    assert (termination.status, termination.session_status) == ("interrupted", "running")
    rows = await _turns(env)
    assert [(row.id, row.status, row.end_reason) for row in rows] == [
        (first.turn_id, "interrupted", "user_cancelled"),
        (successor, "completed", "completed"),
    ]
    assert await _user_messages(env, successor) == ["改成短文"]
    run_end = (await _events(env, first.turn_id))[-1]
    assert (run_end["type"], run_end["status"], run_end.get("cancelled")) == (
        "run_end",
        "interrupted",
        True,
    )


async def test_stop_on_queued_turn_interrupts_it_before_claim(env) -> None:
    """还没被认领的 queued 回合也能停止：直接 interrupted，补写 run_end，调度器不再认领。"""
    first = await _admit(env, "问题")
    async with env.sessions() as db:
        harness = env.harness()
        service = harness.agent_service(
            db,
            requests=harness.request_uow(),
            user_id=env.user_id,
            workspace_id=env.workspace_id,
        )
        termination = await service.cancel_turn(env.session_id, first.turn_id)
    llm = _ScriptedLLM()
    await _settle(env, llm)

    assert (termination.status, termination.session_status) == ("interrupted", "idle")
    turn = await _turn(env, first.turn_id)
    assert (turn.status, turn.end_reason, turn.lease_owner) == (
        "interrupted",
        "user_cancelled",
        None,
    )
    assert llm.contexts == []
    (run_end,) = await _events(env, first.turn_id)
    assert (run_end["type"], run_end["status"], run_end["cancelled"]) == (
        "run_end",
        "interrupted",
        True,
    )


# ---------- 回收（§6.3）：执行在各阶段被杀掉，租约过期后调度器按最后提交的阶段处理 ----------


async def test_killed_in_model_phase_is_resumed_from_committed_history(env) -> None:
    """model：模型调用发出后进程死掉；续跑从已落库的历史重新发起本轮调用，先发 run_resumed。"""
    hang = _Hang()
    first_llm = _ScriptedLLM(hang)
    first = await _admit(env, "问题", first_llm)
    await _launch(env, first_llm)
    await asyncio.wait_for(hang.reached.wait(), LIMIT_SECONDS)
    phase = (await _turn(env, first.turn_id)).phase
    await _kill(env, first.turn_id)
    second = _ScriptedLLM(_text("重新答了"))
    await _settle(env, second)

    turn = await _turn(env, first.turn_id)
    assert phase == "model"
    assert (turn.status, turn.attempt) == ("completed", 2)
    assert second.user_texts(1) == first_llm.user_texts(1) == ["问题"]
    events = await _events(env, first.turn_id)
    assert [event["attempt"] for event in events if event["type"] == "run_resumed"] == [2]


async def test_killed_while_safe_tool_runs_reruns_it_then_continues(
    env, monkeypatch: pytest.MonkeyPatch
) -> None:
    """tools：可安全重放的工具执行中进程死掉；续跑按账本重新执行它（尝试次数加一），再接着跑。"""
    started = asyncio.Event()
    runs: list[str] = []
    original = EchoTool.run

    async def hanging(self: EchoTool, args: Any, ctx: Any) -> Any:
        runs.append(args.text)
        if len(runs) == 1:
            started.set()
            await asyncio.Event().wait()
        return await original(self, args, ctx)

    monkeypatch.setattr(EchoTool, "run", hanging)
    first_llm = _ScriptedLLM(_calls(_echo("e1", "北京")))
    first = await _admit(env, "查一下", first_llm)
    await _launch(env, first_llm)
    await asyncio.wait_for(started.wait(), LIMIT_SECONDS)
    phase = (await _turn(env, first.turn_id)).phase
    await _kill(env, first.turn_id)
    second = _ScriptedLLM(_text("北京晴"))
    await _settle(env, second)

    assert phase == "tools" and runs == ["北京", "北京"]
    assert (await _turn(env, first.turn_id)).status == "completed"
    ledger = await env.rows(
        "SELECT tool_use_id, status, attempt FROM tool_calls WHERE run_id = :t", t=first.turn_id
    )
    assert [(row.tool_use_id, row.status, row.attempt) for row in ledger] == [
        ("e1", "succeeded", 2)
    ]
    assert len(second.contexts) == 1


async def test_dangling_never_replay_tool_turns_needs_attention(env) -> None:
    """tools：结果未知且不可重放的调用（账本 running、never）：不重跑，回合转 needs_attention，会话可再发言。"""
    turn_id = await _running_turn(env, "清理目录")
    bash = ToolCall(id="b1", tool_name="Bash", arguments={"command": "rm -rf build"})
    async with env.sessions() as db:
        message_id = await RunSyncProxy(db, SessionService).append_turn_message(
            env.session_id,
            turn_id,
            "assistant",
            AssistantMessage.from_turn("", [bash]).to_content(),
            phase="tools",
        )
        call = LedgerCall(
            session_id=env.session_id,
            tool_name="Bash",
            key=ToolCaller.lead(turn_id).key("b1"),
            replay=ReplayPolicy.NEVER,
            message_id=message_id,
        )
        await RunSyncProxy(db, ToolService).record_intent(call, bash.arguments)
        await db.commit()
    await _expire(env, turn_id)
    llm = _ScriptedLLM()
    await _settle(env, llm)

    turn = await _turn(env, turn_id)
    assert (turn.status, turn.end_reason) == ("needs_attention", "needs_attention")
    assert llm.contexts == []
    session_status = await env.scalar(
        "SELECT status FROM sessions WHERE id = :s", s=env.session_id
    )
    assert session_status == "failed"
    result = await env.scalar(
        "SELECT content FROM session_messages WHERE turn_id = :t AND role = 'tool'", t=turn_id
    )
    assert result["tool_use_id"] == "b1" and result["is_error"] is True


async def test_killed_in_finalizing_completes_without_calling_model(
    env, monkeypatch: pytest.MonkeyPatch
) -> None:
    """finalizing：最终答复已落库、Stop hook 期间进程死掉；接手者直接以它完成，不调模型、不重跑 Hook。"""
    stopping = asyncio.Event()

    async def hanging_stop(*args: Any, **kwargs: Any) -> None:
        stopping.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(lead_module, "apply_stop_hooks", hanging_stop)
    first_llm = _ScriptedLLM(_text("最终答复"))
    first = await _admit(env, "问题", first_llm)
    await _launch(env, first_llm)
    await asyncio.wait_for(stopping.wait(), LIMIT_SECONDS)
    phase = (await _turn(env, first.turn_id)).phase
    await _kill(env, first.turn_id)
    second = _ScriptedLLM()
    await _settle(env, second)

    turn = await _turn(env, first.turn_id)
    assert phase == "finalizing"
    assert (turn.status, turn.attempt) == ("completed", 2)
    assert second.contexts == []


async def test_killed_while_preparing_runs_from_scratch(env) -> None:
    """preparing：认领之后、发起模型调用之前进程死掉（没有副作用）；续跑照常从头跑完。"""
    turn_id = await _running_turn(env)
    phase = (await _turn(env, turn_id)).phase
    await _expire(env, turn_id)
    llm = _ScriptedLLM(_text("答了"))
    await _settle(env, llm)

    turn = await _turn(env, turn_id)
    assert phase == "preparing"
    assert (turn.status, turn.attempt) == ("completed", 2)
    assert llm.user_texts(1) == ["第一问"]


async def test_awaiting_interaction_without_lease_is_left_alone(env) -> None:
    """awaiting_interaction：挂起不持租约，调度器不认领，等用户决定。"""
    turn_id = await _running_turn(env)
    async with env.sessions() as db:
        await RunSyncProxy(db, SessionService).suspend_turn(env.session_id, turn_id)
        await RunSyncProxy(db, SessionService).release_turn_lease(turn_id, "owner-a")
        await db.commit()
    llm = _ScriptedLLM()
    await _settle(env, llm)

    turn = await _turn(env, turn_id)
    assert (turn.status, turn.lease_owner) == ("awaiting_interaction", None)
    assert llm.contexts == []


async def test_exhausted_attempts_fail_turn_and_successor_takes_pending_input(env) -> None:
    """尝试次数到上限：认领脚本按 crash_loop 失败收尾（补写 run_end），同一事务认领排队的发言建后继回合。"""
    turn_id = await _running_turn(env)
    queued = await _admit(env, "还在吗")
    async with env.sessions() as db:
        await db.execute(
            update(SessionTurnRecord)
            .where(SessionTurnRecord.id == turn_id)
            .values(attempt=settings.run_max_attempts)
        )
        await db.commit()
    await _expire(env, turn_id)
    llm = _ScriptedLLM(_text("在的"))
    await _settle(env, llm)

    successor = successor_turn_id(turn_id)
    assert queued.turn_id == turn_id and queued.input_id is not None
    assert [(row.id, row.status, row.end_reason) for row in await _turns(env)] == [
        (turn_id, "failed", "crash_loop"),
        (successor, "completed", "completed"),
    ]
    run_end = (await _events(env, turn_id))[-1]
    assert (run_end["type"], run_end["status"]) == ("run_end", "failed")
    assert await _user_messages(env, successor) == ["还在吗"]


async def test_shutdown_hands_back_and_another_scheduler_resumes_within_two_seconds(env) -> None:
    """进程关闭只交还租约（不写终态、不写 run_end）；另一个进程的调度器在下一个轮询周期接手续跑。"""
    hang = _Hang()
    first_llm = _ScriptedLLM(hang)
    first = await _admit(env, "问题", first_llm)
    await _launch(env, first_llm)
    await asyncio.wait_for(hang.reached.wait(), LIMIT_SECONDS)

    await execution.shutdown_executions(timeout=LIMIT_SECONDS)
    handed_back = await _turn(env, first.turn_id)
    other = run_scheduler_for(env.sessions)
    started = time.monotonic()
    other.start(env.team_runtime(_ScriptedLLM(_text("接着答"))))
    try:
        while (await _turn(env, first.turn_id)).attempt < 2:
            assert time.monotonic() - started < 2.0, "另一个调度器没有在 2 秒内接手"
            await asyncio.sleep(0.05)
        await asyncio.sleep(0)
        await _finished(first.turn_id)
    finally:
        await other.stop()

    assert (handed_back.status, handed_back.lease_owner is not None) == ("running", True)
    assert handed_back.lease_expires_at <= datetime.now(UTC)
    turn = await _turn(env, first.turn_id)
    assert (turn.status, turn.attempt) == ("completed", 2)
    events = await _events(env, first.turn_id)
    assert [event["type"] for event in events].count("run_end") == 1
    assert [event["attempt"] for event in events if event["type"] == "run_resumed"] == [2]
