"""停止按钮对任何未终结的回合都有效的真实 PostgreSQL 回归（P1；前端契约整理待确认第 6 条；2026-11-20 用户拍板：
等待审批的回合同样能停）。

租约过期、等调度器续跑的 running 回合（持有者崩溃、失联或进程关闭交还）修正前一律 409「该轮次没有执行中的任务」，
这段窗口里点停止会失败。修正后与执行中的回合同一条路：取消脚本锁轮次行，按落库水位补写事件流里的在途内容、悬空的
tool_use 补「已取消」，清残留租约、写终态并补写 run_end(interrupted, cancelled)；旧持有者之后的写被围栏挡住，调度器
不再续跑它。queued 与已决定待认领的回合原本就能停止（tests/test_input_queue_pg.py）。
等审批（awaiting_interaction）的回合之前 409「请使用交互取消接口」，现在与暂停点取消同一条收尾：暂停点与请求取消、
等待中的调用配对「已取消」，补写会话快照、turn_end 与 run_end；与用户的决定同时到达时按轮次行的锁先后收敛。
team_pg 搭法：真实提交、结束物理删除；进程死掉用「执行停写、不收尾 + 租约过期」模拟。
"""

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

import pytest
from sqlalchemy import select

from core.errors import AgentException, LeaseLostError
from core.event_bus import NullStreamBus
from harness.app.uow_port import RunFence
from harness.domain.messages import dangling_tool_calls
from harness.domain.prompts.runs import CANCELLED_TOOL_OUTPUT
from runtime.scripts.turn import begin_turn_round
from session.models import SessionTurnRecord
from session.service import SessionService, successor_turn_id
from tests.fixtures.run_sync_session import RunSyncProxy
from tests.fixtures.team_pg import TeamPg
from tests.test_input_queue_pg import (
    LIMIT_SECONDS,
    _admit,
    _calls,
    _events,
    _Hang,
    _inputs,
    _kill,
    _launch,
    _ScriptedLLM,
    _settle,
    _text,
    _turn,
    _turns,
    _user_messages,
    env,  # noqa: F401  夹具：lead 回合真实执行
)
from tests.test_interaction_resume_pg import (
    _ALLOW,
    _Bash,
    _bash,
    _ledger,
    _request_id,
    _running_with_suspension,
    _runtime,
    _suspended,
    _suspension_status,
)

pytestmark = pytest.mark.anyio


def _stop_service(env: TeamPg) -> Any:
    """停止按钮（轮次取消接口）背后的应用层入口：请求不持有会话，经装配的请求网关（测试引擎）读写。"""
    harness = env.harness()
    return harness.agent_service(
        harness.request_uow(), user_id=env.user_id, workspace_id=env.workspace_id
    )


async def test_stop_running_turn_whose_lease_expired_before_resume(env) -> None:  # noqa: F811
    """执行在模型调用中途死掉、租约过期、调度器还没续跑：停止成功，在途文本按水位补写一次，回合 interrupted
    （user_cancelled），补写 run_end；旧持有者的写在围栏处失租；调度器之后不再认领它。"""
    hang = _Hang("先写个开头")
    first_llm = _ScriptedLLM(hang)
    first = await _admit(env, "写一篇长文", first_llm)
    await _launch(env, first_llm)
    await asyncio.wait_for(hang.reached.wait(), LIMIT_SECONDS)
    old_owner = (await _turn(env, first.turn_id)).lease_owner
    await _kill(env, first.turn_id)
    expired = await _turn(env, first.turn_id)

    harness = env.harness()
    termination = await _stop_service(env).cancel_turn(env.session_id, first.turn_id)
    with pytest.raises(LeaseLostError):
        await harness.unit_of_work(NullStreamBus()).write(
            RunFence("turn", first.turn_id, old_owner),
            begin_turn_round,
            env.session_id,
            first.turn_id,
            True,
            offset=None,
        )
    later = _ScriptedLLM()
    await _settle(env, later)

    assert (expired.status, expired.lease_owner) == ("running", old_owner)
    assert (termination.status, termination.session_status) == ("interrupted", "idle")
    turn = await _turn(env, first.turn_id)
    assert (turn.status, turn.end_reason, turn.lease_owner, turn.attempt) == (
        "interrupted",
        "user_cancelled",
        None,
        1,
    )
    assert later.contexts == []
    rows = await env.rows(
        "SELECT role, content FROM session_messages WHERE turn_id = :t ORDER BY id",
        t=first.turn_id,
    )
    assert [(row.role, row.content) for row in rows] == [
        ("user", "写一篇长文"),
        ("assistant", [{"kind": "text", "text": "先写个开头"}]),
    ]
    run_end = (await _events(env, first.turn_id))[-1]
    assert (run_end["type"], run_end["status"], run_end["cancelled"]) == (
        "run_end",
        "interrupted",
        True,
    )




# ---------- 等审批的回合（2026-11-20 拍板）：与暂停点取消同一条收尾 ----------


async def _tool_rows(env: TeamPg, turn_id: uuid.UUID) -> list[Any]:
    return await env.rows(
        "SELECT role, content FROM session_messages WHERE turn_id = :t ORDER BY id", t=turn_id
    )


async def _request(env: TeamPg, request_id: uuid.UUID) -> Any:
    (row,) = await env.rows(
        "SELECT status, responded_by FROM interaction_requests WHERE id = :r", r=request_id
    )
    return row


def _closing_tail(tail: list[dict[str, Any]]) -> list[tuple[Any, ...]]:
    """停止后补写的三帧：会话快照的派生状态、turn_end 的停止原因、run_end 的状态与取消标记。"""
    return [
        (
            event["type"],
            event.get("data", {}).get("status"),
            event.get("stop_reason"),
            event.get("status"),
            event.get("cancelled"),
        )
        for event in tail
    ]


async def test_stop_waiting_turn_cancels_suspension_and_pairs_tool_use(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """等审批时点停止：200，回合 interrupted（user_cancelled）、租约清空；暂停点与请求取消（回应者是用户），
    等待中的 Bash 配对「已取消」（与停止执行中回合的文案一致）、账本 rejected、没有执行，tool_use 成对；
    事件流补写会话快照、turn_end 与一帧 run_end(interrupted, cancelled)，offset 连续；调度器之后不再认领，再停 409。"""
    bash = _Bash()
    bash.install(monkeypatch, env)
    turn_id = await _suspended(env, _ScriptedLLM(_calls(_bash())))
    before = await _events(env, turn_id)
    request_id = await _request_id(env)

    termination = await _stop_service(env).cancel_turn(env.session_id, turn_id)
    later = _ScriptedLLM()
    await _settle(env, later)
    with pytest.raises(AgentException) as again:
        await _stop_service(env).cancel_turn(env.session_id, turn_id)

    assert (termination.turn_id, termination.status, termination.session_status) == (
        turn_id,
        "interrupted",
        "idle",
    )
    turn = await _turn(env, turn_id)
    assert (turn.status, turn.end_reason, turn.lease_owner) == (
        "interrupted",
        "user_cancelled",
        None,
    )
    assert await _suspension_status(env) == "cancelled"
    request = await _request(env, request_id)
    assert (request.status, request.responded_by) == ("cancelled", env.user_id)
    assert [(row.status, row.attempt) for row in await _ledger(env, turn_id)] == [("rejected", 0)]
    assert bash.commands == [] and later.contexts == []
    rows = await _tool_rows(env, turn_id)
    assert dangling_tool_calls([{"role": r.role, "content": r.content} for r in rows])[1] == []
    result = rows[-1].content
    assert (rows[-1].role, result["tool_use_id"], result["output"], result["is_error"]) == (
        "tool",
        "b1",
        CANCELLED_TOOL_OUTPUT,
        True,
    )
    tail = (await _events(env, turn_id))[len(before) :]
    assert _closing_tail(tail) == [
        ("session_ready", "idle", None, None, None),
        ("turn_end", None, "user_cancelled", None, None),
        ("run_end", None, None, "interrupted", True),
    ]
    sequences = [event["sequence"] for event in tail]
    assert sequences == list(range(sequences[0], sequences[0] + 3))
    assert sequences[0] > max(event["sequence"] for event in before)
    last = await env.scalar(
        "SELECT last_event_offset FROM session_turns WHERE id = :t", t=turn_id
    )
    assert last == sequences[-1]
    assert (again.value.status_code, again.value.message) == (409, "该轮次没有执行中的任务")


async def test_stop_waiting_turn_hands_queued_message_to_successor(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """等审批期间排队的发言（P1：停止不清空队列）：停止的同一事务建后继回合，响应的会话状态是 running，
    补写的会话快照同样是 running；发言由后继回合认领，Bash 没有执行。"""
    bash = _Bash()
    bash.install(monkeypatch, env)
    turn_id = await _suspended(env, _ScriptedLLM(_calls(_bash())))
    queued = await _admit(env, "算了，先看看目录")
    before = await _events(env, turn_id)

    termination = await _stop_service(env).cancel_turn(env.session_id, turn_id)
    second = _ScriptedLLM(_text("目录里有 build"))
    await _settle(env, second)

    successor = successor_turn_id(turn_id)
    assert queued.turn_id == turn_id and queued.input_id is not None
    assert (termination.status, termination.session_status) == ("interrupted", "running")
    assert [(row.id, row.status, row.end_reason) for row in await _turns(env)] == [
        (turn_id, "interrupted", "user_cancelled"),
        (successor, "completed", "completed"),
    ]
    assert await _user_messages(env, successor) == ["算了，先看看目录"]
    assert [row.consumed_turn_id for row in await _inputs(env)] == [turn_id, successor]
    assert second.user_texts(1)[-1] == "算了，先看看目录"
    tail = (await _events(env, turn_id))[len(before) :]
    assert _closing_tail(tail)[0] == ("session_ready", "running", None, None, None)
    assert [event["type"] for event in tail] == ["session_ready", "turn_end", "run_end"]
    assert bash.commands == []


async def test_stop_while_suspending_run_still_holds_lease(env) -> None:  # noqa: F811
    """挂起已提交、那次执行还没收尾（持租约、没写 run_end）时点停止：同样停掉，清残留租约；残留的持有者收尾时
    失租，不再写终态与 run_end。"""
    turn_id = await _running_with_suspension(env)

    termination = await _stop_service(env).cancel_turn(env.session_id, turn_id)
    with pytest.raises(LeaseLostError):
        async with env.sessions() as db:
            await RunSyncProxy(db, SessionService).finish_turn_execution(
                env.session_id, turn_id, "owner-a"
            )

    assert (termination.status, termination.session_status) == ("interrupted", "idle")
    turn = await _turn(env, turn_id)
    assert (turn.status, turn.end_reason, turn.lease_owner) == (
        "interrupted",
        "user_cancelled",
        None,
    )
    assert await _suspension_status(env) == "cancelled"
    rows = await _tool_rows(env, turn_id)
    assert dangling_tool_calls([{"role": r.role, "content": r.content} for r in rows])[1] == []
    assert [event["type"] for event in await _events(env, turn_id)][-3:] == [
        "session_ready",
        "turn_end",
        "run_end",
    ]


async def _race(
    env: TeamPg,
    turn_id: uuid.UUID,
    first: Callable[[], Awaitable[Any]],
    second: Callable[[], Awaitable[Any]],
) -> list[Any]:
    """两个请求同时撞上同一回合：另一条连接先锁住轮次行，first 先排上这把锁、second 后排，放开之后按排队先后
    执行（行锁的等待者先来先得）。交回两者的结果或异常。"""
    async with env.sessions() as holder:
        await holder.execute(
            select(SessionTurnRecord.id).where(SessionTurnRecord.id == turn_id).with_for_update()
        )
        leading = asyncio.create_task(first())
        await asyncio.sleep(0.3)
        trailing = asyncio.create_task(second())
        await asyncio.sleep(0.3)
        blocked = not leading.done() and not trailing.done()
        await holder.rollback()
    results = await asyncio.wait_for(
        asyncio.gather(leading, trailing, return_exceptions=True), LIMIT_SECONDS
    )
    assert blocked, "两个请求都应在轮次行锁上排队"
    return list(results)


async def test_decision_then_stop_stops_the_decided_turn(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """决定先拿到轮次行锁：回合回到待认领（queued），停止随后按待认领回合的路径停掉它（已批准的 Bash 配对
    「已取消」、账本 rejected、暂停点随终态收尾），两个请求都成功；Bash 没有执行，调度器不再认领。"""
    bash = _Bash()
    bash.install(monkeypatch, env)
    llm = _ScriptedLLM(_calls(_bash()))
    turn_id = await _suspended(env, llm)
    request_id = await _request_id(env)

    decided, stopped = await _race(
        env,
        turn_id,
        lambda: _runtime(env, llm).decide(env.session_id, request_id, "tool_approval", _ALLOW),
        lambda: _stop_service(env).cancel_turn(env.session_id, turn_id),
    )
    later = _ScriptedLLM()
    await _settle(env, later)

    assert (decided.turn_id, decided.replay, decided.termination) == (turn_id, False, None)
    assert (stopped.status, stopped.session_status) == ("interrupted", "idle")
    turn = await _turn(env, turn_id)
    assert (turn.status, turn.end_reason) == ("interrupted", "user_cancelled")
    assert (await _request(env, request_id)).status == "resolved"
    assert await _suspension_status(env) == "failed"
    assert [(row.status, row.attempt) for row in await _ledger(env, turn_id)] == [("rejected", 0)]
    result = (await _tool_rows(env, turn_id))[-1].content
    assert (result["output"], result["is_error"]) == (CANCELLED_TOOL_OUTPUT, True)
    assert bash.commands == [] and later.contexts == []


async def test_stop_then_decision_is_409_and_changes_nothing(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """停止先拿到轮次行锁：回合已停止、请求已取消，随后到达的决定 409「人工交互已经取消，不能再提交决定」，
    什么都不改（请求仍是 cancelled、回应者是停止的用户）；Bash 没有执行。"""
    bash = _Bash()
    bash.install(monkeypatch, env)
    llm = _ScriptedLLM(_calls(_bash()))
    turn_id = await _suspended(env, llm)
    request_id = await _request_id(env)

    stopped, decided = await _race(
        env,
        turn_id,
        lambda: _stop_service(env).cancel_turn(env.session_id, turn_id),
        lambda: _runtime(env, llm).decide(env.session_id, request_id, "tool_approval", _ALLOW),
    )
    later = _ScriptedLLM()
    await _settle(env, later)

    assert (stopped.status, stopped.session_status) == ("interrupted", "idle")
    assert isinstance(decided, AgentException)
    assert (decided.status_code, decided.message, decided.details) == (
        409,
        "人工交互已经取消，不能再提交决定",
        {"request_status": "cancelled"},
    )
    turn = await _turn(env, turn_id)
    assert (turn.status, turn.end_reason) == ("interrupted", "user_cancelled")
    request = await _request(env, request_id)
    assert (request.status, request.responded_by) == ("cancelled", env.user_id)
    assert await _suspension_status(env) == "cancelled"
    assert [(row.status, row.attempt) for row in await _ledger(env, turn_id)] == [("rejected", 0)]
    assert bash.commands == [] and later.contexts == []


async def test_stop_and_suspension_cancel_write_the_same_frames(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """停止按钮与暂停点取消接口同一条收尾：补写的帧除 offset 与轮次 ID 外逐字相同（会话快照、turn_end、
    run_end(interrupted, cancelled)）；两者只差目标调用的配对文案与终态原因。"""
    _Bash().install(monkeypatch, env)
    llm = _ScriptedLLM(_calls(_bash()))
    cancelled = await _suspended(env, llm)
    suspension_id = await env.scalar(
        "SELECT id FROM runtime_suspensions WHERE turn_id = :t", t=cancelled
    )
    before = len(await _events(env, cancelled))
    await _runtime(env, llm).cancel_interaction(env.session_id, suspension_id)
    cancelled_tail = (await _events(env, cancelled))[before:]
    stopped = await _suspended(env, _ScriptedLLM(_calls(_bash("b2", "ls"))), "再清理一下")
    before = len(await _events(env, stopped))
    await _stop_service(env).cancel_turn(env.session_id, stopped)
    stopped_tail = (await _events(env, stopped))[before:]

    def shape(frames: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [
            {key: value for key, value in frame.items() if key not in {"sequence", "turn_id"}}
            for frame in frames
        ]

    assert [frame["type"] for frame in stopped_tail] == ["session_ready", "turn_end", "run_end"]
    assert shape(stopped_tail) == shape(cancelled_tail)
    reasons = await env.rows(
        "SELECT id, end_reason FROM session_turns WHERE id IN (:a, :b)", a=cancelled, b=stopped
    )
    assert {row.id: row.end_reason for row in reasons} == {
        cancelled: "interaction_cancelled",
        stopped: "user_cancelled",
    }
