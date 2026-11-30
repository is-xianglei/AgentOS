"""审批挂起与恢复的真实 PostgreSQL 回归（docs/short-transaction-design.md §11、§7.4、§18 第 8 步）。

team_pg 搭法（真实提交、结束物理删除、测试连接带与生产同源的 lock_timeout），lead 回合由本测试的调度器认领后真实执行；
需要审批的是 Bash（requires_approval），它的执行换成可控的替身，不跑真实命令；替身同时把重放策略设成 never
（Bash 本身是 reconcile，这里借它测不可重放工具的崩溃路径）：
- 决定：HTTP 记录决定后立即返回，不执行工具、不认领租约；调度器认领后在锁外执行已批准的工具，发言接口的流
  跟随这次运行；决定接口在 I/O 期间不持有事务（pg_stat_activity 只看本测试连接）；
- 至多一次：同一决定并发提交两次只生效一次（另一个按重放返回）、不同决定并发时后到者 409；重复插入意图撞唯一键；
  已批准的调用 CAS 落空不再执行；
- 取消与崩溃：执行已批准工具期间取消接口 2 秒内返回（F1）；工具执行中杀掉执行，never 工具不再执行、回合
  needs_attention；挂起提交之后、收尾之前用户已决定时，收尾交出提示、下一次执行接着跑；交互取消补写 run_end 期间
  不持有事务。
"""

import asyncio
import time
import uuid
from dataclasses import replace
from typing import Any

import pytest
from sqlalchemy import select

from core.errors import AgentException
from harness.adapters.tools.builtin.bash import BashTool
from harness.domain.messages import AssistantMessage, ToolCall
from harness.domain.tool import ReplayPolicy, ToolCaller
from runtime import agent as agent_module
from runtime import turn_follow
from runtime.scripts.calls import RunCall, TurnResults
from runtime.scripts.turn import SuspendRequest, suspend_turn
from session.models import SessionTurnRecord
from session.service import SessionService
from tests.fixtures.harness_factory import make_agent_runtime
from tests.fixtures.lead_turns import LeaseTestStore, start_lead_turn
from tests.fixtures.run_sync_session import RunSyncProxy
from tests.fixtures.team_pg import TeamPg, idle_in_transaction
from tests.test_input_queue_pg import (
    LIMIT_SECONDS,
    _admit,
    _calls,
    _events,
    _expire,
    _kill,
    _launch,
    _ScriptedLLM,
    _settle,
    _text,
    _turn,
    env,  # noqa: F401  夹具：lead 回合真实执行
)
from tools.service import LedgerCall, ToolService

pytestmark = pytest.mark.anyio

_ALLOW = {"decision": "allow_once"}


class _Bash:
    """Bash 的执行替身：记下每次执行的命令；hang 为 True 时第一次执行停在半路，直到被取消。

    安装时把 Bash 的重放策略换成 never：本文件测的是「需审批、不可重放的工具」，与 Bash 真实的 reconcile 无关。
    """

    def __init__(self, *, hang: bool = False) -> None:
        self.hang = hang
        self.commands: list[str] = []
        self.started = asyncio.Event()
        self.idle_in_transaction: list[int] = []

    def install(self, monkeypatch: pytest.MonkeyPatch, env: TeamPg) -> None:
        bash = self

        async def run(self: BashTool, args: Any, ctx: Any) -> str:
            bash.commands.append(args.command)
            bash.idle_in_transaction.append(await _idle_in_transaction(env))
            bash.started.set()
            if bash.hang and len(bash.commands) == 1:
                await asyncio.Event().wait()
            return f"执行了 {args.command}"

        monkeypatch.setattr(BashTool, "run", run)
        monkeypatch.setattr(BashTool, "policy", replace(BashTool.policy, replay=ReplayPolicy.NEVER))


def _bash(call_id: str = "b1", command: str = "rm -rf build") -> ToolCall:
    return ToolCall(id=call_id, tool_name="Bash", arguments={"command": command})


async def _idle_in_transaction(env: TeamPg) -> int:
    """本测试的连接里停在事务中的个数（共享库里另有别的连接，只按本测试的 application_name 查）。"""
    return await env.scalar(
        "SELECT count(*) FROM pg_stat_activity "
        "WHERE application_name = :app AND state = 'idle in transaction'",
        app=env.app_name,
    )


async def _suspended(env: TeamPg, llm: Any, content: str = "清理一下") -> uuid.UUID:
    """跑一个回合直到 Bash 审批挂起，返回轮次 ID。"""
    first = await _admit(env, content, llm)
    await _settle(env, llm)
    assert (await _turn(env, first.turn_id)).status == "awaiting_interaction"
    return first.turn_id


async def _request_id(env: TeamPg) -> uuid.UUID:
    return await env.scalar(
        "SELECT id FROM interaction_requests WHERE session_id = :s "
        "ORDER BY created_at DESC LIMIT 1",
        s=env.session_id,
    )


def _runtime(env: TeamPg, llm: Any) -> Any:
    """请求不持有会话：运行时经装配的请求网关（测试引擎）读写。"""
    return make_agent_runtime(
        user_id=env.user_id, workspace_id=env.workspace_id, harness=env.harness(), llm=llm
    )


async def _resolve(env: TeamPg, llm: Any, payload: dict[str, Any] | None = None) -> Any:
    """决定接口（AgentService.resume → start_resume）：返回跟随句柄。"""
    request_id = await _request_id(env)
    return await _runtime(env, llm).start_resume(
        env.session_id, request_id, "tool_approval", payload or _ALLOW
    )


async def _ledger(env: TeamPg, turn_id: uuid.UUID) -> list[Any]:
    return await env.rows(
        "SELECT tool_use_id, status, attempt FROM tool_calls WHERE run_id = :t ORDER BY id",
        t=turn_id,
    )


async def _suspension_status(env: TeamPg) -> str:
    return await env.scalar(
        "SELECT status FROM runtime_suspensions WHERE session_id = :s "
        "ORDER BY created_at DESC LIMIT 1",
        s=env.session_id,
    )


async def _follow(env: TeamPg, handle: Any) -> list[dict[str, Any]]:
    """决定接口的流：跟随时的探测经本测试的请求网关读。"""
    read = env.harness().detached_uow().read
    return [frame async for frame in turn_follow.follow_execution(handle, read)]


@pytest.fixture
def followed(env, monkeypatch: pytest.MonkeyPatch) -> TeamPg:  # noqa: F811
    """发言与决定接口的流读本测试的事件流。"""
    monkeypatch.setattr(turn_follow, "get_run_event_store", lambda: env.store)
    return env


# ---------- 决定：请求里只记录，调度器认领后在锁外执行 ----------


async def test_decision_returns_at_once_and_scheduler_runs_approved_tool(
    followed, monkeypatch: pytest.MonkeyPatch
) -> None:
    """决定接口记录决定后立即返回：工具没有执行、没有认领租约，回合回到待认领（阶段保留 awaiting_interaction）；
    决定期间与之后本测试的连接都不停在事务里。调度器认领后执行已批准的 Bash（账本 CAS 成 running、执行一次），
    暂停点完结、回合完成；决定接口的流跟随这次运行到 run_end(completed)，挂起那次的 run_end 不在里面。"""
    env = followed
    bash = _Bash()
    bash.install(monkeypatch, env)
    llm = _ScriptedLLM(_calls(_bash()), _text("清理完了"))
    turn_id = await _suspended(env, llm)
    idle_during: list[int] = []
    real_cursor = agent_module.stream_cursor

    async def cursor(target: uuid.UUID) -> str:
        # 决定接口读事件流（I/O）时：本测试的连接都不在事务里。
        idle_during.append(await _idle_in_transaction(env))
        return await real_cursor(target)

    monkeypatch.setattr(agent_module, "stream_cursor", cursor)
    handle = await _resolve(env, llm)
    decided = await _turn(env, turn_id)
    idle_after = await _idle_in_transaction(env)
    follower = asyncio.create_task(_follow(env, handle))
    await _settle(env, llm)
    frames = await asyncio.wait_for(follower, LIMIT_SECONDS)

    assert (handle.turn_id, handle.follow) == (turn_id, "next_run")
    assert (decided.status, decided.phase, decided.lease_owner) == (
        "queued",
        "awaiting_interaction",
        None,
    )
    assert (idle_during, idle_after) == ([0], 0)
    assert bash.commands == ["rm -rf build"] and bash.idle_in_transaction == [0]
    assert [(row.tool_use_id, row.status, row.attempt) for row in await _ledger(env, turn_id)] == [
        ("b1", "succeeded", 1)
    ]
    assert (await _turn(env, turn_id)).status == "completed"
    assert await _suspension_status(env) == "resolved"
    kinds = [frame["type"] for frame in frames]
    assert kinds[0] == "run_started" and kinds.count("run_end") == 1
    assert (frames[-1]["type"], frames[-1]["status"]) == ("run_end", "completed")
    results = [frame["tool"] for frame in frames if frame["type"] == "tool_result"]
    assert [(tool["id"], tool["is_error"]) for tool in results] == [("b1", False)]


async def test_denied_decision_writes_result_without_running_tool(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """拒绝：决定脚本写配对结果、账本 rejected（CAS 只命中等待中的记录）；调度器认领后不执行 Bash，带着拒绝结果
    回到主循环。"""
    bash = _Bash()
    bash.install(monkeypatch, env)
    llm = _ScriptedLLM(_calls(_bash()), _text("好的，不清理"))
    turn_id = await _suspended(env, llm)

    await _resolve(env, llm, {"decision": "deny", "message": "不许删"})
    await _settle(env, llm)

    assert bash.commands == []
    assert [(row.status, row.attempt) for row in await _ledger(env, turn_id)] == [("rejected", 0)]
    assert (await _turn(env, turn_id)).status == "completed"
    tool_rows = await env.rows(
        "SELECT content FROM session_messages WHERE turn_id = :t AND role = 'tool'", t=turn_id
    )
    assert [(row.content["output"], row.content["is_error"]) for row in tool_rows] == [
        ("不许删", True)
    ]


# ---------- 至多一次 ----------


async def test_concurrent_identical_decisions_take_effect_once(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """同一决定并发提交两次：两个决定脚本都在等轮次行锁，放开后先到者生效，后到者按重放返回现状、什么都不改；
    已批准的工具只执行一次。"""
    bash = _Bash()
    bash.install(monkeypatch, env)
    llm = _ScriptedLLM(_calls(_bash()), _text("清理完了"))
    turn_id = await _suspended(env, llm)
    request_id = await _request_id(env)

    async def decide() -> Any:
        return await _runtime(env, llm).decide(
            env.session_id, request_id, "tool_approval", _ALLOW
        )

    async with env.sessions() as holder:
        await holder.execute(
            select(SessionTurnRecord.id).where(SessionTurnRecord.id == turn_id).with_for_update()
        )
        racing = [asyncio.create_task(decide()) for _ in range(2)]
        await asyncio.sleep(0.3)
        blocked = not any(task.done() for task in racing)
        await holder.rollback()
    results = await asyncio.wait_for(asyncio.gather(*racing), LIMIT_SECONDS)
    await _settle(env, llm)

    assert blocked
    assert sorted(result.replay for result in results) == [False, True]
    assert bash.commands == ["rm -rf build"]
    assert [(row.status, row.attempt) for row in await _ledger(env, turn_id)] == [
        ("succeeded", 1)
    ]
    responded = await env.scalar(
        "SELECT count(*) FROM interaction_requests WHERE id = :r AND status = 'resolved'",
        r=request_id,
    )
    assert responded == 1


async def test_conflicting_decision_after_first_is_409(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """首个有效决定生效：之后用不同响应再提交 409，账本与回合不变。"""
    _Bash().install(monkeypatch, env)
    llm = _ScriptedLLM(_calls(_bash()))
    turn_id = await _suspended(env, llm)
    await _resolve(env, llm)

    with pytest.raises(AgentException) as exc_info:
        await _resolve(env, llm, {"decision": "deny"})

    assert exc_info.value.status_code == 409
    assert (await _turn(env, turn_id)).status == "queued"
    assert [row.status for row in await _ledger(env, turn_id)] == ["awaiting_interaction"]


async def test_duplicate_intent_insert_hits_unique_key(env) -> None:  # noqa: F811
    """账本唯一键（run_id、caller_key、tool_use_id）：同一调用再记意图（新调用的 INSERT 或挂起时的等待记录）撞键，
    不执行；等待中的记录审批后 CAS 成 running 只命中一次。"""
    turn_id = uuid.uuid4()
    call = LedgerCall(
        session_id=env.session_id,
        tool_name="Bash",
        key=ToolCaller.lead(turn_id).key("b1"),
        replay=ReplayPolicy.NEVER,
    )
    async with env.sessions() as db:
        tools = RunSyncProxy(db, ToolService)
        record_id = await tools.record_awaiting(call, {"command": "ls"})
        await db.commit()
    for insert in ("record_intent", "record_awaiting"):
        async with env.sessions() as db:
            with pytest.raises(AgentException) as exc_info:
                await getattr(RunSyncProxy(db, ToolService), insert)(call, {"command": "ls"})
            assert exc_info.value.message == "同一工具调用已有记录，不再执行"
            await db.rollback()
    async with env.sessions() as db:
        tools = RunSyncProxy(db, ToolService)
        (entry,) = (await tools.ledger_entries(turn_id, "lead", ["b1"])).values()
        ticket = await tools.resume_intent(entry, {"command": "ls"})
        with pytest.raises(AgentException):
            await tools.resume_intent(entry, {"command": "ls"})
        await db.commit()

    assert (ticket.record_id, ticket.attempt) == (record_id, 1)
    rows = await env.rows("SELECT status, attempt FROM tool_calls WHERE run_id = :t", t=turn_id)
    assert [(row.status, row.attempt) for row in rows] == [("running", 1)]


# ---------- 取消、崩溃与收尾窗口 ----------


async def test_cancel_while_approved_tool_runs_returns_within_two_seconds(
    followed, monkeypatch: pytest.MonkeyPatch
) -> None:
    """F1：已批准的工具在锁外执行，取消接口不等它：2 秒内返回，回合 interrupted（user_cancelled），悬空的调用配对
    「已取消」、账本 unknown，暂停点随终态收尾；工具没有执行第二次，决定接口的流读到 run_end(interrupted)。"""
    env = followed
    bash = _Bash(hang=True)
    bash.install(monkeypatch, env)
    llm = _ScriptedLLM(_calls(_bash()))
    turn_id = await _suspended(env, llm)
    handle = await _resolve(env, llm)
    follower = asyncio.create_task(_follow(env, handle))
    await _launch(env, llm)
    await asyncio.wait_for(bash.started.wait(), LIMIT_SECONDS)

    started = time.monotonic()
    # 请求不持有会话：运行时经装配的请求网关（测试引擎）读写。
    harness = env.harness()
    service = harness.agent_service(
        harness.request_uow(), user_id=env.user_id, workspace_id=env.workspace_id
    )
    termination = await service.cancel_turn(env.session_id, turn_id)
    elapsed = time.monotonic() - started
    frames = await asyncio.wait_for(follower, LIMIT_SECONDS)
    await _settle(env, llm)

    assert elapsed < 2.0, f"取消接口用了 {elapsed:.2f} 秒"
    assert bash.idle_in_transaction == [0]
    assert (termination.status, termination.session_status) == ("interrupted", "idle")
    turn = await _turn(env, turn_id)
    assert (turn.status, turn.end_reason) == ("interrupted", "user_cancelled")
    assert [(row.status, row.attempt) for row in await _ledger(env, turn_id)] == [("unknown", 1)]
    assert await _suspension_status(env) == "failed"
    assert bash.commands == ["rm -rf build"]
    result = await env.scalar(
        "SELECT content FROM session_messages WHERE turn_id = :t AND role = 'tool'", t=turn_id
    )
    assert (result["tool_use_id"], result["is_error"]) == ("b1", True)
    assert (frames[-1]["type"], frames[-1]["status"], frames[-1]["cancelled"]) == (
        "run_end",
        "interrupted",
        True,
    )


async def test_killed_while_approved_never_tool_runs_turns_needs_attention(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """已批准的 never 工具执行中进程死掉（不收尾、不交还租约，租约过期）：接手者按账本看到它悬空且不可重放，
    不再执行，回合转 needs_attention（会话可再发言），暂停点随终态收尾；接手者不调模型。"""
    bash = _Bash(hang=True)
    bash.install(monkeypatch, env)
    llm = _ScriptedLLM(_calls(_bash()))
    turn_id = await _suspended(env, llm)
    await _resolve(env, llm)
    await _launch(env, llm)
    await asyncio.wait_for(bash.started.wait(), LIMIT_SECONDS)
    await _kill(env, turn_id)
    second = _ScriptedLLM()
    await _settle(env, second)

    assert bash.commands == ["rm -rf build"]
    turn = await _turn(env, turn_id)
    assert (turn.status, turn.end_reason) == ("needs_attention", "needs_attention")
    assert [(row.status, row.attempt) for row in await _ledger(env, turn_id)] == [("unknown", 1)]
    assert await _suspension_status(env) == "failed"
    assert second.contexts == []
    events = await _events(env, turn_id)
    assert [event["attempt"] for event in events if event["type"] == "run_resumed"] == [2]
    assert (events[-1]["type"], events[-1]["status"]) == ("run_end", "needs_attention")


async def test_killed_after_decision_before_tool_runs_resumes_and_executes_once(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """认领已决定的回合之后、执行已批准的工具之前进程死掉：账本仍是 awaiting_interaction（意图还没 CAS），接手者
    从本批接着执行，工具只执行一次，回合完成。"""
    bash = _Bash()
    bash.install(monkeypatch, env)
    llm = _ScriptedLLM(_calls(_bash()), _text("清理完了"))
    turn_id = await _suspended(env, llm)
    await _resolve(env, llm)
    # 像调度器那样认领（进入 running、阶段 tools），但执行没有开始就死了：只剩过期的租约。
    async with env.sessions() as db:
        await LeaseTestStore(db).claim_turn_lease(turn_id, "crashed-process", 30)
        await db.commit()
    claimed = await _turn(env, turn_id)
    await _expire(env, turn_id)
    await _settle(env, llm)

    assert (claimed.status, claimed.phase) == ("running", "tools")
    assert bash.commands == ["rm -rf build"]
    assert [(row.status, row.attempt) for row in await _ledger(env, turn_id)] == [
        ("succeeded", 1)
    ]
    assert (await _turn(env, turn_id)).status == "completed"
    assert await _suspension_status(env) == "resolved"


async def test_decision_before_suspending_run_finishes_hands_over_to_next_run(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """挂起已提交、那次执行还没收尾（持租约、没写 run_end）时用户就决定了：收尾仍写 run_end(awaiting_interaction)，
    清租约之后交出提示，下一次执行接着跑；决定不等收尾、也不被收尾覆盖。"""
    bash = _Bash()
    bash.install(monkeypatch, env)
    turn_id = await _running_with_suspension(env)
    llm = _ScriptedLLM(_text("清理完了"))

    await _resolve(env, llm)
    async with env.sessions() as db:
        termination = await RunSyncProxy(db, SessionService).finish_turn_execution(
            env.session_id, turn_id, "owner-a"
        )
        await RunSyncProxy(db, SessionService).release_turn_lease(turn_id, "owner-a")
        await db.commit()
    await _settle(env, llm)

    assert termination.status == "awaiting_interaction"
    assert [(wake.kind, wake.run_id) for wake in termination.wake] == [("turn", turn_id)]
    assert bash.commands == ["rm -rf build"]
    assert (await _turn(env, turn_id)).status == "completed"


async def _running_with_suspension(env: TeamPg) -> uuid.UUID:
    """执行中的回合（owner-a 持租约）挂起等 Bash 审批：挂起脚本已提交，执行还没收尾。"""
    async with env.sessions() as db:
        turn_id = await start_lead_turn(
            db, env.session_id, env.user_id, env.workspace_id, "清理一下", "owner-a"
        )
        message_id = await RunSyncProxy(db, SessionService).append_turn_message(
            env.session_id,
            turn_id,
            "assistant",
            AssistantMessage.from_turn("", [_bash()]).to_content(),
            phase="tools",
        )
        call = RunCall(
            ledger=LedgerCall(
                session_id=env.session_id,
                tool_name="Bash",
                key=ToolCaller.lead(turn_id).key("b1"),
                replay=ReplayPolicy.NEVER,
                message_id=message_id,
            ),
            tool_call=_bash(),
            target=TurnResults(env.session_id, turn_id),
        )
        request = SuspendRequest(
            session_id=env.session_id,
            turn_id=turn_id,
            call=call,
            kind="tool_approval",
            continuation={
                "assistant_message_id": message_id,
                "pending": [
                    {
                        "tool_use_id": "b1",
                        "tool_name": "Bash",
                        "input": _bash().arguments,
                        "tool_call_id": None,
                    }
                ],
                "done_tool_use_ids": [],
                "tool_budget": {"total_limit": 20, "per_tool_limit": 5},
            },
            approval_reason="危险工具默认需审批",
            approval_source=None,
            existing_suspension_id=None,
        )
        await db.run_sync(lambda sync_db: suspend_turn(sync_db, request))
        await db.commit()
    return turn_id


async def test_interaction_cancel_holds_no_transaction_while_writing_run_end(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """交互取消经请求网关一次写：脚本提交之后才补写 run_end，补写（事件流 I/O）期间本测试的连接没有停在事务中；
    回合 interrupted（interaction_cancelled），暂停点取消。"""
    llm = _ScriptedLLM(_calls(_bash()))
    turn_id = await _suspended(env, llm)
    suspension_id = await env.scalar(
        "SELECT id FROM runtime_suspensions WHERE session_id = :s", s=env.session_id
    )
    during: list[int] = []
    original = agent_module.write_detached_run_end

    async def write_run_end(*args: Any, **kwargs: Any) -> None:
        during.append(await idle_in_transaction(env.engine, env.app_name))
        await original(*args, **kwargs)

    monkeypatch.setattr(agent_module, "write_detached_run_end", write_run_end)

    await _runtime(env, llm).cancel_interaction(env.session_id, suspension_id)

    turn = await _turn(env, turn_id)
    assert (turn.status, turn.end_reason) == ("interrupted", "interaction_cancelled")
    assert await _suspension_status(env) == "cancelled"
    assert during == [0]


async def test_cancel_after_decision_is_409_and_points_to_turn_cancel(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """暂停点已决定（回合待认领）之后再调交互取消：409，提示改用轮次取消接口，什么都不改（之前未指定状态码，落成 500）；
    回合结束之后再调同样 409，提示回合已结束。"""
    bash = _Bash()
    bash.install(monkeypatch, env)
    llm = _ScriptedLLM(_calls(_bash()), _text("清理完了"))
    turn_id = await _suspended(env, llm)
    suspension_id = await env.scalar(
        "SELECT id FROM runtime_suspensions WHERE session_id = :s", s=env.session_id
    )
    await _resolve(env, llm)

    with pytest.raises(AgentException) as decided:
        await _runtime(env, llm).cancel_interaction(env.session_id, suspension_id)
    queued = await _turn(env, turn_id)
    await _settle(env, llm)
    with pytest.raises(AgentException) as finished:
        await _runtime(env, llm).cancel_interaction(env.session_id, suspension_id)

    assert (decided.value.status_code, decided.value.message, decided.value.details) == (
        409,
        "人工交互已经决定，不能再取消；要停止本轮执行，请使用轮次取消接口",
        {"turn_id": str(turn_id), "turn_status": "queued"},
    )
    assert queued.status == "queued" and await _suspension_status(env) == "resolved"
    assert (finished.value.status_code, finished.value.message, finished.value.details) == (
        409,
        "人工交互所在的轮次已经结束",
        {"turn_id": str(turn_id), "turn_status": "completed"},
    )
    assert bash.commands == ["rm -rf build"]
