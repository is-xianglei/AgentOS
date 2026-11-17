"""队友激活走工作单元网关的真实 PostgreSQL 回归（docs/short-transaction-design.md §18 第 5 步）。

- 模型调用与工具执行都不在工作单元里：替身里断言没有正在执行的脚本，且本测试的连接没有打开的事务；
- 两个队友抢同一任务：认领只锁这一次写，后到者 2 秒内得到 unavailable，lead 改它也不被挡（F3）；
- 周期中途杀掉执行并让租约过期：调度器按最后提交的阶段原地续跑，历史保留、收件不重复投递；
- 工具阶段续跑：事务型工具缺结果就直接执行，I/O 型按重放策略，never 转需要人工处理并补配对结果；
- 一次 25 条消息分两批入史（每批至多 20 条），正文累计超过 2 万字时截断到下一批；
- lead 回合的长事务开着（已插 tool_calls 与消息）时调用事务型工具都不阻塞，另一个队友改 lead 刚建的任务也不阻塞。
数据真实提交、结束物理删除；测试连接设 lock_timeout 3 秒，被挡住即报错。
"""

import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from typing import Any

import pytest
from sqlalchemy import update
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from core.config import settings
from core.event_bus import NullStreamBus
from database import uow as uow_module
from harness.adapters.tools.builtin.echo import EchoTool
from harness.app.ports import ModelEventKind, ModelStreamEvent, ModelTurnResult
from harness.domain.messages import AssistantMessage, ToolCall
from harness.domain.tool import ToolContext
from runtime import execution
from runtime.scripts.activation import append_activation_step, begin_activation_round
from session.actions import DatabaseSessionStore
from session.service import SessionService
from task.service import TaskService
from team.models import TeamActivationRecord
from team.service import TeamService
from tests.fixtures.run_sync_session import RunSyncProxy
from tests.fixtures.team_pg import (
    TeamPg,
    history,
    member_activation,
    open_transactions,
    team_pg_env,
)
from tools.actions import SessionBinding, ToolGateway
from tools.service import ToolService

pytestmark = pytest.mark.anyio

# 不该被挡的操作的时限（F3：认领的行锁只持续一次写）。
UNBLOCKED_SECONDS = 2.0
LIMIT_SECONDS = 10.0
LEAD_OWNER = "lead-owner"


@pytest.fixture
async def env(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[TeamPg]:
    async for value in team_pg_env(monkeypatch):
        yield value


@pytest.fixture
async def probe(env: TeamPg) -> AsyncIterator[Any]:
    """另一个 application_name 的引擎，用来查本测试连接的 pg_stat_activity，自身不计入。"""
    engine = create_async_engine(
        settings.database_url,
        poolclass=NullPool,
        connect_args={"application_name": f"{env.app_name}-probe"},
    )
    try:
        yield engine
    finally:
        await engine.dispose()


class _ScriptedLLM:
    """模型替身：按脚本依次给出终局结果；每次调用前执行 before（断言、阻塞、投递），脚本用完回一段文本。"""

    provider = "anthropic"
    model = "claude-team"

    def __init__(self, *results: ModelTurnResult, before: Any = None) -> None:
        self._results = list(results)
        self._before = before
        self.contexts: list[Any] = []

    async def stream(self, context: Any, settings: Any) -> AsyncIterator[ModelStreamEvent]:
        self.contexts.append(context)
        if self._before is not None:
            await self._before(len(self.contexts), context)
        result = ModelTurnResult(text="处理完了", stop_reason="end_turn")
        if self._results:
            result = self._results.pop(0)
        yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result)


def _calls(*calls: ToolCall) -> ModelTurnResult:
    return ModelTurnResult(tool_calls=list(calls), stop_reason="tool_use")


def _text(text: str) -> ModelTurnResult:
    return ModelTurnResult(text=text, stop_reason="end_turn")


async def _assert_outside_unit_of_work(env: TeamPg, probe: Any, where: str) -> None:
    """不在工作单元里：没有正在执行的事务脚本，本测试的连接里没有打开的事务（含 idle in transaction）。"""
    assert uow_module._ACTIVE_SCRIPT.get() is None, f"{where}发生在事务脚本里"
    assert await open_transactions(probe, env.app_name) == [], f"{where}时本测试有打开的事务"


async def _spawn(env: TeamPg, name: str = "writer", prompt: str = "写一段问候语") -> None:
    async with env.sessions() as db:
        await RunSyncProxy(db, TeamService).spawn_member(
            env.session_id,
            name=name,
            role="写手",
            prompt=prompt,
            agent_type="general-purpose",
            creator_type="agent",
            creator_id="lead",
        )
        await db.commit()


async def _send(env: TeamPg, recipient: str, content: str) -> None:
    async with env.sessions() as db:
        await RunSyncProxy(db, TeamService).send(
            env.session_id,
            sender="lead",
            recipient=recipient,
            content=content,
            message_type="message",
        )
        await db.commit()


async def _create_task(env: TeamPg, subject: str = "查天气") -> int:
    async with env.sessions() as db:
        change = await RunSyncProxy(db, TaskService).create(
            session_id=env.session_id, subject=subject, description="", owner=None, blocked_by=[]
        )
        task_id = change.task.id
        await db.commit()
    return task_id


async def _activation(env: TeamPg, activation_id: uuid.UUID) -> Any:
    rows = await env.rows(
        "SELECT status, phase, attempt, end_reason, lease_owner FROM team_activations "
        "WHERE id = :a",
        a=activation_id,
    )
    return rows[0]


# ---------- 模型与工具都不在工作单元里 ----------


async def test_model_and_tool_calls_run_outside_units_of_work(
    env, probe, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[str] = []

    async def before(call: int, context: Any) -> None:
        await _assert_outside_unit_of_work(env, probe, f"第 {call} 次模型调用")
        seen.append(f"model-{call}")

    original = EchoTool.run

    async def checked_run(self: EchoTool, args: Any, ctx: ToolContext) -> str:
        await _assert_outside_unit_of_work(env, probe, "工具执行")
        seen.append("tool")
        return await original(self, args, ctx)

    monkeypatch.setattr(EchoTool, "run", checked_run)
    llm = _ScriptedLLM(
        _calls(ToolCall(id="e1", tool_name="echo", arguments={"text": "你好"})),
        _text("问候语写好了"),
        before=before,
    )
    await _spawn(env)

    await env.settle(env.team_runtime(llm))

    assert seen == ["model-1", "tool", "model-2"]
    rows = await history(env, "writer")
    assert [role for role, _ in rows] == ["user", "user", "assistant", "tool", "assistant"]
    assert rows[3][1]["output"] == "你好"


# ---------- F3：认领任务的行锁只持续一次写 ----------


async def test_second_claimer_gets_unavailable_while_first_teammate_is_working(env) -> None:
    task_id = await _create_task(env)
    in_model = asyncio.Event()
    release = asyncio.Event()

    async def before(call: int, context: Any) -> None:
        if call == 1:
            in_model.set()
            await release.wait()

    await _spawn(env, "a")
    runtime = env.team_runtime(_ScriptedLLM(_text("查完了"), before=before))
    settling = asyncio.create_task(env.settle(runtime))
    try:
        await asyncio.wait_for(in_model.wait(), LIMIT_SECONDS)

        async def claim_as_b() -> Any:
            async with env.sessions() as db:
                claim = await RunSyncProxy(db, TaskService).claim_task(
                    env.session_id, task_id, "b"
                )
                await db.commit()
                return claim

        claim = await asyncio.wait_for(claim_as_b(), UNBLOCKED_SECONDS)

        async def lead_updates() -> None:
            uow = env.harness().unit_of_work(NullStreamBus())
            async with env.sessions() as db:
                gateway = _lead_gateway(env, db, uow_factory=lambda bus: uow)
                await gateway.run(
                    env.session_id, "TaskUpdate", {"id": task_id, "description": "lead 补充"}
                )
                await db.commit()

        await asyncio.wait_for(lead_updates(), UNBLOCKED_SECONDS)
    finally:
        release.set()
        await settling

    assert (claim.claimed, claim.reason) == (False, "unavailable")
    sql = "SELECT owner, status, description FROM tasks WHERE id = :t"
    task = (await env.rows(sql, t=task_id))[0]
    assert (task.owner, task.status, task.description) == ("a", "in_progress", "lead 补充")
    assert ("user", f"[认领任务 #{task_id}] 查天气\n") in await history(env, "a")


# ---------- 中途杀掉执行，调度器按阶段续跑 ----------


async def test_killed_activation_resumes_from_last_phase_without_redelivery(env) -> None:
    started = asyncio.Event()

    async def hang_on_second_call(call: int, context: Any) -> None:
        if call == 2:
            started.set()
            await asyncio.Event().wait()

    first = _ScriptedLLM(
        _calls(ToolCall(id="e1", tool_name="echo", arguments={"text": "第一步"})),
        before=hang_on_second_call,
    )
    await _spawn(env)
    await _send(env, "writer", "顺便看看天气")
    activation_id = await member_activation(env, "writer")
    assert activation_id is not None
    settling = asyncio.create_task(env.settle(env.team_runtime(first)))
    await asyncio.wait_for(started.wait(), LIMIT_SECONDS)

    # 模拟进程崩溃：执行被隔离（不再写任何东西），租约到期。
    running = execution._executions[activation_id]
    execution._lose_lease(running)
    await asyncio.gather(settling, return_exceptions=True)
    async with env.sessions() as db:
        await db.execute(
            update(TeamActivationRecord)
            .where(TeamActivationRecord.id == activation_id)
            .values(lease_expires_at=execution_clock_past())
        )
        await db.commit()
    before = await history(env, "writer")
    crashed = await _activation(env, activation_id)

    second = _ScriptedLLM(_text("天气也看了"))
    await env.settle(env.team_runtime(second))

    resumed = await _activation(env, activation_id)
    after = await history(env, "writer")
    assert (crashed.status, crashed.phase, crashed.attempt) == ("running", "model", 1)
    assert (resumed.status, resumed.attempt, resumed.end_reason) == ("completed", 2, "completed")
    # 已落库的历史原样保留，续跑只追加；收件只投递了一次。
    assert after[: len(before)] == before
    mails = [content for role, content in after if role == "user" and "顺便看看天气" in content]
    assert len(mails) == 1
    assert after[len(before)] == ("assistant", [{"kind": "text", "text": "天气也看了"}])
    # 续跑的第一次模型调用从已落库的历史重新发起，含上次的工具调用与结果。
    (context,) = second.contexts
    assert [type(message).__name__ for message in context.messages][-2:] == [
        "AssistantMessage",
        "ToolResult",
    ]


def execution_clock_past() -> Any:
    from datetime import UTC, datetime, timedelta

    return datetime.now(UTC) - timedelta(minutes=5)


async def _dangling(env: TeamPg, *calls: ToolCall) -> uuid.UUID:
    """构造工具阶段中断的现场：认领激活、跑一个轮次边界、落 assistant 消息（含工具调用），然后租约到期。"""
    await _spawn(env)
    owners = ("crashed-owner",)
    async with env.sessions() as db:
        (claim,) = (await RunSyncProxy(db, TeamService).claim_activations(owners, 60.0, 3)).claims
        await db.commit()
    uow = env.harness().unit_of_work(NullStreamBus())
    fence = _fence(claim.activation_id, claim.owner)
    await uow.write(fence, begin_activation_round, claim.member_id, claim.activation_id, "身份")
    content = AssistantMessage.from_turn("", list(calls)).to_content()
    await uow.write(
        fence,
        append_activation_step,
        claim.member_id,
        claim.activation_id,
        (("assistant", content),),
        "tools",
        None,
        None,
    )
    async with env.sessions() as db:
        await db.execute(
            update(TeamActivationRecord)
            .where(TeamActivationRecord.id == claim.activation_id)
            .values(lease_expires_at=execution_clock_past())
        )
        await db.commit()
    return claim.activation_id


def _fence(activation_id: uuid.UUID, owner: str) -> Any:
    from harness.app.uow_port import RunFence

    return RunFence("activation", activation_id, owner)


async def test_tools_phase_resume_reruns_safe_and_transactional_calls(env) -> None:
    """工具阶段续跑：事务型工具缺结果就是没执行，直接执行；safe 的 I/O 型工具重新执行。"""
    activation_id = await _dangling(
        env,
        ToolCall(
            id="s1",
            tool_name="SendMessage",
            arguments={"sender": "writer", "recipient": "lead", "content": "进度"},
        ),
        ToolCall(id="e1", tool_name="echo", arguments={"text": "再来一次"}),
    )

    await env.settle(env.team_runtime(_ScriptedLLM(_text("收尾"))))

    rows = await history(env, "writer")
    results = [content for role, content in rows if role == "tool"]
    assert [(r["tool_use_id"], r["is_error"]) for r in results] == [("s1", False), ("e1", False)]
    assert results[1]["output"] == "再来一次"
    resumed = await _activation(env, activation_id)
    assert (resumed.status, resumed.attempt) == ("completed", 2)
    mails = await env.rows(
        "SELECT content FROM team_messages WHERE session_id = :s AND sender = 'writer' "
        "AND message_type = 'message'",
        s=env.session_id,
    )
    assert [row.content for row in mails] == ["进度"]


async def test_tools_phase_resume_with_never_tool_needs_attention(env) -> None:
    """第一个缺结果的是不可重放的 I/O 型工具：结果未知，激活转需要人工处理，悬空调用补配对结果。"""
    activation_id = await _dangling(
        env,
        ToolCall(id="b1", tool_name="Bash", arguments={"command": "rm -rf build"}),
        ToolCall(id="e1", tool_name="echo", arguments={"text": "之后的"}),
    )
    llm = _ScriptedLLM()

    await env.settle(env.team_runtime(llm))

    activation = await _activation(env, activation_id)
    assert (activation.status, activation.end_reason) == ("needs_attention", "needs_attention")
    assert llm.contexts == []
    results = [content for role, content in await history(env, "writer") if role == "tool"]
    assert [(r["tool_use_id"], r["output"], r["is_error"]) for r in results] == [
        ("b1", "执行中断，结果未知，未自动重试", True),
        ("e1", "未执行：本次激活已结束", True),
    ]
    status = await env.scalar(
        "SELECT status FROM team_members WHERE session_id = :s AND name = 'writer'",
        s=env.session_id,
    )
    assert status == "idle"
    notice = await env.scalar(
        "SELECT content FROM team_messages WHERE session_id = :s AND recipient = 'lead'",
        s=env.session_id,
    )
    assert notice.startswith("[需要人工处理] 工具 Bash 执行中断")


# ---------- 收件限额：每批至多 20 条、2 万字 ----------


async def test_twenty_five_messages_enter_history_in_two_batches(env) -> None:
    await _spawn(env)
    for index in range(1, 26):
        await _send(env, "writer", f"第 {index} 条")
    llm = _ScriptedLLM(_text("先处理前 20 条"), _text("剩下的也处理了"))

    await env.settle(env.team_runtime(llm))

    first, second = llm.contexts
    first_mails = [m.text for m in first.messages if "第 " in getattr(m, "text", "")]
    second_mails = [m.text for m in second.messages if "第 " in getattr(m, "text", "")]
    assert len(first_mails) == 20
    assert first_mails[-1].endswith("第 20 条")
    assert second_mails[20:] == [f"[消息来自 lead] 第 {index} 条" for index in range(21, 26)]
    rows = await history(env, "writer")
    mails = [content for role, content in rows if role == "user" and "条" in content]
    assert len(mails) == 25


async def test_batch_is_cut_by_total_characters_but_always_takes_the_first(env) -> None:
    await _spawn(env)
    owners = ("owner-a",)
    async with env.sessions() as db:
        (claim,) = (await RunSyncProxy(db, TeamService).claim_activations(owners, 60.0, 3)).claims
        await db.commit()
    for marker in ("甲", "乙", "丙"):
        await _send(env, "writer", marker * 9_000)
    uow = env.harness().unit_of_work(NullStreamBus())
    fence = _fence(claim.activation_id, claim.owner)

    member_id, activation_id = claim.member_id, claim.activation_id
    first = await uow.write(fence, begin_activation_round, member_id, activation_id, "身份")
    second = await uow.write(fence, begin_activation_round, member_id, activation_id, "身份")

    def markers(start: Any) -> list[str]:
        return [content[-1] for role, content in start.rows if "消息来自" in content]

    assert (markers(first), markers(second)) == (["甲", "乙"], ["丙"])


# ---------- lead 回合的长事务开着时调用团队与任务工具 ----------


def _lead_gateway(env: TeamPg, db: Any, *, uow_factory: Any = None) -> ToolGateway:
    harness = env.harness()
    return ToolGateway.create(
        SessionBinding(db, uow_factory or harness.unit_of_work),
        "lead",
        principal_name="lead",
        policies=harness.tools,
    )


async def test_lead_long_transaction_does_not_block_team_and_task_tools(env) -> None:
    await _spawn(env, "writer")
    task_ids: list[int] = []

    class _TeammateLLM(_ScriptedLLM):
        """writer 收到「去完成周报」后第一次被调用时把 lead 刚建的任务改成完成，其余一律直接答复。"""

        updated = False

        async def stream(self, context: Any, settings: Any) -> AsyncIterator[ModelStreamEvent]:
            self.contexts.append(context)
            texts = [getattr(message, "text", "") for message in context.messages]
            assigned = "'writer'" in texts[0] and any("去完成周报" in text for text in texts)
            if assigned and not self.updated:
                self.updated = True
                call = ToolCall(
                    id="u1",
                    tool_name="TaskUpdate",
                    arguments={"id": task_ids[0], "status": "completed"},
                )
                result = _calls(call)
            else:
                result = _text("好的")
            yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result)

    runtime = env.team_runtime(_TeammateLLM())
    turn_id = await _start_lead_turn(env)
    # 派生时建的待认领激活先跑完；lead 正忙，空闲通知留给回合自己收。
    await env.settle(runtime)

    async with env.sessions() as lead_db:
        # lead 回合的长事务：已写消息、已插 tool_calls（对会话行持 KEY SHARE），直到回合结束才提交。
        store = DatabaseSessionStore(lead_db)
        await store.add_message(
            env.session_id, "assistant", [{"kind": "text", "text": "派活"}], turn_id=turn_id
        )
        await lead_db.run_sync(
            lambda db: ToolService(db).start_call(env.session_id, "TaskCreate", {"subject": "x"})
        )
        gateway = _lead_gateway(env, lead_db)

        async def run(tool: str, arguments: dict[str, Any]) -> Any:
            return await asyncio.wait_for(
                gateway.run(env.session_id, tool, arguments, turn_id=turn_id), UNBLOCKED_SECONDS
            )

        created = await run("TaskCreate", {"subject": "周报"})
        task_ids.append(json.loads(created.text)["id"])
        await run("TaskUpdate", {"id": task_ids[0], "description": "第一次"})
        await run("TaskUpdate", {"id": task_ids[0], "description": "第二次"})
        await run("SendMessage", {"sender": "lead", "recipient": "writer", "content": "去完成周报"})
        await run(
            "TeamSpawn", {"name": "helper", "role": "助手", "prompt": "帮忙", "agent_type": "Explore"}
        )
        # 另起的队友激活改 lead 刚建的任务，lead 的长事务还开着。
        await asyncio.wait_for(env.settle(runtime), LIMIT_SECONDS)
        task = (
            await env.rows("SELECT status, description FROM tasks WHERE id = :t", t=task_ids[0])
        )[0]
        await lead_db.commit()

    assert (task.status, task.description) == ("completed", "第二次")
    activations = await env.rows(
        "SELECT m.name, a.status FROM team_activations a JOIN team_members m ON m.id = a.member_id "
        "WHERE a.session_id = :s ORDER BY a.created_at",
        s=env.session_id,
    )
    assert [(row.name, row.status) for row in activations] == [
        ("writer", "completed"),
        ("writer", "completed"),
        ("helper", "completed"),
    ]
    # lead 长事务里的调用记录随回合提交（过渡期：效果已各自提交，记录还在长事务里，§18 第 5 步）。
    records = await env.rows(
        "SELECT tool_name, status FROM tool_calls WHERE session_id = :s AND agent_id IS NULL "
        "AND status = 'succeeded' ORDER BY id",
        s=env.session_id,
    )
    lead_records = [row.tool_name for row in records][:5]
    assert lead_records == ["TaskCreate", "TaskUpdate", "TaskUpdate", "SendMessage", "TeamSpawn"]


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

