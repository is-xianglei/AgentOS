"""lead 回合执行体走工作单元网关的真实 PostgreSQL 回归（docs/short-transaction-design.md §18 第 6 步）。

- 模型调用与工具执行都不在工作单元里：替身里断言没有正在执行的脚本，且本测试的连接没有打开的事务；
- 回合执行中另一连接对本回合改过的任务行、计划行 FOR UPDATE NOWAIT 成功；Agent 工具的子代理改父回合
  刚改过的任务不阻塞（F2）；
- 同进程、跨进程取消：已落库的消息不重复、在途文本补写一次、tool_use 成对；事件流被删时照样收尾；
- 召回在续跑时幂等：冻结一次、选择器只调一次，续跑读回同一份；
- 同一运行里重复的 tool_use ID 改写成唯一，账本意图不撞键。
数据真实提交、结束物理删除；测试连接设 lock_timeout 3 秒，被挡住即报错。
"""

import asyncio
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy import text, update
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from core.config import settings
from core.events import BlockType
from database import uow as uow_module
from harness.adapters.tools.builtin.echo import EchoTool
from harness.app.ports import (
    ModelEventKind,
    ModelSettings,
    ModelStreamEvent,
    ModelTurnResult,
    ResolvedModel,
)
from harness.domain.messages import AssistantMessage, ToolCall
from harness.domain.prompts.runs import CANCELLED_TOOL_OUTPUT
from harness.domain.tool import ToolContext
from memory.service import MemoryService
from plan.service import PlanService
from runtime import agent as agent_module
from runtime import execution
from session import api as session_api
from session.actions import DatabaseSessionStore
from session.models import SessionTurnRecord
from task.service import TaskService
from tests.fixtures.harness_factory import make_agent_runtime
from tests.fixtures.lead_turns import complete_lead_turn, start_lead_turn
from tests.fixtures.run_sync_session import RunSyncProxy
from tests.fixtures.team_pg import TeamPg, idle_in_transaction, open_transactions, team_pg_env
from workspace.models import WorkspaceMemberRecord

pytestmark = pytest.mark.anyio

# 不该被挡的操作与整个回合的时限。
UNBLOCKED_SECONDS = 2.0
LIMIT_SECONDS = 10.0


@pytest.fixture
async def env(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[TeamPg]:
    """团队搭法的环境，lead 回合真的在后台执行（team_pg 默认只记轮次）；召回与记忆写入默认关闭。
    用户是工作区的正式成员，消息列表接口按真实的读权限校验。"""
    async for value in team_pg_env(monkeypatch):
        monkeypatch.setattr(
            agent_module, "launch_turn_execution", execution.launch_turn_execution
        )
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


class _Hang:
    """一次停在半路的模型调用：先流出一段文本，再等 release（不放行就一直等，直到被取消）。"""

    def __init__(self, text: str) -> None:
        self.text = text
        self.reached = asyncio.Event()
        self.release = asyncio.Event()


class _ScriptedLLM:
    """模型替身：按脚本依次给出终局结果或停在半路；每次调用前执行 before，脚本用完回一段文本。"""

    provider = "anthropic"
    model = "claude-lead"

    def __init__(self, *steps: ModelTurnResult | _Hang, before: Any = None) -> None:
        self._steps = list(steps)
        self._before = before
        self.contexts: list[Any] = []

    async def stream(self, context: Any, settings: Any) -> AsyncIterator[ModelStreamEvent]:
        self.contexts.append(context)
        if self._before is not None:
            await self._before(len(self.contexts), context)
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


def _calls(*calls: ToolCall) -> ModelTurnResult:
    return ModelTurnResult(tool_calls=list(calls), stop_reason="tool_use")


def _text(content: str) -> ModelTurnResult:
    return ModelTurnResult(text=content, stop_reason="end_turn")


def _echo(call_id: str, content: str) -> ToolCall:
    return ToolCall(id=call_id, tool_name="echo", arguments={"text": content})


async def _start(env: TeamPg, llm: Any, *, harness: Any = None) -> uuid.UUID:
    """经准入建 queued 回合（用户消息与轮次一次提交），再由本测试的调度器认领、启动后台执行。"""
    built = harness or env.harness()
    async with env.sessions() as db:
        runtime = make_agent_runtime(
            db,
            user_id=env.user_id,
            workspace_id=env.workspace_id,
            harness=built,
            llm=llm,
        )
        handle = await runtime.start(env.session_id, "写本周周报")
    assert handle.input_id is None
    await env.scheduler.run_once(env.team_runtime(llm, harness=built))
    return handle.turn_id


async def _finished(turn_id: uuid.UUID) -> None:
    """等本进程里这个回合的执行结束（含收尾）。"""
    running = execution._executions.get(turn_id)
    if running is not None and running.task is not None:
        await asyncio.wait_for(
            asyncio.gather(running.task, return_exceptions=True), LIMIT_SECONDS
        )


async def _assert_outside_unit_of_work(env: TeamPg, probe: Any, where: str) -> None:
    """不在工作单元里：没有正在执行的事务脚本，本测试的连接里没有打开的事务（含 idle in transaction）。"""
    assert uow_module._ACTIVE_SCRIPT.get() is None, f"{where}发生在事务脚本里"
    assert await open_transactions(probe, env.app_name) == [], f"{where}时本测试有打开的事务"


async def _messages(env: TeamPg, turn_id: uuid.UUID) -> list[tuple[str, Any]]:
    rows = await env.rows(
        "SELECT role, content FROM session_messages "
        "WHERE turn_id = :t AND is_deleted = false ORDER BY id",
        t=turn_id,
    )
    return [(row.role, row.content) for row in rows]


async def _turn(env: TeamPg, turn_id: uuid.UUID) -> Any:
    rows = await env.rows(
        "SELECT t.status, t.phase, t.attempt, t.end_reason, t.lease_owner, s.status AS session "
        "FROM session_turns t JOIN sessions s ON s.id = t.session_id WHERE t.id = :t",
        t=turn_id,
    )
    return rows[0]


async def _ledger(env: TeamPg, turn_id: uuid.UUID) -> list[Any]:
    return await env.rows(
        "SELECT caller_key, tool_use_id, status, message_id FROM tool_calls "
        "WHERE run_id = :t ORDER BY id",
        t=turn_id,
    )


def _tool_uses(messages: list[tuple[str, Any]]) -> list[str]:
    return [
        block["id"]
        for role, content in messages
        if role == "assistant"
        for block in content
        if block["kind"] == "tool_use"
    ]


def _assert_paired(messages: list[tuple[str, Any]]) -> None:
    """每个 tool_use 恰好有一条结果，且结果都跟在它所在的 assistant 消息之后。"""
    results = [content["tool_use_id"] for role, content in messages if role == "tool"]
    assert sorted(results) == sorted(_tool_uses(messages))


async def _create_task(env: TeamPg, subject: str = "周报") -> int:
    async with env.sessions() as db:
        change = await RunSyncProxy(db, TaskService).create(
            session_id=env.session_id, subject=subject, description="", owner=None, blocked_by=[]
        )
        task_id = change.task.id
        await db.commit()
    return task_id


async def _nowait(env: TeamPg, sql: str, row_id: int) -> Any:
    """另一个连接在自己的事务里 FOR UPDATE NOWAIT：行被别人锁着会立刻报错。"""
    async with env.engine.connect() as conn:
        async with conn.begin():
            return (await conn.execute(text(sql), {"id": row_id})).scalar()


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
    create = ToolCall(id="c1", tool_name="TaskCreate", arguments={"subject": "周报"})
    llm = _ScriptedLLM(_calls(_echo("e1", "你好"), create), _text("写好了"), before=before)

    turn_id = await _start(env, llm)
    await _finished(turn_id)

    assert seen == ["model-1", "tool", "model-2"]
    turn = await _turn(env, turn_id)
    assert (turn.status, turn.end_reason, turn.session) == ("completed", "completed", "idle")
    messages = await _messages(env, turn_id)
    assert [role for role, _ in messages] == ["user", "assistant", "tool", "tool", "assistant"]
    # 两类工具都记在本回合名下：I/O 型意图 → 执行 → 结果，事务型意图、写入与结果一次提交。
    ledger = await _ledger(env, turn_id)
    assert [(row.caller_key, row.tool_use_id, row.status) for row in ledger] == [
        ("lead", "e1", "succeeded"),
        ("lead", "c1", "succeeded"),
    ]
    assert len({row.message_id for row in ledger}) == 1


# ---------- 回合执行中，本回合改过的行不被锁着 ----------


async def test_task_row_changed_by_the_turn_is_not_locked_during_the_turn(env) -> None:
    task_id = await _create_task(env)
    locked: list[int] = []

    async def before(call: int, context: Any) -> None:
        if call == 2:
            sql = "SELECT id FROM tasks WHERE id = :id FOR UPDATE NOWAIT"
            locked.append(await asyncio.wait_for(_nowait(env, sql, task_id), UNBLOCKED_SECONDS))

    update_task = ToolCall(
        id="u1", tool_name="TaskUpdate", arguments={"id": task_id, "description": "回合改过"}
    )
    llm = _ScriptedLLM(_calls(update_task), _text("改好了"), before=before)

    turn_id = await _start(env, llm)
    await _finished(turn_id)

    assert locked == [task_id]
    rows = await env.rows("SELECT description FROM tasks WHERE id = :t", t=task_id)
    assert rows[0].description == "回合改过"
    assert (await _turn(env, turn_id)).status == "completed"


async def _enter_plan_mode(env: TeamPg) -> int:
    """会话进入 Plan Mode：先有一个已完成的回合，计划挂在它名下，返回计划 ID。"""
    async with env.sessions() as db:
        store = DatabaseSessionStore(db)
        turn_id = await start_lead_turn(
            db, env.session_id, env.user_id, env.workspace_id, "先规划", "owner-plan"
        )
        reply = await store.add_message(
            env.session_id,
            "assistant",
            AssistantMessage.from_turn("进入规划。", []).to_content(),
            turn_id=turn_id,
        )
        await complete_lead_turn(db, env.session_id, turn_id, reply.id, "owner-plan")
        plan = await RunSyncProxy(db, PlanService).enter(env.session_id, turn_id)
        plan_id = plan.id
        await db.commit()
    return plan_id


async def test_plan_row_written_by_the_turn_is_not_locked_during_the_turn(env) -> None:
    plan_id = await _enter_plan_mode(env)
    locked: list[int] = []

    async def before(call: int, context: Any) -> None:
        if call == 2:
            sql = "SELECT id FROM session_plans WHERE id = :id FOR UPDATE NOWAIT"
            locked.append(await asyncio.wait_for(_nowait(env, sql, plan_id), UNBLOCKED_SECONDS))

    write = ToolCall(id="p1", tool_name="WritePlan", arguments={"plan": "# 计划\n1. 读代码"})
    llm = _ScriptedLLM(_calls(write), _text("计划写好了"), before=before)

    turn_id = await _start(env, llm)
    await _finished(turn_id)

    assert locked == [plan_id]
    rows = await env.rows("SELECT content, version FROM session_plans WHERE id = :p", p=plan_id)
    assert rows[0].content == "# 计划\n1. 读代码"
    ledger = await _ledger(env, turn_id)
    assert [(row.tool_use_id, row.status) for row in ledger] == [("p1", "succeeded")]


# ---------- F2：Agent 工具的子代理改父回合刚改过的任务 ----------


class _InjectedLauncher:
    """子代理启动器：与组装根的 IsolatedSubAgentLauncher 相同，只是子代理运行器注入模型替身。"""

    def __init__(self, harness: Any, llm: Any) -> None:
        self._harness = harness
        self._llm = llm

    async def run(self, session_id: int, prompt: str, spec: Any, *, bus: Any, **scope: Any) -> str:
        runner = self._harness.subagent_runner(bus=bus, llm=self._llm)
        return await runner.run(session_id, prompt, spec, **scope)


async def test_subagent_updates_task_the_parent_just_changed_without_blocking(env) -> None:
    task_id = await _create_task(env)
    complete = ToolCall(
        id="s1", tool_name="TaskUpdate", arguments={"id": task_id, "status": "completed"}
    )
    sub_llm = _ScriptedLLM(_calls(complete), _text("子代理改完了"))
    harness = env.harness(subagent_launcher=lambda built: _InjectedLauncher(built, sub_llm))
    describe = ToolCall(
        id="u1", tool_name="TaskUpdate", arguments={"id": task_id, "description": "父回合改过"}
    )
    delegate = ToolCall(
        id="a1",
        tool_name="Agent",
        arguments={"agent_type": "general-purpose", "prompt": "把周报任务标成完成"},
    )
    llm = _ScriptedLLM(_calls(describe, delegate), _text("都改好了"))

    turn_id = await _start(env, llm, harness=harness)
    await _finished(turn_id)

    rows = await env.rows("SELECT status, description FROM tasks WHERE id = :t", t=task_id)
    assert (rows[0].status, rows[0].description) == ("completed", "父回合改过")
    assert (await _turn(env, turn_id)).status == "completed"
    ledger = await _ledger(env, turn_id)
    callers = [(row.caller_key.split(":")[0], row.tool_use_id, row.status) for row in ledger]
    # Agent 的意图先于子代理的调用落库；子代理的调用同样记在根运行（父回合）名下。
    assert callers == [
        ("lead", "u1", "succeeded"),
        ("lead", "a1", "succeeded"),
        ("subagent", "s1", "succeeded"),
    ]


# ---------- 取消：已落库的不重复、在途文本补写一次、tool_use 成对 ----------


async def _listed(env: TeamPg, turn_id: uuid.UUID) -> list[Any]:
    """经消息列表接口读本回合的消息（in_flight 按租约现算，stream_offset 是落库水位）。"""
    request = SimpleNamespace(state=SimpleNamespace(request_id="lead-uow"))
    user = SimpleNamespace(id=env.user_id)
    response = await session_api.list_messages(
        env.session_id,
        request,  # type: ignore[arg-type]
        env.harness().detached_uow(),
        user,  # type: ignore[arg-type]
        env.workspace_id,
    )
    return [message for message in response["data"] if message.turn_id == turn_id]


async def _in_flight(env: TeamPg, turn_id: uuid.UUID) -> set[bool]:
    return {message.in_flight for message in await _listed(env, turn_id)}


async def _streamed(env: TeamPg, turn_id: uuid.UUID, content: str) -> None:
    """等在途文本写进事件流（合并缓冲按时间刷出），跨进程取消只能从事件流还原它。"""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + LIMIT_SECONDS
    while content not in repr((await env.store.capture(str(turn_id))).entries):
        assert loop.time() < deadline, "在途文本没有在限时内写进事件流"
        await asyncio.sleep(0.05)


async def _cancel(env: TeamPg, turn_id: uuid.UUID) -> None:
    await execution.cancel_turn(env.harness().request_uow(), env.session_id, turn_id)


async def _run_end(env: TeamPg, turn_id: uuid.UUID) -> list[Any]:
    entries = (await env.store.capture(str(turn_id))).entries
    return [event for _, event in entries if event.get("type") == "run_end"]


async def test_same_process_cancel_writes_in_flight_text_once(env) -> None:
    hang = _Hang("写到一半")
    llm = _ScriptedLLM(_calls(_echo("e1", "第一步")), hang)
    turn_id = await _start(env, llm)
    await asyncio.wait_for(hang.reached.wait(), LIMIT_SECONDS)
    # 执行中：本回合已落库的消息按租约读作在途。
    assert await _in_flight(env, turn_id) == {True}

    await _cancel(env, turn_id)
    await _finished(turn_id)

    messages = await _messages(env, turn_id)
    assert [role for role, _ in messages] == ["user", "assistant", "tool", "assistant"]
    assert messages[3][1] == [{"kind": "text", "text": "写到一半"}]
    _assert_paired(messages)
    turn = await _turn(env, turn_id)
    assert (turn.status, turn.end_reason, turn.session, turn.lease_owner) == (
        "interrupted",
        "user_cancelled",
        "idle",
        None,
    )
    assert await _in_flight(env, turn_id) == {False}
    # 起始用户消息在准入时写（没有事件流），执行中写的消息带落库水位，补写的半截回答没有。
    offsets = [message.stream_offset for message in await _listed(env, turn_id)]
    assert offsets[0] is None and offsets[3] is None
    assert offsets[1] is not None and offsets[2] is not None and offsets[1] <= offsets[2]
    assert len(await _run_end(env, turn_id)) == 1


async def _cancel_elsewhere(env: TeamPg, turn_id: uuid.UUID, release: asyncio.Event) -> None:
    """跨进程取消：本进程把执行当作别的进程的（不在注册表里），取消方加锁、从事件流还原在途内容并收尾；
    之后放行原执行，它在下一次写时发现租约已被清除，不再写入。"""
    running = execution._executions.pop(turn_id)
    try:
        await _cancel(env, turn_id)
    finally:
        release.set()
        assert running.task is not None
        await asyncio.wait_for(
            asyncio.gather(running.task, return_exceptions=True), LIMIT_SECONDS
        )


async def test_cross_process_cancel_restores_in_flight_text_from_the_stream(env) -> None:
    hang = _Hang("写到一半")
    llm = _ScriptedLLM(_calls(_echo("e1", "第一步")), hang)
    turn_id = await _start(env, llm)
    await asyncio.wait_for(hang.reached.wait(), LIMIT_SECONDS)
    await _streamed(env, turn_id, "写到一半")

    await _cancel_elsewhere(env, turn_id, hang.release)

    messages = await _messages(env, turn_id)
    # 事件流里第一轮的块都不大于落库水位，只补写第二轮的在途文本；原执行被隔离，没有再写最终答复。
    assert [role for role, _ in messages] == ["user", "assistant", "tool", "assistant"]
    assert messages[3][1] == [{"kind": "text", "text": "写到一半"}]
    _assert_paired(messages)
    turn = await _turn(env, turn_id)
    assert (turn.status, turn.end_reason, turn.session) == ("interrupted", "user_cancelled", "idle")
    assert len(await _run_end(env, turn_id)) == 1


async def test_cross_process_cancel_during_a_tool_pairs_the_tool_use(
    env, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered, release = asyncio.Event(), asyncio.Event()
    original = EchoTool.run

    async def blocking_run(self: EchoTool, args: Any, ctx: ToolContext) -> str:
        entered.set()
        await release.wait()
        return await original(self, args, ctx)

    monkeypatch.setattr(EchoTool, "run", blocking_run)
    turn_id = await _start(env, _ScriptedLLM(_calls(_echo("e1", "卡住")), _text("不会走到")))
    await asyncio.wait_for(entered.wait(), LIMIT_SECONDS)

    await _cancel_elsewhere(env, turn_id, release)

    messages = await _messages(env, turn_id)
    assert [role for role, _ in messages] == ["user", "assistant", "tool"]
    assert messages[2][1]["output"] == CANCELLED_TOOL_OUTPUT
    _assert_paired(messages)
    # 取消把执行中的记录收成 unknown；被隔离的执行随后拿到的结果按 CAS 落空，不改写它。
    ledger = await _ledger(env, turn_id)
    assert [(row.tool_use_id, row.status) for row in ledger] == [("e1", "unknown")]


async def test_cancel_still_finishes_when_the_event_stream_is_gone(env) -> None:
    hang = _Hang("写到一半")
    llm = _ScriptedLLM(_calls(_echo("e1", "第一步")), hang)
    turn_id = await _start(env, llm)
    await asyncio.wait_for(hang.reached.wait(), LIMIT_SECONDS)
    # 事件流被删（过期、驱逐）：在途内容还原不出来，只记日志，照样收尾。
    env.store._logs.pop(str(turn_id), None)

    await _cancel_elsewhere(env, turn_id, hang.release)

    messages = await _messages(env, turn_id)
    assert [role for role, _ in messages] == ["user", "assistant", "tool"]
    _assert_paired(messages)
    turn = await _turn(env, turn_id)
    assert (turn.status, turn.session, turn.lease_owner) == ("interrupted", "idle", None)
    assert len(await _run_end(env, turn_id)) == 1


# ---------- 召回在续跑时幂等 ----------


class _Selector:
    """召回选择器替身：选中给定的 Memory，并记下被调用的次数。"""

    provider = "anthropic"
    model = "claude-selector"

    def __init__(self, memory_id: int) -> None:
        self.memory_id = memory_id
        self.calls = 0

    async def complete_structured(self, context: Any, settings: ModelSettings) -> Any:
        self.calls += 1
        output = context.require_output_type()
        return output.model_validate({"selected_memory_ids": [self.memory_id]})


class _SelectorModels:
    """模型解析替身：召回的选择器端点交回替身客户端（lead 与子代理的模型都已注入，不经它）。"""

    def __init__(self, selector: _Selector) -> None:
        self._selector = selector

    async def resolve(self, workspace_id: int, user_id: int, scenario: str, **kwargs: Any) -> Any:
        assert scenario == "memory_selector"
        client: Any = self._selector
        return ResolvedModel(client=client, settings=ModelSettings(model_id="claude-selector"))


async def _seed_memory(env: TeamPg) -> int:
    async with env.sessions() as db:
        detail = await RunSyncProxy(db, MemoryService).create_memory(
            env.workspace_id,
            env.user_id,
            memory_key="weekly-format",
            memory_type="feedback",
            name="周报格式",
            description="周报分进展、风险、计划三段",
            body="周报按进展、风险、计划三段写。",
        )
        memory_id = detail.item.id
        await db.commit()
    return memory_id


async def test_recall_is_frozen_once_and_read_back_when_the_turn_resumes(
    env, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "memory_recall_rollout_percent", 100)
    selector = _Selector(await _seed_memory(env))
    harness = env.harness(models=lambda read: _SelectorModels(selector))
    hang = _Hang("写到一半")
    first = _ScriptedLLM(hang)
    turn_id = await _start(env, first, harness=harness)
    await asyncio.wait_for(hang.reached.wait(), LIMIT_SECONDS)

    # 模拟进程崩溃：执行被隔离（不再写任何东西），租约到期，由调度器认领续跑。
    execution._lose_lease(execution._executions[turn_id])
    await _finished(turn_id)
    async with env.sessions() as db:
        await db.execute(
            update(SessionTurnRecord)
            .where(SessionTurnRecord.id == turn_id)
            .values(lease_expires_at=datetime.now(UTC) - timedelta(minutes=5))
        )
        await db.commit()
    second = _ScriptedLLM(_text("周报写好了"))
    await env.settle(env.team_runtime(second, harness=harness))

    turn = await _turn(env, turn_id)
    assert (turn.status, turn.attempt, turn.session) == ("completed", 2, "idle")
    # 冻结一次、选择器只调一次；续跑读回同一份，发给模型的正文与目录与第一次相同。
    assert selector.calls == 1
    frozen = await env.rows("SELECT id FROM turn_memory_contexts WHERE turn_id = :t", t=turn_id)
    assert len(frozen) == 1
    first_request, resumed_request = first.contexts[0], second.contexts[0]
    assert resumed_request.instruction == first_request.instruction
    assert resumed_request.messages[-1].text == first_request.messages[-1].text
    assert "周报按进展、风险、计划三段写。" in resumed_request.messages[-1].text
    entries = (await env.store.capture(str(turn_id))).entries
    resumed = [event for _, event in entries if event.get("type") == "run_resumed"]
    assert [event["attempt"] for event in resumed] == [2]


# ---------- 同一运行里重复的 tool_use ID ----------


async def test_repeated_tool_use_ids_are_rewritten_and_intents_do_not_collide(env) -> None:
    """网关每轮都从 call_0 编号：同一条消息里、跨轮次重复的 ID 入史前改写成唯一，账本各记一条。"""
    llm = _ScriptedLLM(
        _calls(_echo("call_0", "一"), _echo("call_0", "二")),
        _calls(_echo("call_0", "三")),
        _text("三步都做完了"),
    )

    turn_id = await _start(env, llm)
    await _finished(turn_id)

    assert (await _turn(env, turn_id)).status == "completed"
    messages = await _messages(env, turn_id)
    ids = _tool_uses(messages)
    assert len(ids) == len(set(ids)) == 3
    assert ids[0] == "call_0"
    _assert_paired(messages)
    outputs = {
        content["tool_use_id"]: content["output"] for role, content in messages if role == "tool"
    }
    assert [outputs[call_id] for call_id in ids] == ["一", "二", "三"]
    ledger = await _ledger(env, turn_id)
    assert [(row.tool_use_id, row.status) for row in ledger] == [
        (call_id, "succeeded") for call_id in ids
    ]
    # 第二轮请求里模型看到的是改写后的 ID，与落库的一致。
    second_request = llm.contexts[1]
    assert [call.id for call in second_request.messages[1].tool_calls] == ids[:2]


async def test_cancel_holds_no_transaction_while_waiting_for_the_holder(
    env, probe, monkeypatch: pytest.MonkeyPatch
) -> None:
    """轮次取消经网关：读执行状态是一次读，等本地持有者收尾期间请求不持有事务（以前用请求会话，等待前要显式提交只读
    事务）；收尾由持有者自己的短事务完成。"""
    hang = _Hang("写到一半")
    turn_id = await _start(env, _ScriptedLLM(hang))
    await asyncio.wait_for(hang.reached.wait(), LIMIT_SECONDS)
    seen: list[Any] = []
    original = execution._request_stop

    def _stop_and_probe(running: Any, reason: str) -> None:
        # 采样在发出停止之前：此刻请求已读完执行状态、正要等持有者收尾，持有者的收尾事务还没开始。
        seen.append(asyncio.ensure_future(idle_in_transaction(probe, env.app_name)))
        original(running, reason)

    monkeypatch.setattr(execution, "_request_stop", _stop_and_probe)
    await _cancel(env, turn_id)
    await _finished(turn_id)

    assert [await item for item in seen] == [0]
    turn = await _turn(env, turn_id)
    assert (turn.status, turn.end_reason) == ("interrupted", "user_cancelled")
    assert await open_transactions(probe, env.app_name) == []
