"""子代理与 Workflow 的真实 PostgreSQL 回归（docs/short-transaction-design.md §13.1、§7.2、§18 第 9 步）。

team_pg 搭法（真实提交、结束物理删除、测试连接带与生产同源的 lock_timeout），回合由本测试的调度器认领后真实执行，
模型都是替身：
- 子运行沿用根运行的围栏：根运行失租后子运行的下一次写抛 LeaseLostError、写不进去；子代理被取消后运行记录
  interrupted；
- Agent 工具续跑时按子运行记录对账：已成功取回报告、没有 safe 以外的已执行效果重新执行、有则需要人工处理；
- 并发闸门先于建运行记录：排队的子代理不建记录、不占连接（F4）；Workflow 顺序成员结束后回合没有未提交的写入（F5）；
- Workflow 回合在成员之间、成员执行中各杀一次：续跑后已完成的成员不重跑，最终结果正确；并行成员执行中途杀掉，
  事件流按 run_resumed 的协议折叠之后与库里一致（没结束的成员的半截被丢弃）；
- 运行记录落子运行显示名 agent_name：委派与成员为 agents.name 原文（不带前缀、不截断），内置子代理为 agent_type 值。
"""

import asyncio
import uuid
from collections.abc import AsyncIterator, Callable
from datetime import timedelta
from typing import Any

import pytest
from sqlalchemy import func, update

from agent.models import AgentRecord
from core.config import settings
from core.errors import LeaseLostError
from core.events import BlockType, subagent_run_key
from core.run_state import TurnState, fold_all
from database import uow as uow_module
from harness.adapters.tools.builtin.agent import AgentTool
from harness.app.ports import ModelEventKind, ModelStreamEvent, ModelTurnResult
from harness.bootstrap import Harness
from harness.domain.messages import ToolCall
from runtime import execution
from runtime import subagent as subagent_module
from runtime.subagent import SubAgentRunner
from runtime.team import TeamRuntime
from session.models import SessionRecord, SessionTurnRecord
from team.service import list_subagent_runs
from tests.fixtures.harness_factory import make_agent_runtime, make_workflow_runtime
from tests.fixtures.pg_engine import pg_engine
from tests.fixtures.scoped_tools import FakeScopedSource, FakeScopedTool
from tests.fixtures.team_pg import TeamPg, open_transactions
from tests.test_input_queue_pg import LIMIT_SECONDS, _kill
from tests.test_input_queue_pg import env  # noqa: F401  夹具：lead 回合真实执行
from workflow.models import WorkflowAgentRecord, WorkflowRecord

pytestmark = pytest.mark.anyio

# 只用于 Workflow 汇总、不该被调用的子代理等「不许发生」的模型调用。
_FORBIDDEN = "不应调用模型"


class _Gate:
    """一次停在半路的模型调用：先流出一段文本、置 reached，等 release 之后给出 then（不放行就一直等）。"""

    def __init__(self, then: ModelTurnResult | None = None) -> None:
        self.then = then or ModelTurnResult(text="想好了", stop_reason="end_turn")
        self.reached = asyncio.Event()
        self.release = asyncio.Event()


class _Spoken:
    """完整流出一段文本再给出结果的模型调用：作答会作为内容块出现在事件流里。"""

    def __init__(self, text: str) -> None:
        self.text = text


class _LLM:
    """模型替身：按脚本依次给出结果或停在半路，记下每次请求；脚本用完时回 fallback（None 表示不许再被调用）。"""

    provider = "anthropic"
    model = "claude-subrun"

    def __init__(
        self, *steps: ModelTurnResult | _Gate | _Spoken, fallback: str | None = "处理完了"
    ) -> None:
        self._steps = list(steps)
        self._fallback = fallback
        self.contexts: list[Any] = []

    async def stream(self, context: Any, settings: Any) -> AsyncIterator[ModelStreamEvent]:
        self.contexts.append(context)
        if self._steps:
            step = self._steps.pop(0)
        elif self._fallback is None:
            raise AssertionError(_FORBIDDEN)
        else:
            step = ModelTurnResult(text=self._fallback, stop_reason="end_turn")
        if isinstance(step, _Gate):
            yield ModelStreamEvent(
                ModelEventKind.BLOCK_START, block_ref=0, block_type=BlockType.TEXT
            )
            yield ModelStreamEvent(ModelEventKind.TEXT_DELTA, block_ref=0, text="……")
            step.reached.set()
            await step.release.wait()
            yield ModelStreamEvent(ModelEventKind.BLOCK_STOP, block_ref=0)
            step = step.then
        elif isinstance(step, _Spoken):
            yield ModelStreamEvent(
                ModelEventKind.BLOCK_START, block_ref=0, block_type=BlockType.TEXT
            )
            yield ModelStreamEvent(ModelEventKind.TEXT_DELTA, block_ref=0, text=step.text)
            yield ModelStreamEvent(ModelEventKind.BLOCK_STOP, block_ref=0)
            step = _text(step.text)
        yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=step)


def _calls(*calls: ToolCall) -> ModelTurnResult:
    return ModelTurnResult(tool_calls=list(calls), stop_reason="tool_use")


def _text(content: str) -> ModelTurnResult:
    return ModelTurnResult(text=content, stop_reason="end_turn")


def _agent(call_id: str = "a1") -> ToolCall:
    return ToolCall(
        id=call_id, tool_name="Agent", arguments={"agent_type": "general-purpose", "prompt": "去查"}
    )


class _Launcher:
    """子代理启动器：与组装根的 IsolatedSubAgentLauncher 相同（不开会话），只是运行器注入子代理的模型替身。"""

    def __init__(self, harness: Harness, llm: Any) -> None:
        self._harness = harness
        self._llm = llm

    async def run(self, session_id: int, prompt: str, spec: Any, *, bus: Any, **scope: Any) -> str:
        runner = self._harness.subagent_runner(bus=bus, llm=self._llm)
        return await runner.run(session_id, prompt, spec, **scope)


def _lead_harness(env: TeamPg, sub_llm: Any, **overrides: Any) -> Harness:
    return env.harness(subagent_launcher=lambda built: _Launcher(built, sub_llm), **overrides)


async def _start_lead(env: TeamPg, lead_llm: Any, harness: Harness) -> uuid.UUID:
    """准入建 queued 回合，再由本测试的调度器认领、启动后台执行（不等它结束）。"""
    runtime = make_agent_runtime(
        user_id=env.user_id, workspace_id=env.workspace_id, harness=harness, llm=lead_llm
    )
    handle = await runtime.start(env.session_id, "派个子代理去查")
    await env.scheduler.run_once(env.team_runtime(lead_llm, harness=harness))
    return handle.turn_id


async def _finished(turn_id: uuid.UUID) -> None:
    """等本进程里这个回合的执行结束（含收尾）。"""
    running = execution._executions.get(turn_id)
    if running is not None and running.task is not None:
        await asyncio.wait_for(
            asyncio.gather(running.task, return_exceptions=True), LIMIT_SECONDS
        )


async def _turn(env: TeamPg, turn_id: uuid.UUID) -> Any:
    (row,) = await env.rows(
        "SELECT status, end_reason, phase, attempt FROM session_turns WHERE id = :t", t=turn_id
    )
    return row


async def _runs(env: TeamPg, turn_id: uuid.UUID) -> list[Any]:
    return await env.rows(
        "SELECT id, caller_key, tool_use_id, status, report FROM subagent_runs "
        "WHERE run_id = :t ORDER BY id",
        t=turn_id,
    )


async def _ledger(env: TeamPg, turn_id: uuid.UUID) -> list[Any]:
    return await env.rows(
        "SELECT caller_key, tool_use_id, status, attempt, replay FROM tool_calls "
        "WHERE run_id = :t ORDER BY id",
        t=turn_id,
    )


async def _tool_result(env: TeamPg, turn_id: uuid.UUID, tool_use_id: str) -> Any:
    """本回合里这个调用的结果行（中立形状）。"""
    rows = await env.rows(
        "SELECT content FROM session_messages WHERE turn_id = :t AND role = 'tool' ORDER BY id",
        t=turn_id,
    )
    (content,) = [row.content for row in rows if row.content["tool_use_id"] == tool_use_id]
    return content


async def _expire(env: TeamPg, turn_id: uuid.UUID) -> None:
    """让租约过期（持有者不变）：之后带这个持有者围栏的写都会失租。"""
    async with env.sessions() as db:
        await db.execute(
            update(SessionTurnRecord)
            .where(SessionTurnRecord.id == turn_id)
            .values(lease_expires_at=func.clock_timestamp() - timedelta(seconds=1))
        )
        await db.commit()


@pytest.fixture
async def probe(env: TeamPg) -> AsyncIterator[Any]:  # noqa: F811
    """另一个 application_name 的引擎，用来查本测试连接的 pg_stat_activity，自身不计入。"""
    engine = pg_engine(application_name=f"{env.app_name}-probe")
    try:
        yield engine
    finally:
        await engine.dispose()


# ---------- 子运行沿用根运行的围栏 ----------


async def test_subagent_next_write_raises_lease_lost_after_root_loses_lease(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """子代理模型调用期间根运行的租约过期：子运行的下一次写（工具意图）在根运行的围栏上失败，抛 LeaseLostError、
    没写进去；网关随即让事件出口失租、停止本次执行（子代理收到的是取消）。Agent 工具不记结果（意图保持执行中，
    留给接手者对账），子运行记录保持 running。"""
    # 心跳间隔是租约的 1/3：调长租约，让心跳不在用例期间把过期的租约续回来。
    monkeypatch.setattr(settings, "run_lease_seconds", 600)
    gate = _Gate(then=_calls(ToolCall(id="e1", tool_name="echo", arguments={"text": "北京"})))
    sub_llm = _LLM(gate)
    failed_writes: list[tuple[str, type[BaseException]]] = []
    stopped: list[type[BaseException]] = []
    write, run = uow_module.SqlUnitOfWork._write, SubAgentRunner.run

    async def _write(self: Any, name: str, *rest: Any) -> Any:
        try:
            return await write(self, name, *rest)
        except BaseException as exc:
            failed_writes.append((name, type(exc)))
            raise

    async def _run(self: SubAgentRunner, *args: Any, **kwargs: Any) -> str:
        try:
            return await run(self, *args, **kwargs)
        except BaseException as exc:
            stopped.append(type(exc))
            raise

    monkeypatch.setattr(uow_module.SqlUnitOfWork, "_write", _write)
    monkeypatch.setattr(SubAgentRunner, "run", _run)
    turn_id = await _start_lead(env, _LLM(_calls(_agent())), _lead_harness(env, sub_llm))
    await asyncio.wait_for(gate.reached.wait(), LIMIT_SECONDS)

    await _expire(env, turn_id)
    gate.release.set()
    await _finished(turn_id)

    assert failed_writes == [("runtime.scripts.calls.start_call", LeaseLostError)]
    assert len(stopped) == 1 and issubclass(stopped[0], LeaseLostError | asyncio.CancelledError)
    ((run,),) = [await _runs(env, turn_id)]
    assert (run.caller_key, run.tool_use_id, run.status) == ("lead", "a1", "running")
    ledger = await _ledger(env, turn_id)
    # 子代理的 echo 意图没写进去；Agent 的意图还在执行中（没被记成失败的迟到结果）。
    assert [(row.caller_key, row.tool_use_id, row.status) for row in ledger] == [
        ("lead", "a1", "running")
    ]


async def test_cancelled_subagent_run_is_interrupted(env) -> None:  # noqa: F811
    """子代理执行中用户取消回合：根运行的终态脚本把其下 running 的子运行改 interrupted，Agent 的意图改 unknown。"""
    gate = _Gate()
    turn_id = await _start_lead(env, _LLM(_calls(_agent())), _lead_harness(env, _LLM(gate)))
    await asyncio.wait_for(gate.reached.wait(), LIMIT_SECONDS)

    # 请求不持有会话：运行时经装配的请求网关（测试引擎）读写。
    harness = env.harness()
    service = harness.agent_service(
        harness.request_uow(), user_id=env.user_id, workspace_id=env.workspace_id
    )
    await service.cancel_turn(env.session_id, turn_id)

    assert (await _turn(env, turn_id)).status == "interrupted"
    assert [(row.tool_use_id, row.status) for row in await _runs(env, turn_id)] == [
        ("a1", "interrupted")
    ]
    assert [(row.tool_use_id, row.status) for row in await _ledger(env, turn_id)] == [
        ("a1", "unknown")
    ]


# ---------- Agent 工具续跑时按子运行记录对账（§7.2 Agent 行） ----------


def _hang_after_agent(monkeypatch: pytest.MonkeyPatch) -> asyncio.Event:
    """Agent 工具第一次执行完（子运行已成功、报告已落库）就停住：之后杀掉执行，账本的结果来不及写。"""
    reached = asyncio.Event()
    original = AgentTool.run
    calls: list[int] = []

    async def _run(self: AgentTool, args: Any, ctx: Any) -> str:
        output = await original(self, args, ctx)
        calls.append(1)
        if len(calls) == 1:
            reached.set()
            await asyncio.Event().wait()
        return output

    monkeypatch.setattr(AgentTool, "run", _run)
    return reached


async def _resume(env: TeamPg, lead_llm: Any, sub_llm: Any, **overrides: Any) -> None:
    """接手：调度器认领租约过期的回合并续跑，直到本测试的执行全部结束。"""
    harness = _lead_harness(env, sub_llm, **overrides)
    await env.settle(env.team_runtime(lead_llm, harness=harness), seconds=LIMIT_SECONDS)


async def test_agent_reconcile_applied_takes_back_recorded_report(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """子运行已成功、Agent 的结果来不及写就失联：接手者对账取回已落库的报告补结果，不再启动子代理。"""
    reached = _hang_after_agent(monkeypatch)
    turn_id = await _start_lead(
        env, _LLM(_calls(_agent())), _lead_harness(env, _LLM(_text("子代理查到了")))
    )
    await asyncio.wait_for(reached.wait(), LIMIT_SECONDS)
    await _kill(env, turn_id)
    assert [row.status for row in await _ledger(env, turn_id)] == ["running"]

    second_sub = _LLM(fallback=None)
    await _resume(env, _LLM(_text("收到报告")), second_sub)

    assert second_sub.contexts == []
    assert (await _turn(env, turn_id)).status == "completed"
    assert [(row.tool_use_id, row.status) for row in await _runs(env, turn_id)] == [
        ("a1", "succeeded")
    ]
    ((agent,),) = [await _ledger(env, turn_id)]
    assert (agent.status, agent.attempt, agent.replay) == ("succeeded", 1, "reconcile")
    result = await _tool_result(env, turn_id, "a1")
    assert '"report": "子代理查到了"' in result["output"] and result["is_error"] is False


async def test_agent_reconcile_not_applied_reexecutes_subagent(env) -> None:  # noqa: F811
    """子代理执行中失联、账本里没有 safe 以外的已执行效果：接手者重新执行 Agent，上一次的子运行改 interrupted。"""
    gate = _Gate()
    turn_id = await _start_lead(env, _LLM(_calls(_agent())), _lead_harness(env, _LLM(gate)))
    await asyncio.wait_for(gate.reached.wait(), LIMIT_SECONDS)
    await _kill(env, turn_id)

    second_sub = _LLM(_text("第二次查到了"))
    await _resume(env, _LLM(_text("收到报告")), second_sub)

    assert len(second_sub.contexts) == 1
    assert (await _turn(env, turn_id)).status == "completed"
    assert [(row.tool_use_id, row.status) for row in await _runs(env, turn_id)] == [
        ("a1", "interrupted"),
        ("a1", "succeeded"),
    ]
    ((agent,),) = [await _ledger(env, turn_id)]
    assert (agent.status, agent.attempt) == ("succeeded", 2)
    assert '"report": "第二次查到了"' in (await _tool_result(env, turn_id, "a1"))["output"]


async def test_agent_reconcile_unknown_when_subagent_ran_unsafe_tool(env) -> None:  # noqa: F811
    """子代理已执行过不可重放（never）的工具后失联：判断不了，回合转需要人工处理，不重新执行子代理。"""
    tool = FakeScopedTool("mcp__fake__write")
    gate = _Gate()
    call = ToolCall(id="s1", tool_name=tool.name, arguments={"query": "写一条"})
    sources = {"scoped_tools": (FakeScopedSource(tool),)}
    turn_id = await _start_lead(
        env, _LLM(_calls(_agent())), _lead_harness(env, _LLM(_calls(call), gate), **sources)
    )
    await asyncio.wait_for(gate.reached.wait(), LIMIT_SECONDS)
    await _kill(env, turn_id)

    second_sub = _LLM(fallback=None)
    await _resume(env, _LLM(fallback=None), second_sub, **sources)

    assert len(tool.calls) == 1 and second_sub.contexts == []
    turn = await _turn(env, turn_id)
    assert (turn.status, turn.end_reason) == ("needs_attention", "needs_attention")
    assert [row.status for row in await _runs(env, turn_id)] == ["interrupted"]
    ledger = {row.tool_use_id: row for row in await _ledger(env, turn_id)}
    assert (ledger["a1"].status, ledger["s1"].status, ledger["s1"].replay) == (
        "unknown",
        "succeeded",
        "never",
    )


# ---------- Workflow：成员各走自己的写，编排逐步落库、可续跑（§13.1） ----------


class _Members:
    """Workflow 成员的模型替身：按系统提示里的人格（「你是<名字>」）认出成员，各按自己的脚本作答；
    before 在每次调用前执行（收成员名与本成员第几次调用）。"""

    provider = "anthropic"
    model = "claude-member"

    def __init__(self, before: Callable[[str, int], Any] | None = None, **scripts: Any) -> None:
        self._scripts = {name: list(steps) for name, steps in scripts.items()}
        self._before = before
        self.calls: dict[str, int] = {name: 0 for name in scripts}
        # 每个成员每次调用收到的任务（第一条 user 消息）。
        self.prompts: dict[str, list[str]] = {name: [] for name in scripts}

    async def stream(self, context: Any, settings: Any) -> AsyncIterator[ModelStreamEvent]:
        (name,) = [name for name in self._scripts if f"你是{name}" in str(context.instruction)]
        self.calls[name] += 1
        self.prompts[name].append(context.messages[0].text)
        if self._before is not None:
            await self._before(name, self.calls[name])
        steps = self._scripts[name]
        step = steps.pop(0) if steps else _text(f"{name}的结论")
        async for event in _LLM(step).stream(context, settings):
            yield event


async def _workflow(env: TeamPg, mode: str, *names: str) -> int:
    """建成员 Agent 与 Workflow，会话锁定它；返回 Workflow ID。"""
    async with env.sessions() as db:
        agents = [
            AgentRecord(
                workspace_id=env.workspace_id,
                name=name,
                system_prompt=f"你是{name}",
                is_enabled=True,
                created_by_user_id=env.user_id,
            )
            for name in names
        ]
        db.add_all(agents)
        await db.flush()
        workflow = WorkflowRecord(
            workspace_id=env.workspace_id,
            name=f"流程-{uuid.uuid4().hex[:8]}",
            mode=mode,
            is_enabled=True,
            created_by_user_id=env.user_id,
        )
        db.add(workflow)
        await db.flush()
        for order, agent in enumerate(agents):
            db.add(
                WorkflowAgentRecord(workflow_id=workflow.id, agent_id=agent.id, sort_order=order)
            )
        await db.execute(
            update(SessionRecord)
            .where(SessionRecord.id == env.session_id)
            .values(workflow_id=workflow.id)
        )
        await db.commit()
        return workflow.id


def _workflow_runtime(env: TeamPg, merge_llm: Any) -> TeamRuntime:
    """调度器启动回合用的团队运行时：Workflow 会话交给 Workflow 运行时（汇总、路由用 merge_llm）。"""
    built = env.harness()

    def workflow(user_id: int, workspace_id: int) -> Any:
        return make_workflow_runtime(
            user_id=user_id, workspace_id=workspace_id, harness=built, llm=merge_llm
        )

    def lead(user_id: int, workspace_id: int) -> Any:
        raise AssertionError("本组用例只有 Workflow 会话")

    return TeamRuntime(
        uow=built.detached_uow(),
        runners=lambda *, bus: built.subagent_runner(bus=bus),
        teammates=built.teammate_runner,
        lead=lead,
        workflow=workflow,
        leases=built.activation_leases(),
    )


def _inject_members(monkeypatch: pytest.MonkeyPatch, members: _Members) -> None:
    """成员子代理的运行器经组装根装配（不开会话），只把模型换成成员替身。"""
    original = Harness.subagent_runner

    def _runner(self: Harness, *, bus: Any, llm: Any = None, **overrides: Any) -> SubAgentRunner:
        return original(self, bus=bus, llm=llm or members, **overrides)

    monkeypatch.setattr(Harness, "subagent_runner", _runner)


async def _start_workflow(env: TeamPg, workflow_id: int, merge_llm: Any) -> uuid.UUID:
    """发消息准入建 queued 回合，再由本测试的调度器认领、启动后台编排（不等它结束）。"""
    runtime = make_workflow_runtime(
        user_id=env.user_id,
        workspace_id=env.workspace_id,
        harness=env.harness(),
        llm=merge_llm,
    )
    handle = await runtime.start(env.session_id, "评估这个方案", workflow_id=workflow_id)
    await env.scheduler.run_once(_workflow_runtime(env, merge_llm))
    return handle.turn_id


async def _final_text(env: TeamPg, turn_id: uuid.UUID) -> str:
    rows = await env.rows(
        "SELECT m.content FROM session_turns t JOIN session_messages m "
        "ON m.id = t.completed_message_id WHERE t.id = :t",
        t=turn_id,
    )
    return rows[0].content[0]["text"]


def _member_runs(runs: list[Any]) -> list[tuple[str, str]]:
    return [(row.tool_use_id, row.status) for row in runs]


async def test_open_subagent_run_persists_agent_name_pg(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """运行记录的 agent_name：lead 回合里内置子代理落 agent_type 值、委派落 agents.name 原文；Workflow 成员同样落
    Agent 名原文。名字取满 128 字：运行标识带前缀并截断到 120，显示名不截断。列表脚本按新列交回，
    sub_run_id、parent_id、turn_id 与父调用键一致。"""
    delegate_name, member_name = "委" * 128, "流" * 128
    async with env.sessions() as db:
        delegate = AgentRecord(
            workspace_id=env.workspace_id,
            name=delegate_name,
            system_prompt="你是被委派的Agent",
            is_enabled=True,
            created_by_user_id=env.user_id,
        )
        db.add(delegate)
        await db.commit()
        delegate_id = delegate.id
    lead_llm = _LLM(
        _calls(
            _agent("a1"),
            ToolCall(
                id="d1", tool_name="Agent", arguments={"agent_id": delegate_id, "prompt": "审一下"}
            ),
        )
    )
    lead_turn = await _start_lead(env, lead_llm, _lead_harness(env, _LLM()))
    await _finished(lead_turn)
    assert (await _turn(env, lead_turn)).status == "completed"

    # 成员的运行器经组装根装配，只把模型换成成员替身（lead 的启动器自带子代理模型，不受影响）。
    _inject_members(monkeypatch, _Members(**{member_name: [_text("成员的结论")]}))
    workflow_id = await _workflow(env, "sequential", member_name)
    workflow_turn = await _start_workflow(env, workflow_id, _LLM(fallback=None))
    await _finished(workflow_turn)
    assert (await _turn(env, workflow_turn)).status == "completed"
    (member_id,) = await _agent_ids(env, member_name)

    rows = await env.rows(
        "SELECT run_id, tool_use_id, member_name, agent_id, agent_name FROM subagent_runs "
        "WHERE session_id = :s ORDER BY id",
        s=env.session_id,
    )
    member_key = f"member:{member_id}"
    assert sorted(
        (row.run_id, row.tool_use_id, row.member_name, row.agent_id, row.agent_name) for row in rows
    ) == sorted(
        [
            (lead_turn, "a1", "general-purpose", None, "general-purpose"),
            (lead_turn, "d1", f"delegate-{delegate_name}"[:120], delegate_id, delegate_name),
            (workflow_turn, member_key, f"wf-{member_name}"[:120], member_id, member_name),
        ]
    )

    gateway = env.harness().detached_uow()
    responses = await gateway.read(
        list_subagent_runs, env.session_id, env.user_id, env.workspace_id
    )
    assert all(item.sub_run_id == subagent_run_key(item.id) for item in responses)
    assert sorted((item.turn_id, item.parent_id, item.agent_name) for item in responses) == sorted(
        [
            (lead_turn, "a1", "general-purpose"),
            (lead_turn, "d1", delegate_name),
            (workflow_turn, member_key, member_name),
        ]
    )


async def test_queued_subagent_holds_no_connection_and_no_record(
    env, probe, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """F4：并发闸门只有 1 个名额，并行成员甲执行中、乙在闸门前排队：乙还没建运行记录，本测试的连接里没有
    打开的事务；甲放行后乙接着执行，汇总完成。"""
    gate = asyncio.Semaphore(1)
    monkeypatch.setattr(subagent_module, "_concurrency_gate", gate)
    hang = _Gate()
    members = _Members(甲=[hang], 乙=[_text("乙的结论")])
    _inject_members(monkeypatch, members)
    workflow_id = await _workflow(env, "parallel", "甲", "乙")
    merge = _LLM(_text("两位成员的汇总"))
    turn_id = await _start_workflow(env, workflow_id, merge)
    await asyncio.wait_for(hang.reached.wait(), LIMIT_SECONDS)
    deadline = asyncio.get_running_loop().time() + LIMIT_SECONDS
    while not gate._waiters:  # 乙走到闸门前排队
        assert asyncio.get_running_loop().time() < deadline, "乙没有在闸门前排队"
        await asyncio.sleep(0.02)

    queued_runs = await _runs(env, turn_id)
    open_now = await open_transactions(probe, env.app_name)
    hang.release.set()
    await _finished(turn_id)

    assert [row.status for row in queued_runs] == ["running"]
    assert open_now == []
    assert members.calls == {"甲": 1, "乙": 1}
    assert sorted(_member_runs(await _runs(env, turn_id))) == sorted(
        (f"member:{agent_id}", "succeeded") for agent_id in await _agent_ids(env, "甲", "乙")
    )
    assert (await _turn(env, turn_id)).status == "completed"
    assert await _final_text(env, turn_id) == "两位成员的汇总"


async def _agent_ids(env: TeamPg, *names: str) -> list[int]:
    rows = await env.rows(
        "SELECT id, name FROM agents WHERE workspace_id = :w", w=env.workspace_id
    )
    by_name = {row.name: row.id for row in rows}
    return [by_name[name] for name in names]


async def test_sequential_member_leaves_no_uncommitted_writes(
    env, probe, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """F5：顺序成员甲结束、乙的模型调用时：甲的运行记录（含报告）已提交、别的连接读得到；本测试的连接里没有
    打开的事务，也不在任何事务脚本里——成员不复用回合会话，各走自己的写。"""
    seen: list[Any] = []

    async def before(name: str, call: int) -> None:
        if name != "乙":
            return
        runs = await env.rows(
            "SELECT member_name, status, report FROM subagent_runs WHERE session_id = :s "
            "ORDER BY id",
            s=env.session_id,
        )
        seen.append(
            (
                [(row.member_name, row.status, row.report) for row in runs],
                await open_transactions(probe, env.app_name),
                uow_module._ACTIVE_SCRIPT.get(),
            )
        )

    members = _Members(before, 甲=[_text("甲的结论")], 乙=[_text("乙的结论")])
    _inject_members(monkeypatch, members)
    workflow_id = await _workflow(env, "sequential", "甲", "乙")
    turn_id = await _start_workflow(env, workflow_id, _LLM(fallback=None))
    await _finished(turn_id)

    assert seen == [
        (
            [("wf-甲", "succeeded", "甲的结论"), ("wf-乙", "running", None)],
            [],
            None,
        )
    ]
    assert (await _turn(env, turn_id)).status == "completed"
    assert await _final_text(env, turn_id) == "乙的结论"


def _hang_before_member(monkeypatch: pytest.MonkeyPatch, agent_id: int) -> asyncio.Event:
    """顺序编排第一次轮到这个成员时（前一个成员已完成、它还没开始）停住：之后杀掉执行。"""
    from runtime.workflow import BaseOrchestrator

    reached = asyncio.Event()
    original = BaseOrchestrator._load_member_config

    async def _load(self: BaseOrchestrator, member_id: int) -> Any:
        if member_id == agent_id and not reached.is_set():
            reached.set()
            await asyncio.Event().wait()
        return await original(self, member_id)

    monkeypatch.setattr(BaseOrchestrator, "_load_member_config", _load)
    return reached


async def _events(env: TeamPg, turn_id: uuid.UUID) -> list[dict[str, Any]]:
    return [event for _, event in (await env.store.capture(str(turn_id))).entries]


async def test_workflow_killed_between_members_resumes_without_rerunning(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """顺序编排在两个成员之间被杀：接手者先发 run_resumed，按冻结的计划继续，已完成的甲取回报告不重跑，
    乙收到的交接提示里是甲已落库的结论，最终结果是乙的结论。"""
    members = _Members(甲=[_text("甲的结论")], 乙=[_text("乙的结论")])
    _inject_members(monkeypatch, members)
    workflow_id = await _workflow(env, "sequential", "甲", "乙")
    (_, second) = await _agent_ids(env, "甲", "乙")
    reached = _hang_before_member(monkeypatch, second)
    turn_id = await _start_workflow(env, workflow_id, _LLM(fallback=None))
    await asyncio.wait_for(reached.wait(), LIMIT_SECONDS)
    await _kill(env, turn_id)

    await env.settle(_workflow_runtime(env, _LLM(fallback=None)), seconds=LIMIT_SECONDS)

    assert members.calls == {"甲": 1, "乙": 1}
    assert "甲的结论" in members.prompts["乙"][0]
    assert [status for _, status in _member_runs(await _runs(env, turn_id))] == [
        "succeeded",
        "succeeded",
    ]
    turn = await _turn(env, turn_id)
    assert (turn.status, turn.attempt) == ("completed", 2)
    assert await _final_text(env, turn_id) == "乙的结论"
    resumed = [event for event in await _events(env, turn_id) if event["type"] == "run_resumed"]
    assert [event["attempt"] for event in resumed] == [2]


async def test_workflow_killed_during_member_reruns_only_that_member(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """顺序编排在乙执行中被杀：乙没有 safe 以外的已执行效果，接手者只重跑乙（上一次的子运行改 interrupted），
    甲不重跑，最终结果是乙第二次的结论；计划在开头冻结过一次。"""
    hang = _Gate()
    members = _Members(甲=[_text("甲的结论")], 乙=[hang, _text("乙重跑的结论")])
    _inject_members(monkeypatch, members)
    workflow_id = await _workflow(env, "sequential", "甲", "乙")
    turn_id = await _start_workflow(env, workflow_id, _LLM(fallback=None))
    await asyncio.wait_for(hang.reached.wait(), LIMIT_SECONDS)
    await _kill(env, turn_id)

    await env.settle(_workflow_runtime(env, _LLM(fallback=None)), seconds=LIMIT_SECONDS)

    assert members.calls == {"甲": 1, "乙": 2}
    assert members.prompts["乙"][0] == members.prompts["乙"][1]
    (first, second) = await _agent_ids(env, "甲", "乙")
    assert _member_runs(await _runs(env, turn_id)) == [
        (f"member:{first}", "succeeded"),
        (f"member:{second}", "interrupted"),
        (f"member:{second}", "succeeded"),
    ]
    assert (await _turn(env, turn_id)).status == "completed"
    assert await _final_text(env, turn_id) == "乙重跑的结论"
    plans = await env.rows(
        "SELECT mode, members FROM workflow_turns WHERE turn_id = :t", t=turn_id
    )
    assert [(row.mode, [item["name"] for item in row.members]) for row in plans] == [
        ("sequential", ["甲", "乙"])
    ]


def _blocks_by_run(state: Any) -> dict[str, str]:
    """折叠出的成员子运行（按 sub_run_id）→ 正文；没有内容块的子运行记成空串。"""
    return {run.sub_run_id: "".join(block.text for block in run.blocks) for run in state.sub_runs}


async def test_parallel_member_killed_midway_folds_to_database_state(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """P3：并行编排里乙先流出半截后停住，甲随后完成（结束水位在乙的半截之后），此时杀掉执行；接手者取回甲的报告、
    重跑乙、汇总。把事件流从头折叠（与前端收到 run_resumed 时的丢弃规则同一份 reducer）：乙第一次的半截被丢弃，
    每个留下内容的成员子运行恰好是一条 succeeded 子运行、正文即其报告，编排者（主线）的正文即落库的最终回复——与库里
    一致。没有 sub_run_watermarks、只按回合的水位丢弃时乙的半截会留下来。"""
    hang = _Gate()

    async def before(name: str, call: int) -> None:
        if name == "甲":
            # 甲等乙流出半截再作答：甲结束时的水位落在乙的半截之后。
            await hang.reached.wait()

    members = _Members(before, 甲=[_Spoken("甲的结论")], 乙=[hang, _Spoken("乙重跑的结论")])
    _inject_members(monkeypatch, members)
    workflow_id = await _workflow(env, "parallel", "甲", "乙")
    turn_id = await _start_workflow(env, workflow_id, _LLM(fallback=None))
    await asyncio.wait_for(hang.reached.wait(), LIMIT_SECONDS)
    deadline = asyncio.get_running_loop().time() + LIMIT_SECONDS
    while "succeeded" not in [row.status for row in await _runs(env, turn_id)]:
        assert asyncio.get_running_loop().time() < deadline, "甲没有完成"
        await asyncio.sleep(0.02)
    await _kill(env, turn_id)

    await env.settle(
        _workflow_runtime(env, _LLM(_Spoken("两位成员的汇总"))), seconds=LIMIT_SECONDS
    )

    assert members.calls == {"甲": 1, "乙": 2}
    runs = await _runs(env, turn_id)
    (first, second) = await _agent_ids(env, "甲", "乙")
    assert sorted(_member_runs(runs)) == [
        (f"member:{first}", "succeeded"),
        (f"member:{second}", "interrupted"),
        (f"member:{second}", "succeeded"),
    ]
    assert (await _turn(env, turn_id)).status == "completed"
    events = await _events(env, turn_id)
    (resumed,) = [event for event in events if event["type"] == "run_resumed"]
    half = next(
        event
        for event in events
        if event["type"] == "subagent_event"
        and event["sub_type"] == "text_delta"
        and event["agent_name"] == "乙"
    )
    assert half["parent_id"] == f"member:{second}"
    # 乙的半截不晚于回合的水位：只按回合的水位丢不掉它。
    assert half["sequence"] <= resumed["watermark"]

    folded = _blocks_by_run(fold_all(TurnState(), events))
    reports = {subagent_run_key(row.id): row.report for row in runs if row.status == "succeeded"}
    assert {run: text for run, text in folded.items() if text} == reports
    assert set(folded) == {subagent_run_key(row.id) for row in runs}
    main = fold_all(TurnState(), events).main
    assert "".join(block.text for block in main.blocks) == await _final_text(env, turn_id)

    # 没有 sub_run_watermarks 时子运行按回合的水位丢弃：乙第一次的半截不晚于它，留了下来。
    by_turn = [{k: v for k, v in event.items() if k != "sub_run_watermarks"} for event in events]
    interrupted = next(subagent_run_key(row.id) for row in runs if row.status == "interrupted")
    assert _blocks_by_run(fold_all(TurnState(), by_turn))[interrupted] == "……"


class _Router:
    """路由模型替身：结构化输出选中给定的成员；choice 为 None 时不许被调用（续跑不应重新路由）。"""

    provider = "anthropic"
    model = "claude-router"

    def __init__(self, choice: int | None) -> None:
        self.choice = choice
        self.calls = 0

    async def complete_structured(self, context: Any, settings: Any) -> Any:
        self.calls += 1
        if self.choice is None:
            raise AssertionError(_FORBIDDEN)
        return context.require_output_type()(agent_id=self.choice)


async def test_routing_resumes_with_recorded_decision(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """智能路由的决策在模型调用之后落库；选中的成员执行中被杀，接手者按已落库的决策继续，不再调路由模型。"""
    hang = _Gate()
    members = _Members(甲=[], 乙=[hang, _text("乙接手后的结论")])
    _inject_members(monkeypatch, members)
    workflow_id = await _workflow(env, "llm_routing", "甲", "乙")
    (_, chosen) = await _agent_ids(env, "甲", "乙")
    router = _Router(chosen)
    turn_id = await _start_workflow(env, workflow_id, router)
    await asyncio.wait_for(hang.reached.wait(), LIMIT_SECONDS)
    await _kill(env, turn_id)
    decided = await env.scalar(
        "SELECT routed_agent_id FROM workflow_turns WHERE turn_id = :t", t=turn_id
    )

    await env.settle(_workflow_runtime(env, _Router(None)), seconds=LIMIT_SECONDS)

    assert (decided, router.calls) == (chosen, 1)
    assert members.calls == {"甲": 0, "乙": 2}
    assert (await _turn(env, turn_id)).status == "completed"
    assert await _final_text(env, turn_id) == "乙接手后的结论"
