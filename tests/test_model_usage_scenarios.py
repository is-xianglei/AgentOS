"""从业务入口到 SDK 计量回调验证归属。数据库读写与上游 HTTP 使用本地替身。"""

import asyncio
import json
from dataclasses import dataclass, field, replace
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid7

import httpx2
import pytest
from openai import AsyncOpenAI
from sqlalchemy.ext.asyncio import AsyncSession

from agent.service import AgentRuntimeConfig
from core.context_usage import ContextBudget
from core.errors import AgentException
from core.event_bus import NullStreamBus
from core.events import MAIN
from harness.adapters.models import openai_client, resolver
from harness.adapters.models.context_capacity import ModelCapacityReader
from harness.adapters.models.resolver import DatabaseModelResolver
from harness.adapters.tools.builtin.read_artifact import ReadArtifactTool
from harness.app.compaction import ContextCompaction
from harness.app.tool_resolver import ResolvedScope
from harness.app.tool_set import ToolSet
from harness.domain.collaboration import Assignment, Collaboration
from harness.domain.context import Context
from harness.domain.messages import UserMessage
from harness.domain.model_usage import ModelCall
from harness.domain.roles.subagent import AgentType, SubAgentSpec
from harness.domain.tool import ToolCallKey
from memory.jobs import actions as jobs
from memory.jobs.dream import DreamModelRef, PreparedDream
from memory.recall import actions as recall
from memory.repository import MemoryCatalogEntry, MemoryDreamEntry
from memory.scope import USER_SCOPE, MemoryScope
from model_service.service import ProviderEndpoint
from runtime import subagent, turn_config, workflow
from runtime.operations.config import TurnConfigSource
from runtime.operations.subagent import SubAgentRunStart
from runtime.operations.workflow import WorkflowTurnStart
from runtime.step import AgentStep
from runtime.stream_assembler import TurnEventAssembler
from runtime.subagent import SubAgentRunner, TeammateLaunch
from runtime.team_collaboration import TeamTurn
from runtime.teammate import ActivationRef, TeammateRunner
from runtime.turn_config import TurnConfiguration
from runtime.workflow import WorkflowRun, WorkflowRuntime
from session.actions import compact_session
from session.service import (
    ManualCompaction,
    ModelOptionsView,
    SessionCompactionSource,
    SessionService,
    SessionView,
    TurnStart,
    TurnView,
)
from team.service import MemberView, ParentCallState
from team_definition.service import TeamLaunchRoster, TeamRosterMember
from workflow.models import WorkflowMode
from workflow.service import WorkflowPlan, WorkflowPlanMember


@dataclass
class _Endpoint:
    provider_id: UUID = field(default_factory=uuid7)
    calls: list[ModelCall] = field(default_factory=list)
    answer: dict[str, Any] = field(default_factory=dict)

    async def record(self, call: ModelCall) -> None:
        self.calls.append(call)

    async def respond(self, request: httpx2.Request) -> httpx2.Response:
        # 在模型返回前让出执行权，让多个并发子运行同时处于计量中。
        await asyncio.sleep(0)
        body = json.loads(request.content)
        if body.get("stream"):
            usage = {"input_tokens": 100, "output_tokens": 5, "total_tokens": 105}
            result = {"model": body["model"], "usage": usage, "output": []}
            events = (
                {"type": "response.output_text.delta", "delta": "已完成"},
                {"type": "response.completed", "response": result},
            )
            stream = "".join(f"data: {json.dumps(event)}\n\n" for event in events)
            return httpx2.Response(200, headers={"content-type": "text/event-stream"}, text=stream)
        assert request.url.path.endswith("/chat/completions")
        message = {"role": "assistant", "content": json.dumps(self.answer)}
        response = {
            "id": "test",
            "model": body["model"],
            "object": "chat.completion",
            "created": 100,
            "choices": [{"index": 0, "message": message, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 80, "completion_tokens": 6, "total_tokens": 86},
        }
        return httpx2.Response(200, json=response)

    def check(self, session: SessionView, *sources: str, status: str = "success") -> None:
        assert sorted(call.source for call in self.calls) == sorted(sources)
        assert len({call.id for call in self.calls}) == len(sources)
        assert len({call.logical_call_id for call in self.calls}) == len(sources)
        for call in self.calls:
            assert call.attempt_no == 1
            assert call.user_id == session.user_id
            assert call.workspace_id == session.workspace_id
            assert call.model_provider_id == self.provider_id
            assert call.provider == "openai"
            assert call.model == (
                "frozen-model" if call.source == "memory_dream" else "workspace-model"
            )
            assert call.status == status and call.usage_status == "complete"
            assert call.total_tokens == (105 if call.is_streaming else 86)


@pytest.fixture
def session() -> SessionView:
    return SessionView(
        id=uuid7(),
        title="会话",
        status="active",
        user_id=uuid7(),
        workspace_id=uuid7(),
        agent_id=None,
        team_definition_id=None,
        workflow_id=None,
        model_name=None,
        model_provider_id=None,
        thinking_effort="fast",
        extra={},
        system_prompt=None,
    )


@pytest.fixture
def endpoint(monkeypatch: pytest.MonkeyPatch, session: SessionView) -> _Endpoint:
    endpoint = _Endpoint()
    provider = ProviderEndpoint(
        provider_id=endpoint.provider_id,
        workspace_id=session.workspace_id,
        provider="openai",
        provider_type="chat",
        base_url="https://model.invalid/v1",
        api_key="fake",
        model_name="workspace-model",
        extra_config={},
    )

    def sdk(**kwargs: Any) -> AsyncOpenAI:
        client = httpx2.AsyncClient(transport=httpx2.MockTransport(endpoint.respond))
        return AsyncOpenAI(http_client=client, **kwargs)

    monkeypatch.setattr(resolver, "select_model_endpoint", AsyncMock(return_value=provider))
    monkeypatch.setattr(
        resolver,
        "read_workspace_policy",
        AsyncMock(
            side_effect=lambda _db, _workspace_id, scenario: {
                "memory_selector": 256,
                "memory_extractor": 4096,
                "memory_dream": 8192,
            }.get(scenario, 131072)
        ),
    )
    monkeypatch.setattr(openai_client, "AsyncOpenAI", sdk)
    monkeypatch.setattr(ModelCapacityReader, "fetch", AsyncMock(return_value=None))
    monkeypatch.setattr(
        openai_client.OpenAIClient, "count_context_input", AsyncMock(return_value=20)
    )
    return endpoint


async def _configure(
    monkeypatch: pytest.MonkeyPatch, endpoint: _Endpoint, session: SessionView, turn_id: UUID
) -> TurnConfiguration:
    agent = None
    if session.agent_id is not None:
        agent = AgentRuntimeConfig(session.agent_id, "分析", None, (), (), (), "分析员", None)
    source = TurnConfigSource(agent, (), None)
    monkeypatch.setattr(turn_config, "read_turn_config", AsyncMock(return_value=source))
    return await turn_config.configure_turn(
        AsyncSession(),
        session,
        user_id=session.user_id,
        workspace_id=session.workspace_id,
        models=DatabaseModelResolver(endpoint.record),
        tools=ToolSet((ReadArtifactTool(),)),
        subagents=None,
        binding=None,
        turn_id=turn_id,
    )


def test_agent_and_automatic_compaction(
    monkeypatch: pytest.MonkeyPatch, endpoint: _Endpoint, session: SessionView
) -> None:
    session = replace(session, agent_id=uuid7())
    turn, through = uuid7(), uuid7()

    async def run() -> None:
        config = await _configure(monkeypatch, endpoint, session, turn)
        assembler = TurnEventAssembler(MAIN, session.id, turn_id=turn)
        step = AgentStep(config.require_model(), assembler, NullStreamBus().emit)
        context: Context[None] = Context(None, (UserMessage(text="分析"),))
        result = await step.run(context, config.round_settings(session))
        assert result.text == "已完成"

        compactor = ContextCompaction()
        compactor.model = config.compact_model
        history = [{"role": "user", "content": "历史正文" * 500}]
        budget = ContextBudget(capacity=None, breakdown=(), measured_input_tokens=100_000)
        prepare = AsyncMock(side_effect=lambda value: value)
        for first in (True, False):
            candidate = await compactor.maybe_compact(
                session.id, history, through, budget=budget, prepare_context=prepare
            )
            assert (candidate is not None) == first
        prepare.assert_awaited_once()

    asyncio.run(run())
    endpoint.check(session, "agent", "compact")
    for call in endpoint.calls:
        assert call.is_streaming and call.source == call.scenario
        assert (call.session_id, call.turn_id, call.agent_id) == (
            session.id,
            turn,
            session.agent_id,
        )


def test_manual_compaction_has_no_turn(
    monkeypatch: pytest.MonkeyPatch, endpoint: _Endpoint, session: SessionView
) -> None:
    history = [{"role": "user", "content": "历史正文" * 500}]
    source = SessionCompactionSource(history, None, uuid7())
    result = ManualCompaction(session, uuid7(), uuid7())
    prepare = AsyncMock(return_value=source)
    finish = AsyncMock(return_value=result)
    monkeypatch.setattr(SessionService, "prepare_manual_compaction", prepare)
    monkeypatch.setattr(SessionService, "finish_manual_compaction", finish)
    models = DatabaseModelResolver(endpoint.record)
    response = asyncio.run(
        compact_session(
            AsyncSession(),
            session.id,
            session.user_id,
            session.workspace_id,
            models,
            AsyncMock(return_value=None),
        )
    )
    assert response.compacted
    finish.assert_awaited_once()
    endpoint.check(session, "manual_compact")
    (call,) = endpoint.calls
    assert call.is_streaming and call.scenario == "compact"
    assert call.session_id == session.id and call.turn_id is None


@pytest.fixture
def runner(
    monkeypatch: pytest.MonkeyPatch, endpoint: _Endpoint, session: SessionView
) -> SubAgentRunner:
    options = ModelOptionsView(session.workspace_id, session.user_id, "fast", None, {})
    monkeypatch.setattr(subagent, "read_session_options", AsyncMock(return_value=options))
    return SubAgentRunner(
        NullStreamBus(),
        AsyncSession(),
        reviewer=Mock(),
        memory=Mock(inherited=AsyncMock(return_value=None)),
        models=DatabaseModelResolver(endpoint.record),
        tools=ToolSet(),
        subagent_model=lambda spec: None,
        sandboxes=Mock(),
        wake=Mock(),
    )


def test_concurrent_subagents_keep_separate_runs(
    monkeypatch: pytest.MonkeyPatch,
    endpoint: _Endpoint,
    session: SessionView,
    runner: SubAgentRunner,
) -> None:
    turn = uuid7()
    runs = {uuid7(): uuid7(), uuid7(): uuid7()}
    scenarios = dict(zip(runs, ("subagent", "subagent_fast"), strict=True))

    async def open_run(db: AsyncSession, start: SubAgentRunStart) -> UUID:
        assert start.agent_id is not None
        return runs[start.agent_id]

    finish = AsyncMock(return_value=True)
    monkeypatch.setattr(subagent, "open_subagent_run", open_run)
    monkeypatch.setattr(subagent, "finish_subagent_run", finish)
    monkeypatch.setattr(subagent, "_concurrency_gate", asyncio.Semaphore(2))

    async def delegate(agent: UUID) -> str:
        spec = SubAgentSpec(
            AgentType.EXPLORE,
            "分析",
            model_scenario=scenarios[agent],
            agent_id=agent,
            agent_name="分析员",
        )
        return await runner.run(
            session.id,
            "检查",
            spec,
            parent=ToolCallKey(turn, "main", str(agent)),
            user_id=session.user_id,
            workspace_id=session.workspace_id,
        )

    async def run() -> None:
        reports = await asyncio.gather(*(delegate(agent) for agent in runs))
        assert reports == ["已完成", "已完成"]

    asyncio.run(run())
    assert finish.await_count == 2
    endpoint.check(session, "subagent", "subagent")
    assert {call.run_id for call in endpoint.calls} == set(runs.values())
    for call in endpoint.calls:
        assert call.agent_id is not None and call.is_streaming
        assert (call.session_id, call.turn_id) == (session.id, turn)
        assert (call.run_id, call.scenario) == (runs[call.agent_id], scenarios[call.agent_id])
        assert call.activation_id is None


def test_subagent_rejects_mismatched_user_before_generation(
    endpoint: _Endpoint,
    session: SessionView,
    runner: SubAgentRunner,
) -> None:
    spec = SubAgentSpec(AgentType.GENERAL_PURPOSE, "分析")
    launch = TeammateLaunch(spec, uuid7(), session.workspace_id, None, frozenset(), None, None)
    with pytest.raises(AgentException, match="子智能体会话归属无效"):
        asyncio.run(runner.prepare_activation(session.id, launch))
    assert not endpoint.calls


def test_teammate_uses_activation_turn_or_parent(
    endpoint: _Endpoint, session: SessionView, runner: SubAgentRunner
) -> None:
    parent, turn, agent = uuid7(), uuid7(), uuid7()
    spec = SubAgentSpec(AgentType.GENERAL_PURPOSE, "分析", agent_id=agent, agent_name="成员")
    launch = TeammateLaunch(
        spec, session.user_id, session.workspace_id, parent, frozenset(), None, None
    )
    member = MemberView(uuid7(), session.id, "成员", "分析")
    activations = (
        ActivationRef(session.id, member.id, uuid7()),
        ActivationRef(session.id, member.id, uuid7(), turn),
    )

    async def run() -> None:
        plan = await runner.prepare_activation(session.id, launch)
        teammate = TeammateRunner(
            bus=runner.bus,
            db=runner.db,
            reviewer=runner.reviewer,
            sandboxes=runner.sandboxes,
            wake=runner.wake,
        )
        context: Context[None] = Context(None, (UserMessage(text="分析"),))
        for ref in activations:
            work = teammate._prepare(ref, plan, member, ())
            await work.step.run(context, work.run.model_settings)

    asyncio.run(run())
    endpoint.check(session, "teammate", "teammate")
    for call, ref in zip(endpoint.calls, activations, strict=True):
        assert call.scenario == "subagent" and call.is_streaming
        assert (call.session_id, call.turn_id) == (session.id, ref.turn_id or parent)
        assert (call.activation_id, call.agent_id) == (ref.activation_id, agent)
        assert call.run_id is None


@pytest.mark.parametrize("mode", [WorkflowMode.PARALLEL, WorkflowMode.LLM_ROUTING])
def test_workflow_merge_and_routing(
    monkeypatch: pytest.MonkeyPatch, endpoint: _Endpoint, session: SessionView, mode: WorkflowMode
) -> None:
    turn, workflow_id = uuid7(), uuid7()
    session = replace(session, workflow_id=workflow_id)
    members = (WorkflowPlanMember(uuid7(), "分析员"), WorkflowPlanMember(uuid7(), "评审员"))
    progress = {}
    configs = []
    for member in members:
        key = workflow.member_call(turn, member.agent_id)
        progress[key.tool_use_id] = ParentCallState("succeeded", member.name, member.name, False)
        config = AgentRuntimeConfig(member.agent_id, "执行", None, (), (), (), member.name, None)
        configs.append(config)
    endpoint.answer = {"agent_id": str(members[1].agent_id)}
    route = AsyncMock()
    monkeypatch.setattr(workflow, "checkpoint_workflow", AsyncMock())
    monkeypatch.setattr(workflow, "record_workflow_route", route)
    monkeypatch.setattr(
        workflow.BaseOrchestrator, "_load_member_config", AsyncMock(side_effect=configs)
    )
    run = WorkflowRun(session.id, turn, session.user_id, session.workspace_id, workflow_id)
    merge = tuple(member.agent_id for member in members) if mode == WorkflowMode.PARALLEL else None
    plan = WorkflowPlan(mode, members, merge_agent_ids=merge)
    start = WorkflowTurnStart(session, UserMessage(text="请处理"), plan, progress)

    async def execute() -> None:
        runtime = WorkflowRuntime(
            session.user_id,
            session.workspace_id,
            models=DatabaseModelResolver(endpoint.record),
            runners=Mock(),
            tool_resolver=Mock(),
        )
        runtime.db = AsyncSession()
        scope = ResolvedScope.platform_only(ToolSet())
        orchestrator = await runtime._prepare_orchestrator(run, start, scope)
        result = await orchestrator.run(start.question)
        if mode == WorkflowMode.PARALLEL:
            assert result.text == "已完成"
            route.assert_not_awaited()
        else:
            assert result.text == members[1].name
            route.assert_awaited_once_with(runtime.db, turn, members[1].agent_id)

    asyncio.run(execute())
    endpoint.check(session, "workflow")
    (call,) = endpoint.calls
    assert call.is_streaming == (mode == WorkflowMode.PARALLEL)
    assert call.scenario == "workflow" and call.agent_id is None
    assert (call.session_id, call.turn_id) == (session.id, turn)


def test_team_acceptance_keeps_lead_model_and_turn(
    monkeypatch: pytest.MonkeyPatch, endpoint: _Endpoint, session: SessionView
) -> None:
    member = TeamRosterMember("分析员", "分析", uuid7())
    roster = TeamLaunchRoster(uuid7(), "分析组", (member,))
    assignment = Assignment(
        agent_id=member.agent_id,
        name=member.name,
        role=member.role,
        status="succeeded",
    )
    state = Collaboration(
        team_name=roster.name, phase="integrating", note="", members=(assignment,)
    )
    turn = TurnView(
        uuid7(),
        session.id,
        session.user_id,
        session.workspace_id,
        "running",
        "user",
        uuid7(),
        state,
    )
    endpoint.answer = {
        "decisions": [{"seat": 1, "decision": "accepted", "reason": "结果符合要求"}],
        "answer_supported": True,
    }
    publish = AsyncMock()

    async def run() -> None:
        config = await _configure(monkeypatch, endpoint, session, turn.id)
        team = TeamTurn(
            AsyncSession(),
            start=TurnStart(session, turn, None, ()),
            roster=roster,
            configuration=config,
            runtime=Mock(),
            bus=NullStreamBus(),
        )
        monkeypatch.setattr(team, "_publish", publish)
        team._reports[assignment.assignment_id] = "分析完成"
        await team.finish("分析完成")

    asyncio.run(run())
    publish.assert_awaited_once()
    assert publish.await_args is not None and publish.await_args.args[0].phase == "completed"
    endpoint.check(session, "team_review")
    (call,) = endpoint.calls
    assert call.scenario == "agent" and not call.is_streaming
    assert (call.session_id, call.turn_id) == (session.id, turn.id)
    assert call.agent_id is None and call.activation_id is None


@pytest.mark.parametrize("invalid_output", [False, True])
def test_memory_selector_skips_empty_catalog_and_counts_failed_generation(
    monkeypatch: pytest.MonkeyPatch, endpoint: _Endpoint, session: SessionView, invalid_output: bool
) -> None:
    monkeypatch.setattr(recall, "AsyncSessionLocal", AsyncSession)
    entry = MemoryCatalogEntry(uuid7(), 1, "lang", "user", "语言", "偏好中文", USER_SCOPE)
    fallback = AsyncMock(return_value=[entry.id])
    monkeypatch.setattr(recall, "read_fallback_selection", fallback)
    if not invalid_output:
        endpoint.answer = {"selected_memory_ids": [str(entry.id)]}
    turn = uuid7()
    runner = recall.MemoryRecallRunner(DatabaseModelResolver(endpoint.record))

    async def run() -> None:
        for entries in ((), (entry,)):
            selected = await runner._select_memory_ids(
                session.workspace_id,
                session.user_id,
                entries,
                ("语言",),
                session_id=session.id,
                turn_id=turn,
            )
            assert selected.memory_ids == tuple(item.id for item in entries)
            if entries and invalid_output:
                assert selected.degraded_reason and selected.degraded_reason.startswith(
                    "selector_error:"
                )
            else:
                assert selected.degraded_reason is None

    asyncio.run(run())
    if invalid_output:
        fallback.assert_awaited_once()
        endpoint.check(session, "memory_selector", status="failed")
    else:
        fallback.assert_not_awaited()
        endpoint.check(session, "memory_selector")
    (call,) = endpoint.calls
    assert call.scenario == "memory_selector" and not call.is_streaming
    assert (call.session_id, call.turn_id) == (session.id, turn)
    assert call.task_id is None


def test_dream_counts_each_scope_on_the_same_frozen_job(
    monkeypatch: pytest.MonkeyPatch, endpoint: _Endpoint, session: SessionView
) -> None:
    task = uuid7()
    ref = DreamModelRef(session.workspace_id, session.user_id, "frozen-model", endpoint.provider_id)
    entry = MemoryDreamEntry(
        uuid7(),
        uuid7(),
        1,
        "lang",
        "user",
        "语言",
        "偏好中文",
        "中文",
        "manual",
        None,
        0,
        USER_SCOPE,
    )
    other = replace(
        entry,
        item_id=uuid7(),
        revision_id=uuid7(),
        scope=MemoryScope("session", session.id),
    )
    prepared = PreparedDream(
        task,
        uuid7(),
        session.user_id,
        session.workspace_id,
        "frozen-model",
        "v1",
        1,
        (entry, other),
    )
    monkeypatch.setattr(jobs, "AsyncSessionLocal", AsyncSession)
    monkeypatch.setattr(jobs, "read_dream_model", AsyncMock(return_value=ref))
    freeze = AsyncMock(return_value=prepared)
    monkeypatch.setattr(jobs, "freeze_dream", freeze)
    endpoint.answer = {"operations": []}

    async def run() -> None:
        models = DatabaseModelResolver(endpoint.record)
        job = await jobs.prepare_dream(models, task, "worker")
        result = await jobs.dream_with_llm(job)
        assert not result.operations

    asyncio.run(run())
    assert freeze.await_args is not None
    assert freeze.await_args.args[1:] == (task, "worker", "frozen-model")
    endpoint.check(session, "memory_dream", "memory_dream")
    for call in endpoint.calls:
        assert call.scenario == "memory_dream" and not call.is_streaming
        assert (call.task_id, call.model) == (task, "frozen-model")
        assert call.session_id is call.turn_id is None
