"""Workflow 执行、进度提交与恢复。普通聊天自行答复，业务场景交接给主 Agent。"""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from itertools import count
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from agent.service import AgentMcpBinding, AgentRuntimeConfig
from core.errors import AgentException, DatabaseTimeoutError
from core.event_bus import RunStreamBus
from core.events import BlockType
from core.wake import WakeHint
from harness.app.agent_service import AgentService, ExecutionHandle
from harness.app.ports import ModelEventKind, ModelSettings, ModelStreamEvent, ModelTurnResult
from harness.app.tool_resolver import ResolvedScope
from harness.bootstrap import builtin_harness
from harness.domain.context import Context
from harness.domain.execution import ExecutionRouting, ExecutionTarget
from harness.domain.messages import ArtifactReference, UserMessage
from harness.domain.prompts.workflow import WORKFLOW_ADVICE_MERGE
from runtime import workflow
from runtime.collaboration_context import CollaborationContext
from runtime.operations import workflow as operations
from session.service import TurnLaunch
from team.service import ParentCallState
from workflow.models import WorkflowMode
from workflow.service import WorkflowPlan, WorkflowPlanMember

CONTEXT_CASES = (
    (WorkflowMode.SEQUENTIAL, "application_development", "应用开发"),
    (WorkflowMode.PARALLEL, "application_runtime", "正式应用"),
    (WorkflowMode.LLM_ROUTING, "ontology_exploration", "本体配置"),
)


@pytest.fixture
def case(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    """保留真实计划编排、模型事件组装和成员权限裁剪，替换数据库、模型与成员外部调用。"""
    db = AsyncMock(spec=AsyncSession)
    bus = AsyncMock(spec=RunStreamBus)
    bus.reserve.side_effect = count(1)
    launch = TurnLaunch(
        turn_id=uuid4(),
        session_id=uuid4(),
        user_id=uuid4(),
        workspace_id=uuid4(),
        fresh=True,
        interaction=False,
        workflow_id=uuid4(),
        context_id=uuid4(),
    )
    attachment = ArtifactReference(uuid4(), "需求.txt", "text/plain")
    question = UserMessage("按附件中的需求处理", (attachment,))
    session = SimpleNamespace(id=launch.session_id, title="本轮", status="running")
    start = operations.WorkflowTurnStart(session, question, None, {})
    first = WorkflowPlanMember(uuid4(), "设计")
    second = WorkflowPlanMember(uuid4(), "评审")
    plan = WorkflowPlan(WorkflowMode.SEQUENTIAL, (first, second))
    tools = ("Read", "read_artifact", "Skill", "Write", "TaskCreate", "OntologySemanticWrite")

    async def config(db: AsyncSession, workspace_id: UUID, agent_id: UUID) -> AgentRuntimeConfig:
        assert workspace_id == launch.workspace_id
        return AgentRuntimeConfig(
            agent_id=agent_id,
            system_prompt="按专业分工分析",
            model_name=None,
            tool_runtime_names=tools,
            skill_ids=(),
            skill_names=(),
            name=plan.member(agent_id).name,
            description=None,
            mcp_bindings=(AgentMcpBinding("mcp:test"),),
        )

    async def stream(context: Context, settings: ModelSettings) -> AsyncIterator[ModelStreamEvent]:
        if context.instruction == WORKFLOW_ADVICE_MERGE:
            assert "设计建议" in context.messages[0].text
        else:
            assert context.instruction == workflow.PARALLEL_MERGE_SYSTEM_PROMPT
        assert context.messages[0].artifacts == question.artifacts
        assert "评审建议" in context.messages[0].text
        yield ModelStreamEvent(ModelEventKind.BLOCK_START, block_ref=0, block_type=BlockType.TEXT)
        yield ModelStreamEvent(ModelEventKind.TEXT_DELTA, block_ref=0, text="合并建议")
        yield ModelStreamEvent(ModelEventKind.BLOCK_STOP, block_ref=0)
        result = ModelTurnResult(text="合并建议", stop_reason="stop")
        yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result)

    model = SimpleNamespace(
        stream=stream,
        complete_structured=AsyncMock(return_value=SimpleNamespace(agent_id=second.agent_id)),
    )
    harness = builtin_harness()
    runtime = harness.workflow_runtime(
        user_id=launch.user_id, workspace_id=launch.workspace_id, llm=model
    )
    scoped = SimpleNamespace(name="mcp__test__change", source="mcp:test")
    scope = ResolvedScope(harness.tools, (scoped,))
    run = AsyncMock(side_effect=lambda _, prompt, spec, **kw: f"{spec.agent_name}建议")
    runtime._runners = Mock(return_value=SimpleNamespace(run=run))
    monkeypatch.setattr(runtime.tool_resolver, "resolve", AsyncMock(return_value=scope))
    monkeypatch.setattr(workflow, "AsyncSessionLocal", lambda: AsyncMock(spec=AsyncSession))
    monkeypatch.setattr(workflow, "load_workflow_turn", AsyncMock(return_value=start))
    monkeypatch.setattr(workflow, "freeze_workflow_plan", AsyncMock(return_value=plan))
    monkeypatch.setattr(workflow, "read_runtime_config", AsyncMock(side_effect=config))
    monkeypatch.setattr(workflow, "record_workflow_merge", AsyncMock())
    monkeypatch.setattr(workflow, "record_workflow_route", AsyncMock())
    monkeypatch.setattr(workflow, "checkpoint_workflow", AsyncMock())
    load_artifacts = AsyncMock(side_effect=lambda rows, **kw: rows)
    monkeypatch.setattr(workflow, "load_model_artifacts", load_artifacts)
    successor = (WakeHint("turn", uuid4()),)
    monkeypatch.setattr(workflow, "complete_workflow_turn", AsyncMock(return_value=successor))
    monkeypatch.setattr(workflow, "end_workflow_turn", AsyncMock(return_value=successor))
    monkeypatch.setattr(workflow, "wake", Mock())
    return SimpleNamespace(
        db=db,
        bus=bus,
        launch=launch,
        runtime=runtime,
        scope=scope,
        run=run,
        start=start,
        plan=plan,
        tools=tools,
        successor=successor,
    )


@pytest.mark.parametrize(("mode", "kind", "task"), CONTEXT_CASES)
def test_context_executes_selected_plan_and_hands_off_one_report(
    case: SimpleNamespace, mode: WorkflowMode, kind: str, task: str
) -> None:
    launch, db = case.launch, case.db
    first, second = case.plan.members
    packet = CollaborationContext(question=case.start.question, materials=f"{task}场景业务材料")
    workflow.load_workflow_turn.return_value = replace(
        case.start, question=packet.for_member(), task_summary=packet.question.text
    )
    workflow.freeze_workflow_plan.return_value = replace(case.plan, mode=mode)
    writing = False

    async def checkpoint(session: AsyncSession, turn_id: UUID, offset: int) -> None:
        nonlocal writing
        assert not writing
        assert session is db and turn_id == launch.turn_id
        # 首次提交释放冻结计划的事务，后续每次进度写入都在下一次写入前提交。
        assert db.commit.await_count == offset
        writing = True
        await asyncio.sleep(0)
        writing = False

    workflow.checkpoint_workflow.side_effect = checkpoint
    report = asyncio.run(
        case.runtime.run_in_context(db, case.bus, launch, case.scope, context_kind=kind)
    )
    workflow.freeze_workflow_plan.assert_awaited_once_with(
        db, launch.session_id, launch.turn_id, launch.workflow_id, launch.workspace_id
    )
    calls = case.run.await_args_list
    expected = [first.agent_id, second.agent_id]
    if mode == WorkflowMode.LLM_ROUTING:
        expected = [second.agent_id]
        workflow.record_workflow_route.assert_awaited_once_with(db, launch.turn_id, second.agent_id)
        routing = case.runtime.llm.complete_structured.await_args.args[0]
        assert routing.messages[0].artifacts == case.start.question.artifacts
        assert packet.materials in routing.messages[0].text
    if mode == WorkflowMode.SEQUENTIAL:
        assert "设计建议" in calls[1].args[1].text
    if mode == WorkflowMode.PARALLEL:
        workflow.record_workflow_merge.assert_awaited_once_with(db, launch.turn_id, tuple(expected))
        merge = workflow.load_model_artifacts.await_args.args[0][0]
        assert "设计建议" in merge.text
        assert packet.materials in merge.text
        assert report == "合并建议"
    else:
        assert report == "评审建议"
    assert [call.args[2].agent_id for call in calls] == expected
    assert calls[0].args[1] == packet.for_member()
    for call in calls:
        session_id, prompt, spec = call.args
        assert session_id == launch.session_id
        assert prompt.artifacts == case.start.question.artifacts
        assert case.start.question.text in prompt.text
        assert prompt.text.count(packet.materials) == 1
        assert call.kwargs["task_summary"] == packet.question.text
        assert packet.materials not in spec.critical_reminder
        assert task in spec.critical_reminder and "主 Agent" in spec.critical_reminder
        assert spec.allowed_tools == ("read_artifact", "Skill")
        assert call.kwargs["scoped"].visible == frozenset()
        assert call.kwargs["parent"] == workflow.member_call(launch.turn_id, spec.agent_id)
    assert all(call.kwargs["bus"] is case.bus for call in case.runtime._runners.call_args_list)
    events = [call.args[0].to_dict() for call in case.bus.emit.await_args_list]
    assert {event["type"] for event in events} == {"workflow_progress"}
    assert db.commit.await_count == 1 + len(events)
    progress = [event["progress"] for event in events]
    completed = [p for p in progress if p["phase"] == "member" and p["status"] == "done"]
    assert {p["agent_id"] for p in completed} == {str(agent_id) for agent_id in expected}
    workflow.complete_workflow_turn.assert_not_awaited()
    workflow.end_workflow_turn.assert_not_awaited()


def test_resumed_context_reuses_reports_and_rejects_empty_results(case: SimpleNamespace) -> None:
    first, second = case.plan.members
    first_call = workflow.member_call(case.launch.turn_id, first.agent_id)
    case.start.members[first_call.tool_use_id] = ParentCallState("succeeded", "已完成", "设计", False)
    workflow.load_workflow_turn.return_value = replace(case.start, plan=case.plan)
    case.run.side_effect = None
    case.run.return_value = "   "
    with pytest.raises(AgentException, match="未返回"):
        asyncio.run(case.runtime.run_in_context(case.db, case.bus, case.launch, case.scope))
    workflow.freeze_workflow_plan.assert_not_awaited()
    case.run.assert_awaited_once()
    assert case.run.await_args.args[2].agent_id == second.agent_id
    assert "已完成" in case.run.await_args.args[1].text
    workflow.end_workflow_turn.assert_not_awaited()


def test_context_reports_configuration_failure_without_closing_parent(
    case: SimpleNamespace,
) -> None:
    workflow.read_runtime_config.side_effect = AgentException.message("成员已停用", status_code=409)
    with pytest.raises(AgentException, match="成员已停用") as error:
        asyncio.run(case.runtime.run_in_context(case.db, case.bus, case.launch, case.scope))
    assert error.value.status_code == 409
    assert case.bus.emit.await_args.args[0].to_dict()["progress"]["status"] == "failed"
    case.run.assert_not_awaited()
    workflow.end_workflow_turn.assert_not_awaited()


def test_parallel_context_propagates_checkpoint_failure(case: SimpleNamespace) -> None:
    workflow.freeze_workflow_plan.return_value = replace(case.plan, mode=WorkflowMode.PARALLEL)
    # 两个成员先后发 running，首名成员完成时写水位失败，不能按成员业务失败跳过。
    failure = DatabaseTimeoutError("进度写入超时")
    workflow.checkpoint_workflow.side_effect = [None, None, failure, None]
    with pytest.raises(DatabaseTimeoutError, match="进度写入超时"):
        asyncio.run(case.runtime.run_in_context(case.db, case.bus, case.launch, case.scope))
    case.bus.release.assert_awaited_once_with(3)
    case.db.rollback.assert_awaited_once()
    assert case.bus.emit.await_count == 2
    workflow.record_workflow_merge.assert_not_awaited()
    workflow.end_workflow_turn.assert_not_awaited()


def test_parallel_context_does_not_merge_after_member_persistence_timeout(
    case: SimpleNamespace,
) -> None:
    workflow.freeze_workflow_plan.return_value = replace(case.plan, mode=WorkflowMode.PARALLEL)
    case.run.side_effect = [DatabaseTimeoutError("成员提交超时"), "评审建议"]
    with pytest.raises(DatabaseTimeoutError, match="成员提交超时"):
        asyncio.run(case.runtime.run_in_context(case.db, case.bus, case.launch, case.scope))
    assert case.run.await_count == 2
    workflow.record_workflow_merge.assert_not_awaited()
    workflow.end_workflow_turn.assert_not_awaited()


def test_context_reloads_current_target_instead_of_session_default(
    case: SimpleNamespace, monkeypatch: pytest.MonkeyPatch,
) -> None:
    launch = case.launch
    session = SimpleNamespace(id=launch.session_id, team_definition_id=uuid4(), workflow_id=None)
    turn = SimpleNamespace(session_id=session.id)
    view = SimpleNamespace(id=session.id, workflow_id=launch.workflow_id, team_definition_id=None)
    sessions = AsyncMock()
    sessions.get_required.return_value = session
    sessions.get_turn_required.return_value = turn
    sessions.turn_session_view.return_value = view
    context = CollaborationContext(question=case.start.question, materials="开发目标和草稿")
    materials = AsyncMock(return_value=context)
    monkeypatch.setattr(operations, "load_collaboration_context", materials)
    monkeypatch.setattr(operations, "SessionService", Mock(return_value=sessions))
    monkeypatch.setattr(operations, "WorkflowService", Mock(return_value=AsyncMock()))
    monkeypatch.setattr(operations, "TeamService", Mock(return_value=AsyncMock()))
    operation = operations.load_workflow_turn(
        case.db, session.id, launch.turn_id, context_kind="application_development"
    )
    start = asyncio.run(operation)
    sessions.turn_session_view.assert_awaited_once_with(session, turn)
    assert start.session is view
    materials.assert_awaited_once_with(
        case.db, session=view, turn_id=launch.turn_id, context_kind="application_development"
    )
    assert start.question == context.for_member()
    assert start.task_summary == case.start.question.text
    assert context.materials not in start.task_summary


def test_context_requires_attention_for_unsafe_interrupted_member(case: SimpleNamespace) -> None:
    launch = case.launch
    first = workflow.member_call(launch.turn_id, case.plan.members[0].agent_id)
    case.start.members[first.tool_use_id] = ParentCallState("interrupted", None, "设计", True)
    assert asyncio.run(case.runtime.run_in_context(case.db, case.bus, launch, case.scope)) is None
    case.run.assert_not_awaited()
    workflow.end_workflow_turn.assert_awaited_once_with(
        case.db, launch.session_id, launch.turn_id, "needs_attention"
    )
    workflow.wake.assert_called_once_with(case.successor)
    assert case.bus.emit.await_args.args[0].to_dict()["error"]["code"] == "TURN_NEEDS_ATTENTION"
    workflow.end_workflow_turn.side_effect = RuntimeError("保存终态失败")
    with pytest.raises(RuntimeError, match="保存终态失败"):
        asyncio.run(case.runtime.run_in_context(case.db, case.bus, launch, case.scope))
    workflow.wake.assert_called_once()
    case.bus.emit.assert_awaited_once()


@pytest.fixture
def direct(case: SimpleNamespace) -> SimpleNamespace:
    """记录从现场读取、阶段提交到最终回复的顺序，保留真实的直跑入口与三种编排器。"""
    case.runtime.db = case.db
    case.runtime.bind_execution(case.bus)
    case.launch = replace(case.launch, context_id=None)
    case.runtime.llm.stream = Mock(wraps=case.runtime.llm.stream)
    trace = Mock()
    for name in (
        "load_workflow_turn", "freeze_workflow_plan", "record_workflow_route",
        "read_runtime_config", "record_workflow_merge", "checkpoint_workflow",
        "complete_workflow_turn", "end_workflow_turn", "load_model_artifacts",
    ):
        trace.attach_mock(getattr(workflow, name), name)
    trace.attach_mock(case.runtime.tool_resolver.resolve, "resolve")
    trace.attach_mock(case.runtime.llm.complete_structured, "route")
    trace.attach_mock(case.runtime.llm.stream, "merge")
    trace.attach_mock(case.run, "member")
    trace.attach_mock(case.db.commit, "commit")
    trace.attach_mock(case.db.rollback, "rollback")
    trace.attach_mock(case.bus.emit, "emit")
    case.trace = trace
    return case


@pytest.mark.parametrize("mode", list(WorkflowMode))
def test_normal_workflow_commits_before_external_calls_and_stages_final_answer(
    direct: SimpleNamespace, mode: WorkflowMode,
) -> None:
    case = direct
    workflow.freeze_workflow_plan.return_value = replace(case.plan, mode=mode)
    asyncio.run(case.runtime._produce(case.db, case.launch))
    assert case.run.await_args.args[2].allowed_tools == case.tools
    assert case.run.await_args.kwargs["scoped"].visible == {"mcp__test__change"}
    events = [call.args[0].to_dict() for call in case.bus.emit.await_args_list]
    assert [event["type"] for event in events[:2]] == ["session_ready", "turn_start"]
    expected = "合并建议" if mode == WorkflowMode.PARALLEL else "评审建议"
    assert [event["text"] for event in events if event["type"] == "text_delta"] == [expected]
    assert events[-1]["type"] == "turn_end"
    reply = workflow.complete_workflow_turn.await_args.args[3]
    assert reply.content == [{"kind": "text", "text": expected}]
    workflow.wake.assert_called_once_with(case.successor)
    workflow.end_workflow_turn.assert_not_awaited()
    # 进度附带的路由或汇总输入和水位要在同一事务提交。所有外部等待期间都应无未提交操作。
    pending = []
    batches = []
    for name, args, _ in case.trace.method_calls:
        if name == "commit":
            batches.append(pending)
            pending = []
        elif name in ("resolve", "member", "route", "merge", "load_model_artifacts", "emit"):
            assert not pending, (name, pending)
            if name == "emit" and args[0].to_dict()["type"] == "workflow_progress":
                assert len(batches) == 2 + args[0].sequence
        else:
            pending.append(name)
    assert batches[:2] == [["load_workflow_turn"], ["freeze_workflow_plan"]]
    assert all(batch[-1] == "checkpoint_workflow" for batch in batches[2:])
    if mode == WorkflowMode.LLM_ROUTING:
        assert ["record_workflow_route", "checkpoint_workflow"] in batches
    if mode == WorkflowMode.PARALLEL:
        assert ["record_workflow_merge", "checkpoint_workflow"] in batches
    # 最后一次提交留给后台执行包装层，最终回复和终态由同一个操作写入。
    assert pending == ["complete_workflow_turn"]


@pytest.mark.parametrize(
    ("mode", "failed_commit", "steps", "member_calls"),
    [
        (WorkflowMode.SEQUENTIAL, 2, [], 0),
        (WorkflowMode.LLM_ROUTING, 4, ["routing:running"], 0),
        (WorkflowMode.PARALLEL, 5, ["member:running", "member:running"], 2),
        (
            WorkflowMode.PARALLEL, 7,
            ["member:running", "member:running", "member:done", "member:done"], 2,
        ),
    ],
)
def test_normal_workflow_stops_at_uncommitted_plan_or_progress(
    direct: SimpleNamespace, mode: WorkflowMode, failed_commit: int,
    steps: list[str], member_calls: int,
) -> None:
    case = direct
    workflow.freeze_workflow_plan.return_value = replace(case.plan, mode=mode)

    async def commit() -> None:
        if case.db.commit.await_count == failed_commit:
            # 让并行成员同时回报，另一个成员必须等待失败事务结束。
            await asyncio.sleep(0)
            case.db.in_transaction.return_value = True
            raise RuntimeError("未确认写入")

    async def rollback() -> None:
        case.db.in_transaction.return_value = False

    case.db.commit.side_effect = commit
    case.db.rollback.side_effect = rollback
    asyncio.run(case.runtime._produce(case.db, case.launch))
    events = [call.args[0].to_dict() for call in case.bus.emit.await_args_list]
    progress = [event["progress"] for event in events if event["type"] == "workflow_progress"]
    assert [f"{step['phase']}:{step['status']}" for step in progress] == steps
    assert events[-1]["error"]["code"] == "WORKFLOW_RUN_FAILED"
    assert "未确认写入" not in str(events[-1])
    assert case.db.commit.await_count == failed_commit
    assert case.run.await_count == member_calls
    case.db.rollback.assert_awaited_once()
    operations = [name for name, *_ in case.trace.method_calls]
    assert operations.index("rollback") < operations.index("end_workflow_turn")
    if failed_commit == 2:
        assert [event["type"] for event in events] == ["session_ready", "error"]
        case.bus.reserve.assert_not_awaited()
    else:
        case.bus.release.assert_awaited_once_with(len(steps) + 1)
    if failed_commit == 5:
        workflow.record_workflow_merge.assert_not_awaited()
    case.runtime.llm.stream.assert_not_called()
    workflow.complete_workflow_turn.assert_not_awaited()
    workflow.end_workflow_turn.assert_awaited_once_with(
        case.db, case.launch.session_id, case.launch.turn_id, "failed",
    )


def test_normal_parallel_workflow_still_isolates_member_business_failure(
    direct: SimpleNamespace,
) -> None:
    case = direct
    workflow.freeze_workflow_plan.return_value = replace(case.plan, mode=WorkflowMode.PARALLEL)
    case.run.side_effect = [AgentException.message("成员未返回有效成果"), "评审建议"]
    asyncio.run(case.runtime._produce(case.db, case.launch))
    second = case.plan.members[1]
    workflow.record_workflow_merge.assert_awaited_once_with(
        case.db, case.launch.turn_id, (second.agent_id,),
    )
    events = [call.args[0].to_dict() for call in case.bus.emit.await_args_list]
    progress = [event["progress"] for event in events if event["type"] == "workflow_progress"]
    assert [step["status"] for step in progress if step["phase"] == "member"] == [
        "running", "running", "failed", "done",
    ]
    case.runtime.llm.stream.assert_called_once()
    workflow.complete_workflow_turn.assert_awaited_once()
    workflow.end_workflow_turn.assert_not_awaited()


def test_normal_parallel_workflow_stops_on_member_persistence_timeout(
    direct: SimpleNamespace,
) -> None:
    case = direct
    workflow.freeze_workflow_plan.return_value = replace(case.plan, mode=WorkflowMode.PARALLEL)
    case.run.side_effect = [DatabaseTimeoutError("成员提交超时"), "评审建议"]
    asyncio.run(case.runtime._produce(case.db, case.launch))
    assert case.run.await_count == 2
    workflow.record_workflow_merge.assert_not_awaited()
    case.runtime.llm.stream.assert_not_called()
    workflow.complete_workflow_turn.assert_not_awaited()
    workflow.end_workflow_turn.assert_awaited_once_with(
        case.db, case.launch.session_id, case.launch.turn_id, "failed",
    )


def test_normal_workflow_cancels_pending_progress_without_publishing(
    direct: SimpleNamespace,
) -> None:
    case = direct
    case.db.commit.side_effect = [None, None, asyncio.CancelledError()]
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(case.runtime._produce(case.db, case.launch))
    case.db.rollback.assert_awaited_once()
    case.bus.release.assert_awaited_once_with(1)
    events = [call.args[0].to_dict()["type"] for call in case.bus.emit.await_args_list]
    assert events == ["session_ready", "turn_start"]
    case.run.assert_not_awaited()
    workflow.complete_workflow_turn.assert_not_awaited()
    workflow.end_workflow_turn.assert_not_awaited()
    workflow.wake.assert_not_called()


def test_normal_workflow_rolls_back_partial_reply_before_staging_failure(
    direct: SimpleNamespace,
) -> None:
    case = direct
    case.db.in_transaction.return_value = True
    workflow.complete_workflow_turn.side_effect = DatabaseTimeoutError("终态写入超时")
    asyncio.run(case.runtime._produce(case.db, case.launch))
    operations = [name for name, *_ in case.trace.method_calls]
    assert operations[-4:] == ["complete_workflow_turn", "rollback", "end_workflow_turn", "emit"]
    workflow.end_workflow_turn.assert_awaited_once_with(
        case.db, case.launch.session_id, case.launch.turn_id, "failed",
    )
    workflow.wake.assert_called_once_with(case.successor)
    assert case.bus.emit.await_args.args[0].to_dict()["error"]["code"] == "WORKFLOW_RUN_FAILED"


def test_workflow_admission_keeps_routing_page_and_original_message(
    case: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    launch = case.launch
    default = ExecutionTarget("team", uuid4())
    target = ExecutionTarget("workflow", launch.workflow_id)
    routing = ExecutionRouting(default=default, target=target, mentioned=True)
    page = {"build_id": str(uuid4()), "selected": []}
    attachments = [case.start.question.artifacts[0].artifact_id]
    handle = ExecutionHandle(launch.turn_id, launch.session_id, "0-0")
    monkeypatch.setattr(workflow, "replay_client_input", AsyncMock(return_value=None))
    monkeypatch.setattr(workflow, "preview_message", AsyncMock())
    monkeypatch.setattr(workflow, "admit_message", AsyncMock())
    monkeypatch.setattr(workflow, "commit_admission", AsyncMock(return_value=handle))
    agent = SimpleNamespace(start=AsyncMock())
    service = AgentService(
        agent_runner=lambda: agent, workflow_runner=lambda: case.runtime, cancel_turn=AsyncMock()
    )
    result = asyncio.run(
        service.chat(
            case.db,
            launch.session_id,
            case.start.question.text,
            workflow_id=launch.workflow_id,
            routing=routing,
            client_input_id="input-1",
            artifact_ids=attachments,
            application_context=page,
        )
    )
    assert result is handle
    agent.start.assert_not_awaited()
    message = workflow.preview_message.await_args.args[1]
    assert message.routing == routing
    assert message.workflow_id == target.id
    assert message.application_context == page
    assert message.artifact_ids == attachments
    assert message.client_input_id == "input-1"
    text = case.start.question.text
    workflow.replay_client_input.assert_awaited_once_with(case.db, message, text)
    workflow.admit_message.assert_awaited_once_with(case.db, message, text, None)

    team = ExecutionRouting(default=default, target=default)
    asyncio.run(
        service.chat(case.db, launch.session_id, "继续", team_definition_id=default.id, routing=team)
    )
    agent.start.assert_awaited_once_with(
        case.db, launch.session_id, "继续", agent_id=None, team_definition_id=default.id, routing=team
    )
    asyncio.run(service.chat(case.db, None, "普通消息"))
    assert agent.start.await_args.kwargs == {"agent_id": None}
