"""运行 Agent 和 Workflow 子代理循环，验证公开任务、提交顺序和中断语义。"""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from itertools import count
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException, DatabaseTimeoutError
from core.event_bus import RunStreamBus
from core.events import StreamEvent
from harness.app.ports import (
    ModelEventKind,
    ModelSettings,
    ModelStreamEvent,
    ModelTurnResult,
    ResolvedModel,
)
from harness.bootstrap import builtin_harness
from harness.domain.context import Context
from harness.domain.messages import ToolCall, UserMessage
from harness.domain.prompts.collaboration import COLLABORATION_RULES
from harness.domain.review import Decision
from harness.domain.roles.subagent import AgentType, SubAgentSpec
from harness.domain.tool import ToolCaller
from runtime import calls, subagent
from runtime.collaboration_context import CollaborationContext
from runtime.workflow import member_call
from session.service import ModelOptionsView
from task.service import TaskService
from tools.service import LedgerTicket


@pytest.fixture
def member(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    db = AsyncMock(spec=AsyncSession)
    bus = AsyncMock(spec=RunStreamBus)
    bus.reserve.side_effect = count(1)
    opened = AsyncMock(return_value=uuid4())
    finished = AsyncMock(return_value=True)
    monkeypatch.setattr(subagent, "open_subagent_run", opened)
    monkeypatch.setattr(subagent, "finish_subagent_run", finished)
    case = SimpleNamespace(
        db=db, bus=bus, opened=opened, finished=finished, events=[], commits=[],
        error=None, report="报告", contexts=[],
    )

    async def emit(event: StreamEvent) -> None:
        case.events.append(event.to_dict())
        case.commits.append(db.commit.await_count)

    async def stream(context: Context, settings: ModelSettings) -> AsyncIterator[ModelStreamEvent]:
        case.contexts.append(context)
        if case.error is not None:
            raise case.error
        result = ModelTurnResult(text=case.report, stop_reason="stop")
        yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result)

    bus.emit.side_effect = emit
    model = SimpleNamespace(provider="openai", model="test", stream=stream)
    case.runner = builtin_harness().subagent_runner(bus=bus, db=db, llm=model)
    case.spec = SubAgentSpec(
        AgentType.GENERAL_PURPOSE,
        "做代码审查",
        agent_id=uuid4(),
        agent_name="评审",
        allowed_tools=(),
        tool_profile="workflow_node",
        omit_inherited_memory=True,
    )
    case.session_id = uuid4()
    case.parent = member_call(uuid4(), case.spec.agent_id)
    case.agent_parent = ToolCaller.lead(case.parent.run_id).key("delegate-call")
    case.context = CollaborationContext(UserMessage("核对首页"), materials="草稿原始源码")
    return case


@pytest.mark.parametrize("summary", ["核实列表", ""])
def test_workflow_only_shows_summary_after_start_commit(
    member: SimpleNamespace, summary: str,
) -> None:
    prompt = member.context.for_member("核实列表")
    operation = member.runner.run(
        member.session_id, prompt, member.spec, parent=member.parent,
        task_summary=summary,
    )
    assert asyncio.run(operation) == member.report
    member.opened.assert_awaited_once()
    assert member.opened.await_args.args[1].parent == member.parent
    assert member.events[0]["parent_id"] == member.parent.tool_use_id
    request = member.contexts[0]
    assert request.messages == (prompt,)
    assert member.context.materials not in request.instruction
    assert COLLABORATION_RULES in request.instruction
    public = summary or member.spec.public_name
    assert member.opened.await_args.args[1].prompt == public
    assert member.events[0]["task"] == public
    assert member.context.materials not in str(member.events)
    assert [event["sub_type"] for event in member.events] == ["turn_start", "turn_end"]
    assert member.commits == [1, 2]
    member.finished.assert_awaited_once_with(
        member.db, member.opened.return_value, member.report, None, stream_offset=1
    )


@pytest.mark.parametrize("empty", [False, True])
def test_member_failure_preserves_cause_without_exposing_details(
    member: SimpleNamespace, empty: bool,
) -> None:
    if empty:
        member.report = "   "
    else:
        member.error = RuntimeError("内部错误详情")
    operation = member.runner.run(
        member.session_id, member.context.for_member(), member.spec, parent=member.parent,
        task_summary="检查首页",
    )
    with pytest.raises(AgentException if empty else RuntimeError) as error:
        asyncio.run(operation)
    if not empty:
        assert error.value is member.error
    assert member.commits == [1, 2]
    assert [event["sub_type"] for event in member.events] == ["turn_start", "error"]
    safe_message = member.events[-1]["error"]["message"]
    assert "成员执行失败" in safe_message
    assert "内部错误详情" not in str(member.events)
    member.finished.assert_awaited_once_with(
        member.db, member.opened.return_value, None, safe_message, stream_offset=1
    )


def test_stopped_member_cannot_report_success(member: SimpleNamespace) -> None:
    member.finished.return_value = False
    operation = member.runner.run(
        member.session_id, "检查", member.spec, parent=member.parent, task_summary="检查"
    )
    with pytest.raises(AgentException, match="成员任务已停止"):
        asyncio.run(operation)
    member.bus.release.assert_awaited_once_with(1)
    assert [event["sub_type"] for event in member.events] == ["turn_start", "error"]


def test_member_commit_failure_rolls_back_before_failure_record(member: SimpleNamespace) -> None:
    member.db.commit.side_effect = [None, RuntimeError("提交失败"), None]
    operation = member.runner.run(
        member.session_id, "检查", member.spec, parent=member.parent, task_summary="检查"
    )
    with pytest.raises(RuntimeError, match="提交失败"):
        asyncio.run(operation)
    member.bus.release.assert_awaited_once_with(1)
    actions = [call[0] for call in member.db.method_calls]
    assert actions == ["commit", "commit", "rollback", "commit"]
    assert member.finished.await_args.kwargs["stream_offset"] == 2
    assert [event["sub_type"] for event in member.events] == ["turn_start", "error"]
    assert member.commits == [1, 3]


def test_workflow_start_commit_failure_stops_before_model_or_event(member: SimpleNamespace) -> None:
    member.db.commit.side_effect = RuntimeError("提交失败")
    operation = member.runner.run(
        member.session_id, "检查", member.spec, parent=member.parent, task_summary="检查"
    )
    with pytest.raises(RuntimeError, match="提交失败"):
        asyncio.run(operation)
    member.opened.assert_awaited_once()
    member.db.commit.assert_awaited_once()
    member.finished.assert_not_awaited()
    assert not member.events
    assert not member.contexts


def test_cancelled_member_releases_reserved_offset(member: SimpleNamespace) -> None:
    member.finished.side_effect = asyncio.CancelledError
    operation = member.runner.run(
        member.session_id, "检查", member.spec, parent=member.parent, task_summary="检查"
    )
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(operation)
    member.bus.release.assert_awaited_once_with(1)
    assert [event["sub_type"] for event in member.events] == ["turn_start"]


def test_failed_persistence_never_reuses_released_offset(member: SimpleNamespace) -> None:
    member.error = RuntimeError("模型失败")
    member.finished.side_effect = RuntimeError("写入失败")
    operation = member.runner.run(
        member.session_id, "检查", member.spec, parent=member.parent, task_summary="检查"
    )
    with pytest.raises(RuntimeError, match="模型失败"):
        asyncio.run(operation)
    member.bus.release.assert_awaited_once_with(1)
    assert member.events[-1]["sub_type"] == "error"
    assert member.bus.emit.await_args.args[0].sequence is None


def test_agent_tool_leaves_commit_to_its_caller(member: SimpleNamespace) -> None:
    spec = replace(member.spec, tool_profile="delegate")
    operation = member.runner.run(
        member.session_id, "普通委派", spec, parent=member.agent_parent
    )
    assert asyncio.run(operation) == member.report
    member.db.commit.assert_not_awaited()
    assert member.opened.await_args.args[1].prompt == "普通委派"
    assert member.events[0]["parent_id"] == member.agent_parent.tool_use_id
    assert COLLABORATION_RULES not in member.contexts[0].instruction


@pytest.mark.parametrize(
    ("independent", "reads_configuration"),
    [(True, True), (True, False), (False, True)],
    ids=["workflow", "workflow-without-transaction", "agent"],
)
def test_only_independent_member_releases_model_resolution_transaction(
    member: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch,
    independent: bool,
    reads_configuration: bool,
) -> None:
    db = member.db
    options = ModelOptionsView(uuid4(), uuid4(), "fast", None, {})
    read = AsyncMock(return_value=options)
    monkeypatch.setattr(subagent, "read_session_options", read)
    runner = builtin_harness().subagent_runner(bus=member.bus, db=db)
    db.in_transaction.return_value = False

    async def commit() -> None:
        db.in_transaction.return_value = False

    async def stream(context: Context, settings: ModelSettings) -> AsyncIterator[ModelStreamEvent]:
        assert db.in_transaction() == (reads_configuration and not independent)
        assert db.commit.await_count == (1 + int(reads_configuration) if independent else 0)
        result = ModelTurnResult(text="已核实", stop_reason="stop")
        yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result)

    async def resolve(*args: object, **kwargs: object) -> ResolvedModel:
        assert args[0] is db
        db.in_transaction.return_value = reads_configuration
        client = SimpleNamespace(provider="openai", model="test", stream=stream)
        return ResolvedModel.from_client(client)

    db.commit.side_effect = commit
    monkeypatch.setattr(runner.models, "resolve", resolve)
    spec = member.spec if independent else replace(member.spec, tool_profile="delegate")
    operation = runner.run(
        member.session_id, "核实列表", spec,
        parent=member.parent if independent else member.agent_parent,
        user_id=options.user_id if reads_configuration else None,
        workspace_id=options.workspace_id if reads_configuration else None,
        task_summary="检查" if independent else None,
    )
    assert asyncio.run(operation) == "已核实"
    if reads_configuration:
        read.assert_awaited_once_with(db, member.session_id)
    else:
        read.assert_not_awaited()
    assert member.commits == ([1, 2 + int(reads_configuration)] if independent else [0, 0])


def test_member_configuration_commit_failure_stops_before_model_request(
    member: SimpleNamespace, monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = member.db
    options = ModelOptionsView(uuid4(), uuid4(), "fast", None, {})
    monkeypatch.setattr(subagent, "read_session_options", AsyncMock(return_value=options))
    runner = builtin_harness().subagent_runner(bus=member.bus, db=db)
    resolved = ResolvedModel.from_client(member.runner.llm)
    monkeypatch.setattr(runner.models, "resolve", AsyncMock(return_value=resolved))
    db.in_transaction.return_value = True
    db.commit.side_effect = [None, DatabaseTimeoutError("配置读取事务提交超时"), None]
    operation = runner.run(
        member.session_id, "读取配置", member.spec, parent=member.parent,
        user_id=options.user_id, workspace_id=options.workspace_id, task_summary="检查",
    )
    with pytest.raises(DatabaseTimeoutError, match="配置读取事务提交超时"):
        asyncio.run(operation)
    db.rollback.assert_awaited_once()
    assert not member.contexts
    assert [event["sub_type"] for event in member.events] == ["turn_start", "error"]
    assert member.finished.await_args.args[2] is None


@pytest.fixture
def tool_member(member: SimpleNamespace, monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    """连续查询两次任务列表，记录同一批次内事务与事件的先后次序。"""
    db = member.db
    db.in_transaction.return_value = False
    member.spec = replace(member.spec, allowed_tools=("TaskList",))
    member.model_commits = []
    requests = [ToolCall(str(i), "TaskList", {}) for i in range(2)]
    monkeypatch.setattr(TaskService, "list_by_session", AsyncMock(return_value=[]))

    async def start(*args: object) -> LedgerTicket:
        assert args[0] is db
        db.in_transaction.return_value = True
        return LedgerTicket(uuid4(), 1)

    async def commit() -> None:
        db.in_transaction.return_value = False

    async def stream(context: Context, settings: ModelSettings) -> AsyncIterator[ModelStreamEvent]:
        member.model_commits.append(db.commit.await_count)
        if len(member.model_commits) == 1:
            result = ModelTurnResult(tool_calls=requests, stop_reason="tool_use")
        else:
            results = context.messages[-2:]
            assert [item.tool_call_id for item in results] == ["0", "1"]
            assert [item.content for item in results] == ["(no tasks)", "(no tasks)"]
            result = ModelTurnResult(text=member.report, stop_reason="stop")
        yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result)

    db.commit.side_effect = commit
    member.runner.llm.stream = stream
    decisions = [Decision.allow(call.arguments, source="test") for call in requests]
    member.runner.reviewer = SimpleNamespace(review=AsyncMock(side_effect=decisions))
    monkeypatch.setattr(calls, "start_call", AsyncMock(side_effect=start))
    monkeypatch.setattr(calls, "finish_call", AsyncMock(return_value=()))
    return member


@pytest.mark.parametrize("independent", [True, False], ids=["workflow", "agent"])
def test_only_member_commits_tools_before_results_and_next_model_request(
    tool_member: SimpleNamespace, independent: bool,
) -> None:
    member = tool_member
    spec = member.spec if independent else replace(member.spec, tool_profile="delegate")
    operation = member.runner.run(
        member.session_id, "核实列表", spec,
        parent=member.parent if independent else member.agent_parent,
        task_summary="检查" if independent else None,
    )
    assert asyncio.run(operation) == member.report
    assert calls.start_call.await_count == calls.finish_call.await_count == 2
    assert member.model_commits == ([1, 2] if independent else [0, 0])
    assert member.commits == ([1, 2, 2, 3] if independent else [0, 0, 0, 0])
    assert [event["sub_type"] for event in member.events] == [
        "turn_start", "tool_result", "tool_result", "turn_end",
    ]


def test_member_tool_batch_failure_does_not_publish_or_continue(
    tool_member: SimpleNamespace,
) -> None:
    member = tool_member
    member.db.commit.side_effect = [None, DatabaseTimeoutError("工具批次提交超时"), None]
    operation = member.runner.run(
        member.session_id, "检查", member.spec, parent=member.parent, task_summary="检查"
    )
    with pytest.raises(DatabaseTimeoutError, match="工具批次提交超时"):
        asyncio.run(operation)
    member.db.rollback.assert_awaited_once()
    assert member.model_commits == [1]
    assert [event["sub_type"] for event in member.events] == ["turn_start", "error"]
    assert member.finished.await_args.args[2] is None
