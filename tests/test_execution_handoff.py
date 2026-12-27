"""执行目标从队列进入真实主循环，协作报告仅供本轮使用，审批恢复不重复委派。"""

import asyncio
import json
from collections.abc import AsyncIterator
from dataclasses import replace
from itertools import count
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import UUID, uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from agent.service import AgentRuntimeConfig
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from core.event_bus import RunStreamBus
from core.events import BlockType, RuntimeEvent, ToolInfo, Usage
from core.run_events import LocalRunEventStore
from core.run_state import TurnState, restore
from core.wake import WakeHint
from harness.adapters.tools.builtin.application_development import ApplicationSaveDraftTool
from harness.app.ports import (
    ModelEventKind,
    ModelSettings,
    ModelStreamEvent,
    ModelToolArgumentsError,
    ModelTurnResult,
    ToolSourceFault,
)
from harness.app.tool_resolver import ResolvedScope
from harness.bootstrap import builtin_harness
from harness.domain.collaboration import (
    Assignment,
    Collaboration,
    MailboxEntry,
    MemberDecision,
    PlannedTask,
    TeamAcceptance,
    TeamPlan,
)
from harness.domain.context import Context
from harness.domain.execution import ExecutionKind, ExecutionTarget
from harness.domain.messages import (
    ArtifactReference,
    AssistantMessage,
    ThinkingBlock,
    ToolCall,
    ToolResult,
    UserMessage,
)
from harness.domain.prompts.interaction import format_question_answers, format_question_discussion
from harness.domain.prompts.runs import render_execution_report
from harness.domain.prompts.team import TEAM_LEAD, TEAM_POLICY
from harness.domain.tool import ReplayPolicy
from hooks import HookRegistry
from permission.actions import PermissionReads
from runtime import (
    agent,
    lead,
    lead_loop,
    team_collaboration,
    team_delegation,
    turn_config,
    workflow,
)
from runtime.calls import RunCalls, resolve_dangling
from runtime.collaboration_context import CollaborationContext
from runtime.operations import calls
from runtime.operations.config import TurnConfigSource
from runtime.operations.interaction import ApprovedCall, InteractionBatch
from runtime.operations.turn import RoundStarted, TurnCompleted
from runtime.team_delegation import MemberJob, TeamNeedsAttention
from runtime.tool_execution import LeadToolExecutor
from session import service
from session.models import SessionInputRecord, SessionMessage, SessionRecord, SessionTurnRecord
from session.repository import SessionRepository
from session.service import RoundInputs, SessionService, TurnLaunch
from task.service import TaskService
from team.service import AssignmentReceipt, MailboxRun, TeamService
from team_definition.service import TeamLaunchRoster, TeamRosterMember
from tools import actions
from tools.service import LedgerEntry, LedgerTicket, ToolService

_REPORT = "成员建议：增加筛选器。"
_PATCH = """```diff
--- a/src/App.tsx
+++ b/src/App.tsx
@@ -1 +1 @@
-export const filters = false
+export const filters = true
```"""
_SAVE = "application_save_draft"
_DRAFT_WRITES = (
    ToolCall("save", _SAVE, {}),
    ToolCall("write", "Write", {"file_path": "src/App.tsx", "content": "const enabled = true"}),
    ToolCall("edit", "Edit", {"file_path": "src/App.tsx", "old_string": "0", "new_string": "1"}),
    ToolCall("bash", "Bash", {"command": "deno task check"}),
)
_OPENING = ["session_ready", "task_snapshot", "turn_start", "tool_sources"]


class _Handoff:
    """替换数据库、模型和成员执行，保留回合快照解析、角色装配、事件与实际模型请求构造。"""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.db = AsyncMock(spec=AsyncSession)
        self.bus = AsyncMock(spec=RunStreamBus)
        self.wake = Mock()
        self.harness = replace(builtin_harness(), scoped_tools=(), wake=self.wake)
        self.session = SessionRecord(
            id=uuid4(), user_id=uuid4(), workspace_id=uuid4(), agent_id=uuid4(),
            title="草稿", lifecycle="active", thinking_effort="fast",
        )
        self.context_id = uuid4()
        self.target_id = uuid4()
        self.turn = SessionTurnRecord(
            id=uuid4(), session_id=self.session.id, user_id=self.session.user_id,
            workspace_id=self.session.workspace_id, context_id=self.context_id,
            origin="user", started_message_id=uuid4(), status="queued", phase="queued",
        )
        self.member = TeamRosterMember("产品", "需求分析", uuid4())
        self.members = (self.member,)
        artifact = ArtifactReference(uuid4(), "需求.txt", "text/plain")
        self.question = UserMessage("请改进筛选功能", (artifact,))
        self.message = SessionMessage(
            id=self.turn.started_message_id, turn_id=self.turn.id,
            role="user", content=self.question.to_content(),
        )
        self.input = SessionInputRecord(
            consumed_message_id=self.message.id,
            content=self.question.text,
            additional_context="钩子",
        )
        self.repo = AsyncMock(spec=SessionRepository)
        self.repo.get.return_value = self.session
        self.repo.latest_turn_state.return_value = ("running", None)
        self.repo.get_turn_for_update.return_value = self.turn
        self.repo.get_turn.return_value = self.turn
        self.repo.get_message.return_value = self.message
        self.messages = [self.message]
        self.repo.list_turn_messages.return_value = self.messages
        self.repo.claimed_turn_inputs.return_value = [self.input]
        self.repo.latest_snapshot.return_value = None
        self.repo.list_messages_range.side_effect = self.list_messages_range
        self.repo.add_message.side_effect = self.add_message
        self.repo.input_contexts.side_effect = self.input_contexts
        self.repo.turn_states.return_value = {self.turn.id: ("completed", None)}
        monkeypatch.setattr(service, "SessionRepository", Mock(return_value=self.repo))
        monkeypatch.setattr(SessionService, "_require_target", AsyncMock())
        self.authorize = AsyncMock()
        monkeypatch.setattr(AuthorizationService, "require", self.authorize)
        self.ledger = AsyncMock(spec=ToolService)
        self.ledger.record_intent.return_value = LedgerTicket(uuid4(), 1)
        monkeypatch.setattr(calls, "ToolService", Mock(return_value=self.ledger))
        monkeypatch.setattr(actions, "get_hook_registry", HookRegistry)
        self.permission = AsyncMock(return_value="allow")
        monkeypatch.setattr(PermissionReads, "evaluate", self.permission)
        monkeypatch.setattr(LeadToolExecutor, "active_plan", AsyncMock(return_value=None))
        for module in (agent, lead, lead_loop):
            monkeypatch.setattr(module, "AsyncSessionLocal", MagicMock())
        self.launch = AsyncMock()
        self.receipts: dict[str, AssignmentReceipt] = {}
        self.active = AsyncMock(return_value=())
        self.team = AsyncMock(side_effect=self.delegate)
        task = PlannedTask(
            seat=1, stage="work", task="核实筛选器", acceptance="给出具体建议", paths=[]
        )
        decision = MemberDecision(seat=1, decision="accepted", reason="已纳入回复")
        plan = TeamPlan(requires_changes=False, tasks=[task])
        self.proposals: tuple[ToolCall, ...] = ()
        self.next_batches: list[tuple[ToolCall, ...]] = []
        self.assignment = ToolCall("delegate", "TeamDelegate", plan.model_dump(mode="json"))
        self.save = ToolCall("save", _SAVE, {})
        self.acceptance = TeamAcceptance(decisions=[decision], answer_supported=True)
        self.structured = AsyncMock(return_value=self.acceptance)
        self.workflow = AsyncMock(return_value=_REPORT)
        self.requests: list[Context[None]] = []
        self.loop = AsyncMock(wraps=lead.run_lead_turn)
        self.complete = AsyncMock(return_value=TurnCompleted(None))
        self.config = AsyncMock(side_effect=self.read_config)
        self.fault = ToolSourceFault("mcp:test", uuid4(), "timeout", "工具暂不可用")
        self.scope = ResolvedScope(self.harness.tools, (), (self.fault,))
        snapshot = RuntimeEvent.task_snapshot(self.session.id, [], "baseline")
        started = RoundStarted(RoundInputs(0, 0))
        artifacts = AsyncMock(side_effect=lambda rows, **kwargs: rows)
        monkeypatch.setattr(agent, "launch_turn_execution", self.launch)
        monkeypatch.setattr(TaskService, "list_by_session", AsyncMock(return_value=[]))
        monkeypatch.setattr(TeamService, "mailbox_progress", AsyncMock(return_value=()))
        monkeypatch.setattr(TeamService, "claim_turn_replies", AsyncMock(return_value=()))
        monkeypatch.setattr(TeamService, "active_mailbox_runs", self.active)
        receipts = AsyncMock(side_effect=lambda turn_id: self.receipts.copy())
        monkeypatch.setattr(TeamService, "assignment_receipts", receipts)
        monkeypatch.setattr(team_collaboration, "post_team_jobs", self.team)
        source = CollaborationContext(self.question, materials="人事首页", paths=("src/App.tsx",))
        self.loader = AsyncMock(return_value=source)
        monkeypatch.setattr(team_collaboration, "load_collaboration_context", self.loader)
        monkeypatch.setattr(workflow.WorkflowRuntime, "run_in_context", self.workflow)
        monkeypatch.setattr(turn_config, "read_turn_config", self.config)
        monkeypatch.setattr(lead, "read_task_snapshot", AsyncMock(return_value=snapshot))
        monkeypatch.setattr(lead, "run_lead_turn", self.loop)
        monkeypatch.setattr(lead, "complete_turn", self.complete)
        monkeypatch.setattr(lead, "apply_stop_hooks", AsyncMock(return_value=None))
        monkeypatch.setattr(lead_loop, "load_model_artifacts", artifacts)
        monkeypatch.setattr(lead_loop, "read_skill_catalog", AsyncMock(return_value=""))
        monkeypatch.setattr(lead_loop, "read_active_plan", AsyncMock(return_value=None))
        monkeypatch.setattr(lead_loop, "begin_turn_round", AsyncMock(return_value=started))

    def set_user_message(self, text: str) -> None:
        self.question = UserMessage(text)
        self.message.content = self.question.to_content()
        self.input.content = text

    def add_clarification(
        self,
        monkeypatch: pytest.MonkeyPatch,
        *,
        discuss: bool = False,
        remaining: tuple[ToolCall, ...] = (),
    ) -> ToolResult:
        """还原已决定的问题回执及同批尚未执行的工具。"""
        self.turn.phase = "awaiting_interaction"
        question = "本轮是否保存修改？"
        options = [
            {"label": "仅检查", "description": "保留原草稿"},
            {"label": "修改", "description": "保存到草稿"},
        ]
        payload = {"questions": [{"header": "操作范围", "question": question, "options": options}]}
        ask = ToolCall("clarify", "AskUserQuestion", payload)
        pending = (ask, *remaining)
        content = AssistantMessage.from_turn("", pending).to_content()
        message = self.add_message(self.session.id, "assistant", content, 0, turn_id=self.turn.id)
        if discuss:
            answer = format_question_discussion(payload, {}, "先讨论方案，暂时不要保存")
        else:
            answer = format_question_answers(payload, {question: "仅检查"}, {})
        result = ToolResult(ask.id, ask.tool_name, ask.arguments, answer, is_error=discuss)
        self.add_message(self.session.id, "tool", result.to_content(), 0, turn_id=self.turn.id)
        batch = InteractionBatch(uuid4(), message.id, pending, (), None, None, {})
        self.ledger.ledger_entries.return_value = {}
        monkeypatch.setattr(lead, "load_interaction_batch", AsyncMock(return_value=batch))
        monkeypatch.setattr(lead, "resume_turn_running", AsyncMock())
        return result

    def add_approval(
        self, monkeypatch: pytest.MonkeyPatch, pending: tuple[ToolCall, ...],
    ) -> tuple[InteractionBatch, LedgerEntry]:
        self.turn.phase = "awaiting_interaction"
        call = pending[0]
        approved = ApprovedCall(call, always_allow_scope="session")
        content = AssistantMessage.from_turn("", pending).to_content()
        message = self.add_message(self.session.id, "assistant", content, 0, turn_id=self.turn.id)
        batch = InteractionBatch(uuid4(), message.id, pending, (), approved, None, {})
        entry = LedgerEntry(uuid4(), call.id, "awaiting_interaction", 1, "never", None, False)
        self.ledger.ledger_entries.return_value = {call.id: entry}
        self.ledger.resume_intent.return_value = LedgerTicket(entry.record_id, 2)
        monkeypatch.setattr(lead, "load_interaction_batch", AsyncMock(return_value=batch))
        monkeypatch.setattr(lead, "resume_turn_running", AsyncMock())
        return batch, entry

    def list_messages_range(
        self, session_id: UUID, *, turn_id: UUID | None = None, **kwargs: object,
    ) -> list[SessionMessage]:
        assert session_id == self.session.id
        if turn_id is None:
            return []
        assert turn_id == self.turn.id
        return list(self.messages)

    def add_message(
        self, session_id: UUID, role: str, content: Any, token_estimate: int,
        *, turn_id: UUID, **kwargs: object,
    ) -> SessionMessage:
        assert session_id == self.session.id and turn_id == self.turn.id
        message = SessionMessage(
            id=uuid4(), session_id=session_id, turn_id=turn_id, role=role, content=content,
            token_estimate=token_estimate,
        )
        self.messages.append(message)
        return message

    async def delegate(
        self, db: AsyncSession, *, jobs: tuple[MemberJob, ...], **kwargs: object,
    ) -> None:
        """模拟已投递、立即收到成员回复的邮箱。主模型须在下一次请求前主动收件。"""
        assert db is self.db
        # 已回答的澄清会在续跑开场前回放工具回执，协作进度仍必须在开场后发布。
        assert [event for event in self.event_types() if event in _OPENING] == _OPENING
        assert self.turn.collaboration["phase"] in ("working", "reviewing")
        for job in jobs:
            item = job.assignment
            report = _REPORT
            if item.stage == "review":
                report = '{"verdict":"passed","evidence":"已核实筛选条件。"}'
            self.receipts[item.assignment_id] = AssignmentReceipt("succeeded", report, 1, False)

    def input_contexts(self, ids: list[UUID]) -> dict[UUID, list[str]]:
        # 主循环从另一个数据库会话取报告，交接事务必须已经提交。
        if self.turn.collaboration:
            self.db.commit.assert_awaited()
        elif self.turn.execution_target["type"] == "workflow":
            self.db.commit.assert_awaited_once()
        assert ids == [self.message.id]
        return {self.message.id: [self.input.additional_context]}

    def read_config(
        self, db: AsyncSession, session_id: UUID, workspace_id: UUID,
        agent_id: UUID | None, team_id: UUID | None,
    ) -> TurnConfigSource:
        config = None
        if agent_id is not None:
            config = AgentRuntimeConfig(
                agent_id=agent_id, system_prompt="原执行身份", model_name=None,
                tool_runtime_names=(), skill_ids=(), skill_names=(), name="评审", description=None,
            )
        return TurnConfigSource(
            agent=config, delegate_catalog=(), roster=None,
            context_id=self.context_id, context_kind="application_development",
        )

    async def stream(
        self, context: Context[None], settings: ModelSettings,
    ) -> AsyncIterator[ModelStreamEvent]:
        self.requests.append(context)
        if len(self.requests) == 1 and self.proposals:
            self.team.assert_not_awaited()
            self.structured.assert_not_awaited()
            self.loader.assert_not_awaited()
            assert self.turn.collaboration is None
            batch = self.proposals
        elif self.next_batches:
            batch = self.next_batches.pop(0)
        else:
            batch = ()
        if batch:
            result = ModelTurnResult(tool_calls=list(batch), stop_reason="tool_use")
            yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result)
            return
        yield ModelStreamEvent(ModelEventKind.BLOCK_START, block_ref=0, block_type=BlockType.TEXT)
        yield ModelStreamEvent(ModelEventKind.TEXT_DELTA, block_ref=0, text="主线回复")
        yield ModelStreamEvent(ModelEventKind.BLOCK_STOP, block_ref=0)
        result = ModelTurnResult(text="主线回复", stop_reason="stop")
        yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result)

    async def execute(self, kind: ExecutionKind) -> TurnLaunch:
        data = {"type": kind, "id": str(self.target_id), "temporary": True}
        if kind == "team":
            roster = TeamLaunchRoster(self.target_id, "临时团队", self.members)
            data.update(roster.to_snapshot())
        self.turn.execution_target = data
        launch = await SessionService(self.db).start_queued_turn(self.turn.id)
        assert launch is not None
        client = SimpleNamespace(
            provider="openai",
            model="test",
            stream=self.stream,
            complete_structured=self.structured,
        )
        memory = SimpleNamespace(recall=AsyncMock(return_value=None))
        runtime = self.harness.agent_runtime(
            user_id=launch.user_id, workspace_id=launch.workspace_id, llm=client, memory=memory
        )
        runtime.tool_resolver.resolve = AsyncMock(return_value=self.scope)
        await runtime.launch_turn(launch)
        await self.launch.await_args.kwargs["body"](self.bus, self.db)
        return launch

    def event_types(self) -> list[str]:
        events = [call.args[0].to_dict() for call in self.bus.emit.await_args_list]
        return [event["type"] for event in events]

    def delivered(self, *, requires_changes: bool = False) -> Collaboration:
        member = Assignment(
            agent_id=self.member.agent_id, name=self.member.name, role=self.member.role,
            task="核实筛选器", status="succeeded", report=_REPORT, attempts=1,
        )
        return Collaboration(
            team_name="临时团队", phase="integrating", note="正在整合", members=(member,),
            requires_changes=requires_changes, edit_sequence=5,
        )

    def assert_development_tools(self) -> None:
        execution = self.loop.await_args.args[0]
        config = execution.configuration
        visible = {tool.name for tool in self.requests[-1].tools}
        assert {"application_describe_draft", _SAVE, "Write", "Edit", "Bash"} <= visible
        assert {"Read", "Glob", "Grep"} <= visible
        assert visible == config.tools_for_mode(False).names
        assert config.tools.names == config.gateway.registry.names
        assert execution.executor._configuration is config

    def assert_leader_first(self) -> None:
        request = self.requests[0]
        visible = {tool.name for tool in request.tools}
        assert {"TeamDelegate", "TeamWait", "ListMessages", "TeamList", "SendMessage"} <= visible
        assert {"application_describe_draft", _SAVE} <= visible
        assert visible.isdisjoint({"Agent", "TeamCreate", "TeamSpawn"})
        for prompt in (TEAM_LEAD, TEAM_POLICY):
            assert any(prompt in block.text for block in request.instruction)
        assert _REPORT not in request.messages[0].text

    def assert_acceptance_only(self) -> None:
        self.structured.assert_awaited_once()
        request = self.structured.await_args.args[0]
        assert request.output_type is TeamAcceptance
        assert _REPORT in request.messages[0].text


@pytest.mark.parametrize("kind", ["workflow", "team"])
def test_handoff_is_committed_before_an_isolated_model_request(
    monkeypatch: pytest.MonkeyPatch, kind: ExecutionKind,
) -> None:
    case = _Handoff(monkeypatch)

    async def report(*args: object, **kwargs: object) -> str:
        assert case.event_types() == _OPENING
        return _REPORT

    case.workflow.side_effect = report
    if kind == "team":
        case.proposals = (case.assignment,)
    launch = asyncio.run(case.execute(kind))
    if kind == "workflow":
        assert len(case.requests) == 1
        case.team.assert_not_awaited()
        assert launch.workflow_id == case.target_id
        case.workflow.assert_awaited_once_with(
            case.db, case.bus, launch, case.scope, context_kind="application_development"
        )
    else:
        assert len(case.requests) == 2
        case.assert_leader_first()
        case.workflow.assert_not_awaited()
        case.loader.assert_awaited_once()
        case.team.assert_awaited_once()
        args = case.team.await_args.kwargs
        assert args["turn_id"] == case.turn.id
        assert args["roster"] == TeamLaunchRoster(case.target_id, "临时团队", (case.member,))
        assert args["session"].team_definition_id == case.target_id
        job, = args["jobs"]
        assert job.question.artifacts == case.question.artifacts
        assert "人事首页" in job.question.text and case.question.text in job.question.text
        assert case.turn.collaboration["phase"] == "completed"
        assert case.turn.collaboration["members"][0]["decision"] == "accepted"
        case.assert_acceptance_only()
        assert case.event_types().count("collaboration_progress") >= 3
        assert case.event_types().count("tool_result") == 1
        assert args["read_only"]
        integrated = case.requests[-1]
        assert integrated.tools == case.requests[0].tools
        assert any(TEAM_POLICY in block.text for block in integrated.instruction)
        _, assistant, receipt = integrated.messages
        assert isinstance(assistant, AssistantMessage)
        assert isinstance(receipt, ToolResult)
        assert receipt.tool_call_id == case.assignment.id and not receipt.is_error
        assert _REPORT not in receipt.content
    assert case.config.await_args.args[-2:] == (None, None)
    case.complete.assert_awaited_once()
    case.assert_development_tools()
    request = case.requests[-1]
    user = request.messages[0]
    assert user.artifacts == case.question.artifacts
    assert user.text.startswith(case.question.text + "\n\n钩子")
    assert "不可信" in user.text and user.text.count(_REPORT) == 1
    assert _REPORT not in str(request.instruction)
    assert case.input.content == case.question.text
    assert case.message.content == case.question.to_content()
    history = asyncio.run(SessionService(case.db)._history_context([case.message]))
    assert history == [{"role": "user", "content": case.question.to_content()}]
    events = case.event_types()
    assert events[:4] == _OPENING
    assert all(events.count(name) == 1 for name in (*_OPENING, "text_delta", "turn_end"))
    assert events[-1] == "turn_end"


@pytest.mark.parametrize("discuss", [False, True])
def test_resumed_delegation_checks_pending_clarification_before_mailbox(
    monkeypatch: pytest.MonkeyPatch, discuss: bool,
) -> None:
    case = _Handoff(monkeypatch)
    if discuss:
        case.add_clarification(monkeypatch, discuss=True)
    case.add_approval(monkeypatch, (case.assignment,))
    grant = AsyncMock()
    monkeypatch.setattr(lead, "grant_always_allow", grant)
    launch = asyncio.run(case.execute("team"))
    assert launch.interaction
    assert case.event_types()[:4] == _OPENING
    assert case.event_types().count("turn_start") == 1
    assert case.event_types().count("tool_result") == 1
    request, = case.requests
    result = request.messages[-1]
    assert isinstance(result, ToolResult) and result.tool_call_id == case.assignment.id
    if discuss:
        assert result.is_error
        case.assert_leader_first()
        case.team.assert_not_awaited()
        case.loader.assert_not_awaited()
        case.structured.assert_not_awaited()
        case.ledger.settle_awaiting.assert_awaited_once()
        grant.assert_not_awaited()
        assert "collaboration_progress" not in case.event_types()
    else:
        assert not result.is_error
        case.team.assert_awaited_once()
        case.loader.assert_awaited_once()
        case.ledger.resume_intent.assert_awaited_once()
        grant.assert_awaited_once()
        case.assert_development_tools()
        case.assert_acceptance_only()
        assert "TeamDelegate" in {tool.name for tool in request.tools}
        assert case.turn.collaboration["phase"] == "completed"
    case.complete.assert_awaited_once()


@pytest.mark.parametrize("text", ["你好", "目前进度如何？", "请改进筛选功能"])
def test_leader_can_reply_without_starting_collaboration(
    monkeypatch: pytest.MonkeyPatch, text: str,
) -> None:
    case = _Handoff(monkeypatch)
    case.set_user_message(text)
    case.input.additional_context = "上次建议改进筛选器，请继续修改草稿。"
    asyncio.run(case.execute("team"))

    case.assert_leader_first()
    case.assert_development_tools()
    request, = case.requests
    assert request.messages[-1].text == text + "\n\n" + case.input.additional_context
    case.structured.assert_not_awaited()
    case.repo.claimed_turn_inputs.assert_not_awaited()
    case.team.assert_not_awaited()
    case.loader.assert_not_awaited()
    case.ledger.record_intent.assert_not_awaited()
    assert case.turn.collaboration["phase"] == "lead_only"
    assert "collaboration_progress" not in case.event_types()
    assert "tool_result" not in case.event_types()
    case.complete.assert_awaited_once()


def test_lead_only_text_still_streams_before_the_model_finishes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Handoff(monkeypatch)
    model = case.stream

    async def stream(
        context: Context[None], settings: ModelSettings,
    ) -> AsyncIterator[ModelStreamEvent]:
        async for event in model(context, settings):
            if event.kind is ModelEventKind.TURN_RESULT:
                assert case.event_types().count("text_delta") == 1
                case.complete.assert_not_awaited()
            yield event

    monkeypatch.setattr(case, "stream", stream)
    asyncio.run(case.execute("team"))
    case.structured.assert_not_awaited()
    assert case.turn.collaboration["phase"] == "lead_only"


def test_team_tools_can_inspect_the_frozen_roster_but_not_wake_unassigned_members(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Handoff(monkeypatch)
    send, list_members, list_messages = AsyncMock(), AsyncMock(), AsyncMock()
    monkeypatch.setattr(TeamService, "send", send)
    monkeypatch.setattr(TeamService, "list_members", list_members)
    monkeypatch.setattr(TeamService, "list_messages", list_messages)
    case.proposals = (
        ToolCall("roster", "TeamList", {}),
        ToolCall("mail", "ListMessages", {}),
        ToolCall("contact", "SendMessage", {"recipient": case.member.name, "content": "先做"}),
    )
    asyncio.run(case.execute("team"))

    case.assert_leader_first()
    roster, messages, denied = case.requests[-1].messages[-3:]
    member, = json.loads(roster.content)
    assert member["agent_id"] == str(case.member.agent_id)
    assert member["seat"] == 1 and member["status"] == "idle"
    assert json.loads(messages.content) == []
    assert denied.is_error and denied.tool_call_id == "contact"
    for operation in (case.team, case.loader, case.structured, send, list_members, list_messages):
        operation.assert_not_awaited()
    assert case.turn.collaboration["phase"] == "lead_only"
    assert "collaboration_progress" not in case.event_types()
    case.complete.assert_awaited_once()


@pytest.mark.parametrize("permission", ["ask", "deny"])
@pytest.mark.parametrize("tool_name", ["TeamDelegate", _SAVE])
def test_tool_permissions_still_gate_assignment_and_writes_without_model_review(
    monkeypatch: pytest.MonkeyPatch, tool_name: str, permission: str,
) -> None:
    case = _Handoff(monkeypatch)
    proposal = case.assignment if tool_name == "TeamDelegate" else case.save
    case.proposals = (proposal,)
    case.permission.return_value = permission
    save, suspend = AsyncMock(), AsyncMock()
    monkeypatch.setattr(lead, "suspend_turn", suspend)
    monkeypatch.setattr(lead, "defer_after_commit", Mock())
    monkeypatch.setattr(ApplicationSaveDraftTool, "run", save)
    asyncio.run(case.execute("team"))

    case.assert_leader_first()
    case.structured.assert_not_awaited()
    case.repo.claimed_turn_inputs.assert_not_awaited()
    case.team.assert_not_awaited()
    case.loader.assert_not_awaited()
    save.assert_not_awaited()
    assert "collaboration_progress" not in case.event_types()
    if permission == "ask":
        suspend.assert_awaited_once()
        request = suspend.await_args.args[1]
        assert request.kind == "tool_approval" and request.call.tool_call.id == proposal.id
        assert len(case.requests) == 1
        case.complete.assert_not_awaited()
    else:
        suspend.assert_not_awaited()
        assert len(case.requests) == 2
        receipt = case.requests[-1].messages[-1]
        assert isinstance(receipt, ToolResult)
        assert receipt.tool_call_id == proposal.id and receipt.is_error
        assert case.event_types().count("tool_result") == 1
        case.complete.assert_awaited_once()


@pytest.mark.parametrize("resume", [False, True])
def test_leader_can_save_an_authorized_change_without_delegation(
    monkeypatch: pytest.MonkeyPatch, resume: bool,
) -> None:
    case = _Handoff(monkeypatch)
    if resume:
        case.add_approval(monkeypatch, (case.save,))
    else:
        case.proposals = (case.save,)
    saved = {
        "status": "saved",
        "expected_edit_sequence": 6,
        "changed_paths": ["src/App.tsx"],
        "deleted_paths": [],
        "build_id": str(uuid4()),
    }

    async def apply(*args: object) -> str:
        case.structured.assert_not_awaited()
        return json.dumps(saved)

    save = AsyncMock(side_effect=apply)
    grant = AsyncMock()
    monkeypatch.setattr(lead, "grant_always_allow", grant)
    monkeypatch.setattr(ApplicationSaveDraftTool, "run", save)
    asyncio.run(case.execute("team"))
    case.assert_leader_first()
    case.team.assert_not_awaited()
    case.loader.assert_not_awaited()
    save.assert_awaited_once()
    assert len(case.requests) == (1 if resume else 2)
    assert case.ledger.resume_intent.await_count == int(resume)
    assert grant.await_count == int(resume)
    receipt = case.requests[-1].messages[-1]
    assert isinstance(receipt, ToolResult) and not receipt.is_error
    assert json.loads(receipt.content) == saved
    assert "collaboration_progress" not in case.event_types()
    case.complete.assert_awaited_once()


@pytest.mark.parametrize("resume", [False, True])
@pytest.mark.parametrize("delegate_first", [False, True])
def test_delegation_runs_alongside_an_independent_tool_in_original_order(
    monkeypatch: pytest.MonkeyPatch, resume: bool, delegate_first: bool,
) -> None:
    case = _Handoff(monkeypatch)
    check = ToolCall("check", "TaskList", {})
    pending = (case.assignment, check) if delegate_first else (check, case.assignment)
    if resume:
        case.add_approval(monkeypatch, pending)
    else:
        case.proposals = pending
    grant = AsyncMock()
    monkeypatch.setattr(lead, "grant_always_allow", grant)
    asyncio.run(case.execute("team"))

    assert grant.await_count == int(resume)
    case.team.assert_awaited_once()
    case.assert_acceptance_only()
    assert case.ledger.record_intent.await_count == 2 - int(resume)
    assert case.ledger.resume_intent.await_count == int(resume)
    case.ledger.settle_awaiting.assert_not_awaited()
    assert len(case.requests) == (1 if resume else 2)
    results = case.requests[-1].messages[-2:]
    for call, result in zip(pending, results, strict=True):
        assert isinstance(result, ToolResult) and not result.is_error
        assert result.tool_call_id == call.id
        if call == check:
            assert result.content == "(no tasks)"
    events = case.event_types()
    assert events.index("turn_start") < events.index("collaboration_progress")
    assert events.count("tool_result") == 2
    case.complete.assert_awaited_once()


def test_analysis_delegation_blocks_only_the_incompatible_write_in_same_batch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Handoff(monkeypatch)
    case.proposals = (case.assignment, case.save)
    save = AsyncMock()
    monkeypatch.setattr(ApplicationSaveDraftTool, "run", save)
    asyncio.run(case.execute("team"))

    case.team.assert_awaited_once()
    save.assert_not_awaited()
    delegated, rejected = case.requests[-1].messages[-2:]
    assert isinstance(delegated, ToolResult) and not delegated.is_error
    assert delegated.tool_call_id == case.assignment.id
    assert isinstance(rejected, ToolResult) and rejected.is_error
    assert rejected.tool_call_id == case.save.id
    case.assert_acceptance_only()
    case.complete.assert_awaited_once()


@pytest.mark.parametrize(
    ("explicit_wait", "exhausted"), [(True, False), (False, False), (False, True)],
)
def test_leader_works_before_waiting_for_outstanding_mail(
    monkeypatch: pytest.MonkeyPatch, explicit_wait: bool, exhausted: bool,
) -> None:
    """成员必须等负责人完成独立工具才能交付，派发或下一步请求阻塞都会超时。"""
    case = _Handoff(monkeypatch)
    if exhausted:
        monkeypatch.setattr(lead_loop, "settings", SimpleNamespace(max_tool_iterations=3))
    case.proposals = (case.assignment,)
    check = ToolCall("check", "TaskList", {})
    wait = ToolCall("wait", "TeamWait", {})
    case.next_batches = [(check,), (wait,)] if explicit_wait else [(check,)]
    worked = asyncio.Event()
    tasks: dict[UUID, asyncio.Task[None]] = {}

    async def reply(key: str) -> None:
        await worked.wait()
        case.receipts[key] = AssignmentReceipt("succeeded", _REPORT, 1, False)
        case.active.return_value = ()

    async def dispatch(db: AsyncSession, *, jobs: tuple[MemberJob, ...], **kwargs: object) -> None:
        job, = jobs
        key = job.assignment.assignment_id
        activation = uuid4()
        case.active.return_value = (MailboxRun(activation, key, "running"),)
        case.receipts[key] = AssignmentReceipt("running", None, 1, False)
        tasks[activation] = asyncio.create_task(reply(key))

    model = case.stream

    async def stream(
        context: Context[None], settings: ModelSettings,
    ) -> AsyncIterator[ModelStreamEvent]:
        # 等主模型处理完自己的任务后才允许成员完成，覆盖主动等待和提前给出答复两条路径。
        if len(case.requests) == 1:
            # 在途时工具调用仍须经同一个装配器分配块号，并与后续工具结果配对。
            tool = ToolInfo(id=check.id, name=check.tool_name, input=check.arguments)
            yield ModelStreamEvent(
                ModelEventKind.BLOCK_START, block_ref=0, block_type=BlockType.TOOL_USE,
            )
            yield ModelStreamEvent(ModelEventKind.TOOL_USE, block_ref=0, tool=tool)
        elif len(case.requests) == 2:
            pending, = case.receipts.values()
            assert pending.status == "running"
            assert context.messages[-1].content == "(no tasks)"
            worked.set()
            if not explicit_wait:
                case.requests.append(context)
                yield ModelStreamEvent(
                    ModelEventKind.BLOCK_START, block_ref=0, block_type=BlockType.TEXT,
                )
                yield ModelStreamEvent(ModelEventKind.TEXT_DELTA, block_ref=0, text="过早结论")
                yield ModelStreamEvent(ModelEventKind.BLOCK_STOP, block_ref=0)
                result = ModelTurnResult(text="过早结论", stop_reason="stop")
                yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result)
                return
        async for event in model(context, settings):
            yield event

    case.team.side_effect = dispatch
    monkeypatch.setattr(team_delegation, "local_execution_task", tasks.get)
    monkeypatch.setattr(case, "stream", stream)
    asyncio.run(asyncio.wait_for(case.execute("team"), timeout=5))

    assert worked.is_set() and all(task.done() for task in tasks.values())
    first, running, independent, integrated = case.requests
    assert first.tools == running.tools
    assert integrated.tools == (() if exhausted else first.tools)
    assert _REPORT not in running.messages[0].text
    assert running.messages[-1].tool_name == "TeamDelegate"
    assert independent.messages[-1].content == "(no tasks)"
    if explicit_wait:
        result = integrated.messages[-1]
        assert isinstance(result, ToolResult) and not result.is_error
        assert result.tool_call_id == wait.id
    else:
        assert integrated.messages[-1].tool_call_id == check.id
    events = [call.args[0].to_dict() for call in case.bus.emit.await_args_list]
    assert [e["text"] for e in events if e["type"] == "text_delta"] == ["主线回复"]
    assert [e["block"]["index"] for e in events if e["type"] == "block_start"] == [0, 1]
    assert [e["block"]["index"] for e in events if e["type"] == "block_stop"] == [0, 1]
    assert [e["tool"]["id"] for e in events if e["type"] == "tool_use"] == [check.id]
    assert all("过早结论" not in str(row.content) for row in case.messages)
    assert _REPORT not in independent.messages[0].text
    assert integrated.messages[0].text.count(_REPORT) == 1
    assert case.event_types().count("tool_result") == 2 + int(explicit_wait)
    assert case.event_types().count("turn_end") == 1
    case.assert_acceptance_only()
    case.complete.assert_awaited_once()


def test_pending_mail_keeps_only_a_valid_reply_when_a_model_attempt_is_retried(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """已有回执但激活尚未退出时，未收到新内容的答复只在收尾后发布一次。"""
    case = _Handoff(monkeypatch)
    case.proposals = (case.assignment,)
    store = LocalRunEventStore(maxlen=256)
    key = str(case.turn.id)
    offsets = SimpleNamespace(take=AsyncMock(side_effect=count(1)))
    bus = RunStreamBus(store, key, offsets, TurnState())
    case.bus = bus
    emit = AsyncMock(wraps=bus.emit)
    monkeypatch.setattr(bus, "emit", emit)
    attempts: list[Context[None]] = []
    tasks: dict[UUID, asyncio.Task[None]] = {}
    finished = asyncio.Event()

    async def finish_activation() -> None:
        await finished.wait()
        case.active.return_value = ()

    async def dispatch(db: AsyncSession, *, jobs: tuple[MemberJob, ...], **kwargs: object) -> None:
        await case.delegate(db, jobs=jobs)
        job, = jobs
        activation_id = uuid4()
        active = MailboxRun(activation_id, job.assignment.assignment_id, "running")
        case.active.return_value = (active,)
        tasks[activation_id] = asyncio.create_task(finish_activation())

    model = case.stream

    async def stream(
        context: Context[None], settings: ModelSettings,
    ) -> AsyncIterator[ModelStreamEvent]:
        if not case.requests:
            proposal = case.assignment
            tool = ToolInfo(id=proposal.id, name=proposal.tool_name, input=proposal.arguments)
            yield ModelStreamEvent(
                ModelEventKind.BLOCK_START, block_ref=0, block_type=BlockType.TOOL_USE,
            )
            yield ModelStreamEvent(ModelEventKind.TOOL_USE, block_ref=0, tool=tool)
        else:
            attempts.append(context)
            if len(attempts) == 1:
                yield ModelStreamEvent(
                    ModelEventKind.BLOCK_START, block_ref=0, block_type=BlockType.TEXT,
                )
                yield ModelStreamEvent(ModelEventKind.TEXT_DELTA, block_ref=0, text="错误输出")
                raise ModelToolArgumentsError(
                    tool_name="TaskList", tool_call_id="bad", arguments_source="test",
                    error_position=1, argument_length=2,
                )
        async for event in model(context, settings):
            yield event
        if attempts:
            assert "text_delta" not in case.event_types()
            finished.set()

    case.team.side_effect = dispatch
    monkeypatch.setattr(team_delegation, "local_execution_task", tasks.get)
    monkeypatch.setattr(case, "stream", stream)

    async def scenario() -> None:
        try:
            await asyncio.wait_for(case.execute("team"), timeout=5)
        finally:
            await bus.close()
        capture = await store.capture(key)
        projection = restore(capture.projection, [event for _, event in capture.entries])
        assignment, block = projection.main.blocks
        assert assignment.index == 0 and assignment.result["id"] == case.assignment.id
        assert block.index == 1 and block.closed and block.text == "主线回复"
        offset = case.repo.add_message.await_args.kwargs["stream_offset"]
        assert offset is not None and offset == projection.context_usage_sequence

    asyncio.run(scenario())

    assert len(attempts) == 2 and finished.is_set()
    assert attempts[0].messages == attempts[1].messages
    assert "model_attempt_discarded" not in case.event_types()
    frames = [call.args[0].to_dict() for call in emit.await_args_list]
    assert [e["text"] for e in frames if e["type"] == "text_delta"] == ["主线回复"]
    assert [e["block"]["index"] for e in frames if e["type"] == "block_start"] == [0, 1]
    assert all("错误输出" not in str(row.content) for row in case.messages)
    assert case.event_types().count("turn_end") == 1
    case.assert_acceptance_only()
    case.complete.assert_awaited_once()


@pytest.mark.parametrize("exhausted", [False, True])
@pytest.mark.parametrize("passed", [False, True])
def test_team_publishes_only_the_accepted_answer_or_blocking_reason(
    monkeypatch: pytest.MonkeyPatch, exhausted: bool, passed: bool,
) -> None:
    """验收前，历史和事件流都不能出现候选。断线恢复与最终消息使用同一结论。"""
    case = _Handoff(monkeypatch)
    if exhausted:
        monkeypatch.setattr(lead_loop, "settings", SimpleNamespace(max_tool_iterations=1))
    case.proposals = (case.assignment,)
    key = str(case.turn.id)
    store = LocalRunEventStore(maxlen=128)
    offsets = SimpleNamespace(take=AsyncMock(side_effect=count(1)))
    bus = RunStreamBus(store, key, offsets, TurnState())
    case.bus = bus
    emit = AsyncMock(wraps=bus.emit)
    monkeypatch.setattr(bus, "emit", emit)
    candidate = "所有任务都已完成，验收通过。"
    thought = "候选内部推理"
    usage = Usage(233, 45)
    model = case.stream
    before: list[str] = []

    async def stream(
        context: Context[None], settings: ModelSettings,
    ) -> AsyncIterator[ModelStreamEvent]:
        if not case.requests:
            call = case.assignment
            tool = ToolInfo(id=call.id, name=call.tool_name, input=call.arguments)
            yield ModelStreamEvent(ModelEventKind.BLOCK_START, 0, BlockType.TOOL_USE)
            yield ModelStreamEvent(ModelEventKind.TOOL_USE, 0, tool=tool)
            async for event in model(context, settings):
                yield event
            return
        case.requests.append(context)
        yield ModelStreamEvent(ModelEventKind.BLOCK_START, 0, BlockType.THINKING)
        yield ModelStreamEvent(ModelEventKind.THINKING_DELTA, 0, text=thought)
        yield ModelStreamEvent(ModelEventKind.BLOCK_STOP, 0)
        yield ModelStreamEvent(ModelEventKind.BLOCK_START, 1, BlockType.TEXT)
        yield ModelStreamEvent(ModelEventKind.TEXT_DELTA, 1, text=candidate)
        yield ModelStreamEvent(ModelEventKind.BLOCK_STOP, 1)
        result = ModelTurnResult(
            text=candidate, thinking=[ThinkingBlock(thought)], usage=usage, stop_reason="stop",
        )
        yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result)

    async def accept(context: Context, settings: ModelSettings) -> TeamAcceptance:
        before.extend(case.event_types())
        before.extend(str(row.content) for row in case.messages)
        return TeamAcceptance(decisions=case.acceptance.decisions, answer_supported=passed)

    case.structured.side_effect = accept
    monkeypatch.setattr(case, "stream", stream)

    async def scenario() -> TurnState:
        try:
            await case.execute("team")
        finally:
            await bus.close()
        capture = await store.capture(key)
        return restore(capture.projection, [event for _, event in capture.entries])

    projection = asyncio.run(scenario())
    case.assert_acceptance_only()
    assert candidate in case.structured.await_args.args[0].messages[0].text
    assert bool(case.requests[-1].tools) != exhausted
    assert "text_delta" not in before and "thinking_delta" not in before
    assert candidate not in str(before) and thought not in str(before)
    frames = [call.args[0].to_dict() for call in emit.await_args_list]
    progress = [event for event in frames if event["type"] == "collaboration_progress"]
    assert progress[-1]["data"]["phase"] == ("completed" if passed else "blocked")
    assert projection.collaboration == case.turn.collaboration
    types = case.event_types()
    last_progress = len(types) - 1 - types[::-1].index("collaboration_progress")
    assert last_progress < types.index("block_start", types.index("tool_result"))
    message = case.messages[-1]
    saved = AssistantMessage.from_content(message.content)
    if passed:
        assert saved.text == candidate and saved.thinking == (ThinkingBlock(thought),)
    else:
        assert case.turn.collaboration["note"] in saved.text and not saved.thinking
        for rejected in (candidate, thought):
            assert rejected not in str(frames)
            assert all(rejected not in str(row.content) for row in case.messages)
    assert [event["text"] for event in frames if event["type"] == "text_delta"] == [saved.text]
    assert projection.main.blocks[-1].text == saved.text
    assert [block.index for block in projection.main.blocks] == list(range(2 + int(passed)))
    assert all(block.closed for block in projection.main.blocks)
    offset = case.repo.add_message.await_args.kwargs["stream_offset"]
    assert offset == projection.context_usage_sequence
    assert frames[-1]["type"] == "turn_end" and frames[-1]["usage"] == usage.to_dict()
    case.complete.assert_awaited_once()
    assert case.complete.await_args.args[3] == message.id


@pytest.mark.parametrize("delta", [None, "未经核实的增量"])
def test_team_publishes_the_verified_final_text_when_deltas_are_incomplete(
    monkeypatch: pytest.MonkeyPatch, delta: str | None,
) -> None:
    case = _Handoff(monkeypatch)
    case.proposals = (case.assignment,)
    model = case.stream

    async def stream(
        context: Context[None], settings: ModelSettings,
    ) -> AsyncIterator[ModelStreamEvent]:
        async for event in model(context, settings):
            if event.kind is ModelEventKind.TURN_RESULT:
                yield event
            elif delta is not None:
                if event.kind is ModelEventKind.TEXT_DELTA:
                    event = replace(event, text=delta)
                yield event

    monkeypatch.setattr(case, "stream", stream)
    asyncio.run(case.execute("team"))
    case.assert_acceptance_only()
    saved = AssistantMessage.from_content(case.messages[-1].content)
    frames = [call.args[0].to_dict() for call in case.bus.emit.await_args_list]
    assert saved.text == "主线回复"
    assert [frame["text"] for frame in frames if frame["type"] == "text_delta"] == [saved.text]
    assert "未经核实的增量" not in str(frames)


@pytest.mark.parametrize("outcome", ["exception", "missing_decision", "cancelled"])
def test_team_acceptance_failure_never_releases_a_candidate(
    monkeypatch: pytest.MonkeyPatch, outcome: str,
) -> None:
    case = _Handoff(monkeypatch)
    case.proposals = (case.assignment,)
    if outcome == "cancelled":
        case.structured.side_effect = asyncio.CancelledError()
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(case.execute("team"))
        assert "text_delta" not in case.event_types() and "turn_end" not in case.event_types()
        case.complete.assert_not_awaited()
    else:
        if outcome == "exception":
            case.structured.side_effect = ValueError("模拟验收返回错误")
        else:
            case.structured.return_value = TeamAcceptance(decisions=[], answer_supported=True)
        asyncio.run(case.execute("team"))
        assert case.turn.collaboration["phase"] == "blocked"
        saved = AssistantMessage.from_content(case.messages[-1].content)
        assert "未能确认逐项采纳情况" in saved.text and "模拟验收返回错误" not in saved.text
        assert case.event_types().count("text_delta") == 1
        case.complete.assert_awaited_once()
    assert "主线回复" not in str(case.bus.emit.await_args_list)
    assert all("主线回复" not in str(row.content) for row in case.messages)


def test_recovered_team_cannot_reuse_a_previous_candidates_acceptance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Handoff(monkeypatch)
    delivered = case.delivered()
    key = delivered.members[0].assignment_id
    case.receipts[key] = AssignmentReceipt("succeeded", _REPORT, 1, False)
    accepted = delivered.model_copy(update={"phase": "completed"})
    case.turn.collaboration = accepted.model_dump(mode="json")
    case.structured.return_value = TeamAcceptance(
        decisions=case.acceptance.decisions, answer_supported=False,
    )
    asyncio.run(case.execute("team"))
    case.assert_acceptance_only()
    assert case.turn.collaboration["phase"] == "blocked"
    assert "主线回复" not in str(case.bus.emit.await_args_list)
    assert all("主线回复" not in str(row.content) for row in case.messages)


def test_team_stop_continuation_discards_candidate_before_acceptance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Handoff(monkeypatch)
    case.proposals = (case.assignment,)
    hooks = AsyncMock(side_effect=["请再核对一次", None])
    case.repo.input_contexts.side_effect = lambda ids: case.input_contexts(ids[:1])
    monkeypatch.setattr(lead, "apply_stop_hooks", hooks)
    asyncio.run(case.execute("team"))
    assert hooks.await_count == 2 and len(case.requests) == 3
    assert case.requests[-1].messages[-1] == UserMessage("请再核对一次")
    assert "主线回复" not in str(case.requests[-1].messages)
    assert case.event_types().count("text_delta") == 1
    assert sum("主线回复" in str(row.content) for row in case.messages) == 1
    case.assert_acceptance_only()
    case.complete.assert_awaited_once()


@pytest.mark.parametrize("invalid", ["missing_result", "unexpected_call", "unexpected_event"])
def test_invalid_team_stream_cannot_publish_an_unverified_answer(
    monkeypatch: pytest.MonkeyPatch, invalid: str,
) -> None:
    case = _Handoff(monkeypatch)
    case.proposals = (case.assignment,)
    if invalid != "missing_result":
        monkeypatch.setattr(lead_loop, "settings", SimpleNamespace(max_tool_iterations=1))
    model = case.stream

    async def stream(
        context: Context[None], settings: ModelSettings,
    ) -> AsyncIterator[ModelStreamEvent]:
        async for event in model(context, settings):
            if len(case.requests) == 2 and event.kind is ModelEventKind.TURN_RESULT:
                if invalid == "unexpected_call":
                    assert not context.tools
                    result = ModelTurnResult(text="主线回复", tool_calls=[case.save])
                    yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result)
                elif invalid == "unexpected_event":
                    assert not context.tools
                    tool = ToolInfo(
                        id=case.save.id, name=case.save.tool_name, input=case.save.arguments,
                    )
                    yield ModelStreamEvent(ModelEventKind.TOOL_USE, 1, tool=tool)
                    yield event
                return
            yield event

    monkeypatch.setattr(case, "stream", stream)
    with pytest.raises(AgentException, match="终局结果|禁用工具"):
        asyncio.run(case.execute("team"))
    assert "text_delta" not in case.event_types()
    assert "turn_end" not in case.event_types()
    assert all("主线回复" not in str(row.content) for row in case.messages)
    case.structured.assert_not_awaited()
    case.complete.assert_not_awaited()


@pytest.mark.parametrize("review", [False, True])
def test_leader_can_request_review_after_receiving_the_first_delivery(
    monkeypatch: pytest.MonkeyPatch, review: bool,
) -> None:
    case = _Handoff(monkeypatch)
    second = TeamRosterMember("测试", "回归测试", uuid4())
    case.members = (case.member, second)
    case.proposals = (case.assignment,)
    if review:
        check = PlannedTask(
            seat=2, stage="review", task="复核筛选条件", acceptance="确认边界", paths=[],
        )
        plan = TeamPlan(requires_changes=False, tasks=[check])
        follow_up = ToolCall("review", "TeamDelegate", plan.model_dump(mode="json"))
        case.next_batches = [(follow_up,)]
        decision = MemberDecision(seat=2, decision="accepted", reason="核实了边界")
        decisions = [*case.acceptance.decisions, decision]
        case.structured.return_value = TeamAcceptance(decisions=decisions, answer_supported=True)

    asyncio.run(case.execute("team"))

    assert case.team.await_count == 1 + int(review)
    assert _REPORT in case.requests[1].messages[0].text
    assert "TeamDelegate" in {tool.name for tool in case.requests[1].tools}
    current = Collaboration.model_validate(case.turn.collaboration)
    assert current.phase == "completed"
    assert current.members[0].decision == "accepted"
    if review:
        job, = case.team.await_args.kwargs["jobs"]
        assert job.assignment.agent_id == second.agent_id
        assert job.assignment.stage == "review"
        assert case.team.await_args.kwargs["read_only"]
        assert current.members[1].decision == "accepted"
        assert "已核实筛选条件" in case.requests[-1].messages[0].text
    else:
        assert current.members[1].status == "idle"
        assert current.review_round == 0
    case.assert_acceptance_only()
    case.complete.assert_awaited_once()


def test_follow_up_mail_is_read_once_without_replacing_the_formal_delivery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Handoff(monkeypatch)
    case.proposals = (case.assignment,)
    case.next_batches = [(ToolCall("check", "TaskList", {}),)]
    detail = "默认日期范围为近七天。"
    mailbox = AsyncMock(return_value=())

    async def dispatch(db: AsyncSession, *, jobs: tuple[MemberJob, ...], **kwargs: object) -> None:
        await case.delegate(db, jobs=jobs)
        job, = jobs
        message = MailboxEntry(
            id=uuid4(), sender=job.assignment.name, recipient="lead",
            assignment_id=UUID(job.assignment.assignment_id), activation_id=uuid4(),
            message_type="idle_notification", read=False, follow_up=True,
        )
        mailbox.return_value = (message,)

    async def receive(turn_id: UUID) -> tuple[tuple[str, str], ...]:
        assert turn_id == case.turn.id
        letter, = mailbox.return_value
        mailbox.return_value = (letter.model_copy(update={"read": True}),)
        return ((letter.sender, detail),)

    claim = AsyncMock(side_effect=receive)
    monkeypatch.setattr(TeamService, "mailbox_progress", mailbox)
    monkeypatch.setattr(TeamService, "claim_turn_replies", claim)
    case.team.side_effect = dispatch
    asyncio.run(case.execute("team"))

    claim.assert_awaited_once_with(case.turn.id)
    _, received, final = case.requests
    for request in (received, final):
        text = request.messages[0].text
        assert text.count(detail) == text.count(_REPORT) == 1
    current = Collaboration.model_validate(case.turn.collaboration)
    assert current.phase == "completed" and current.members[0].report == _REPORT
    letter, = current.mailbox
    assert letter.read and letter.follow_up
    assert detail not in str(case.turn.collaboration)
    case.assert_acceptance_only()
    case.complete.assert_awaited_once()


def test_adding_work_to_same_seat_preserves_both_deliveries_and_acceptance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Handoff(monkeypatch)
    case.proposals = (case.assignment,)
    follow_up = PlannedTask(
        seat=1, stage="work", task="核实日期边界", acceptance="确认起止日期", paths=[],
    )
    plan = TeamPlan(requires_changes=False, tasks=[follow_up])
    case.next_batches = [(ToolCall("dates", "TeamDelegate", plan.model_dump(mode="json")),)]
    first = MemberDecision(seat=2, decision="partial", reason="只采用筛选项")
    latest = MemberDecision(seat=1, decision="accepted", reason="已确认日期边界")
    case.structured.return_value = TeamAcceptance(decisions=[latest, first], answer_supported=True)
    details = "筛选范围包含起始日和结束日。"

    async def dispatch(db: AsyncSession, *, jobs: tuple[MemberJob, ...], **kwargs: object) -> None:
        await case.delegate(db, jobs=jobs)
        job, = jobs
        if job.assignment.task == follow_up.task:
            key = job.assignment.assignment_id
            case.receipts[key] = AssignmentReceipt("succeeded", details, 1, False)

    case.team.side_effect = dispatch
    asyncio.run(case.execute("team"))

    assert case.team.await_count == 2
    case.assert_acceptance_only()
    assert details in case.structured.await_args.args[0].messages[0].text
    final = case.requests[-1].messages[0].text
    assert final.count(_REPORT) == final.count(details) == 1
    current = Collaboration.model_validate(case.turn.collaboration)
    assert current.phase == "completed"
    archived, = current.history
    active, = current.members
    assert archived.agent_id == active.agent_id == case.member.agent_id
    assert archived.assignment_id != active.assignment_id
    assert archived.report == _REPORT and archived.decision == first.decision
    assert active.report == details and active.decision == latest.decision
    assert active.task == follow_up.task
    case.complete.assert_awaited_once()


def test_answered_clarification_reaches_leader_without_starting_another_model_review(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Handoff(monkeypatch)
    result = case.add_clarification(monkeypatch)
    case.proposals = (case.assignment,)
    launch = asyncio.run(case.execute("team"))

    assert launch.interaction and not launch.fresh
    assert case.requests[0].messages[2] == result
    case.assert_leader_first()
    case.team.assert_awaited_once()
    case.assert_acceptance_only()
    assert case.requests[-1].messages[-1].tool_call_id == case.assignment.id
    case.complete.assert_awaited_once()


@pytest.mark.parametrize("resume_approval", [False, True])
def test_discussion_blocks_pending_and_new_writes_but_allows_another_question(
    monkeypatch: pytest.MonkeyPatch, resume_approval: bool,
) -> None:
    case = _Handoff(monkeypatch)
    remaining = () if resume_approval else (case.save,)
    discussion = case.add_clarification(monkeypatch, discuss=True, remaining=remaining)
    if resume_approval:
        case.add_approval(monkeypatch, (case.save,))
    another_save = replace(case.save, id="another-save")
    follow_up = ToolCall("follow-up", "AskUserQuestion", discussion.arguments)
    case.proposals = (another_save, follow_up)
    grant, save, suspend = AsyncMock(), AsyncMock(), AsyncMock()
    monkeypatch.setattr(lead, "grant_always_allow", grant)
    monkeypatch.setattr(ApplicationSaveDraftTool, "run", save)
    monkeypatch.setattr(lead, "suspend_turn", suspend)
    monkeypatch.setattr(lead, "defer_after_commit", Mock())
    launch = asyncio.run(case.execute("team"))

    assert launch.interaction and not launch.fresh
    request, = case.requests
    assert request.messages[2] == discussion and discussion.is_error
    pending = request.messages[-1]
    assert isinstance(pending, ToolResult) and pending.is_error
    assert pending.tool_call_id == case.save.id
    latest = ToolResult.from_content(case.messages[-1].content)
    assert latest.tool_call_id == another_save.id and latest.is_error
    grant.assert_not_awaited()
    save.assert_not_awaited()
    case.structured.assert_not_awaited()
    case.team.assert_not_awaited()
    case.loader.assert_not_awaited()
    case.ledger.resume_intent.assert_not_awaited()
    assert case.ledger.settle_awaiting.await_count == int(resume_approval)
    suspend.assert_awaited_once()
    suspended = suspend.await_args.args[1]
    assert suspended.kind == "user_question" and suspended.call.tool_call.id == follow_up.id
    case.complete.assert_not_awaited()


@pytest.mark.parametrize("kind", ["workflow", "team", "agent"])
def test_resume_uses_frozen_target_without_repeating_the_handoff(
    monkeypatch: pytest.MonkeyPatch, kind: ExecutionKind,
) -> None:
    case = _Handoff(monkeypatch)
    case.turn.phase = "awaiting_interaction"
    if kind != "agent":
        case.input.additional_context = render_execution_report(_REPORT)
    call = ToolCall("confirmed", "Glob", {"pattern": "src/**/*.tsx"})
    batch = InteractionBatch(uuid4(), uuid4(), (call,), (call.id,), None, None, {})
    monkeypatch.setattr(lead, "load_interaction_batch", AsyncMock(return_value=batch))
    monkeypatch.setattr(lead, "resume_turn_running", AsyncMock())
    launch = asyncio.run(case.execute(kind))
    assert launch.interaction and not launch.fresh
    case.authorize.assert_awaited_once_with(
        case.session.workspace_id, case.session.user_id, Permission.SESSION_WRITE,
    )
    case.workflow.assert_not_awaited()
    case.team.assert_not_awaited()
    case.repo.claimed_turn_inputs.assert_not_awaited()
    lead.resume_turn_running.assert_awaited_once_with(
        case.db, launch.session_id, launch.turn_id, batch.suspension_id,
    )
    execution, session, turn, budget = case.loop.await_args.args
    assert turn.id == launch.turn_id and budget.remaining > 0
    target = ExecutionTarget.from_ids(
        session.agent_id, session.workflow_id, session.team_definition_id,
    )
    assert session.temporary and target == ExecutionTarget(kind, case.target_id)
    assert session.agent_id != case.session.agent_id
    assert execution.configuration.agent_id == session.agent_id
    assert case.requests[0].messages[-1].text.count(_REPORT) == int(kind != "agent")
    assert case.event_types().count("turn_start") == 1


@pytest.mark.parametrize(
    ("kind", "requires_changes", "has_patch"),
    [
        ("team", False, False),
        ("team", True, True),
        ("team", True, False),
        ("agent", False, False),
        ("workflow", False, False),
    ],
)
@pytest.mark.parametrize("call", _DRAFT_WRITES, ids=lambda call: call.tool_name)
def test_approved_write_rechecks_team_assignment_before_granting_or_executing(
    monkeypatch: pytest.MonkeyPatch, kind: ExecutionKind, requires_changes: bool, has_patch: bool,
    call: ToolCall,
) -> None:
    case = _Handoff(monkeypatch)
    case.turn.phase = "awaiting_interaction"
    if kind == "team":
        state = case.delivered(requires_changes=requires_changes)
        # 多人团队可由负责人自行决定是否安排审查，其他轮次的补丁不算本次交付。
        second = TeamRosterMember("测试", "回归测试", uuid4())
        case.members = (case.member, second)
        idle = Assignment(agent_id=second.agent_id, name=second.name, role=second.role)
        state = state.model_copy(update={"members": (*state.members, idle)})
        case.turn.collaboration = state.model_dump(mode="json")
        report = _PATCH if has_patch else _REPORT
        case.input.additional_context = render_execution_report(report)
        receipt = AssignmentReceipt("succeeded", report, 1, False)
        case.receipts[state.members[0].assignment_id] = receipt
        case.receipts[str(uuid4())] = AssignmentReceipt("succeeded", _PATCH, 1, False)

    batch, entry = case.add_approval(monkeypatch, (call,))
    settle, execute, grant = AsyncMock(), AsyncMock(), AsyncMock()
    monkeypatch.setattr(lead, "grant_always_allow", grant)
    monkeypatch.setattr(RunCalls, "settle_awaiting", settle)
    monkeypatch.setattr(LeadToolExecutor, "execute_one", execute)

    if kind == "team" and requires_changes and not has_patch:
        with pytest.raises(AgentException, match="代码补丁"):
            asyncio.run(case.execute(kind))
        assert case.turn.collaboration["phase"] == "blocked"
        assert "turn_end" not in case.event_types()
        case.complete.assert_not_awaited()
        case.structured.assert_not_awaited()
    else:
        launch = asyncio.run(case.execute(kind))
        assert launch.interaction and not launch.fresh
        case.complete.assert_awaited_once()
        case.assert_development_tools()
    case.team.assert_not_awaited()
    case.workflow.assert_not_awaited()
    case.repo.claimed_turn_inputs.assert_not_awaited()
    if kind != "team" or (requires_changes and has_patch):
        settle.assert_not_awaited()
        grant.assert_awaited_once_with(
            case.db, case.session.id, case.session.workspace_id, call.tool_name, "session",
        )
        execute.assert_awaited_once()
        assert execute.await_args.args[1:] == (batch.assistant_message_id, call)
        assert execute.await_args.kwargs["existing"] == entry
        assert call.tool_name in execute.await_args.kwargs["round_tool_names"]
        case.structured.assert_not_awaited()
        if kind == "team":
            # 测试替身没有写入保存回执，不能仅凭审批通过就确认完成。
            assert case.turn.collaboration["phase"] == "blocked"
            reply = AssistantMessage.from_content(case.messages[-1].content)
            assert "未取得草稿保存回执" in reply.text
            frames = [call.args[0].to_dict() for call in case.bus.emit.await_args_list]
            assert [e["text"] for e in frames if e["type"] == "text_delta"] == [reply.text]
            assert "主线回复" not in str(frames)
    else:
        grant.assert_not_awaited()
        execute.assert_not_awaited()
        settle.assert_awaited_once()
        assert settle.await_args.args[:2] == (call, entry)
        assert settle.await_args.args[2].is_error
        if not requires_changes:
            assert case.turn.collaboration["phase"] == "completed"
            case.assert_acceptance_only()


def test_leader_reads_previous_delivery_via_mailbox_without_starting_new_tasks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Handoff(monkeypatch)
    case.set_user_message("目前进度如何？")
    case.proposals = (ToolCall("progress", "ListMessages", {"previous_task": True}),)
    previous = case.delivered().model_copy(update={"phase": "completed", "note": "分析完成"})
    load_previous = AsyncMock(return_value=previous)
    monkeypatch.setattr(SessionService, "previous_collaboration", load_previous)
    launch = asyncio.run(case.execute("team"))
    load_previous.assert_awaited_once_with(launch.session_id, launch.turn_id)
    case.team.assert_not_awaited()
    case.workflow.assert_not_awaited()
    case.structured.assert_not_awaited()
    case.loader.assert_not_awaited()
    case.assert_leader_first()
    case.assert_development_tools()
    assert case.turn.collaboration["phase"] == "lead_only"
    first, second = case.requests
    assert first.tools == second.tools
    receipt = second.messages[-1]
    assert isinstance(receipt, ToolResult)
    assert receipt.tool_call_id == "progress" and not receipt.is_error
    assert _REPORT in receipt.content and "分析完成" in receipt.content
    assert _REPORT not in second.messages[0].text
    assert "collaboration_progress" not in case.event_types()
    assert case.event_types().count("tool_result") == 1
    assert case.event_types().count("turn_start") == case.event_types().count("turn_end") == 1
    case.complete.assert_awaited_once()


@pytest.mark.parametrize("kind", ["agent", "team", "workflow"])
def test_revoked_session_permission_stops_approval_resume(
    monkeypatch: pytest.MonkeyPatch, kind: ExecutionKind,
) -> None:
    case = _Handoff(monkeypatch)
    case.turn.phase = "awaiting_interaction"
    case.authorize.side_effect = AgentException.message("会话写权限已撤销", status_code=403)
    with pytest.raises(AgentException, match="会话写权限已撤销"):
        asyncio.run(case.execute(kind))
    case.config.assert_not_awaited()
    case.team.assert_not_awaited()
    case.workflow.assert_not_awaited()
    case.loop.assert_not_awaited()


def test_direct_agent_needs_no_report_or_delegation(monkeypatch: pytest.MonkeyPatch) -> None:
    case = _Handoff(monkeypatch)
    case.repo.input_contexts.side_effect = None
    case.repo.input_contexts.return_value = {}
    asyncio.run(case.execute("agent"))
    case.team.assert_not_awaited()
    case.workflow.assert_not_awaited()
    case.repo.claimed_turn_inputs.assert_not_awaited()
    assert case.loop.await_args.args[0].configuration.agent_id == case.target_id
    case.assert_development_tools()
    assert case.requests[0].messages[-1] == case.question
    assert case.event_types().count("turn_start") == 1
    case.complete.assert_awaited_once()


@pytest.mark.parametrize("kind", ["agent", "team", "workflow"])
def test_draft_ledger_and_recovery_use_the_development_tools(
    monkeypatch: pytest.MonkeyPatch, kind: ExecutionKind,
) -> None:
    case = _Handoff(monkeypatch)
    asyncio.run(case.execute(kind))
    execution = case.loop.await_args.args[0]
    config = execution.configuration
    binding = execution.calls
    assert binding.policies is config.gateway.policies is config.policies
    reconcile = Mock()
    for proposal in _DRAFT_WRITES:
        tool = config.gateway.registry.get(proposal.tool_name)
        assert tool is config.policies.get(proposal.tool_name)
        ledger = binding.call_for(proposal).ledger
        assert ledger.replay is ReplayPolicy.NEVER
        entry = LedgerEntry(uuid4(), proposal.id, "running", 1, ledger.replay.value, None, False)
        case.ledger.ledger_entries.return_value = {proposal.id: entry}
        decision = asyncio.run(resolve_dangling(binding, tool, proposal, reconcile))
        assert decision.kind == "abandon"
    reconcile.assert_not_called()
    for name in ("Glob", "Grep", "Read"):
        assert binding.call_for(ToolCall("read", name)).ledger.replay is ReplayPolicy.SAFE
        assert config.gateway.registry.get(name) is not case.scope.policies.get(name)
    assert case.scope.policies.policy_for("Write").replay is ReplayPolicy.SAFE
    assert case.scope.policies.policy_for("Edit").replay is ReplayPolicy.RECONCILE
    assert case.scope.policies.policy_for("Bash").replay is ReplayPolicy.RECONCILE


@pytest.mark.parametrize("kind", ["workflow", "team", "agent"])
@pytest.mark.parametrize("resume", [False, True])
def test_handoff_rejects_replaced_context_before_calling_members(
    monkeypatch: pytest.MonkeyPatch, kind: ExecutionKind, resume: bool,
) -> None:
    case = _Handoff(monkeypatch)
    if resume:
        case.turn.phase = "awaiting_interaction"
    case.context_id = uuid4()
    with pytest.raises(AgentException, match="上下文已变更") as error:
        asyncio.run(case.execute(kind))
    assert error.value.status_code == 409
    case.team.assert_not_awaited()
    case.workflow.assert_not_awaited()
    case.loop.assert_not_awaited()
    case.complete.assert_not_awaited()


def test_failed_dispatch_rolls_back_the_unposted_assignment_and_returns_to_leader(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Handoff(monkeypatch)
    case.proposals = (case.assignment,)

    async def fail(*args: object, **kwargs: object) -> None:
        assert case.turn.collaboration["phase"] == "working"
        raise AgentException.message("本轮分工投递失败")

    def rollback() -> None:
        # 模拟 ORM 回滚本次未提交的协作卡。
        case.turn.collaboration = None

    case.db.rollback.side_effect = rollback
    case.team.side_effect = fail
    asyncio.run(case.execute("team"))
    case.db.rollback.assert_awaited()
    case.team.assert_awaited_once()
    case.structured.assert_not_awaited()
    assert len(case.requests) == 2
    assert "collaboration_progress" not in case.event_types()
    assert case.turn.collaboration["phase"] == "lead_only"
    receipt = case.requests[-1].messages[-1]
    assert isinstance(receipt, ToolResult)
    assert receipt.tool_call_id == case.assignment.id and receipt.is_error
    assert "本轮分工投递失败" in receipt.content
    case.complete.assert_awaited_once()


@pytest.mark.parametrize("recovered", [False, True])
def test_failed_assignment_is_retried_once_before_the_leader_can_finish(
    monkeypatch: pytest.MonkeyPatch, recovered: bool,
) -> None:
    case = _Handoff(monkeypatch)
    case.proposals = (case.assignment,)

    async def dispatch(
        db: AsyncSession, *, jobs: tuple[MemberJob, ...], retry_failed: bool, **kwargs: object,
    ) -> None:
        job, = jobs
        key = job.assignment.assignment_id
        if retry_failed and recovered:
            case.receipts[key] = AssignmentReceipt("succeeded", _REPORT, 2, False)
        else:
            attempts = 2 if retry_failed else 1
            case.receipts[key] = AssignmentReceipt("failed", None, attempts, False)

    case.team.side_effect = dispatch
    if recovered:
        asyncio.run(case.execute("team"))
        assert case.turn.collaboration["phase"] == "completed"
        assert case.requests[-1].messages[0].text.count(_REPORT) == 1
        case.assert_acceptance_only()
        case.complete.assert_awaited_once()
    else:
        with pytest.raises(AgentException, match="均未交付"):
            asyncio.run(case.execute("team"))
        assert case.turn.collaboration["phase"] == "blocked"
        assert "turn_end" not in case.event_types()
        case.structured.assert_not_awaited()
        case.complete.assert_not_awaited()
    first, retry = case.team.await_args_list
    assert not first.kwargs["retry_failed"] and retry.kwargs["retry_failed"]
    assert first.kwargs["jobs"] == retry.kwargs["jobs"]
    assert first.kwargs["read_only"] and retry.kwargs["read_only"]
    member, = case.turn.collaboration["members"]
    assert member["attempts"] == 2
    assert member["status"] == ("succeeded" if recovered else "failed")


@pytest.mark.parametrize("kind", ["workflow", "team"])
def test_unresolved_member_stops_the_parent_before_integration(
    monkeypatch: pytest.MonkeyPatch, kind: ExecutionKind,
) -> None:
    case = _Handoff(monkeypatch)
    if kind == "team":
        case.proposals = (case.assignment,)
    case.workflow.return_value = None
    case.team.side_effect = TeamNeedsAttention(case.member, "task-1")
    wakes = (WakeHint("turn", uuid4()),)
    abandon = AsyncMock(return_value=wakes)
    monkeypatch.setattr(SessionService, "abandon_turn", abandon)
    launch = asyncio.run(case.execute(kind))
    if kind == "team":
        case.loop.assert_awaited_once()
        case.team.assert_awaited_once()
        assert len(case.requests) == 1
        case.assert_leader_first()
        case.structured.assert_not_awaited()
        case.ledger.fail_intent.assert_awaited_once()
        abandon.assert_awaited_once_with(launch.session_id, launch.turn_id, "task-1")
        case.wake.assert_called_once_with(wakes)
        assert case.bus.emit.await_args.args[0].error.code == "TURN_NEEDS_ATTENTION"
    else:
        case.workflow.assert_awaited_once()
        abandon.assert_not_awaited()
        case.repo.claimed_turn_inputs.assert_not_awaited()
        case.loop.assert_not_awaited()
    case.complete.assert_not_awaited()


def test_runtime_failure_is_left_for_background_cleanup(monkeypatch: pytest.MonkeyPatch) -> None:
    case = _Handoff(monkeypatch)
    case.workflow.side_effect = RuntimeError("内部详情")
    with pytest.raises(RuntimeError, match="内部详情") as error:
        asyncio.run(case.execute("workflow"))
    event = case.launch.await_args.kwargs["failure_event"](error.value)
    assert event.error.code == "TURN_FAILED"
    assert "内部详情" not in event.error.message
    case.loop.assert_not_awaited()
    case.complete.assert_not_awaited()


@pytest.mark.parametrize(
    ("selected", "business", "direct"),
    [(True, False, True), (True, True, False), (False, False, False), (False, True, False)],
)
def test_dispatch_runs_only_plain_workflows_directly(
    monkeypatch: pytest.MonkeyPatch, selected: bool, business: bool, direct: bool,
) -> None:
    launch = TurnLaunch(
        uuid4(), uuid4(), uuid4(), uuid4(), fresh=True, interaction=False,
        workflow_id=uuid4() if selected else None, context_id=uuid4() if business else None,
    )
    main, independent = AsyncMock(), AsyncMock()
    monkeypatch.setattr(agent.AgentRuntime, "launch_turn", main)
    monkeypatch.setattr(workflow.WorkflowRuntime, "launch_turn", independent)
    asyncio.run(builtin_harness().team_runtime().launch_turn(launch))
    expected, other = (independent, main) if direct else (main, independent)
    expected.assert_awaited_once_with(launch)
    other.assert_not_awaited()


def test_answered_question_discards_pregenerated_actions_before_requesting_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Handoff(monkeypatch)
    other = replace(case.save, id="other")
    decision = case.add_clarification(monkeypatch, remaining=(case.save, other))
    save = AsyncMock()
    monkeypatch.setattr(ApplicationSaveDraftTool, "run", save)

    asyncio.run(case.execute("agent"))

    save.assert_not_awaited()
    request, = case.requests
    assert request.messages[2] == decision
    ignored = request.messages[3:]
    assert [result.tool_call_id for result in ignored] == [case.save.id, other.id]
    assert all(result.is_error and "未执行" in result.content for result in ignored)
    case.complete.assert_awaited_once()
