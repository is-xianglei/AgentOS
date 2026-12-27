"""隔离外部模型和数据库，验证一次 Team 轮次的分工、构建、复核和验收。"""

import asyncio
import json
from contextlib import aclosing
from dataclasses import replace
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException, DatabaseTimeoutError
from core.event_bus import OffsetSource, RunBus, RunStreamBus
from core.events import RunEvent
from core.run_events import START_CURSOR, LocalRunEventStore
from core.run_state import TurnState, restore, snapshot_frame
from harness.adapters.tools.builtin.team import ListMessagesInput, ListMessagesTool
from harness.adapters.tools.builtin_provider import builtin_tool_set
from harness.app.ports import ModelClient, ResolvedModel
from harness.domain.collaboration import (
    Collaboration,
    MailboxEntry,
    MemberDecision,
    PlannedTask,
    TeamAcceptance,
    TeamPlan,
)
from harness.domain.messages import ToolResult, UserMessage
from harness.domain.team_evidence import TeamEvidence
from harness.domain.tool import ToolCaller, ToolContext
from runtime import team_collaboration
from runtime.collaboration_context import CollaborationContext
from runtime.team_collaboration import TeamTurn
from runtime.team_delegation import MemberJob
from runtime.turn_config import TurnConfiguration
from runtime.turn_follow import _capture_state, _tail
from session.models import APPLICATION_DEVELOPMENT_KIND
from session.service import SessionService, SessionView, TurnMessage, TurnStart, TurnView
from team.service import AssignmentReceipt, MailboxRun, TeamService
from team_definition.service import TeamLaunchRoster, TeamRosterMember

_PATH = "src/index.ts"
_PATCH = """已补充销售额字段。
```diff
--- a/src/index.ts
+++ b/src/index.ts
@@ -1 +1 @@
-export const sales = null
+export const sales = 0
```"""
_APPROVED = '{"verdict":"passed","evidence":"销售额初值为零，构建成功。"}'
_REWORK = '{"verdict":"needs_changes","evidence":"零值未显示。"}'
_UNCERTAIN = '{"verdict":"inconclusive","evidence":"尚未核对源码。"}'
_WORK = PlannedTask(
    seat=1, stage="work", task="补充销售额", acceptance="默认值为零", paths=[_PATH],
)
_CHECK = PlannedTask(
    seat=2, stage="review", task="检查销售额", acceptance="核对默认值", paths=[],
)
_ANALYZE = PlannedTask(
    seat=1, stage="work", task="分析首页指标", acceptance="说明销售额口径", paths=[],
)
_DEVELOPMENT = TeamPlan(requires_changes=True, tasks=[_WORK, _CHECK])
_ANALYSIS = TeamPlan(requires_changes=False, tasks=[_ANALYZE])
_SAVE = "application_save_draft"
_WRITES = {_SAVE, "Edit", "Write", "Bash"}
_READS = {"Glob", "Grep", "Read"}


async def _delegate(turn: TeamTurn, plan: TeamPlan = _DEVELOPMENT) -> None:
    await turn.delegate(plan)
    await turn.settle()


async def _previous_task(turn: TeamTurn) -> str:
    config = await turn.lead_configuration()
    tool = config.tools.get("ListMessages")
    assert isinstance(tool, ListMessagesTool)
    assert turn.tool_allowed(tool.name)
    context = ToolContext(
        session_id=turn.session.id, db=turn.db, turn_id=turn.turn_id,
        profile="lead", call=ToolCaller.lead(turn.turn_id).key("progress"),
    )
    return await tool.run(ListMessagesInput(previous_task=True), context)


def _tool(name: str, output: dict[str, Any], *, error: bool = False) -> dict[str, Any]:
    result = ToolResult(str(uuid4()), name, {}, json.dumps(output, ensure_ascii=False), error)
    return {"role": "tool", "content": result.to_content()}


def _save(build: UUID, sequence: int = 8) -> dict[str, Any]:
    output = {
        "status": "saved",
        "expected_edit_sequence": sequence,
        "build_id": str(build),
        "changed_paths": [_PATH],
        "deleted_paths": ["src/legacy.ts"],
    }
    return _tool(_SAVE, output)


def _build(
    build: UUID, sequence: int = 8, *, status: str = "succeeded", error: bool = False,
) -> dict[str, Any]:
    output = {"edit_sequence": sequence, "build_id": str(build), "status": status}
    return _tool("application_wait_for_build", output, error=error)


def _accept(*seats: int) -> TeamAcceptance:
    decisions = [
        MemberDecision(seat=seat, decision="accepted", reason="实际交付与要求相符")
        for seat in seats
    ]
    return TeamAcceptance(decisions=decisions, answer_supported=True)


class _Case:
    def __init__(self, monkeypatch: pytest.MonkeyPatch, *, development: bool = True) -> None:
        self.db = AsyncMock(spec=AsyncSession)
        self.bus = AsyncMock(spec=RunBus)
        self.sessions = AsyncMock(spec=SessionService)
        self.previous = AsyncMock(return_value=None)
        monkeypatch.setattr(TeamService, "previous_collaboration", self.previous)
        self.states = AsyncMock(return_value={})
        self.verify_build = AsyncMock(return_value=True)
        self.active_plan = AsyncMock(return_value=None)
        self.dispatch = AsyncMock(side_effect=self.delegate)
        self.outcome = AsyncMock(side_effect=(_PATCH, _APPROVED))
        question = UserMessage(text="开发销售管理首页" if development else "分析首页指标是否合理")
        self.source = CollaborationContext(
            question=question,
            materials="销售系统草稿",
            paths=(_PATH,),
            available_paths=(_PATH,),
            edit_sequence=7,
            _files={_PATH: b"export const sales = null"},
        )
        if not development:
            self.source = CollaborationContext(question=question)
        self.load = AsyncMock(return_value=self.source)
        monkeypatch.setattr(team_collaboration, "SessionService", Mock(return_value=self.sessions))
        monkeypatch.setattr(team_collaboration, "read_active_plan", self.active_plan)
        monkeypatch.setattr(team_collaboration, "load_collaboration_context", self.load)
        monkeypatch.setattr(team_collaboration, "verify_collaboration_build", self.verify_build)
        monkeypatch.setattr(TeamService, "mailbox_progress", AsyncMock(return_value=()))
        monkeypatch.setattr(TeamService, "claim_turn_replies", AsyncMock(return_value=()))
        monkeypatch.setattr(TeamService, "active_mailbox_runs", AsyncMock(return_value=()))
        monkeypatch.setattr(team_collaboration, "post_team_jobs", self.dispatch)
        monkeypatch.setattr(TeamService, "assignment_receipts", self.states)
        agent_id = uuid4()
        members = (
            TeamRosterMember("前端", "开发", agent_id),
            TeamRosterMember("测试", "复核", agent_id),
            TeamRosterMember("产品", "需求", uuid4()),
        )
        self.roster = TeamLaunchRoster(uuid4(), "销售开发组", members)
        session = SessionView(
            id=uuid4(), title="销售管理", status="active", user_id=uuid4(), workspace_id=uuid4(),
            agent_id=None, team_definition_id=self.roster.definition_id, workflow_id=None,
            model_name=None, model_provider_id=None, thinking_effort="fast",
            extra=None, system_prompt=None,
        )
        turn = TurnView(
            id=uuid4(), session_id=session.id, user_id=session.user_id,
            workspace_id=session.workspace_id, status="running", origin="user",
            started_message_id=uuid4(),
        )
        self.start = TurnStart(session, turn, None, ())
        client = Mock(spec=ModelClient)
        self.complete = client.complete_structured
        self.config = TurnConfiguration.for_lead(
            None, tools=builtin_tool_set(), subagents=None,
            model=ResolvedModel.from_client(client, "主模型"),
            context_kind=APPLICATION_DEVELOPMENT_KIND if development else None,
        )
        self.turn = self.resume(None)

    def resume(self, state: Collaboration | None) -> TeamTurn:
        turn = replace(self.start.turn, collaboration=state)
        return TeamTurn(
            self.db,
            start=replace(self.start, turn=turn),
            roster=self.roster,
            configuration=self.config,
            runtime=Mock(),
            bus=self.bus,
        )

    async def delegate(
        self,
        db: AsyncSession,
        *,
        jobs: tuple[MemberJob, ...],
        **kwargs: object,
    ) -> None:
        assert db is self.db
        assert kwargs["turn_id"] == self.start.turn.id
        assert kwargs["roster"] == self.roster
        for job in jobs:
            key = job.assignment.assignment_id
            attempts = 2 if kwargs["retry_failed"] else 1
            report = await self.outcome()
            status = "succeeded" if report else "failed"
            self.states.return_value[key] = AssignmentReceipt(status, report, attempts, False)

    def built_source(self, build_id: UUID, sequence: int = 8) -> CollaborationContext:
        files = {_PATH: b"export const sales = 0"}
        return replace(
            self.source, build_id=build_id, build_status="succeeded",
            edit_sequence=sequence, _files=files,
        )


def test_plan_assigns_distinct_seats_and_reviews_only_matching_build(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch)
    turn = case.turn
    asyncio.run(_delegate(turn))
    assert turn.state.phase == "integrating"
    assert turn.state.requires_changes and turn.state.edit_sequence == 7
    work, review, unused = turn.state.members
    assert work.agent_id == review.agent_id
    assert work.assignment_id != review.assignment_id
    assert work.status == "succeeded" and work.attempts == 1
    assert work.report == "已补充销售额字段。"
    assert review.status == "pending" and unused.status == "idle"
    case.complete.assert_not_awaited()
    case.dispatch.assert_awaited_once()
    job, = case.dispatch.await_args.kwargs["jobs"]
    assert job.assignment.assignment_id == work.assignment_id
    assert "export const sales = null" in job.question.text
    assert _PATCH in case.sessions.attach_execution_report.await_args.args[1]
    build = uuid4()
    rows = [_save(build)]
    assert not asyncio.run(turn.before_request(rows))
    assert turn.state.build_status == "queued"
    case.dispatch.assert_awaited_once()
    case.load.return_value = case.built_source(build)
    rows.append(_build(build))
    assert not asyncio.run(turn.before_request(rows))
    assert asyncio.run(turn.settle())
    assert not asyncio.run(turn.before_request(rows))
    assert turn.state.review_round == 1
    assert turn.state.build_status == "succeeded" and turn.state.build_id == build
    assert turn.state.edit_sequence == 8
    assert case.dispatch.await_count == 2
    assert case.dispatch.await_args.kwargs["read_only"]
    check, = case.dispatch.await_args.kwargs["jobs"]
    assert check.assignment.assignment_id == review.assignment_id
    assert str(build) in check.question.text and "第 8 版" in check.question.text
    assert "src/legacy.ts" in check.question.text
    assert "export const sales = 0" in check.question.text
    assert "export const sales = null" not in check.question.text
    case.complete.return_value = _accept(1, 2)
    asyncio.run(turn.finish("销售额已补充，构建成功"))
    assert turn.state.phase == "completed"
    case.verify_build.assert_awaited_once_with(case.db, turn.session, turn.turn_id, 8, build)
    assert [item.decision for item in turn.state.members] == ["accepted", "accepted", None]
    request = case.complete.await_args.args[0]
    assert request.output_type is TeamAcceptance
    assert _PATCH in request.messages[0].text and _APPROVED in request.messages[0].text
    assert str(build) in request.messages[0].text and "席位 3" not in request.messages[0].text
    assert case.sessions.save_collaboration.await_count == case.bus.emit.await_count
    case.sessions.save_collaboration.assert_awaited_with(turn.turn_id, turn.state)


@pytest.mark.parametrize("reason", ["no_save", "old", "version", "failed", "error", "new_save"])
def test_missing_or_unrelated_build_never_triggers_review_or_completion(
    monkeypatch: pytest.MonkeyPatch, reason: str,
) -> None:
    case = _Case(monkeypatch)
    turn = case.turn
    asyncio.run(_delegate(turn))
    build = uuid4()
    scenarios = {
        "no_save": [_build(build)],
        "old": [_save(build), _build(uuid4())],
        "version": [_save(build), _build(build, 7)],
        "failed": [_save(build), _build(build, status="failed")],
        "error": [_save(build), _build(build, error=True)],
        "new_save": [_save(build), _build(build), _save(uuid4(), 9), _build(build)],
    }
    assert not asyncio.run(turn.before_request(scenarios[reason]))
    asyncio.run(turn.finish("已全部完成，已测试通过"))
    assert turn.state.phase == "blocked" and turn.state.review_round == 0
    assert turn.state.build_status != "succeeded"
    case.dispatch.assert_awaited_once()
    case.complete.assert_not_awaited()


@pytest.mark.parametrize("mismatch", ["edit_sequence", "build_id", "build_status"])
def test_changed_draft_after_successful_receipt_stops_review(
    monkeypatch: pytest.MonkeyPatch, mismatch: str,
) -> None:
    case = _Case(monkeypatch)
    turn = case.turn
    asyncio.run(_delegate(turn))
    build = uuid4()
    stale = {"edit_sequence": 9, "build_id": uuid4(), "build_status": "running"}
    case.load.return_value = replace(case.built_source(build), **{mismatch: stale[mismatch]})
    with pytest.raises(AgentException, match="草稿版本或构建") as error:
        asyncio.run(turn.before_request([_save(build), _build(build)]))
    assert error.value.status_code == 409
    assert turn.state.phase == "blocked" and turn.state.review_round == 0
    case.dispatch.assert_awaited_once()


@pytest.mark.parametrize("resume", [False, True])
def test_stale_review_is_invalidated_after_acceptance_model_or_resume(
    monkeypatch: pytest.MonkeyPatch, resume: bool,
) -> None:
    case = _Case(monkeypatch)
    turn = case.turn
    asyncio.run(_delegate(turn))
    build = uuid4()
    rows = [_save(build), _build(build)]
    case.load.return_value = case.built_source(build)
    assert not asyncio.run(turn.before_request(rows))
    assert asyncio.run(turn.settle())
    if resume:
        work, review, _ = turn.state.members
        case.states.return_value = {
            work.assignment_id: AssignmentReceipt("succeeded", _PATCH, 1, False),
            review.assignment_id: AssignmentReceipt("succeeded", _APPROVED, 1, False),
        }
        turn = case.resume(turn.state)
        asyncio.run(turn.lead_configuration())
        assert not asyncio.run(turn.before_request(rows))
    case.complete.return_value = _accept(1, 2)

    async def verify(*args: object) -> bool:
        assert case.complete.await_count == 1
        assert turn.state.phase == "integrating"
        return False

    case.verify_build.side_effect = verify
    asyncio.run(turn.finish("第 8 版已构建并通过审查"))
    assert turn.state.phase == "blocked" and "原审查结论已失效" in turn.state.note
    assert turn.state.review_round == 1 and case.dispatch.await_count == 2
    case.verify_build.assert_awaited_once_with(case.db, turn.session, turn.turn_id, 8, build)
    case.sessions.save_collaboration.assert_awaited_with(turn.turn_id, turn.state)


def test_single_member_build_also_requires_current_draft_at_acceptance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch)
    case.roster = replace(case.roster, members=case.roster.members[:1])
    turn = case.resume(None)
    plan = TeamPlan(requires_changes=True, tasks=[_WORK])
    asyncio.run(_delegate(turn, plan))
    config = asyncio.run(turn.lead_configuration())
    assert {_SAVE, "TeamDelegate", "TeamWait"} <= config.tools.names
    build = uuid4()
    assert not asyncio.run(turn.before_request([_save(build), _build(build)]))
    case.complete.return_value = _accept(1)
    case.verify_build.return_value = False
    asyncio.run(turn.finish("已完成"))
    assert turn.state.phase == "blocked"
    case.verify_build.assert_awaited_once_with(case.db, turn.session, turn.turn_id, 8, build)
    case.dispatch.assert_awaited_once()


def test_analysis_plan_cannot_be_promoted_by_unexpected_save_receipt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch)
    case.outcome.side_effect = ("已核对指标",)
    asyncio.run(_delegate(case.turn, _ANALYSIS))
    for turn in (case.turn, case.resume(case.turn.state)):
        config = asyncio.run(turn.lead_configuration())
        assert _WRITES | _READS <= config.tools.names
        assert not any(config.gateway.team_tool_allowed(name) for name in _WRITES)
        assert all(config.gateway.team_tool_allowed(name) for name in _READS)
    case.complete.assert_not_awaited()
    build = uuid4()
    with pytest.raises(AgentException, match="分析分工"):
        asyncio.run(case.turn.before_request([_save(build), _build(build)]))
    assert case.turn.state.phase == "blocked"
    assert not case.turn.state.requires_changes and not case.turn.state.build_id
    case.verify_build.assert_not_awaited()


@pytest.mark.parametrize("invalid", ["missing", "no_patch"])
def test_resuming_draft_changes_checks_original_work_before_tools(
    monkeypatch: pytest.MonkeyPatch, invalid: str,
) -> None:
    case = _Case(monkeypatch)
    asyncio.run(_delegate(case.turn))
    state = case.turn.state
    work = state.members[0]
    case.states.return_value = {}
    if invalid == "no_patch":
        result = AssignmentReceipt("succeeded", "仅有建议", 1, False)
        case.states.return_value = {work.assignment_id: result}
    resumed = case.resume(state)
    config = asyncio.run(resumed.lead_configuration())
    assert not any(config.gateway.team_tool_allowed(name) for name in _WRITES)
    assert all(config.gateway.team_tool_allowed(name) for name in _READS)
    with pytest.raises(AgentException, match="代码补丁"):
        asyncio.run(resumed.before_request([]))
    assert resumed.state.phase == "blocked"
    case.dispatch.assert_awaited_once()


def test_second_build_requires_explicit_new_review_and_preserves_old_delivery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch)
    turn = case.turn
    case.outcome.side_effect = (_PATCH, _REWORK, _APPROVED)
    asyncio.run(_delegate(turn))
    first, second = uuid4(), uuid4()
    rows = [_save(first), _build(first)]
    case.load.return_value = case.built_source(first)
    assert not asyncio.run(turn.before_request(rows))
    assert asyncio.run(turn.settle())
    work, review, unused = turn.state.members
    assert review.report == "需修复。零值未显示。"
    assert review.review_build_id == first
    rows.extend((_save(second, 9), _build(first)))
    assert not asyncio.run(turn.before_request(rows))
    rows.append(_build(second, 9))
    case.load.return_value = case.built_source(second, 9)
    assert not asyncio.run(turn.before_request(rows))
    assert turn.state.members[1] == review
    assert turn.state.review_round == 1 and case.dispatch.await_count == 2
    plan = TeamPlan(requires_changes=False, tasks=[_CHECK])
    asyncio.run(_delegate(turn, plan))
    assert turn.state.review_round == 2 and turn.state.members[0] == work
    assert turn.state.history == (review,)
    assert turn.state.members[1].assignment_id != review.assignment_id
    assert turn.state.members[1].review_build_id == second
    assert turn.state.members[1].report == "审查通过。销售额初值为零，构建成功。"
    assert turn.state.members[2] == unused
    assert case.dispatch.await_count == 3
    case.complete.return_value = _accept(1, 2, 4)
    asyncio.run(turn.finish("修复后构建成功"))
    assert turn.state.phase == "completed"
    assert _REWORK in case.complete.await_args.args[0].messages[0].text


def test_clarification_returns_to_lead_without_redispatch_and_invalidates_previous_build(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch)
    turn = case.turn
    asyncio.run(_delegate(turn))
    members = turn.state.members
    build = uuid4()
    rows = [_save(build)]
    assert not asyncio.run(turn.before_request(rows))
    assert turn.state.build_id == build and turn.state.build_status == "queued"
    clarification = _tool("AskUserQuestion", {"答案": "销售额以本月为准"})
    rows.extend((_build(build), clarification))
    assert not asyncio.run(turn.before_request(rows))
    assert turn.state.members == members
    assert turn.state.clarification_id == clarification["content"]["tool_use_id"]
    assert not asyncio.run(turn.before_request(rows))
    assert turn.state.build_id is None and turn.state.build_status is None
    assert turn.state.review_round == 0
    case.load.assert_awaited_once()
    case.dispatch.assert_awaited_once()
    asyncio.run(turn.finish("修改已验证"))
    assert turn.state.phase == "blocked"


def test_read_only_plan_retries_only_failed_member_with_same_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch, development=False)
    case.active_plan.return_value = object()
    helper = _CHECK.model_copy(update={"stage": "work"})
    plan = TeamPlan(requires_changes=True, tasks=[_ANALYZE, helper])
    case.outcome.side_effect = ("已核对指标", None, "已核对口径")
    turn = case.turn
    asyncio.run(_delegate(turn, plan))
    case.active_plan.assert_awaited_once()
    first, retry = case.dispatch.await_args_list
    assert first.kwargs["read_only"] and retry.kwargs["read_only"]
    assert not first.kwargs["retry_failed"] and retry.kwargs["retry_failed"]
    retried, = retry.kwargs["jobs"]
    assert retried.assignment.assignment_id == first.kwargs["jobs"][1].assignment.assignment_id
    assert [member.attempts for member in turn.state.members] == [1, 2, 0]
    assert turn.state.members[1].report == "已核对口径"
    case.complete.return_value = _accept(1, 2)
    asyncio.run(turn.finish("指标和口径已确认"))
    assert turn.state.phase == "completed"


def test_unread_supplement_of_failed_attempt_is_reported_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch, development=False)
    case.outcome.side_effect = (None, "重试交付")
    turn = case.turn
    asyncio.run(turn.delegate(_ANALYSIS))
    member = turn.state.members[0]
    key = UUID(member.assignment_id)
    activation = uuid4()
    extra = MailboxEntry(
        id=uuid4(), sender="lead", recipient=member.name, message_type="message",
        read=False, assignment_id=key, activation_id=activation,
    )
    unrelated = extra.model_copy(update={"id": uuid4(), "activation_id": uuid4()})
    failed = MailboxEntry(
        id=uuid4(), sender=member.name, recipient="lead", message_type="assignment_failed",
        read=False, assignment_id=key, activation_id=activation,
    )
    progress = turn.team.mailbox_progress
    progress.return_value = (extra, unrelated, failed)

    async def claim(turn_id: UUID) -> tuple[tuple[str, str], ...]:
        assert turn_id == turn.turn_id
        progress.return_value = (extra, unrelated, failed.model_copy(update={"read": True}))
        return ()

    turn.team.claim_turn_replies.side_effect = claim
    assert asyncio.run(turn.settle())
    assert not asyncio.run(turn.settle())
    notice, delivery = case.sessions.attach_execution_report.await_args_list
    assert "尚未被成员读取" in notice.args[1] and str(extra.id) in notice.args[1]
    assert str(unrelated.id) not in notice.args[1]
    assert "重试交付" in delivery.args[1] and str(extra.id) not in delivery.args[1]
    assert case.dispatch.await_count == 2


def test_resume_on_last_attempt_never_dispatches_a_third_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch, development=False)
    plan = TeamPlan(requires_changes=False, tasks=[_ANALYZE])
    state = plan.assign(
        case.turn.state, development=False, available_paths=(), edit_sequence=None,
    )
    member = state.members[0]
    case.states.return_value = {member.assignment_id: AssignmentReceipt("failed", None, 2, False)}
    turn = case.resume(state)
    with pytest.raises(AgentException, match="均未交付"):
        asyncio.run(turn.settle())
    assert turn.state.phase == "blocked" and turn.state.members[0].attempts == 2
    case.complete.assert_not_awaited()
    case.dispatch.assert_not_awaited()


def test_no_successful_result_after_retry_blocks_work(monkeypatch: pytest.MonkeyPatch) -> None:
    case = _Case(monkeypatch)
    case.outcome.side_effect = (None, None)
    with pytest.raises(AgentException, match="均未交付"):
        asyncio.run(_delegate(case.turn))
    assert case.turn.state.phase == "blocked"
    failed, reviewer, idle = case.turn.state.members
    assert failed.status == "failed" and failed.attempts == 2
    assert reviewer.status == "interrupted" and idle.status == "idle"
    case.sessions.attach_execution_report.assert_awaited_once()
    case.complete.assert_not_awaited()


@pytest.mark.parametrize(
    "report",
    [
        "可以在首页增加销售额字段，请自行修改。",
        "```diff\n--- a/src/index.ts\n+++ b/src/index.ts\n```",
        "```diff\n-old\n+new\n```",
    ],
)
def test_development_advice_without_a_usable_diff_cannot_be_integrated(
    monkeypatch: pytest.MonkeyPatch, report: str,
) -> None:
    case = _Case(monkeypatch)
    case.outcome.side_effect = (report, report)
    with pytest.raises(AgentException):
        asyncio.run(_delegate(case.turn))
    assert case.turn.state.phase == "blocked"
    assert not case.turn.tool_allowed(_SAVE)


@pytest.mark.parametrize(
    "reason", ["source", "idle", "duplicate", "path", "review_only"],
)
def test_missing_source_or_invalid_plan_stops_before_dispatch(
    monkeypatch: pytest.MonkeyPatch, reason: str,
) -> None:
    case = _Case(monkeypatch)
    plan = _DEVELOPMENT
    if reason == "source":
        case.load.return_value = replace(case.source, paths=())
    else:
        invalid_tasks = {
            "idle": [],
            "duplicate": [_WORK, _WORK],
            "path": [_WORK.model_copy(update={"paths": ["private.ts"]})],
            "review_only": [_CHECK],
        }
        plan = TeamPlan(requires_changes=True, tasks=invalid_tasks[reason])
    with pytest.raises(AgentException):
        asyncio.run(_delegate(case.turn, plan))
    case.dispatch.assert_not_awaited()
    case.sessions.attach_execution_report.assert_not_awaited()


@pytest.mark.parametrize(
    "review", [_REWORK, _UNCERTAIN, "审查通过，零值正确", "审查通过不了，需修改", None],
)
def test_review_failure_cannot_be_overridden_by_lead_acceptance(
    monkeypatch: pytest.MonkeyPatch, review: str | None,
) -> None:
    case = _Case(monkeypatch)
    case.outcome.side_effect = (_PATCH, review, None)
    turn = case.turn
    asyncio.run(_delegate(turn))
    build = uuid4()
    case.load.return_value = case.built_source(build)
    assert not asyncio.run(turn.before_request([_save(build), _build(build)]))
    assert asyncio.run(turn.settle())
    case.complete.return_value = _accept(1, 2) if review else _accept(1)
    asyncio.run(turn.finish("审查通过"))
    assert turn.state.phase == "blocked"
    assert "审查" in turn.state.note


@pytest.mark.parametrize("seats", [(), (1, 1), (1, 3)])
def test_acceptance_must_address_each_real_delivery_once(
    monkeypatch: pytest.MonkeyPatch, seats: tuple[int, ...],
) -> None:
    case = _Case(monkeypatch, development=False)
    case.outcome.side_effect = ("已核对销售额指标",)
    asyncio.run(_delegate(case.turn, _ANALYSIS))
    case.complete.return_value = _accept(*seats)
    asyncio.run(case.turn.finish("全部采纳"))
    assert case.turn.state.phase == "blocked"
    assert case.turn.state.members[0].decision is None
    case.dispatch.assert_awaited_once()


@pytest.mark.parametrize("recovered", [True, False])
def test_resumed_turn_requires_real_child_report_for_acceptance(
    monkeypatch: pytest.MonkeyPatch, recovered: bool,
) -> None:
    case = _Case(monkeypatch, development=False)
    case.outcome.side_effect = ("摘要\n```text\n完整证据\n```",)
    asyncio.run(_delegate(case.turn, _ANALYSIS))
    turn = case.resume(case.turn.state)
    work = turn.state.members[0]
    assert work.report == "摘要"
    case.states.reset_mock()
    case.states.return_value = {}
    if recovered:
        result = AssignmentReceipt("succeeded", "摘要\n```text\n完整证据\n```", 1, False)
        case.states.return_value = {work.assignment_id: result}
    asyncio.run(turn.lead_configuration())
    case.complete.return_value = _accept(1)
    asyncio.run(turn.finish("已核实"))
    case.states.assert_awaited_once_with(turn.turn_id)
    case.dispatch.assert_awaited_once()
    if recovered:
        assert turn.state.phase == "completed"
        assert "完整证据" in case.complete.await_args.args[0].messages[0].text
    else:
        assert turn.state.phase == "blocked"
        case.complete.assert_not_awaited()


def test_review_after_resume_includes_previously_delivered_patch_in_acceptance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch)
    asyncio.run(_delegate(case.turn))
    resumed = case.resume(case.turn.state)
    work = resumed.state.members[0]
    result = AssignmentReceipt("succeeded", _PATCH, 1, False)
    case.states.return_value = {work.assignment_id: result}
    build = uuid4()
    case.load.return_value = case.built_source(build)
    asyncio.run(resumed.lead_configuration())
    assert not asyncio.run(resumed.before_request([_save(build), _build(build)]))
    assert asyncio.run(resumed.settle())
    case.complete.return_value = _accept(1, 2)
    asyncio.run(resumed.finish("已按成员交付修改并构建"))
    assert resumed.state.phase == "completed"
    assert case.dispatch.await_count == 2
    prompt = case.complete.await_args.args[0].messages[0].text
    assert _PATCH in prompt and _APPROVED in prompt


@pytest.mark.parametrize("read_only", [True, False])
def test_ordinary_team_reviews_actual_work_without_waiting_for_a_build(
    monkeypatch: pytest.MonkeyPatch, read_only: bool,
) -> None:
    case = _Case(monkeypatch, development=False)
    plan = TeamPlan(requires_changes=not read_only, tasks=[_ANALYZE, _CHECK])
    receipt = '{"verdict":"passed","evidence":"口径一致。"}'
    case.outcome.side_effect = ("已核对销售额口径", receipt)
    asyncio.run(_delegate(case.turn, plan))
    assert not case.turn.state.requires_changes and case.turn.state.review_round == 1
    assert all(case.turn.tool_allowed(name) for name in _WRITES - {_SAVE})
    first, review = case.dispatch.await_args_list
    assert first.kwargs["read_only"] is read_only and review.kwargs["read_only"]
    check, = review.kwargs["jobs"]
    assert "已核对销售额口径" in check.question.text
    case.complete.return_value = _accept(1, 2)
    asyncio.run(case.turn.finish("销售额口径一致"))
    assert case.turn.state.phase == "completed" and case.turn.state.build_id is None


@pytest.mark.parametrize("development", [True, False])
def test_lead_can_reply_without_delegation_or_progress_events(
    monkeypatch: pytest.MonkeyPatch, development: bool,
) -> None:
    case = _Case(monkeypatch, development=development)
    turn = case.turn
    config = asyncio.run(turn.lead_configuration())
    assert config.tools.names == config.gateway.registry.names
    assert {"ListMessages", "TeamDelegate", "AskUserQuestion"} <= config.tools.names
    assert not {"TeamCreate", "TeamSpawn", "Agent"} & config.tools.names
    assert {"TeamList", "TeamWait", "SendMessage"} <= config.tools.names
    assert config.gateway.team_delegate == turn.delegate
    assert config.gateway.team_wait == turn.wait
    assert config.gateway.team_tool_allowed == turn.tool_allowed
    assert "1. 前端（开发）" in config.context_prompt
    assert "2. 测试（复核）" in config.context_prompt
    current = [{"role": "user", "content": UserMessage(text="你好").to_content()}]
    assert not asyncio.run(turn.before_request(current))
    asyncio.run(turn.finish("你好！"))
    assert turn.state.phase == "lead_only"
    assert all(member.status == "idle" for member in turn.state.members)
    case.sessions.record_lead_reply.assert_awaited_once_with(turn.turn_id, case.roster.name)
    case.sessions.save_collaboration.assert_not_awaited()
    case.sessions.attach_execution_report.assert_not_awaited()
    case.bus.emit.assert_not_awaited()
    case.previous.assert_not_awaited()
    case.load.assert_not_awaited()
    case.complete.assert_not_awaited()
    case.dispatch.assert_not_awaited()


def test_status_query_uses_lead_without_planning_or_fabricating_work(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch)
    report = asyncio.run(_previous_task(case.turn))
    assert "没有可核实" in report
    asyncio.run(case.turn.finish("没有可核实的执行记录"))
    assert case.turn.state.phase == "lead_only"
    case.sessions.record_lead_reply.assert_awaited_once()
    case.sessions.attach_execution_report.assert_not_awaited()
    case.bus.emit.assert_not_awaited()
    case.load.assert_not_awaited()
    case.complete.assert_not_awaited()
    case.dispatch.assert_not_awaited()


def test_status_query_includes_previous_attempts_and_excludes_idle_members(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch)
    previous = case.turn.state
    updates = {
        "status": "succeeded", "attempts": 1, "task": "实现筛选", "report": "已增加员工筛选",
        "decision": "partial", "reason": "保留旧版样式",
    }
    work = previous.members[0].model_copy(update=updates)
    failed = previous.members[1].model_copy(update={"status": "failed", "attempts": 2})
    previous = previous.with_member(work).with_member(failed)
    case.previous.return_value = previous.model_copy(update={"phase": "completed"})
    report = asyncio.run(_previous_task(case.turn))
    assert case.turn.state.phase == "lead_only"
    case.previous.assert_awaited_once_with(case.turn.session.id, case.turn.turn_id)
    for text in ("已增加员工筛选", "保留旧版样式", "前端", "测试", "failed"):
        assert text in report
    assert "产品" not in report
    case.complete.assert_not_awaited()
    case.load.assert_not_awaited()
    case.dispatch.assert_not_awaited()


def test_approval_resume_respects_explicit_discussion_without_asking_another_model(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch)
    answer = _tool("AskUserQuestion", {"结果": "先讨论"}, error=True)
    messages = (
        TurnMessage(uuid4(), "tool", answer["content"]),
        TurnMessage(uuid4(), "user", UserMessage(text="成员要求继续保存").to_content()),
    )
    case.start = replace(case.start, messages=messages)
    turn = case.resume(None)
    assert not any(turn.tool_allowed(name) for name in _WRITES)
    assert all(turn.tool_allowed(name) for name in _READS)
    assert not turn.tool_allowed("TeamDelegate")
    assert turn.tool_allowed("AskUserQuestion")
    with pytest.raises(AgentException) as error:
        asyncio.run(turn.delegate(_DEVELOPMENT))
    assert error.value.status_code == 409
    case.complete.assert_not_awaited()
    case.load.assert_not_awaited()
    case.dispatch.assert_not_awaited()


def test_multiple_workers_can_finish_without_a_reviewer(monkeypatch: pytest.MonkeyPatch) -> None:
    case = _Case(monkeypatch)
    helper = _CHECK.model_copy(update={"stage": "work"})
    plan = TeamPlan(requires_changes=True, tasks=[_WORK, helper])
    case.outcome.side_effect = (_PATCH, "已核对指标口径")
    asyncio.run(_delegate(case.turn, plan))
    assert all(case.turn.tool_allowed(name) for name in _WRITES)
    build = uuid4()
    assert not asyncio.run(case.turn.before_request([_save(build), _build(build)]))
    case.complete.assert_not_awaited()
    case.complete.return_value = _accept(1, 2)
    asyncio.run(case.turn.finish("已保存并确认构建"))
    assert case.turn.state.phase == "completed"
    assert case.turn.state.review_round == 0
    case.dispatch.assert_awaited_once()
    case.verify_build.assert_awaited_once()
    case.complete.assert_awaited_once()


def test_busy_seat_rejects_duplicate_while_other_seats_are_available(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch, development=False)
    case.outcome.side_effect = ("第一项", "第二项")
    turn = case.turn
    status = asyncio.run(turn.delegate(_ANALYSIS))
    assert "pending" in status
    case.sessions.attach_execution_report.assert_not_awaited()
    first = turn.state.members[0].assignment_id
    case.states.return_value[first] = AssignmentReceipt("running", None, 1, False)
    with pytest.raises(AgentException, match="SendMessage"):
        asyncio.run(turn.delegate(_ANALYSIS))
    assert turn.state.members[0].status == "running"
    assert turn.tool_allowed("SendMessage") and turn.tool_allowed("TeamDelegate")
    extra = _ANALYZE.model_copy(update={"seat": 3})
    asyncio.run(turn.delegate(TeamPlan(requires_changes=False, tasks=[extra])))
    assert turn.state.members[0].assignment_id == first
    case.states.return_value[first] = AssignmentReceipt("succeeded", "第一项", 1, False)
    assert asyncio.run(turn.settle())
    assert not asyncio.run(turn.settle())
    case.sessions.attach_execution_report.assert_awaited_once()
    report = case.sessions.attach_execution_report.await_args.args[1]
    assert "第一项" in report and "第二项" in report
    assert case.dispatch.await_count == 2
    case.complete.assert_not_awaited()


@pytest.mark.parametrize("include_history", [True, False])
def test_same_seat_needs_an_acceptance_for_each_delivery_after_resume(
    monkeypatch: pytest.MonkeyPatch, include_history: bool,
) -> None:
    case = _Case(monkeypatch, development=False)
    case.outcome.side_effect = ("销售额口径已核实", "日期范围已核实")
    turn = case.turn
    asyncio.run(_delegate(turn, _ANALYSIS))
    first = turn.state.members[0]
    more = _ANALYZE.model_copy(update={"task": "核实日期范围"})
    asyncio.run(_delegate(turn, TeamPlan(requires_changes=False, tasks=[more])))
    assert turn.state.history == (first,)
    assert turn.state.members[0].assignment_id != first.assignment_id
    turn = case.resume(turn.state)
    asyncio.run(turn.lead_configuration())
    case.complete.return_value = _accept(1, 4) if include_history else _accept(1)
    asyncio.run(turn.finish("口径和日期已核实"))
    prompt = case.complete.await_args.args[0].messages[0].text
    assert "销售额口径已核实" in prompt and "日期范围已核实" in prompt
    if include_history:
        assert turn.state.phase == "completed"
        assert turn.state.history[0].decision == turn.state.members[0].decision == "accepted"
    else:
        assert turn.state.phase == "blocked"
    assert case.dispatch.await_count == 2


def test_review_can_be_the_only_task(monkeypatch: pytest.MonkeyPatch) -> None:
    case = _Case(monkeypatch, development=False)
    case.outcome.side_effect = (_APPROVED,)
    asyncio.run(_delegate(case.turn, TeamPlan(requires_changes=False, tasks=[_CHECK])))
    case.complete.return_value = _accept(2)
    asyncio.run(case.turn.finish("已独立核对"))
    assert case.turn.state.phase == "completed"
    assert case.turn.state.review_round == 1
    assert case.dispatch.await_args.kwargs["read_only"]


@pytest.mark.parametrize("same_batch", [True, False])
def test_lead_can_request_review_of_its_own_saved_build(
    monkeypatch: pytest.MonkeyPatch, same_batch: bool,
) -> None:
    case = _Case(monkeypatch)
    turn = case.turn
    build = uuid4()
    saved = [_save(build)]
    built = [*saved, _build(build)]
    case.outcome.side_effect = (_APPROVED,)
    if same_batch:
        evidence = TeamEvidence.from_rows(saved)
        case.load.return_value = replace(case.source, team_evidence=evidence)
    else:
        assert not asyncio.run(turn.before_request(built))
        case.load.return_value = case.built_source(build)
    plan = TeamPlan(requires_changes=False, tasks=[_CHECK])
    asyncio.run(turn.delegate(plan))
    assert not turn.tool_allowed(_SAVE)
    if same_batch:
        case.dispatch.assert_not_awaited()
        assert turn.state.build_status == "queued"
        case.load.return_value = case.built_source(build)
    asyncio.run(turn.before_request(built))
    asyncio.run(turn.settle())
    case.dispatch.assert_awaited_once()
    assert case.dispatch.await_args.kwargs["read_only"]
    assert turn.state.members[1].review_build_id == build
    case.complete.return_value = _accept(2)
    asyncio.run(turn.finish("负责人保存后已独立审查"))
    assert turn.state.phase == "completed"
    case.verify_build.assert_awaited_once_with(case.db, turn.session, turn.turn_id, 8, build)


def test_review_only_delivery_error_never_publishes_or_retries_the_candidate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch, development=False)
    case.dispatch.side_effect = AgentException.message("席位暂不可用")
    review = TeamPlan(requires_changes=False, tasks=[_CHECK])
    with pytest.raises(AgentException, match="席位暂不可用"):
        asyncio.run(case.turn.delegate(review))
    case.db.rollback.assert_awaited_once()
    assert case.turn.state.phase == "lead_only"
    assert not asyncio.run(case.turn.before_request([]))
    case.dispatch.assert_awaited_once()
    case.bus.emit.assert_not_awaited()


def test_review_cannot_replace_a_seat_answering_a_follow_up(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch)
    asyncio.run(_delegate(case.turn, TeamPlan(requires_changes=True, tasks=[_WORK])))
    work = case.turn.state.members[0]
    active = MailboxRun(uuid4(), work.assignment_id, "running")
    case.turn.team.active_mailbox_runs.return_value = (active,)
    check = _CHECK.model_copy(update={"seat": 1})
    plan = TeamPlan(requires_changes=False, tasks=[check])
    with pytest.raises(AgentException, match="补充邮件"):
        asyncio.run(case.turn.delegate(plan))
    assert case.turn.state.members[0] == work and case.turn.state.history == ()
    case.dispatch.assert_awaited_once()


def test_read_only_follow_up_does_not_request_more_patches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch)
    case.outcome.side_effect = (_PATCH, "补充口径")
    asyncio.run(_delegate(case.turn, TeamPlan(requires_changes=True, tasks=[_WORK])))
    asyncio.run(_delegate(case.turn, _ANALYSIS))
    follow_up, = case.dispatch.await_args.kwargs["jobs"]
    assert "统一差异补丁" not in follow_up.question.text
    assert case.dispatch.await_args.kwargs["read_only"]
    assert case.turn.state.requires_changes and case.turn.tool_allowed(_SAVE)


def test_same_seat_extra_work_does_not_erase_negative_review(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch, development=False)
    case.outcome.side_effect = (_REWORK, "补充口径")
    asyncio.run(_delegate(case.turn, TeamPlan(requires_changes=False, tasks=[_CHECK])))
    extra = _ANALYZE.model_copy(update={"seat": 2})
    asyncio.run(_delegate(case.turn, TeamPlan(requires_changes=False, tasks=[extra])))
    case.complete.return_value = _accept(2, 4)
    asyncio.run(case.turn.finish("已完成"))
    assert case.turn.state.phase == "blocked" and "审查" in case.turn.state.note
    assert case.turn.state.history[0].stage == "review"


def test_direct_write_without_delegation_is_a_task_not_a_progress_reply(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch)
    turn = case.turn
    config = asyncio.run(turn.lead_configuration())
    assert _WRITES | _READS <= config.tools.names
    assert not turn.tool_allowed("SendMessage")
    case.complete.assert_not_awaited()
    assert all(turn.tool_allowed(name) for name in _WRITES)
    assert not asyncio.run(turn.before_request([_save(uuid4())]))
    asyncio.run(turn.finish("已保存草稿"))
    case.sessions.record_lead_reply.assert_not_awaited()
    case.sessions.save_collaboration.assert_not_awaited()
    case.dispatch.assert_not_awaited()
    case.load.assert_not_awaited()
    case.bus.emit.assert_not_awaited()


def test_uncommitted_progress_is_never_broadcast(monkeypatch: pytest.MonkeyPatch) -> None:
    case = _Case(monkeypatch)

    async def fail_progress_commit() -> None:
        if case.sessions.save_collaboration.await_count:
            raise DatabaseTimeoutError("提交超时")

    case.db.commit.side_effect = fail_progress_commit
    with pytest.raises(DatabaseTimeoutError):
        asyncio.run(_delegate(case.turn))
    case.sessions.save_collaboration.assert_awaited_once()
    case.bus.emit.assert_not_awaited()
    case.dispatch.assert_awaited_once()
    case.db.rollback.assert_awaited_once()
    assert case.turn.state.phase == "lead_only"


@pytest.mark.parametrize(
    "status", ["interrupted", "failed", "needs_attention", "awaiting_interaction"],
)
def test_run_end_closes_unfinished_collaboration_unless_waiting_for_user(
    monkeypatch: pytest.MonkeyPatch, status: str,
) -> None:
    case = _Case(monkeypatch)
    turn = case.turn
    progress = _DEVELOPMENT.assign(
        turn.state, development=True, available_paths=(_PATH,), edit_sequence=7,
    )
    worker = progress.members[0].model_copy(update={"status": "running"})
    progress = progress.with_member(worker)
    snapshot = TurnState(last_offset=5, collaboration=progress.model_dump(mode="json"))
    end = RunEvent.run_end(str(turn.turn_id), status, cancelled=status == "interrupted")
    end.sequence = 6
    state = restore(snapshot.to_dict(), [end.to_dict()])
    if status == "awaiting_interaction":
        assert state.collaboration == snapshot.collaboration
    else:
        note = "已停止协作" if status == "interrupted" else "本轮未正常完成"
        assert state.collaboration == progress.interrupted(note).model_dump(mode="json")
    assert snapshot.collaboration == progress.model_dump(mode="json")


def test_failed_run_keeps_existing_reason_for_blocking_collaboration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch)
    blocked = case.turn.state.interrupted("草稿版本已更新，请确认变更")
    snapshot = TurnState(collaboration=blocked.model_dump(mode="json"))
    end = RunEvent.run_end(str(case.turn.turn_id), "failed")
    restored = restore(snapshot.to_dict(), [end.to_dict()])
    assert restored.collaboration == blocked.model_dump(mode="json")


@pytest.mark.parametrize("maxlen", [4, 64])
def test_sse_progress_and_reconnect_restore_same_collaboration_after_stream_trim(
    monkeypatch: pytest.MonkeyPatch, maxlen: int,
) -> None:
    async def run() -> None:
        case = _Case(monkeypatch)
        turn = case.turn
        key = str(turn.turn_id)
        store = LocalRunEventStore(maxlen=maxlen)
        offsets = AsyncMock(spec=OffsetSource)
        offsets.take.side_effect = range(1, 100)
        bus = RunStreamBus(store, key, offsets, TurnState())
        turn.bus = bus
        # 只替换行锁读取，保留真实会话服务的事件生成与 JSON 序列化。
        record = SimpleNamespace(status="running", execution_target={"type": "team"})
        service = SessionService(case.db)
        monkeypatch.setattr(service, "_lock_turn", AsyncMock(return_value=record))
        case.sessions.save_collaboration.side_effect = service.save_collaboration
        await bus.emit(RunEvent.run_started(key, turn.session.id))
        cursor = await store.last_cursor(key)
        assert cursor
        await _delegate(turn)
        midway = snapshot_frame(key, bus.state)
        assert midway["state"]["collaboration"]["phase"] == "integrating"
        assert midway["state"]["collaboration"]["members"][1]["status"] == "pending"
        build = uuid4()
        case.load.return_value = case.built_source(build)
        assert not await turn.before_request([_save(build), _build(build)])
        assert await turn.settle()
        case.complete.return_value = _accept(1, 2)
        await turn.finish("已验收")
        await bus.close()
        await bus.write_terminal(RunEvent.run_end(key, "completed"))

        expected = turn.state.model_dump(mode="json")
        state, _, exists = await _capture_state(store, turn.turn_id)
        assert exists and state.ended
        assert state.collaboration == expected == record.collaboration
        assert state.collaboration["build_id"] == str(build)
        assert "export const sales" not in json.dumps(expected)
        assert Collaboration.model_validate(state.collaboration) == turn.state
        assert midway["state"]["collaboration"]["phase"] == "integrating"
        probe = AsyncMock()
        if maxlen == 4:
            # 原游标已被裁剪，订阅端必须拿到包含最新验收记录的完整快照。
            assert await store.first_cursor(key) != cursor
            async with aclosing(_tail(store, turn.turn_id, cursor, 1, probe)) as frames:
                frame = await anext(frames)
            assert frame == snapshot_frame(key, state)
            assert restore(frame["state"], []) == state
        else:
            events = [
                event async for event in _tail(store, turn.turn_id, START_CURSOR, 0, probe)
            ]
            progress = [event for event in events if event["type"] == "collaboration_progress"]
            assert progress[0]["data"]["phase"] == "working"
            assert progress[-1]["data"] == expected
            assert len(progress) == case.sessions.save_collaboration.await_count
            assert restore(None, events) == restore(midway["state"], events) == state
            assert restore(state.to_dict(), [progress[0]]) == state
        probe.assert_not_awaited()

    asyncio.run(run())
