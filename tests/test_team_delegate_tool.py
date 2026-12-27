"""分工和收信只交给本轮负责人，按工具名检查阶段，审批后的参数不得变化。"""

import asyncio
import json
from dataclasses import replace
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from jsonschema import Draft202012Validator
from sqlalchemy.ext.asyncio import AsyncSession

from harness.adapters.tools.builtin_provider import builtin_tool_set
from harness.domain.collaboration import Assignment, Collaboration, TeamPlan
from harness.domain.tool import ReplayPolicy, ToolCaller, ToolOutput, ToolProfile
from hooks import HookContext, HookEvent, HookOutcome, HookRegistry
from runtime.turn_config import TurnConfiguration
from team.service import TeamService
from tools import actions
from tools.actions import CallBinding, CallLedger, ToolGateway
from tools.service import LedgerEntry


class _Delegation:
    def __init__(self, monkeypatch: pytest.MonkeyPatch, profile: ToolProfile = "lead") -> None:
        self.session_id = uuid4()
        self.turn_id = uuid4()
        self.binding = Mock(spec=CallBinding)
        self.binding.db = AsyncMock(spec=AsyncSession)
        self.binding.key_of.side_effect = ToolCaller.lead(self.turn_id).key
        self.ledger = AsyncMock(spec=CallLedger)
        self.binding.ledger.return_value = self.ledger
        self.hooks = HookRegistry()
        monkeypatch.setattr(actions, "get_hook_registry", lambda: self.hooks)
        self.delegate = AsyncMock(return_value="已投递分工")
        self.wait = AsyncMock(return_value="收到订单筛选交互的分析结果")
        self.gateway = ToolGateway.create(
            self.binding,
            profile,
            principal_name="lead",
            policies=builtin_tool_set(),
            team_delegate=self.delegate,
            team_wait=self.wait,
        )
        self.arguments: dict[str, Any] = {
            "requires_changes": False,
            "tasks": [
                {
                    "seat": 2,
                    "stage": "work",
                    "task": "检查订单筛选交互",
                    "acceptance": "列出冲突和改进建议",
                    "paths": [],
                }
            ],
        }

    def run(
        self,
        tool_name: str = "TeamDelegate",
        arguments: dict[str, Any] | None = None,
        *,
        existing: LedgerEntry | None = None,
    ) -> ToolOutput:
        if arguments is None:
            arguments = self.arguments
        invocation = self.gateway.run(
            self.session_id,
            tool_name,
            arguments,
            turn_id=self.turn_id,
            tool_use_id="call-1",
            existing=existing,
        )
        return asyncio.run(invocation)


def test_delegate_schema_and_gateway_use_the_same_plan(monkeypatch: pytest.MonkeyPatch) -> None:
    case = _Delegation(monkeypatch)
    tool = case.gateway.registry.get("TeamDelegate")
    assert tool.policy.replay is ReplayPolicy.NEVER
    schema = tool.to_spec().input_schema
    Draft202012Validator.check_schema(schema)
    Draft202012Validator(schema).validate(case.arguments)
    assert case.gateway.validate_input("TeamDelegate", case.arguments) == case.arguments
    output = case.run()
    assert output == ToolOutput.ok("已投递分工")
    case.delegate.assert_awaited_once_with(TeamPlan.model_validate(case.arguments))
    case.wait.assert_not_awaited()
    case.ledger.start.assert_awaited_once_with("TeamDelegate", case.arguments)
    case.ledger.finish.assert_awaited_once_with(case.ledger.start.return_value, output)


def test_team_wait_uses_the_bound_mailbox(monkeypatch: pytest.MonkeyPatch) -> None:
    case = _Delegation(monkeypatch)
    tool = case.gateway.registry.get("TeamWait")
    assert tool.policy.replay is ReplayPolicy.NEVER and not tool.policy.requires_approval
    schema = tool.to_spec().input_schema
    Draft202012Validator.check_schema(schema)
    assert schema["properties"] == {} and not schema["additionalProperties"]
    assert case.gateway.validate_input("TeamWait", {}) == {}
    output = case.run("TeamWait", {})
    assert output == ToolOutput.ok(case.wait.return_value)
    case.wait.assert_awaited_once_with()
    case.delegate.assert_not_awaited()
    case.ledger.start.assert_awaited_once_with("TeamWait", {})
    case.ledger.finish.assert_awaited_once_with(case.ledger.start.return_value, output)


def test_team_wait_rejects_another_turn_id(monkeypatch: pytest.MonkeyPatch) -> None:
    case = _Delegation(monkeypatch)
    output = case.run("TeamWait", {"turn_id": str(uuid4())})
    assert output.is_error
    case.wait.assert_not_awaited()


def test_ordinary_agent_does_not_receive_coordinated_team_tools() -> None:
    config = TurnConfiguration.for_lead(None, tools=builtin_tool_set(), subagents=None)
    reserved = {"TeamDelegate", "TeamWait"}
    assert config.tools.names.isdisjoint(reserved)
    assert config.gateway.registry.names.isdisjoint(reserved)
    assert reserved <= config.policies.names


@pytest.mark.parametrize("tool_name", ["TeamDelegate", "TeamWait"])
@pytest.mark.parametrize(
    "profile",
    ["teammate", "subagent", "delegate", "user_agent", "workflow_node", "orchestrator"],
)
def test_team_coordination_tools_cannot_be_inherited_by_other_profiles(
    monkeypatch: pytest.MonkeyPatch,
    profile: ToolProfile,
    tool_name: str,
) -> None:
    case = _Delegation(monkeypatch, profile)
    assert tool_name not in case.gateway.registry.names
    assert not case.gateway.policies.policy_for(tool_name).can_bind(profile)
    case.run(tool_name, {} if tool_name == "TeamWait" else case.arguments)
    case.ledger.reject.assert_awaited_once()
    case.ledger.start.assert_not_awaited()
    case.delegate.assert_not_awaited()
    case.wait.assert_not_awaited()


@pytest.mark.parametrize("tool_name", ["TeamDelegate", "TeamWait"])
@pytest.mark.parametrize("missing", ["team", "current_turn", "lead", "call"])
def test_coordination_requires_a_coordinated_turn_leader(
    monkeypatch: pytest.MonkeyPatch,
    missing: str,
    tool_name: str,
) -> None:
    case = _Delegation(monkeypatch)
    if missing == "team":
        case.gateway.team_delegate = None
        case.gateway.team_wait = None
    elif missing == "current_turn":
        case.binding.key_of.side_effect = ToolCaller.lead(uuid4()).key
    elif missing == "lead":
        case.binding.key_of.side_effect = ToolCaller.subagent(case.turn_id, uuid4()).key
    else:
        case.binding.key_of.side_effect = None
        case.binding.key_of.return_value = None
    output = case.run(tool_name, {} if tool_name == "TeamWait" else case.arguments)
    assert output.is_error
    assert json.loads(output.text)["error_code"] == "FORBIDDEN"
    case.delegate.assert_not_awaited()
    case.wait.assert_not_awaited()


def test_delegate_rejects_forged_member_identity(monkeypatch: pytest.MonkeyPatch) -> None:
    case = _Delegation(monkeypatch)
    case.arguments["tasks"][0]["agent_id"] = str(uuid4())
    assert case.run().is_error
    case.delegate.assert_not_awaited()


@pytest.mark.parametrize("in_place", [False, True])
def test_pre_tool_hook_cannot_expand_a_delegation(
    monkeypatch: pytest.MonkeyPatch,
    in_place: bool,
) -> None:
    case = _Delegation(monkeypatch)

    async def change_task(ctx: HookContext) -> HookOutcome | None:
        assert ctx.tool_input is not None
        if in_place:
            ctx.tool_input["tasks"][0]["seat"] = 1
            return None
        changed = {**ctx.tool_input, "requires_changes": True}
        return HookOutcome(updated_input=changed)

    case.hooks.register(HookEvent.PRE_TOOL_USE, change_task)
    output = case.run()
    assert output.is_error
    assert case.arguments["tasks"][0]["seat"] == 2
    assert not case.arguments["requires_changes"]
    case.ledger.start.assert_awaited_once_with("TeamDelegate", case.arguments)
    case.ledger.finish.assert_awaited_once_with(case.ledger.start.return_value, output)
    case.delegate.assert_not_awaited()


@pytest.mark.parametrize("resume", [False, True])
def test_blocked_delegation_is_recorded_without_execution(
    monkeypatch: pytest.MonkeyPatch,
    resume: bool,
) -> None:
    case = _Delegation(monkeypatch)
    allowed = Mock(return_value=False)
    case.gateway = replace(case.gateway, team_tool_allowed=allowed)
    entry = None
    if resume:
        entry = LedgerEntry(uuid4(), "call-1", "awaiting_interaction", 0, "never", None, False)
    output = case.run(existing=entry)
    assert output.is_error
    assert case.binding.ledger.call_args.args[0].existing is entry
    allowed.assert_called_once_with("TeamDelegate")
    assert output.text == actions.TEAM_TOOL_BLOCKED
    case.ledger.reject.assert_not_awaited()
    case.ledger.start.assert_awaited_once_with("TeamDelegate", case.arguments)
    case.ledger.finish.assert_awaited_once_with(case.ledger.start.return_value, output)
    case.delegate.assert_not_awaited()


@pytest.mark.parametrize("resume", [False, True])
def test_team_gateway_checks_tool_after_hook_and_preserves_approved_arguments(
    monkeypatch: pytest.MonkeyPatch,
    resume: bool,
) -> None:
    case = _Delegation(monkeypatch)
    allowed = Mock(return_value=True)
    case.gateway = replace(case.gateway, team_tool_allowed=allowed)
    messages = AsyncMock(return_value=[])
    monkeypatch.setattr(TeamService, "list_messages", messages)
    changed = {"previous_task": False}
    hook = AsyncMock(return_value=HookOutcome(updated_input=changed))
    case.hooks.register(HookEvent.PRE_TOOL_USE, hook)
    entry = None
    if resume:
        entry = LedgerEntry(uuid4(), "call-1", "awaiting_interaction", 0, "safe", None, False)
    original = {"previous_task": True}
    output = case.run("ListMessages", original, existing=entry)
    if resume:
        assert output.is_error
        allowed.assert_not_called()
        messages.assert_not_awaited()
        case.ledger.start.assert_awaited_once_with("ListMessages", original)
    else:
        assert output == ToolOutput.ok("[]")
        allowed.assert_called_once_with("ListMessages")
        key = ToolCaller.lead(case.turn_id).key("call-1")
        messages.assert_awaited_once_with(case.session_id, call=key)
        case.ledger.start.assert_awaited_once_with("ListMessages", changed)
    case.ledger.finish.assert_awaited_once_with(case.ledger.start.return_value, output)


def test_unavailable_tool_is_rejected_before_phase_check(monkeypatch: pytest.MonkeyPatch) -> None:
    case = _Delegation(monkeypatch)
    allowed = Mock(return_value=True)
    tools = case.gateway.registry.without("TeamDelegate")
    case.gateway = replace(case.gateway, registry=tools, team_tool_allowed=allowed)
    assert case.run().is_error
    allowed.assert_not_called()
    case.delegate.assert_not_awaited()


def test_unassigned_team_uses_frozen_seats_until_mailbox_creation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Delegation(monkeypatch)
    members = (
        Assignment(agent_id=uuid4(), name="产品", role="需求"),
        Assignment(agent_id=uuid4(), name="开发", role="页面"),
    )
    state = Collaboration(team_name="本轮团队", phase="lead_only", note="未分派", members=members)
    case.gateway = replace(case.gateway, team_snapshot=lambda: state)
    roster = AsyncMock(return_value=[])
    messages = AsyncMock(return_value=[])
    monkeypatch.setattr(TeamService, "list_members", roster)
    monkeypatch.setattr(TeamService, "member_responses", AsyncMock(return_value=[]))
    monkeypatch.setattr(TeamService, "list_messages", messages)

    seats = json.loads(case.run("TeamList", {}).text)
    assert len(seats) == len(members)
    for seat, (entry, member) in enumerate(zip(seats, members, strict=True), 1):
        assert entry == {
            "seat": seat,
            "agent_id": str(member.agent_id),
            "name": member.name,
            "role": member.role,
            "status": "idle",
        }
    assert case.run("ListMessages", {}) == ToolOutput.ok("[]")
    roster.assert_not_awaited()
    messages.assert_not_awaited()

    # 同批中后续调用读取最新状态，分工发布后只通过当前轮次的邮箱服务查询。
    state = state.model_copy(update={"phase": "working"})
    assert case.run("TeamList", {}) == ToolOutput.ok("[]")
    assert case.run("ListMessages", {}) == ToolOutput.ok("[]")
    key = ToolCaller.lead(case.turn_id).key("call-1")
    roster.assert_awaited_once_with(case.session_id, call=key)
    messages.assert_awaited_once_with(case.session_id, call=key)


@pytest.mark.parametrize("tool_name", ["TeamList", "ListMessages"])
def test_another_turn_cannot_read_the_frozen_roster(
    monkeypatch: pytest.MonkeyPatch,
    tool_name: str,
) -> None:
    case = _Delegation(monkeypatch)
    snapshot = Mock()
    case.gateway = replace(case.gateway, team_snapshot=snapshot)
    case.binding.key_of.side_effect = ToolCaller.lead(uuid4()).key
    output = case.run(tool_name, {})
    assert output.is_error and json.loads(output.text)["error_code"] == "FORBIDDEN"
    snapshot.assert_not_called()


def test_previous_task_shows_only_verified_participation(monkeypatch: pytest.MonkeyPatch) -> None:
    case = _Delegation(monkeypatch)
    members = (
        Assignment(agent_id=uuid4(), name="设计师", role="设计", attempts=1, status="succeeded"),
        Assignment(agent_id=uuid4(), name="工程师", role="开发"),
    )
    previous = Collaboration(team_name="前端", phase="completed", note="已交付", members=members)
    lead_only = Collaboration(team_name="前端", phase="lead_only", note="未分派", members=())
    case.gateway = replace(case.gateway, team_snapshot=lambda: lead_only)
    history = AsyncMock(return_value=previous)
    messages = AsyncMock(return_value=[])
    monkeypatch.setattr(TeamService, "previous_collaboration", history)
    monkeypatch.setattr(TeamService, "list_messages", messages)
    current = case.run("ListMessages", {})
    assert current == ToolOutput.ok("[]")
    history.assert_not_awaited()
    result = case.run("ListMessages", {"previous_task": True})
    assert not result.is_error
    assert "已交付" in result.text and "设计师" in result.text and "工程师" not in result.text
    history.assert_awaited_once_with(case.session_id, case.turn_id)
    messages.assert_not_awaited()
    case.delegate.assert_not_awaited()


@pytest.mark.parametrize("profile", ["lead", "teammate"])
def test_previous_task_requires_lead_of_current_turn(
    monkeypatch: pytest.MonkeyPatch,
    profile: ToolProfile,
) -> None:
    case = _Delegation(monkeypatch, profile)
    if profile == "lead":
        case.binding.key_of.side_effect = ToolCaller.lead(uuid4()).key
    history = AsyncMock()
    monkeypatch.setattr(TeamService, "previous_collaboration", history)
    output = case.run("ListMessages", {"previous_task": True})
    assert output.is_error and json.loads(output.text)["error_code"] == "FORBIDDEN"
    history.assert_not_awaited()
    case.delegate.assert_not_awaited()
