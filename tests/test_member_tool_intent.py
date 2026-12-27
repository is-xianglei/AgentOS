"""独立协作成员在外部操作前提交意图，恢复时据此判断能否重试。"""

import asyncio
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from core.event_bus import NullStreamBus
from harness.app.tool_set import ToolSet
from harness.domain.tool import (
    ALL_PROFILES_AND_DELEGATE,
    Reconcilable,
    ReplayPolicy,
    ToolCaller,
    ToolOutput,
    ToolProfile,
    tool_policy,
)
from hooks import HookRegistry
from runtime.calls import RunCalls
from runtime.operations import calls
from session.service import SessionService
from tools import actions
from tools.actions import ToolGateway
from tools.service import LedgerTicket, ToolService


class _ToolRun:
    """保留实际网关和记账流程，用调用顺序检查提交与外部执行的边界。"""

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        replay: ReplayPolicy,
        *,
        profile: ToolProfile = "delegate",
        independent_member: bool = True,
    ) -> None:
        self.db = AsyncMock(spec=AsyncSession)
        self.service = AsyncMock(spec=ToolService)
        self.service.record_intent.return_value = LedgerTicket(uuid4(), 1)
        monkeypatch.setattr(calls, "ToolService", Mock(return_value=self.service))
        monkeypatch.setattr(SessionService, "add_message", AsyncMock())
        monkeypatch.setattr(actions, "get_hook_registry", HookRegistry)
        self.timeline = Mock()
        self.external = AsyncMock(return_value=ToolOutput.ok("操作完成"))
        self.timeline.attach_mock(self.service.record_intent, "record")
        self.timeline.attach_mock(self.db.commit, "commit")
        self.timeline.attach_mock(self.db.rollback, "rollback")
        self.timeline.attach_mock(self.external, "execute")
        self.timeline.attach_mock(self.service.finish_intent, "finish")
        self.timeline.attach_mock(self.service.fail_intent, "fail")
        tool = Mock(spec=Reconcilable)
        tool.name = "example"
        tool.execute = self.external
        tool.source = None
        tool.policy = tool_policy(
            tool.name, "example", callable_profiles=ALL_PROFILES_AND_DELEGATE, replay=replay,
        )
        tools = ToolSet((tool,))
        self.session_id = uuid4()
        self.turn_id = uuid4()
        self.caller = ToolCaller.subagent(self.turn_id, uuid4())
        target = None
        if profile == "lead":
            self.caller = ToolCaller.lead(self.turn_id)
            target = calls.TurnResults(self.session_id, self.turn_id)
        binding = RunCalls(
            session_id=self.session_id,
            caller=self.caller,
            target=target,
            db=self.db,
            bus=NullStreamBus(),
            agent_id=uuid4(),
            policies=tools,
            sandboxes=Mock(),
            wake=Mock(),
            independent_member=independent_member,
        )
        self.gateway = ToolGateway.from_registry(
            binding, tools, profile, principal_name="测试调用", policies=tools,
        )

    def run(self) -> ToolOutput:
        request = self.gateway.run(
            self.session_id, "example", {"item": 1}, tool_use_id="call-1", turn_id=self.turn_id,
        )
        return asyncio.run(request)


@pytest.mark.parametrize("profile", ["delegate", "workflow_node"])
@pytest.mark.parametrize("replay", [ReplayPolicy.NEVER, ReplayPolicy.RECONCILE])
def test_member_intent_is_durable_before_an_external_effect(
    monkeypatch: pytest.MonkeyPatch, profile: ToolProfile, replay: ReplayPolicy,
) -> None:
    case = _ToolRun(monkeypatch, replay, profile=profile)
    assert case.run() == case.external.return_value
    steps = [item[0] for item in case.timeline.mock_calls]
    assert steps == ["record", "commit", "execute", "finish"]
    ledger, arguments = case.service.record_intent.await_args.args
    assert arguments == {"item": 1}
    assert ledger.key == case.caller.key("call-1")
    assert ledger.replay is replay
    case.service.finish_intent.assert_awaited_once_with(
        case.service.record_intent.return_value, case.external.return_value,
    )


@pytest.mark.parametrize(
    ("profile", "independent", "replay"),
    [
        ("delegate", True, ReplayPolicy.SAFE),
        ("workflow_node", True, ReplayPolicy.SAFE),
        ("delegate", False, ReplayPolicy.NEVER),
        ("subagent", False, ReplayPolicy.RECONCILE),
        ("lead", False, ReplayPolicy.NEVER),
    ],
)
def test_safe_calls_and_shared_transactions_keep_the_callers_commit_boundary(
    monkeypatch: pytest.MonkeyPatch, profile: ToolProfile, independent: bool, replay: ReplayPolicy,
) -> None:
    case = _ToolRun(monkeypatch, replay, profile=profile, independent_member=independent)
    assert case.run() == case.external.return_value
    assert [item[0] for item in case.timeline.mock_calls] == ["record", "execute", "finish"]


@pytest.mark.parametrize("error", [SQLAlchemyError("提交失败"), asyncio.CancelledError()])
def test_unconfirmed_intent_is_rolled_back_without_invoking_tool(
    monkeypatch: pytest.MonkeyPatch, error: BaseException,
) -> None:
    case = _ToolRun(monkeypatch, ReplayPolicy.NEVER)
    case.db.commit.side_effect = error
    with pytest.raises(type(error)):
        case.run()
    assert [item[0] for item in case.timeline.mock_calls] == ["record", "commit", "rollback"]


def test_duplicate_intent_never_executes_tool(monkeypatch: pytest.MonkeyPatch) -> None:
    case = _ToolRun(monkeypatch, ReplayPolicy.NEVER)
    case.service.record_intent.side_effect = AgentException.message("调用已有记录")
    with pytest.raises(AgentException, match="调用已有记录"):
        case.run()
    assert [item[0] for item in case.timeline.mock_calls] == ["record"]


def test_interrupted_tool_has_committed_intent_and_no_success_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _ToolRun(monkeypatch, ReplayPolicy.RECONCILE)
    case.external.side_effect = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        case.run()
    assert [item[0] for item in case.timeline.mock_calls] == ["record", "commit", "execute"]


def test_failed_external_action_uses_its_committed_ticket(monkeypatch: pytest.MonkeyPatch) -> None:
    case = _ToolRun(monkeypatch, ReplayPolicy.NEVER)
    case.external.side_effect = RuntimeError("未收到远端回执")
    with pytest.raises(RuntimeError, match="未收到远端回执"):
        case.run()
    steps = [item[0] for item in case.timeline.mock_calls]
    assert steps == ["record", "commit", "execute", "fail"]
    case.service.fail_intent.assert_awaited_once_with(
        case.service.record_intent.return_value, "未收到远端回执",
    )
