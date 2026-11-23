"""规则链审核员测试：静态能力检查与权限三态、两套规则的顺序、
Decision 工厂方法的非法状态，以及 ToolCallReviewer 端口可替换。"""

from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from core.errors import AgentException
from core.events import SubRun, subagent_actor
from harness.adapters.reviewers.policy_reviewer import (
    ArgumentsRule,
    BudgetRule,
    CapabilityRule,
    InteractionToolRule,
    NoApprovalChannelRule,
    PermissionRule,
    PlanModeAgentRule,
    PlanModeToolsRule,
    PolicyReviewer,
)
from harness.adapters.tools.builtin_provider import builtin_tool_set
from harness.app.ports import ToolCallReviewer
from harness.domain.budget import ToolCallBudget
from harness.domain.messages import ToolCall
from harness.domain.review import Decision, ReviewRequest, check_capability
from harness.domain.tool import ToolOutput, ToolProfile
from permission.actions import PermissionEvaluator
from runtime.tool_execution import default_tool_budget
from tests.fixtures.harness_factory import (
    StubUnitOfWork,
    make_agent_runtime,
    make_lead_execution,
    make_subagent_runner,
)

pytestmark = pytest.mark.anyio


def _request(
    profile: ToolProfile = "user_agent",
    *,
    plan_content: str | None = None,
    budget: ToolCallBudget | None = None,
    allowed_skill_names: frozenset[str] | None = None,
) -> ReviewRequest:
    if budget is None:
        budget = ToolCallBudget(total_limit=10, per_tool_limit=10)
    return ReviewRequest(
        session_id=1,
        profile=profile,
        agent_type=profile,
        budget=budget,
        workspace_id=3,
        allowed_skill_names=allowed_skill_names,
        plan_content=plan_content,
        tools=builtin_tool_set(),
    )


def _call(tool_name: str, arguments: dict[str, Any] | None = None) -> ToolCall:
    return ToolCall(id="t1", tool_name=tool_name, arguments=arguments or {})


class _Permissions:
    """权限判定替身（PermissionEvaluator）：按给定结论放行或拦截，记下被问到的工具名。"""

    def __init__(self, behavior: str, calls: list[str] | None) -> None:
        self._behavior = behavior
        self._calls = calls

    async def evaluate(self, _session_id, tool_name, _input=None, *_args, **_kwargs):
        if self._calls is not None:
            self._calls.append(tool_name)
        return self._behavior


def _permission_service(behavior: str, calls: list[str] | None = None) -> PermissionEvaluator:
    return _Permissions(behavior, calls)


def _main_reviewer(permission_service: PermissionEvaluator) -> PolicyReviewer:
    """主 Agent 规则链；平台工具集取内置工具集，与组装根注入的一致。"""
    return PolicyReviewer.for_main_agent(permission_service, policy_source=builtin_tool_set())


def _subagent_reviewer(permission_service: PermissionEvaluator) -> PolicyReviewer:
    """子代理规则链；平台工具集同上。"""
    return PolicyReviewer.for_subagent(permission_service, policy_source=builtin_tool_set())


# ---------- 静态能力：档位与 Skill 白名单 ----------


def test_static_capability_checks_profile_and_skill() -> None:
    tool_set = builtin_tool_set()

    denied = check_capability(
        "AskUserQuestion", tool_set.policy_for("AskUserQuestion"), "user_agent", {}, None
    )
    assert denied is not None
    assert "profile=user_agent" in denied

    missing_skill = check_capability(
        "SkillRun",
        tool_set.policy_for("SkillRun"),
        "user_agent",
        {"skill_name": "private"},
        frozenset({"public"}),
    )
    assert missing_skill is not None
    assert "已绑定的 skill" in missing_skill

    allowed_skill = check_capability(
        "SkillRun",
        tool_set.policy_for("SkillRun"),
        "user_agent",
        {"skill_name": "public"},
        frozenset({"public"}),
    )
    assert allowed_skill is None


# ---------- 权限规则三态与静态拒绝短路 ----------


async def test_permission_rule_preserves_three_states() -> None:
    reviewer = _main_reviewer(_permission_service("ask"))

    decision = await reviewer.review(
        _call("Write", {"file_path": "a.txt", "content": "x"}), _request()
    )

    assert decision.behavior == "ask"
    assert decision.interaction == "tool_approval"
    assert decision.reason == "权限策略要求用户审批"


async def test_static_denial_short_circuits_permission() -> None:
    calls: list[str] = []
    reviewer = _subagent_reviewer(_permission_service("allow", calls))

    decision = await reviewer.review(_call("TeamCreate"), _request())

    assert decision.behavior == "deny"
    assert calls == []


# ---------- 两套规则的顺序 ----------


def test_main_agent_rule_order() -> None:
    reviewer = _main_reviewer(_permission_service("allow"))

    assert [type(rule) for rule in reviewer.rules] == [
        BudgetRule,
        PlanModeToolsRule,
        ArgumentsRule,
        CapabilityRule,
        PlanModeAgentRule,
        InteractionToolRule,
        PermissionRule,
    ]


def test_subagent_rule_order() -> None:
    reviewer = _subagent_reviewer(_permission_service("allow"))

    assert [type(rule) for rule in reviewer.rules] == [BudgetRule, NoApprovalChannelRule]
    no_channel = reviewer.rules[1]
    assert isinstance(no_channel, NoApprovalChannelRule)
    assert [type(rule) for rule in no_channel.rules] == [CapabilityRule, PermissionRule]


class _RecordingRule(ToolCallReviewer):
    """记录被调用的顺序与收到的入参，按给定结论返回。"""

    def __init__(self, name: str, log: list[tuple[str, dict[str, Any]]], decision: Any) -> None:
        self._name = name
        self._log = log
        self._decision = decision

    async def review(self, call: ToolCall, request: ReviewRequest) -> Decision:
        self._log.append((self._name, call.arguments))
        if self._decision is None:
            return Decision.allow(call.arguments, source=self._name)
        return self._decision(call)


async def test_chain_stops_at_first_terminal_decision_and_passes_rewritten_arguments() -> None:
    log: list[tuple[str, dict[str, Any]]] = []
    reviewer = PolicyReviewer(
        [
            _RecordingRule("a", log, None),
            _RecordingRule("b", log, lambda call: Decision.allow({"x": 2}, source="b")),
            _RecordingRule(
                "c", log, lambda call: Decision.deny("不行", arguments=call.arguments, source="c")
            ),
            _RecordingRule("d", log, None),
        ]
    )

    decision = await reviewer.review(_call("Read", {"x": 1}), _request())

    assert log == [("a", {"x": 1}), ("b", {"x": 1}), ("c", {"x": 2})]
    assert (decision.behavior, decision.source, decision.arguments) == ("deny", "c", {"x": 2})


async def test_budget_is_consumed_even_when_later_rule_denies() -> None:
    budget = ToolCallBudget(total_limit=5, per_tool_limit=5)
    reviewer = _main_reviewer(_permission_service("deny"))

    decision = await reviewer.review(_call("TeamCreate"), _request(budget=budget))

    assert decision.source == "capability"
    assert budget.calls_by_tool == {"TeamCreate": 1}


async def test_plan_allowlist_runs_before_argument_validation() -> None:
    reviewer = _main_reviewer(_permission_service("allow"))

    decision = await reviewer.review(_call("Write"), _request("lead", plan_content="计划"))

    assert decision.source == "plan_mode_tools"


async def test_arguments_run_before_capability_and_interaction_after_capability() -> None:
    reviewer = _main_reviewer(_permission_service("allow"))

    invalid = await reviewer.review(_call("TeamCreate", {"team_name": 1}), _request())
    interaction = await reviewer.review(_call("EnterPlanMode"), _request())

    assert invalid.source == "arguments"
    assert interaction.source == "capability"


async def test_interaction_tools_skip_permission_rule() -> None:
    calls: list[str] = []
    reviewer = _main_reviewer(_permission_service("deny", calls))

    decision = await reviewer.review(_call("EnterPlanMode"), _request("lead"))

    assert decision.behavior == "ask"
    assert decision.interaction == "enter_plan_mode"
    assert calls == []


async def test_subagent_chain_collapses_ask_and_skips_argument_validation() -> None:
    reviewer = _subagent_reviewer(_permission_service("ask"))

    decision = await reviewer.review(_call("Read", {"offset": None}), _request("subagent"))

    assert decision.behavior == "deny"
    assert decision.needs_approval is True
    assert decision.arguments == {"offset": None}
    assert decision.reason == "权限策略要求用户审批"
    assert decision.message.startswith("error: 工具 Read 需要用户审批")


# ---------- Decision 工厂方法与非法状态 ----------


def test_decision_factories_build_legal_states() -> None:
    allowed = Decision.allow({"a": 1}, source="s")
    denied = Decision.deny("回给模型", arguments={}, source="s")
    denied_with_reason = Decision.deny("回给模型", arguments={}, source="s", reason="内部原因")
    asked = Decision.ask("user_question", arguments={}, reason="交互", source="s")

    assert (allowed.behavior, allowed.message, allowed.interaction) == ("allow", "", None)
    assert (denied.message, denied.reason) == ("回给模型", "回给模型")
    assert denied_with_reason.reason == "内部原因"
    assert asked.require_interaction() == "user_question"


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(lambda: Decision.allow({}, source=""), id="缺少来源"),
        pytest.param(lambda: Decision.deny("", arguments={}, source="s"), id="拒绝缺少文本"),
        pytest.param(
            lambda: Decision.ask("unknown", arguments={}, reason="r", source="s"),  # type: ignore[arg-type]
            id="未知交互类型",
        ),
        pytest.param(
            lambda: Decision.ask("tool_approval", arguments={}, reason="", source="s"),
            id="挂起缺少原因",
        ),
        pytest.param(
            lambda: Decision(behavior="allow", arguments={}, source="s", message="x"),
            id="放行带拒绝文本",
        ),
        pytest.param(
            lambda: Decision(behavior="allow", arguments={}, source="s", needs_approval=True),
            id="放行带审批标记",
        ),
        pytest.param(
            lambda: Decision(
                behavior="deny",
                arguments={},
                source="s",
                message="m",
                reason="r",
                interaction="tool_approval",
            ),
            id="拒绝带交互类型",
        ),
        pytest.param(
            lambda: Decision(
                behavior="ask",
                arguments={},
                source="s",
                reason="r",
                interaction="tool_approval",
                message="m",
            ),
            id="挂起带拒绝文本",
        ),
        pytest.param(
            lambda: Decision(behavior="maybe", arguments={}, source="s"),  # type: ignore[arg-type]
            id="未知结论",
        ),
    ],
)
def test_decision_rejects_illegal_states(build: Any) -> None:
    with pytest.raises(AgentException):
        build()


def test_require_interaction_rejects_non_ask_decision() -> None:
    with pytest.raises(AgentException, match="只有挂起结论才有交互类型"):
        Decision.allow({}, source="s").require_interaction()


def test_decision_is_immutable() -> None:
    decision = Decision.allow({}, source="s")

    with pytest.raises(AttributeError):
        decision.behavior = "deny"  # type: ignore[misc]


# ---------- 端口可替换：注入的审核员被运行时调用 ----------


class _FakeReviewer(ToolCallReviewer):
    """按工具名给出结论的审核员替身，记录收到的调用与上下文。"""

    def __init__(self) -> None:
        self.calls: list[tuple[ToolCall, ReviewRequest]] = []

    async def review(self, call: ToolCall, request: ReviewRequest) -> Decision:
        self.calls.append((call, request))
        if call.tool_name == "Write":
            return Decision.deny("替身拒绝", arguments=call.arguments, source="fake")
        return Decision.allow({**call.arguments, "reviewed": True}, source="fake")


async def test_injected_reviewer_replaces_policy_reviewer_in_agent_runtime() -> None:
    reviewer = _FakeReviewer()
    runtime = make_agent_runtime(object(), user_id=1, workspace_id=2, llm=object(), reviewer=reviewer)
    executed: list[dict[str, Any]] = []

    async def _gateway_run(session_id, tool_name, input_args, **kwargs):
        executed.append({"tool_name": tool_name, "input_args": input_args})
        return ToolOutput.ok("ok")

    execution = make_lead_execution(
        runtime,
        uow=StubUnitOfWork(),
        bus=SimpleNamespace(
            emit=AsyncMock(),
            folded_offset=None,
            reserve=AsyncMock(return_value=None),
            release=AsyncMock(),
        ),
        session_id=1,
        turn_id=uuid4(),
    )
    execution.configuration.gateway.run = _gateway_run  # type: ignore[method-assign]
    done_ids: list[str] = []

    await execution.run_tool_calls(
        99,
        [
            ToolCall(id="t1", tool_name="Write", arguments={"file_path": "a"}),
            ToolCall(id="t2", tool_name="Read", arguments={"file_path": "b"}),
        ],
        done_ids,
        default_tool_budget(),
    )

    assert runtime.reviewer_for(object()) is reviewer
    assert [call.tool_name for call, _ in reviewer.calls] == ["Write", "Read"]
    assert reviewer.calls[0][1].profile == "lead"
    assert done_ids == ["t1", "t2"]
    assert executed == [{"tool_name": "Read", "input_args": {"file_path": "b", "reviewed": True}}]
    # 拒绝的结果经结果写落库，tool_result 随它的提交发出（替身网关不执行脚本，看交给它的结果）。
    written = [args for _, name, args in execution.uow.calls if name == "record_call_result"]
    call, output = written[0]
    assert (call.tool_call.id, call.tool_call.tool_name) == ("t1", "Write")
    assert (output.text, output.is_error) == ("替身拒绝", True)


def test_runtimes_default_to_policy_reviewer() -> None:
    runtime = make_agent_runtime(object(), user_id=1, workspace_id=2, llm=object())
    runner = make_subagent_runner(llm=object())
    reviewer = runtime.reviewer_for(object())

    assert isinstance(reviewer, PolicyReviewer)
    assert isinstance(runner.reviewer, PolicyReviewer)
    assert type(reviewer.rules[-1]) is PermissionRule
    assert type(runner.reviewer.rules[-1]) is NoApprovalChannelRule


async def test_injected_reviewer_replaces_policy_reviewer_in_subagent_runner() -> None:
    reviewer = _FakeReviewer()
    runner = make_subagent_runner(llm=object(), reviewer=reviewer)
    executed: list[dict[str, Any]] = []

    async def _gateway_run(session_id, tool_name, input_args, **kwargs):
        executed.append({"tool_name": tool_name, "input_args": input_args})
        return ToolOutput.ok("ok")

    gateway = SimpleNamespace(
        context=SimpleNamespace(profile="subagent", allowed_skill_names=None), run=_gateway_run
    )
    messages: list[dict[str, Any]] = []
    spec = SimpleNamespace(runtime_name="Explore", max_rounds=2)

    await runner._execute_tool_calls(
        1,
        subagent_actor("Explore"),
        [ToolCall(id="t1", tool_name="Read", arguments={"file_path": "b"})],
        messages,
        gateway,  # type: ignore[arg-type]
        spec,  # type: ignore[arg-type]
        None,
        None,
        None,
        origin=SubRun("agent-call", "run-1", None, "Explore"),
    )

    assert [call.tool_name for call, _ in reviewer.calls] == ["Read"]
    assert reviewer.calls[0][1].agent_type == "Explore"
    assert executed == [{"tool_name": "Read", "input_args": {"file_path": "b", "reviewed": True}}]
    assert messages[0]["content"]["input_args"] == {"file_path": "b", "reviewed": True}
