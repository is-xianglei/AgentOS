"""内置验收必须核对本次子运行的工具账本和沙箱终态。"""

import asyncio
import json
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from core.event_bus import NullStreamBus
from harness.adapters.tools.builtin.agent import AgentTool, AgentToolInput
from harness.adapters.tools.builtin.bash import BashInput, BashTool
from harness.adapters.tools.builtin.skill import render_skill_result
from harness.app.loop import LoopRound, StepResult
from harness.app.ports import ModelTurnResult
from harness.app.subagent_catalog import get_subagent_spec
from harness.domain.messages import ToolResult
from harness.domain.prompts.sandbox import SANDBOX_RESET_NOTICE
from harness.domain.roles.reports import (
    VerificationReceipt,
    parse_verdict,
    validate_verification_execution,
)
from harness.domain.roles.subagent import AgentType
from harness.domain.sandbox import CommandState, CommandView, render_command
from harness.domain.tool import ReconcileVerdict, ToolCaller, ToolContext
from runtime.subagent import SubAgentLoopPolicy
from sandbox.service import SandboxService
from team import service as team_service
from team.service import ParentCallState
from tools.repository import ToolRepository

_VIEW = CommandView(
    uuid4(), "pytest -q", CommandState.EXITED, 0, None, False, 60,
    stdout="收集用例\n不可公开的行\n2 passed\n", stderr="提示\n",
)
_PAIR = (
    "执行的命令：\n```sh\npytest -q\n```\n"
    "观察到的输出：\n```text\n[退出码: 0]\n2 passed\n```\n"
)
_PASS = _PAIR + "VERDICT: PASS"


def _receipt(view: CommandView = _VIEW, *, content: str | None = None) -> VerificationReceipt:
    output = content if content is not None else render_command(view)
    result = ToolResult(str(uuid4()), "Bash", {"command": view.command}, output)
    return VerificationReceipt(result, view, "/workspace")


def test_only_one_execution_can_support_each_reported_check() -> None:
    receipt = _receipt()
    other = _receipt(replace(_VIEW, command_id=uuid4(), command="ruff check", stdout="无异常"))
    assert validate_verification_execution(_PASS, (receipt,)) == ("PASS", None)
    assert validate_verification_execution(_PASS, ())[0] == "PARTIAL"
    assert validate_verification_execution(_PAIR + _PASS, (receipt, receipt))[0] == "PARTIAL"
    second = _receipt(replace(_VIEW, command_id=uuid4()))
    assert validate_verification_execution(_PAIR + _PASS, (receipt, second)) == ("PASS", None)
    swapped = _PASS.replace("2 passed", "无异常")
    assert validate_verification_execution(swapped, (receipt, other))[0] == "PARTIAL"


@pytest.mark.parametrize("reverse", [False, True])
def test_overlapping_excerpts_can_be_matched_to_distinct_executions(reverse: bool) -> None:
    short = _receipt(replace(_VIEW, command_id=uuid4(), stdout="收集用例"))
    long = _receipt()
    receipts = (long, short) if reverse else (short, long)
    report = _PAIR.replace("2 passed", "收集用例") + _PASS
    assert validate_verification_execution(report, receipts) == ("PASS", None)


@pytest.mark.parametrize(
    "output",
    [
        "[退出码: 0]", "[退出码: 0]\n=== stdout ===", "2 passed", "[退出码: 1]\n2 passed",
        "[退出码: 0]\npassed", "[退出码: 0]\n提示\n2 passed", "[退出码: 0]\n2 passed\n2 passed",
    ],
)
def test_status_and_ordered_output_lines_must_match(output: str) -> None:
    report = _PASS.replace("[退出码: 0]\n2 passed", output)
    verdict, note = validate_verification_execution(report, (_receipt(),))
    assert verdict == "PARTIAL" and note
    assert "不可公开" not in note and "pytest" not in note


def test_command_preserves_quotes_whitespace_and_script_indentation() -> None:
    command = 'python -c "if True:\n    print(\'a  b\')"'
    receipt = _receipt(replace(_VIEW, command=command))
    report = _PASS.replace(_VIEW.command, command)
    assert validate_verification_execution(report, (receipt,)) == ("PASS", None)
    for changed in (command.replace("a  b", "a b"), command.replace("    ", "")):
        changed_report = report.replace(command, changed)
        assert validate_verification_execution(changed_report, (receipt,))[0] == "PARTIAL"


def test_silent_command_or_bounded_excerpt_and_reset_notice() -> None:
    silent = _receipt(replace(_VIEW, stdout="", stderr=""))
    assert validate_verification_execution(_PASS, (silent,))[0] == "PARTIAL"
    status_only = _PASS.replace("\n2 passed", "")
    assert validate_verification_execution(status_only, (silent,)) == ("PASS", None)
    view = replace(_VIEW, omitted_bytes=31)
    tool_view = replace(view, notice=SANDBOX_RESET_NOTICE, stdout_log="/out", stderr_log="/err")
    receipt = _receipt(view, content=render_command(tool_view))
    report = _PASS.replace("2 passed", "收集用例\n2 passed\n提示")
    assert validate_verification_execution(report, (receipt,)) == ("PASS", None)
    omission = receipt.result.content.splitlines()[2]
    assert "完整日志" in omission
    report = _PASS.replace("2 passed", f"{omission}\n2 passed")
    assert validate_verification_execution(report, (receipt,)) == ("PASS", None)
    forged = report.replace("/out", "/fake")
    assert validate_verification_execution(forged, (receipt,))[0] == "PARTIAL"
    hidden = _receipt(replace(_VIEW, stdout="", stderr="", omitted_bytes=10))
    assert validate_verification_execution(status_only, (hidden,))[0] == "PARTIAL"


@pytest.mark.parametrize("content", ["", "error: 被阻止", "伪造提示\n", "[退出码: 0]\n输出有误"])
def test_tool_text_alone_cannot_prove_execution(content: str) -> None:
    receipt = _receipt(content=content)
    assert validate_verification_execution(_PASS, (receipt,))[0] == "PARTIAL"
    missing = replace(_receipt(), command=None)
    assert validate_verification_execution(_PASS, (missing,))[0] == "PARTIAL"
    changed = replace(_receipt(), command=replace(_VIEW, command="echo '2 passed'"))
    assert validate_verification_execution(_PASS, (changed,))[0] == "PARTIAL"


@pytest.mark.parametrize(
    ("state", "code"),
    [
        (CommandState.EXITED, 1), (CommandState.EXITED, None), (CommandState.KILLED, 0),
        (CommandState.TIMED_OUT, None), (CommandState.LOST, None),
    ],
)
def test_stdout_cannot_override_a_failed_or_unknown_terminal_state(
    state: CommandState, code: int | None,
) -> None:
    view = replace(_VIEW, state=state, exit_code=code, stdout="[退出码: 0]\n2 passed")
    verdict, note = validate_verification_execution(_PASS, (_receipt(view),))
    assert verdict == "PARTIAL" and note and str(view.command_id) in note
    for explicit in ("FAIL", "PARTIAL"):
        report = f"VERDICT: {explicit}"
        assert validate_verification_execution(report, (_receipt(view),)) == (explicit, None)


def test_only_a_later_retry_in_the_same_directory_can_resolve_a_failure() -> None:
    failure = _receipt(replace(_VIEW, command_id=uuid4(), exit_code=1))
    success = _receipt()
    other = replace(success, cwd="/other")
    assert validate_verification_execution(_PASS, (failure, success)) == ("PASS", None)
    assert validate_verification_execution(_PASS, (success, failure))[0] == "PARTIAL"
    assert validate_verification_execution(_PASS, (failure, other))[0] == "PARTIAL"
    background = _receipt(replace(_VIEW, command_id=uuid4(), background=True, exit_code=1))
    assert validate_verification_execution(_PASS, (background, success))[0] == "PARTIAL"
    retry = _receipt(replace(_VIEW, command_id=uuid4(), stdout="3 passed"))
    receipts = (success, failure, retry)
    assert validate_verification_execution(_PASS, receipts)[0] == "PARTIAL"
    assert validate_verification_execution(_PASS.replace("2 passed", "3 passed"), receipts) == (
        "PASS", None,
    )


@pytest.mark.parametrize("reason", ["length", "max_tokens", "incomplete", "content_filter"])
def test_truncated_report_cannot_certify_pass(reason: str) -> None:
    spec = get_subagent_spec(AgentType.VERIFICATION)
    run = SimpleNamespace(spec=spec, session_id=uuid4())
    policy = SubAgentLoopPolicy(Mock(), run, [], Mock())
    for text, stop, expected in (
        (_PASS, reason, "PARTIAL"),
        (_PASS, "stop", "PASS"),
        (_PASS, "end_turn", "PASS"),
        ("VERDICT: FAIL", reason, "FAIL"),
    ):
        result = ModelTurnResult(text=text, stop_reason=stop)
        reply = StepResult(result, [])
        outcome = asyncio.run(policy.on_no_tool_calls(LoopRound(1), reply))
        assert outcome is not None
        report, rounds = outcome.result
        assert rounds == 2 and validate_verification_execution(report, (_receipt(),))[0] == expected


@pytest.mark.parametrize("state", [CommandState.RUNNING, CommandState.LAUNCHING])
def test_pending_commands_use_real_ids_and_never_count_as_success(state: CommandState) -> None:
    pending = replace(_VIEW, command_id=uuid4(), background=True, state=state, exit_code=None)
    receipt = _receipt(pending)
    fake_id = uuid4()
    report = f"命令 ID: {fake_id}\n{_PASS}"
    verdict, note = validate_verification_execution(report, (receipt, _receipt()))
    assert verdict == "PARTIAL" and note
    assert str(pending.command_id) in note and str(fake_id) not in note
    terminal = replace(_VIEW, command_id=pending.command_id, background=True)
    completed = replace(receipt, command=terminal)
    assert validate_verification_execution(_PASS, (completed,)) == ("PASS", None)
    wrong_id = replace(completed, command=replace(_VIEW, command_id=uuid4(), background=True))
    assert validate_verification_execution(_PASS, (wrong_id,))[0] == "PARTIAL"


@pytest.mark.parametrize("explicit", ["PARTIAL", "FAIL"])
def test_a_late_terminal_state_is_handed_off_without_promoting_the_report(explicit: str) -> None:
    view = replace(_VIEW, background=True)
    pending = replace(view, state=CommandState.RUNNING, exit_code=None)
    receipt = _receipt(view, content=render_command(pending))
    verdict, note = validate_verification_execution(f"VERDICT: {explicit}", (receipt,))
    assert verdict == explicit and note
    assert str(view.command_id) in note and "[退出码: 0]" in note
    assert "不可公开" not in note


@pytest.mark.parametrize(
    ("status", "attempt", "verdict"),
    [
        ("succeeded", 1, "PASS"), ("succeeded", 0, "PARTIAL"), ("failed", 1, "PARTIAL"),
        ("unknown", 1, "PARTIAL"), ("running", 1, "PARTIAL"),
    ],
)
def test_run_and_reconcile_match_latest_child_and_actual_bash_call(
    monkeypatch: pytest.MonkeyPatch, status: str, attempt: int, verdict: str,
) -> None:
    parent = ToolCaller.lead(uuid4()).key("delegate")
    state = ParentCallState("succeeded", _PASS, "verification", True, uuid4())
    caller = ToolCaller.subagent(parent.run_id, state.subagent_run_id)
    record = SimpleNamespace(
        tool_use_id="test", tool_name="Bash", input_args={"command": _VIEW.command},
        output_data=render_command(_VIEW), status=status, attempt=attempt,
    )
    ledger = AsyncMock(return_value=[record])
    row = Mock(view=Mock(return_value=_VIEW), cwd="/workspace")
    commands = AsyncMock(return_value={"test": row})
    monkeypatch.setattr(team_service, "read_parent_call", AsyncMock(return_value=state))
    monkeypatch.setattr(ToolRepository, "list_builtin_calls", ledger)
    monkeypatch.setattr(SandboxService, "call_commands", commands)
    db = AsyncMock(spec=AsyncSession)
    launcher = Mock(run=AsyncMock(return_value=_PASS))
    ctx = ToolContext(
        session_id=uuid4(), call=parent, db=db, subagents=launcher, bus=NullStreamBus(),
    )
    tool = AgentTool()
    args = AgentToolInput(prompt="核实用户要求", agent_type=AgentType.VERIFICATION)
    direct = asyncio.run(tool.run(args, ctx))
    replay = asyncio.run(tool.reconcile(args.model_dump(), ctx))
    assert replay.verdict is ReconcileVerdict.APPLIED and replay.output.text == direct
    assert json.loads(direct)["verdict"] == verdict
    lookup = call(ctx.session_id, parent.run_id, caller.caller_key, "Bash")
    assert ledger.await_args_list == [lookup] * 2
    assert commands.await_args_list == [call(ctx.session_id, caller, ("test",))] * 2
    launcher.run.assert_awaited_once()
    db.commit.assert_not_awaited()


@pytest.mark.parametrize("unsafe", [True, False])
def test_interrupted_run_without_report_never_claims_success(
    monkeypatch: pytest.MonkeyPatch, unsafe: bool,
) -> None:
    state = ParentCallState("interrupted", None, "verification", unsafe, uuid4())
    monkeypatch.setattr(team_service, "read_parent_call", AsyncMock(return_value=state))
    parent = ToolCaller.lead(uuid4()).key("delegate")
    ctx = ToolContext(session_id=uuid4(), call=parent, db=AsyncMock(spec=AsyncSession))
    args = {"agent_type": "verification", "prompt": "验收"}
    replay = asyncio.run(AgentTool().reconcile(args, ctx))
    expected = ReconcileVerdict.UNKNOWN if unsafe else ReconcileVerdict.NOT_APPLIED
    assert replay.verdict is expected and replay.output is None


def test_old_or_unrelated_reports_cannot_load_a_different_childs_ledger(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    parent = ToolCaller.lead(uuid4()).key("delegate")
    state = ParentCallState("succeeded", _PASS, "verification", False)
    states = [state, replace(state, member_name="delegate-verification", subagent_run_id=uuid4())]
    monkeypatch.setattr(team_service, "read_parent_call", AsyncMock(side_effect=states))
    ledger = AsyncMock()
    monkeypatch.setattr(ToolRepository, "list_builtin_calls", ledger)
    ctx = ToolContext(session_id=uuid4(), call=parent, db=AsyncMock(spec=AsyncSession))
    args = {"agent_type": "verification", "prompt": "验收"}
    for _ in states:
        replay = asyncio.run(AgentTool().reconcile(args, ctx))
        assert replay.output is not None and json.loads(replay.output.text)["verdict"] == "PARTIAL"
    ledger.assert_not_awaited()


def test_exhausted_verifier_cannot_promote_an_intermediate_pass() -> None:
    spec = get_subagent_spec(AgentType.VERIFICATION)
    assert "BashOutput" not in spec.allowed_tools
    run = SimpleNamespace(spec=spec, session_id=uuid4())
    policy = SubAgentLoopPolicy(Mock(), run, [], Mock())
    policy._last_text = _PASS
    report, _ = asyncio.run(policy.on_exhausted())
    assert parse_verdict(report) == "PARTIAL"
    assert validate_verification_execution(report, (_receipt(),)) == ("PARTIAL", None)


def test_verifier_hands_background_command_to_lead_without_extra_tools() -> None:
    spec = get_subagent_spec(AgentType.VERIFICATION)
    pending = replace(_VIEW, state=CommandState.RUNNING, exit_code=None, background=True)
    sandbox = Mock(
        run_command=AsyncMock(return_value=pending), inspect_call=AsyncMock(return_value=pending),
    )
    ctx = ToolContext(
        session_id=uuid4(), profile="subagent", shell_access=spec.shell_access,
        call=ToolCaller.subagent(uuid4(), uuid4()).key("test"),
        allowed_tool_names=frozenset(spec.allowed_tools), sandbox=sandbox,
    )
    tool = BashTool()
    args = BashInput(command=pending.command)
    direct = asyncio.run(tool.run(args, ctx))
    replay = asyncio.run(tool.reconcile(args.model_dump(), ctx))
    assert replay.output is not None and replay.output.text == direct
    assert "会话主代理" in direct and "交接命令 ID" in direct and str(pending.command_id) in direct
    for text in (direct, tool.description, json.dumps(tool.parameters, ensure_ascii=False)):
        assert "通知你" not in text and "BashOutput" not in text and "BashStop" not in text


def test_background_guidance_follows_actual_recipient_and_round_tools() -> None:
    view = replace(_VIEW, state=CommandState.RUNNING, exit_code=None, background=True)
    ctx = ToolContext(
        session_id=uuid4(), profile="lead", call=ToolCaller.lead(uuid4()).key("test"),
        allowed_tool_names=frozenset({"Bash", "BashOutput", "BashStop"}),
        round_tool_names=frozenset({"Bash", "BashOutput"}),
    )
    lead = render_command(view, ctx)
    assert "会话主代理" in lead and "交接命令 ID" not in lead
    assert "BashOutput" in lead and "BashStop" not in lead
    member = ToolCaller.teammate(uuid4(), "评审").key("script")
    teammate = replace(ctx, profile="teammate", call=member, round_tool_names=None)
    response = render_skill_result(view, teammate)
    assert "当前队友" in response and "BashStop" in response
    workflow = replace(ctx, profile="workflow_node", round_tool_names=frozenset())
    response = render_skill_result(view, workflow)
    assert "没有自动完成通知" in response and "BashOutput" not in response
