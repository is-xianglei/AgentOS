"""独立验收按实际写入、子代理回执和成对的命令证据判定。"""

import asyncio
import json
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from core.events import ORCHESTRATOR_ACTOR, subagent_actor
from harness.adapters.tools.builtin.agent import AgentTool
from harness.adapters.tools.builtin.edit import EditInput, EditTool
from harness.adapters.tools.builtin.write import WriteInput, WriteTool
from harness.app.subagent_catalog import get_subagent_spec
from harness.domain.messages import ToolCall, ToolResult
from harness.domain.review import SOURCE_PERMISSION, Decision
from harness.domain.roles.reports import (
    VerificationReceipt,
    count_command_evidence,
    parse_plan_critical_files,
    parse_verdict,
    validate_verification_report,
)
from harness.domain.roles.subagent import AgentType, SubAgent
from harness.domain.roles.verification_trigger import assess, compose_hint, verification_already_ran
from harness.domain.sandbox import CommandState, CommandView, render_command
from harness.domain.tool import ToolContext
from hooks import HookContext, HookEvent, HookRegistry
from hooks.builtin import register_builtin_hooks
from runtime.subagent import DeniedToolCall, _render_denied_summary, execute_reviewed_tool_calls

_COMMAND = "**执行的命令：**\n```sh\nuv run --no-sync pytest -q\n```\n"
_OUTPUT = "**观察到的输出：**\n```text\n[退出码: 0]\n2 passed\n```\n"
_PASS = _COMMAND + _OUTPUT + "VERDICT: PASS"


def _rows(
    name: str, arguments: dict[str, Any], output: str, *, is_error: bool = False,
) -> list[dict[str, Any]]:
    call = ToolCall(str(uuid4()), name, arguments)
    result = ToolResult(call.id, name, arguments, output, is_error)
    return [
        {"role": "assistant", "content": [call.to_dict()]},
        {"role": "tool", "content": result.to_content()},
    ]


def _write(path: str) -> list[dict[str, Any]]:
    args = WriteInput(file_path=path, content="内容")
    sandbox = Mock(write_file=AsyncMock(return_value=path))
    sandbox.reset_notice.return_value = "沙箱已重置"
    output = asyncio.run(WriteTool().run(args, ToolContext(session_id=uuid4(), sandbox=sandbox)))
    return _rows("Write", args.model_dump(), output)


def _review(report: str = _PASS) -> list[dict[str, Any]]:
    view = CommandView(
        uuid4(), "uv run --no-sync pytest -q", CommandState.EXITED, 0, None, False, 60,
        stdout="2 passed",
    )
    result = ToolResult("check", "Bash", {"command": view.command}, render_command(view))
    receipts = (VerificationReceipt(result, view),)
    output = AgentTool._builtin_result(AgentType.VERIFICATION, report, receipts)
    return _rows("Agent", {"agent_type": "verification"}, output)


def test_read_only_agents_do_not_require_fictitious_files() -> None:
    plan = SubAgent(get_subagent_spec(AgentType.PLAN)).instruction()
    explore = SubAgent(get_subagent_spec(AgentType.EXPLORE)).instruction()
    assert "当前任务只读" in plan and "当前任务只读" in explore
    assert "medium" in explore and "very thorough" in explore
    assert plan.rstrip().endswith("### 实施关键文件")
    assert parse_plan_critical_files(plan) == []
    report = "仅修改一处。\n### 实施关键文件\n- `feature/service.py` 处理请求"
    assert parse_plan_critical_files(report) == ["feature/service.py"]


def test_delegated_denials_distinguish_missing_approval_channel_and_hide_arguments() -> None:
    args = {"content": "私有业务正文"}
    decisions = [
        Decision.deny(
            "未执行", arguments=args, source=SOURCE_PERMISSION,
            reason="内部说明", needs_approval=needs_approval,
        )
        for needs_approval in (True, False)
    ]
    calls = Mock(session_id=uuid4(), reviewer=Mock(review=AsyncMock(side_effect=decisions)))
    calls.spec = get_subagent_spec(AgentType.GENERAL_PURPOSE)
    tools = [ToolCall("a", "Write", args), ToolCall("b", "Edit", args)]
    denied: list[DeniedToolCall] = []
    results = AsyncMock()
    asyncio.run(execute_reviewed_tool_calls(calls, tools, [], denied_calls=denied, results=results))
    calls.gateway.run.assert_not_called()
    assert results.settle.await_count == 2
    summary = _render_denied_summary(denied)
    assert "私有业务正文" not in summary and "内部说明" not in summary
    header, first, second = summary.splitlines()
    assert "没有审批通道" in header and "不能换入口重试" in header
    assert json.loads(first) == {"id": "a", "tool": "Write", "behavior": "ask"}
    assert json.loads(second) == {"id": "b", "tool": "Edit", "behavior": "deny"}


def test_verification_prompt_and_evidence_protocol_agree() -> None:
    spec = get_subagent_spec(AgentType.VERIFICATION)
    instruction = SubAgent(spec).instruction()
    assert "执行的命令" in instruction and "观察到的输出" in instruction
    assert "未验证" in instruction and "敏感" in instruction
    assert "verdict_note" in AgentTool.description
    report = _COMMAND + _OUTPUT + _PASS.replace("：", ":")
    assert count_command_evidence(report) == 2
    assert validate_verification_report(report) == ("PASS", None)
    assert parse_verdict("示例 VERDICT: PASS") is None
    assert parse_verdict(_PASS + "\n更正，结果未知") is None
    assert parse_verdict("VERDICT: FAIL\n\n**VERDICT: PARTIAL**") == "PARTIAL"


@pytest.mark.parametrize(
    "evidence",
    [
        "",
        _COMMAND,
        _OUTPUT,
        _OUTPUT + _COMMAND,
        _COMMAND + "观察到的输出：\n```\n \t\n```\n",
        "执行的命令:\n```\n\n```\n" + _OUTPUT,
        _COMMAND + "观察到的输出：\n```\n未闭合\n",
        _COMMAND + _OUTPUT + _COMMAND,
        _COMMAND + _COMMAND + _OUTPUT,
    ],
)
def test_incomplete_command_evidence_demotes_pass(evidence: str) -> None:
    report = evidence + "VERDICT: PASS"
    assert count_command_evidence(report) == 0
    result = json.loads(_review(report)[1]["content"]["output"])
    assert result["verdict"] == "PARTIAL" and result["verdict_note"]
    assert not verification_already_ran(_review(report))


def test_only_matched_successful_changes_count() -> None:
    path = {"file_path": "session/service.py"}
    rows = _rows("Write", path, "用户拒绝执行", is_error=True)
    rows += _rows("Write", path, "error: 沙箱暂时不可用")
    rows += _rows("Write", path, "工具已被拦截")
    rows += _write("session/service.py")[:1]
    rows += _write("session/service.py")[1:]
    assert assess(rows).changed_files == ()
    assert not assess(rows).should_verify
    rows += _write("notes.md") + _write("notes.md") + _write("a.md")
    assert not assess(rows).should_verify
    rows += _write("b.md")
    assert assess(rows).should_verify
    assert assess(rows).changed_files == ("notes.md", "a.md", "b.md")


def test_approved_path_and_last_successful_edit_determine_verification() -> None:
    rows = _write("session/service.py")
    rows[0]["content"][0]["input"] = {"file_path": "notes.md"}
    assert assess(rows).changed_files == ("session/service.py",)
    assert assess(rows).should_verify
    rows += _review()
    assert verification_already_ran(rows) and not assess(rows).should_verify
    args = EditInput(file_path="session/service.py", old_string="old", new_string="new")
    rows += _rows("Edit", args.model_dump(), "拒绝", is_error=True)
    assert not assess(rows).should_verify
    sandbox = Mock(read_file=AsyncMock(return_value=b"old"), write_file=AsyncMock())
    output = asyncio.run(EditTool().run(args, ToolContext(session_id=uuid4(), sandbox=sandbox)))
    rows += _rows("Edit", args.model_dump(), output)
    assert assess(rows).changed_files == ("session/service.py",)
    assert not verification_already_ran(rows) and assess(rows).should_verify


@pytest.mark.parametrize("verdict", ["PASS", "FAIL", "PARTIAL"])
def test_only_a_valid_verification_receipt_finishes_the_check(verdict: str) -> None:
    rows = _write("pyproject.toml")
    args = {"agent_type": "verification"}
    rows += _review()[:1]
    rows += _review()[1:]
    rows += _review("VERDICT: PASS")
    rows += _rows("Agent", args, "无回执")
    failed = _review()[1]["content"]["output"]
    mismatch = json.loads(failed)
    mismatch["verdict"] = "FAIL"
    rows += _rows("Agent", args, json.dumps(mismatch))
    rows += _rows("Agent", args, failed, is_error=True)
    rows += _rows("Agent", {"agent_type": "Explore"}, failed)
    assert assess(rows).should_verify
    rows += _review(_COMMAND + _OUTPUT + f"VERDICT: {verdict}")
    assert verification_already_ran(rows)
    assert not assess(rows).should_verify


def test_explicit_partial_with_a_background_handoff_needs_no_second_dispatch() -> None:
    view = CommandView(uuid4(), "pytest -q", CommandState.RUNNING, None, None, True, 60)
    result = ToolResult("check", "Bash", {"command": view.command}, render_command(view))
    receipts = (VerificationReceipt(result, view),)
    args = {"agent_type": "verification"}
    partial = AgentTool._builtin_result(AgentType.VERIFICATION, "VERDICT: PARTIAL", receipts)
    assert str(view.command_id) in json.loads(partial)["verdict_note"]
    rows = _write("feature/api.py") + _rows("Agent", args, partial)
    assert verification_already_ran(rows) and not assess(rows).should_verify
    unsupported = AgentTool._builtin_result(AgentType.VERIFICATION, _PASS, receipts)
    assert not verification_already_ran(_rows("Agent", args, unsupported))


def test_registered_stop_hook_reminds_lead_once_per_change() -> None:
    rows = _write("feature/api.py")
    registry = HookRegistry()
    register_builtin_hooks(registry)
    context = HookContext(HookEvent.STOP, uuid4(), ORCHESTRATOR_ACTOR, messages=rows)
    outcomes = asyncio.run(registry.trigger(context))
    assert len(outcomes) == 1
    assert outcomes[0].continuation == compose_hint(assess(rows))
    rows.append({"role": "user", "content": outcomes[0].continuation})
    assert not verification_already_ran(rows)
    assert asyncio.run(registry.trigger(context)) == []
    rows += _write("feature/api.py")
    assert len(asyncio.run(registry.trigger(context))) == 1
    context.actor = subagent_actor("verification")
    assert asyncio.run(registry.trigger(context)) == []
