"""在专用 PostgreSQL 中核实独立验收与子运行、工具账本和沙箱命令的关联。"""

import asyncio
import json
from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from harness.adapters.tools.builtin.agent import AgentTool, AgentToolInput
from harness.domain.roles.subagent import AgentType
from harness.domain.sandbox import (
    CommandState,
    CommandView,
    EgressPolicy,
    OutputCursor,
    SandboxRef,
    SandboxSpec,
    render_command,
)
from harness.domain.tool import ReplayPolicy, ToolCaller, ToolCallKey, ToolContext, ToolOutput
from sandbox.models import SandboxRecord
from sandbox.schemas import CommandOutcome, VerificationCommand
from sandbox.service import SandboxService
from team.models import SubAgentRunRecord
from team.service import TeamService
from tests.test_team_roster_switch import _background_command, _database
from tools.models import ToolCallRecord
from tools.repository import ToolCatalogRepository
from tools.service import LedgerCall, ToolService

_COMMAND = "pytest -q tests/test_orders.py"
_OUTPUT = "2 passed"
_REPORT = f"""执行的命令：
```sh
{_COMMAND}
```
观察到的输出：
```text
[退出码: 0]
{_OUTPUT}
```
VERDICT: PASS"""
_INPUT = AgentToolInput(agent_type=AgentType.VERIFICATION, prompt="核对订单金额边界")


async def _record_command(
    db: AsyncSession, session_id: UUID, caller: ToolCaller, *, background: bool = False,
    source: str | None = None, command_session_id: UUID | None = None,
) -> UUID:
    """模拟驱动登记的命令。退出、输出渲染、工具账本写入走正式服务。"""
    key = caller.key("test-orders")
    tools = ToolService(db)
    call = LedgerCall(session_id, "Bash", key, ReplayPolicy.RECONCILE, source=source)
    ticket = await tools.record_intent(call, {"command": _COMMAND})
    command = _background_command(command_session_id or session_id)
    command.command = _COMMAND
    command.background = background
    command.recipient = "lead"
    command.run_id = key.run_id
    command.caller_key = key.caller_key
    command.tool_use_id = key.tool_use_id
    db.add(command)
    await db.flush()
    sandbox = SandboxService(db)
    if background:
        row = await sandbox.call_command(session_id, key)
    else:
        result = CommandOutcome(CommandState.EXITED, 0, None, _OUTPUT, "", 0, OutputCursor())
        row = await sandbox.finish(command.id, result)
    assert row is not None
    await tools.finish_intent(ticket, ToolOutput.ok(render_command(row.view())))
    return row.command_id


async def _open_run(db: AsyncSession, session_id: UUID, parent: ToolCallKey) -> UUID:
    """同一父调用允许多次尝试，分别使用独立的子运行 ID。"""
    return await TeamService(db).open_subagent_run(
        session_id, "verification", _INPUT.prompt, agent_id=None, agent_name="verification",
        parent=parent,
    )


def test_application_receipt_survives_replay_without_rebinding_live_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(ToolCatalogRepository, "get_by_runtime_name", AsyncMock(return_value=None))

    async def run() -> None:
        session_id, workspace_id, user_id = uuid4(), uuid4(), uuid4()
        parent = ToolCaller.lead(uuid4()).key("verify")
        script = "deno task build --configLoader native"
        report = _REPORT.replace(_COMMAND, script).replace(_OUTPUT, "built")
        spec = SandboxSpec("template", 900, EgressPolicy(False))
        async with _database(SubAgentRunRecord, ToolCallRecord, SandboxRecord) as sessions:
            async with sessions.begin() as db:
                main = SandboxRecord(
                    session_id=session_id, workspace_id=workspace_id, user_id=user_id,
                    driver="cube", state="active", external_id="main",
                    template_ref=spec.template_ref, spec_hash=spec.fingerprint(),
                )
                db.add(main)
                run_id = await _open_run(db, session_id, parent)
                key = ToolCaller.subagent(parent.run_id, run_id).key("build")
                tools = ToolService(db)
                ticket = await tools.record_intent(
                    LedgerCall(session_id, "Bash", key, ReplayPolicy.NEVER), {"command": script}
                )
                view = CommandView(
                    uuid4(), script, CommandState.EXITED, 0, None, False, 60, "built", ""
                )
                now = datetime.now(UTC)
                record = VerificationCommand(key, "/workspace/application", view, now, now)
                await tools.finish_intent(ticket, ToolOutput.ok(render_command(view)))
                assert await TeamService(db).finish_subagent_run(run_id, report=report)
                await SandboxService(db).record_verification(
                    session_id, workspace_id, user_id, SandboxRef("cube", "review"), spec, [record]
                )
            async with sessions() as db:
                sandbox = SandboxService(db)
                binding = await sandbox.live_binding(session_id)
                assert binding is not None and binding.external_id == "main"
                saved = await sandbox.call_command(session_id, key)
                assert saved is not None and saved.view() == view
                assert saved.run_as == "agent-ro" and saved.sandbox_row_id != binding.row_id
                audit = await db.get(SandboxRecord, saved.sandbox_row_id)
                assert audit.state == "released" and audit.access_token is None
                ctx = ToolContext(session_id, db=db, call=parent)
                restored = await AgentTool().reconcile(_INPUT.model_dump(mode="json"), ctx)
                assert restored.output and json.loads(restored.output.text)["verdict"] == "PASS"

    asyncio.run(run())


@pytest.mark.parametrize(
    "other", ["older_run", "another_session", "command_session", "scoped_tool"],
)
def test_only_current_builtin_bash_receipts_can_support_pass(
    monkeypatch: pytest.MonkeyPatch, other: str,
) -> None:
    monkeypatch.setattr(ToolCatalogRepository, "get_by_runtime_name", AsyncMock(return_value=None))

    async def run() -> None:
        session_id = uuid4()
        parent = ToolCaller.lead(uuid4()).key("verify")
        launcher = Mock(run=AsyncMock(return_value=_REPORT))
        tool = AgentTool()
        async with _database(SubAgentRunRecord, ToolCallRecord) as sessions:
            async with sessions.begin() as db:
                teams = TeamService(db)
                run_id = await _open_run(db, session_id, parent)
                await _record_command(db, session_id, ToolCaller.subagent(parent.run_id, run_id))
                assert await teams.finish_subagent_run(run_id, report=_REPORT)
                ctx = ToolContext(
                    session_id, db=db, bus=AsyncMock(), call=parent, subagents=launcher,
                )
                direct = json.loads(await tool.run(_INPUT, ctx))
                assert direct["verdict"] == "PASS" and direct["verdict_note"] is None

            async with sessions.begin() as db:
                ctx = ToolContext(session_id, db=db, call=parent)
                restored = await tool.reconcile(_INPUT.model_dump(mode="json"), ctx)
                assert restored.output and json.loads(restored.output.text) == direct
                # 相同父调用、命令文本、工具调用 ID 和报告，只有最近一次子运行可以作证。
                latest = await _open_run(db, session_id, parent)
                assert latest != run_id
                caller = ToolCaller.subagent(parent.run_id, latest)
                if other == "another_session":
                    await _record_command(db, uuid4(), caller)
                if other == "command_session":
                    await _record_command(db, session_id, caller, command_session_id=uuid4())
                if other == "scoped_tool":
                    await _record_command(db, session_id, caller, source="mcp:external")
                assert await TeamService(db).finish_subagent_run(latest, report=_REPORT)
                reconciled = await tool.reconcile(_INPUT.model_dump(mode="json"), ctx)
                assert reconciled.output is not None
                data = json.loads(reconciled.output.text)
                assert data["verdict"] == "PARTIAL" and data["verdict_note"]
                assert data["report"] == _REPORT
                launcher.run.assert_awaited_once()

    asyncio.run(run())


@pytest.mark.parametrize("exit_code", [0, 1])
def test_background_ledger_requires_terminal_result_before_reconciliation(
    monkeypatch: pytest.MonkeyPatch, exit_code: int,
) -> None:
    monkeypatch.setattr(ToolCatalogRepository, "get_by_runtime_name", AsyncMock(return_value=None))

    async def run() -> None:
        session_id = uuid4()
        parent = ToolCaller.lead(uuid4()).key("verify")
        tool = AgentTool()
        async with _database(SubAgentRunRecord, ToolCallRecord) as sessions:
            async with sessions.begin() as db:
                run_id = await _open_run(db, session_id, parent)
                caller = ToolCaller.subagent(parent.run_id, run_id)
                command_id = await _record_command(db, session_id, caller, background=True)
                assert await TeamService(db).finish_subagent_run(run_id, report=_REPORT)
                launcher = Mock(run=AsyncMock(return_value=_REPORT))
                ctx = ToolContext(
                    session_id, db=db, bus=AsyncMock(), call=parent, subagents=launcher,
                )
                pending = json.loads(await tool.run(_INPUT, ctx))
                assert pending["verdict"] == "PARTIAL"
                assert str(command_id) in pending["verdict_note"]

            async with sessions.begin() as watcher:
                result = CommandOutcome(
                    CommandState.EXITED, exit_code, None, _OUTPUT, "", 0, OutputCursor(),
                )
                assert await SandboxService(watcher).finish(command_id, result)
            async with sessions() as db:
                ctx = ToolContext(session_id, db=db, call=parent)
                restored = await tool.reconcile(_INPUT.model_dump(mode="json"), ctx)
                assert restored.output is not None
                data = json.loads(restored.output.text)
                assert data["verdict"] == ("PASS" if exit_code == 0 else "PARTIAL")
                assert (data["verdict_note"] is None) == (exit_code == 0)
                launcher.run.assert_awaited_once()

    asyncio.run(run())
