"""验证 SkillRun 使用沙箱默认命令时限，并保留技能与脚本校验。"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid7

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from harness.adapters.tools.builtin.skill import SkillRunInput, SkillRunTool
from harness.app.sandbox_port import SessionSandbox
from harness.domain.sandbox import CommandState, CommandView
from harness.domain.tool import ToolContext
from skill.bundle import encode_file
from skill.repository import SkillRepository


def test_skill_run_uses_sandbox_default_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    path = "scripts/run.py"
    record = SimpleNamespace(
        name="demo",
        is_enabled=True,
        content="说明",
        extra_files={path: encode_file(b"print(42)")},
    )
    lookup = AsyncMock(return_value=record)
    monkeypatch.setattr(SkillRepository, "get_by_name", lookup)
    sandbox = Mock(spec=SessionSandbox)
    sandbox.ensure_skill.return_value = "/skills/demo"
    command = "python /skills/demo/scripts/run.py"
    sandbox.run_command.return_value = CommandView(
        command_id=uuid7(),
        command=command,
        state=CommandState.EXITED,
        exit_code=0,
        stop_reason=None,
        background=False,
        timeout_seconds=90,
        stdout="42",
    )
    ctx = ToolContext(
        session_id=uuid7(), db=Mock(spec=AsyncSession), workspace_id=uuid7(), sandbox=sandbox,
    )
    args = SkillRunInput(skill_name="demo", relative_path=path)

    result = asyncio.run(SkillRunTool().run(args, ctx))

    lookup.assert_awaited_once_with(ctx.workspace_id, "demo")
    sandbox.run_command.assert_awaited_once_with(
        command, cwd=None, timeout_seconds=None, background=False, stdin=None,
        env={"SKILL_DIR": "/skills/demo"},
    )
    assert "退出码 0" in result and "42" in result


@pytest.mark.parametrize(
    ("path", "message"),
    [
        ("scripts/run.py", "不存在或已禁用"),
        ("references/run.py", "脚本路径必须位于 scripts/ 下"),
        ("scripts/run.txt", "不在解释器白名单内"),
    ],
)
def test_skill_run_rejects_disabled_skill_or_invalid_script(
    monkeypatch: pytest.MonkeyPatch, path: str, message: str,
) -> None:
    lookup = AsyncMock(return_value=SimpleNamespace(is_enabled=False))
    monkeypatch.setattr(SkillRepository, "get_by_name", lookup)
    sandbox = Mock(spec=SessionSandbox)
    ctx = ToolContext(
        session_id=uuid7(), db=Mock(spec=AsyncSession), workspace_id=uuid7(), sandbox=sandbox,
    )
    args = SkillRunInput(skill_name="demo", relative_path=path)

    result = asyncio.run(SkillRunTool().run(args, ctx))

    assert message in result
    sandbox.ensure_skill.assert_not_awaited()
    sandbox.run_command.assert_not_awaited()
