from pathlib import Path

import pytest

from core.errors import AgentException
from harness.adapters.tools.builtin.grep import GrepInput, GrepTool
from harness.domain.tool import ToolContext
from tests.fixtures.local_sandbox import LocalSessionSandbox

pytestmark = pytest.mark.anyio


def _tool_context(workspace: Path) -> ToolContext:
    """搜索在会话沙箱里执行；这里的沙箱就是本机临时目录，沙箱里那段 python3 程序被真实跑到。"""
    return ToolContext(session_id=1, sandbox=LocalSessionSandbox(workspace))


async def test_grep_returns_matching_lines(tmp_path: Path) -> None:
    source_file = tmp_path / "example.py"
    source_file.write_text("first\nneedle\nlast\n", encoding="utf-8")

    result = await GrepTool().run(
        GrepInput(pattern="needle", path=str(tmp_path), glob_pattern="*.py"),
        _tool_context(tmp_path),
    )

    assert "找到 1 个匹配项" in result
    assert f"{source_file}:2:needle" in result


async def test_grep_returns_context_lines(tmp_path: Path) -> None:
    source_file = tmp_path / "example.txt"
    source_file.write_text("before\nneedle\nafter\n", encoding="utf-8")

    result = await GrepTool().run(
        GrepInput(pattern="needle", path=str(source_file), context_lines=1),
        _tool_context(tmp_path),
    )

    assert f"{source_file}:" in result
    assert "  1: before" in result
    assert "> 2: needle" in result
    assert "  3: after" in result


async def test_grep_stops_at_result_limit(tmp_path: Path) -> None:
    source_file = tmp_path / "example.txt"
    source_file.write_text("needle\nneedle\nneedle\n", encoding="utf-8")

    result = await GrepTool().run(
        GrepInput(pattern="needle", path=str(source_file), max_results=2),
        _tool_context(tmp_path),
    )

    assert "找到 2 个匹配项 (已达上限 2)" in result
    assert result.count(str(source_file)) == 2


async def test_grep_rejects_invalid_pattern(tmp_path: Path) -> None:
    with pytest.raises(AgentException, match="无效的正则表达式"):
        await GrepTool().run(
            GrepInput(pattern="[", path=str(tmp_path)),
            _tool_context(tmp_path),
        )


async def test_grep_rejects_missing_path(tmp_path: Path) -> None:
    missing_path = tmp_path / "missing"

    with pytest.raises(AgentException, match="路径不存在"):
        await GrepTool().run(
            GrepInput(pattern="needle", path=str(missing_path)),
            _tool_context(tmp_path),
        )
