"""Edit 工具的对账（docs/short-transaction-design.md §7.2）：按文件现状判断一次结果未知的编辑是否已生效。

只有「old_string 已不在、new_string 已在」算已生效；「old_string 还在、new_string 不在」可以重新执行；
new_string 包含 old_string、两者都不在或文件读不到时判断不了，不重新执行。
"""

from pathlib import Path

import pytest

from harness.adapters.tools.builtin.edit import EditTool
from harness.domain.tool import ReconcileVerdict, ReplayPolicy, ToolContext, ToolOutput
from tests.fixtures.local_sandbox import LocalSessionSandbox

pytestmark = pytest.mark.anyio


def _ctx(workspace: Path) -> ToolContext:
    """编辑与对账都经会话沙箱读写文件；这里的沙箱就是本机临时目录。"""
    return ToolContext(session_id=1, sandbox=LocalSessionSandbox(workspace))


async def _edit_then_reconcile(path: Path, original: str, old: str, new: str) -> tuple[str, str]:
    """先真实执行一次编辑，再对同一入参对账，返回 (执行前对账, 执行后对账) 的结论。"""
    path.write_text(original, encoding="utf-8")
    arguments = {"file_path": str(path), "old_string": old, "new_string": new}
    tool = EditTool()
    before = await tool.reconcile(arguments, _ctx(path.parent))
    await tool.execute(arguments, _ctx(path.parent))
    after = await tool.reconcile(arguments, _ctx(path.parent))
    return before.verdict.value, after.verdict.value


async def test_edit_declares_reconcile_and_tells_applied_from_not_applied(tmp_path: Path) -> None:
    assert EditTool.policy.replay is ReplayPolicy.RECONCILE
    path = tmp_path / "a.md"

    assert await _edit_then_reconcile(path, "标题：旧\n", "旧", "新") == ("not_applied", "applied")
    applied = await EditTool().reconcile(
        {"file_path": str(path), "old_string": "旧", "new_string": "新"}, _ctx(path.parent)
    )
    assert applied.output == ToolOutput.ok(f"已编辑文件: {path} (恢复时核对确认已生效)")


async def test_edit_deletion_only_looks_at_old_string(tmp_path: Path) -> None:
    path = tmp_path / "b.md"

    assert await _edit_then_reconcile(path, "保留删除", "删除", "") == ("not_applied", "applied")


async def test_edit_append_cannot_be_judged_and_is_not_replayed(tmp_path: Path) -> None:
    """new_string 包含 old_string（在原文后追加）：执行前后两者都在，重放会写两遍，判断不了。"""
    path = tmp_path / "c.md"

    before, after = await _edit_then_reconcile(path, "第一行\n", "第一行", "第一行\n第二行")

    assert after == ReconcileVerdict.UNKNOWN.value
    assert before == ReconcileVerdict.NOT_APPLIED.value


async def test_edit_unknown_when_file_changed_or_missing(tmp_path: Path) -> None:
    path = tmp_path / "d.md"
    path.write_text("别人改过的内容", encoding="utf-8")
    tool = EditTool()

    changed = await tool.reconcile(
        {"file_path": str(path), "old_string": "旧", "new_string": "新"}, _ctx(path.parent)
    )
    missing = await tool.reconcile(
        {"file_path": str(tmp_path / "gone.md"), "old_string": "旧", "new_string": "新"}, _ctx(path.parent)
    )
    invalid = await tool.reconcile({"file_path": str(path)}, _ctx(path.parent))

    assert [item.verdict for item in (changed, missing, invalid)] == [ReconcileVerdict.UNKNOWN] * 3
