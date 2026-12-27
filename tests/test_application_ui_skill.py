"""应用模板的组件和规范随当前草稿解析，普通源码与工作区技能均不能触发。"""

import json
from dataclasses import replace
from unittest.mock import AsyncMock, MagicMock

import pytest

from application.actions import _archive
from application.service import ApplicationService
from harness.adapters.tools.builtin import application_development
from runtime.lead_context import lead_role
from session.models import APPLICATION_DEVELOPMENT_KIND, APPLICATION_RUNTIME_KIND
from session.service import SessionService
from tests.test_application_plan_mode import _DRAFT, _draft, _execution, _invoke
from tests.test_collaboration_context import _Case
from tests.test_execution_context_tools import _Turn

_ENTRY = "skills/shadcn/SKILL.md"
_PROTECTED = (
    "src/main.tsx",
    "src/components/ui/table.tsx",
    "src/components/ui/button.tsx",
    "src/components/ui/helpers/test.tsx",
    "src/components/ui/other.ts",
    "skills/shadcn/examples/date-picker.tsx",
    "skills/shadcn/examples/data-table.tsx",
    "skills/shadcn/rules/forms.md",
)


@pytest.mark.parametrize("plan", [None, ""])
def test_draft_discovers_only_pinned_ui_skill_and_reads_from_project(
    monkeypatch: pytest.MonkeyPatch, plan: str | None,
) -> None:
    turn = _Turn(monkeypatch)
    config = turn.configure(APPLICATION_DEVELOPMENT_KIND)
    execution = _execution(turn, config)
    execution.executor.active_plan.return_value = plan
    draft = _draft(monkeypatch, execution)
    state = {"expected_edit_sequence": draft.edit_sequence}
    context = SessionService.require_turn_context
    context.return_value = replace(context.return_value, state=state)
    lookup = ApplicationService.get_development_context
    lookup.return_value = replace(draft, protected_files=_PROTECTED, description=_ENTRY)
    legacy = _invoke(execution, _DRAFT)
    assert not legacy.is_error and "ui_skill" not in json.loads(legacy.text)

    files = (*_PROTECTED, _ENTRY)
    lookup.return_value = replace(draft, protected_files=files)
    current = _invoke(execution, _DRAFT)
    assert not current.is_error
    result = json.loads(current.text)
    assert result["protected_files"] == list(files)
    assert result["ui_skill"] == {
        "entry": _ENTRY,
        "components": ["button", "table"],
        "examples": ["data-table", "date-picker"],
    }

    workspace = MagicMock()
    workspace.reset_notice.return_value = None
    workspace.read_file = AsyncMock(return_value=b"# shadcn/ui")
    workspace_factory = MagicMock()
    workspace_factory.return_value.__aenter__.return_value = workspace
    monkeypatch.setattr(application_development, "open_workspace", workspace_factory)
    read = _invoke(execution, "Read", {"file_path": result["ui_skill"]["entry"]})
    assert not read.is_error and "# shadcn/ui" in read.text
    assert not workspace_factory.call_args.kwargs["write"]
    workspace.read_file.assert_awaited_once_with(_ENTRY)


@pytest.mark.parametrize("plan", [None, ""])
@pytest.mark.parametrize("kind", [None, APPLICATION_RUNTIME_KIND, APPLICATION_DEVELOPMENT_KIND])
def test_ui_guidance_requires_development_context(
    monkeypatch: pytest.MonkeyPatch, plan: str | None, kind: str | None,
) -> None:
    turn = _Turn(monkeypatch)
    config = turn.configure(kind, None)
    role = lead_role(turn.session, config, skills_catalog="", memory=None, active_plan=plan)
    context = role.context((), config.tools_for_mode(plan is not None).to_specs())
    text = "\n".join(block.text for block in context.instruction)
    if kind == APPLICATION_DEVELOPMENT_KIND:
        assert _ENTRY in text and "ui_skill.entry" in text and "先用 Read" in text
        assert "禁止原生滚动条" in text and "ScrollArea" in text and "MessageScroller" in text
    else:
        assert _ENTRY not in text and "ui_skill" not in text
    assert all(_ENTRY not in block.text for block in role.final_context(()).instruction)


def test_collaboration_shares_the_catalog_without_template_source(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _Case(monkeypatch)
    source = {
        "package.json": b"{}",
        "src/App.tsx": b"export default function App() { return null }",
        "src/components/ui/button.tsx": b"private_component",
        "skills/shadcn/examples/data-table.tsx": b"private_example",
        _ENTRY: b"private_skill",
    }
    case.source.return_value = _archive(source)
    protected = (*_PROTECTED, _ENTRY)
    case.draft.return_value = replace(case.target, protected_files=protected)
    packet = case.load()
    assert _ENTRY in packet.materials and "data-table" in packet.materials
    assert "private_" not in packet.materials
    assert set(packet.available_paths) == {"src/App.tsx", "package.json"}
