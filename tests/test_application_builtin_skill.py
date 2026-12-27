"""从回合装配到执行网关核对平台技能与工作区技能的读取边界。"""

import asyncio
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from core.errors import AgentException
from harness.domain.tool import ToolCaller
from ontology.exploration import EXPLORATION_KIND
from runtime.lead_context import lead_role
from runtime.operations.turn import read_skill_catalog
from session.models import APPLICATION_DEVELOPMENT_KIND, APPLICATION_RUNTIME_KIND
from session.service import SessionService
from skill import actions
from skill.bundle import encode_file
from skill.repository import SkillRepository
from tests.test_application_plan_mode import _draft, _execution, _invoke
from tests.test_execution_context_tools import _Turn

_NAME = "application-development"
_ENTRY = {"name": _NAME}
_RULE = {"skill_name": _NAME, "relative_path": "rules/forms.md"}


@pytest.mark.parametrize("plan", [None, ""])
@pytest.mark.parametrize("custom", [False, True])
def test_development_loads_scoped_skill_without_agent_bindings(
    monkeypatch: pytest.MonkeyPatch, plan: str | None, custom: bool,
) -> None:
    turn = _Turn(monkeypatch)
    agent = replace(turn.agent, tool_runtime_names=(), skill_ids=(), skill_names=())
    turn.agent_config.return_value = agent
    configuration = turn.configure(APPLICATION_DEVELOPMENT_KIND, "agent" if custom else None)
    assert configuration.builtin_skill_names == (_NAME,)
    if custom:
        assert configuration.allowed_skill_names == {_NAME} and agent.skill_names == ()
    else:
        assert configuration.allowed_skill_names is None
    tools = configuration.tools_for_mode(plan is not None)
    assert {"Skill", "SkillResource"} <= tools.names
    assert "SkillRun" not in configuration.gateway.registry.names

    listing = AsyncMock(return_value=[])
    lookup = AsyncMock()
    monkeypatch.setattr(SkillRepository, "list_enabled", listing)
    monkeypatch.setattr(SkillRepository, "get_by_name", lookup)
    work = read_skill_catalog(
        turn.db, turn.session.workspace_id, configuration.skill_ids, configuration.builtin_skill_names
    )
    catalog = asyncio.run(work)
    assert catalog.startswith(f"- {_NAME}: ") and "rules/forms.md" not in catalog
    assert listing.await_count == int(not custom)
    role = lead_role(
        turn.session, configuration, skills_catalog=catalog, memory=None, active_plan=plan
    )
    context = role.context((), tools.to_specs())
    assert catalog in context.instruction[0].text
    execution = _execution(turn, configuration)
    execution.executor.active_plan.return_value = plan
    _draft(monkeypatch, execution)
    entry = _invoke(execution, "Skill", _ENTRY)
    assert not entry.is_error and "应用工坊开发规范" in entry.text
    assert "rules/website.md" in entry.text and "examples/action-submit.ts" in entry.text
    assert "SkillRun" not in entry.text and "allow-forms" not in entry.text
    rule = _invoke(execution, "SkillResource", _RULE)
    assert not rule.is_error and "allow-forms" in rule.text
    example = {"skill_name": _NAME, "relative_path": "examples/action-submit.ts"}
    assert "api.actions.run" in _invoke(execution, "SkillResource", example).text
    SessionService.require_turn_context.assert_awaited_with(
        turn.session.id, turn.turn_id, turn.session.user_id, turn.session.workspace_id,
        APPLICATION_DEVELOPMENT_KIND, lock=False,
    )
    lookup.assert_not_awaited()
    if custom:
        denied = turn.execute(configuration.gateway, "Skill", {"name": "unbound"})
        assert "已绑定" in denied.text
        lookup.assert_not_awaited()
        ordinary = turn.configure(None)
        assert ordinary.allowed_skill_names == frozenset()
        assert ordinary.tools.names.isdisjoint({"Skill", "SkillResource", "SkillRun"})


@pytest.mark.parametrize("plan", [None, ""])
def test_workspace_skill_hints_follow_round_permissions(
    monkeypatch: pytest.MonkeyPatch, plan: str | None,
) -> None:
    turn = _Turn(monkeypatch)
    execution = _execution(turn, turn.configure(None, None))
    execution.executor.active_plan.return_value = plan
    record = SimpleNamespace(
        name="helper", description="辅助工具", is_enabled=True,
        content="---\nname: helper\ndescription: 辅助工具\n---\n使用说明",
        extra_files={"scripts/task.py": encode_file(b"# example")},
    )
    lookup = AsyncMock(return_value=record)
    monkeypatch.setattr(SkillRepository, "get_by_name", lookup)
    entry = _invoke(execution, "Skill", {"name": "helper"})
    assert not entry.is_error and "SkillResource" in entry.text
    assert ("SkillRun" in entry.text) == (plan is None)
    lookup.assert_awaited_once_with(turn.session.workspace_id, "helper")


@pytest.mark.parametrize(
    "kind", [None, APPLICATION_RUNTIME_KIND, EXPLORATION_KIND, APPLICATION_DEVELOPMENT_KIND],
)
def test_same_name_uses_one_source_and_preserves_other_workspace_skills(
    monkeypatch: pytest.MonkeyPatch, kind: str | None,
) -> None:
    turn = _Turn(monkeypatch)
    configuration = turn.configure(kind, None)
    local = SimpleNamespace(
        name=_NAME, description="工作区手册", is_enabled=True,
        content=f"---\nname: {_NAME}\ndescription: 工作区手册\n---\n工作区正文",
        extra_files={"rules/forms.md": encode_file(b"local form")},
    )
    other = SimpleNamespace(
        name="other", description="另一项", is_enabled=True,
        content="---\nname: other\ndescription: 另一项\n---\n其他正文", extra_files={},
    )
    lookup = AsyncMock(return_value=local)
    monkeypatch.setattr(SkillRepository, "get_by_name", lookup)
    monkeypatch.setattr(SkillRepository, "list_enabled", AsyncMock(return_value=[local, other]))
    require = AsyncMock()
    monkeypatch.setattr(SessionService, "require_turn_context", require)
    work = read_skill_catalog(
        turn.db, turn.session.workspace_id, configuration.skill_ids, configuration.builtin_skill_names
    )
    catalog = asyncio.run(work)
    assert catalog.count(f"- {_NAME}:") == 1 and "- other: 另一项" in catalog
    gateway = configuration.gateway
    entry = turn.execute(gateway, "Skill", {**_ENTRY, "context_kind": APPLICATION_DEVELOPMENT_KIND})
    rule = turn.execute(gateway, "SkillResource", {**_RULE, "source": "builtin"})
    if kind == APPLICATION_DEVELOPMENT_KIND:
        assert "工作区手册" not in catalog and "工作区正文" not in entry.text
        assert "allow-forms" in rule.text and require.await_count == 2
        lookup.assert_not_awaited()
    else:
        assert "工作区手册" in catalog and "工作区正文" in entry.text
        assert rule.text == "local form" and "应用工坊开发规范" not in entry.text
        assert lookup.await_count == 2
        require.assert_not_awaited()
    lookup.return_value = other
    assert "其他正文" in turn.execute(gateway, "Skill", {"name": "other"}).text
    lookup.assert_awaited_with(turn.session.workspace_id, "other")
    other.is_enabled = False
    assert "不存在或已禁用" in turn.execute(gateway, "Skill", {"name": "other"}).text


@pytest.mark.parametrize("tool,args", [("Skill", _ENTRY), ("SkillResource", _RULE)])
def test_development_skill_refuses_wrong_caller_or_stale_context(
    monkeypatch: pytest.MonkeyPatch, tool: str, args: dict[str, str],
) -> None:
    turn = _Turn(monkeypatch)
    gateway = turn.configure(APPLICATION_DEVELOPMENT_KIND).gateway
    lookup = AsyncMock()
    monkeypatch.setattr(SkillRepository, "get_by_name", lookup)
    require = AsyncMock(side_effect=AgentException.message("轮次已失效", status_code=409))
    monkeypatch.setattr(SessionService, "require_turn_context", require)
    stale = turn.execute(gateway, tool, args)
    assert stale.is_error and "轮次已失效" in stale.text
    for caller in (ToolCaller.subagent(turn.turn_id, uuid4()), ToolCaller.lead(uuid4())):
        turn.binding.key_of.side_effect = caller.key
        denied = turn.execute(gateway, tool, args)
        assert denied.is_error and "无权" in denied.text
    require.assert_awaited_once()
    lookup.assert_not_awaited()


@pytest.mark.parametrize(
    "path", ["../SKILL.md", r"..\other\SKILL.md", "/etc/hosts", "C:/temp", "scripts/run.py"],
)
def test_skill_resource_never_falls_back_to_disk_or_workspace(
    monkeypatch: pytest.MonkeyPatch, path: str,
) -> None:
    turn = _Turn(monkeypatch)
    gateway = turn.configure(APPLICATION_DEVELOPMENT_KIND).gateway
    lookup = AsyncMock()
    monkeypatch.setattr(SkillRepository, "get_by_name", lookup)
    monkeypatch.setattr(SessionService, "require_turn_context", AsyncMock())
    result = turn.execute(gateway, "SkillResource", {"skill_name": _NAME, "relative_path": path})
    assert result.text.startswith("错误:")
    lookup.assert_not_awaited()


@pytest.mark.parametrize("problem", ["mismatch", "link", "script", "binary", "missing"])
def test_builtin_bundle_rejects_invalid_sources(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, problem: str,
) -> None:
    monkeypatch.setattr(actions, "_BUILTIN_ROOT", tmp_path)
    root = tmp_path / "example"
    root.mkdir()
    name = "different" if problem == "mismatch" else "example"
    if problem != "missing":
        entry = f"---\nname: {name}\ndescription: 示例\n---\n正文"
        (root / "SKILL.md").write_text(entry, encoding="utf-8")
    if problem == "link":
        (root / "rules").symlink_to(tmp_path, target_is_directory=True)
    if problem == "script":
        (root / "scripts").mkdir()
        (root / "scripts" / "run.py").write_text("pass", encoding="utf-8")
    if problem == "binary":
        (root / "rules").mkdir()
        (root / "rules" / "note.md").write_bytes(b"\x00")
    with pytest.raises(AgentException):
        actions.load_builtin_skills(("example",))
