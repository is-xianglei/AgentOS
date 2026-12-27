"""业务澄清主线的技能发现、只读资源和工作区脚本授权。"""

import asyncio
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from core.errors import AgentException
from harness.adapters.tools.builtin import skill
from harness.domain.messages import ToolCall
from harness.domain.tool import ToolCaller
from ontology.exploration import EXPLORATION_KIND, EXPLORATION_TOOLS
from runtime import turn_config
from runtime.lead_context import lead_role
from runtime.operations.turn import read_skill_catalog
from session.contexts import require_context_kind
from session.models import APPLICATION_DEVELOPMENT_KIND, APPLICATION_RUNTIME_KIND
from session.service import SessionService
from skill.bundle import encode_file
from skill.repository import SkillRepository
from tests.test_application_plan_mode import _execution, _invoke
from tests.test_execution_context_tools import _Turn

_NAME = "ontology-modeling"
_ENTRY = {"name": _NAME}
_GUIDE = {"skill_name": _NAME, "relative_path": "references/diagrams.md"}
_SCRIPT = {"skill_name": _NAME, "relative_path": "scripts/run.py"}


@pytest.mark.parametrize("missing", ["Skill", "SkillResource", "SkillRun"])
def test_partial_registration_cannot_grant_the_platform_name_to_workspace_tools(
    monkeypatch: pytest.MonkeyPatch, missing: str,
) -> None:
    turn = _Turn(monkeypatch)
    kind = require_context_kind(EXPLORATION_KIND)
    incomplete = replace(
        kind,
        tools=tuple(tool for tool in kind.tools if tool.name != missing),
        tool_overrides=tuple(tool for tool in kind.tool_overrides if tool.name != missing),
    )
    monkeypatch.setattr(turn_config, "get_context_kind", lambda key: incomplete)
    with pytest.raises(AgentException, match="未完整装配"):
        turn.configure(EXPLORATION_KIND)


@pytest.mark.parametrize("custom", [False, True])
@pytest.mark.parametrize("plan", [None, ""])
def test_exploration_discovers_and_reads_only_the_requested_guide(
    monkeypatch: pytest.MonkeyPatch, custom: bool, plan: str | None,
) -> None:
    turn = _Turn(monkeypatch)
    agent = replace(turn.agent, tool_runtime_names=(), skill_ids=(), skill_names=())
    turn.agent_config.return_value = agent
    config = turn.configure(EXPLORATION_KIND, "agent" if custom else None)
    assert config.builtin_skill_names == (_NAME,)
    if custom:
        assert config.allowed_skill_names == {_NAME} and not agent.skill_names
        assert "SkillRun" not in config.gateway.registry.names
    tools = config.tools_for_mode(plan is not None)
    assert {"Skill", "SkillResource"} <= tools.names
    if plan is not None:
        assert tools.names.isdisjoint(EXPLORATION_TOOLS) and "SkillRun" not in tools.names
    else:
        assert set(EXPLORATION_TOOLS) <= tools.names
        assert config.policies.policy_for("apply_draft").requires_approval

    listing = AsyncMock(return_value=[])
    monkeypatch.setattr(SkillRepository, "list_enabled", listing)
    require = AsyncMock()
    monkeypatch.setattr(SessionService, "require_turn_context", require)
    catalog = asyncio.run(read_skill_catalog(
        turn.db, turn.session.workspace_id, config.skill_ids, config.builtin_skill_names,
    ))
    assert listing.await_count == int(not custom)
    role = lead_role(turn.session, config, skills_catalog=catalog, memory=None, active_plan=plan)
    prompt = "\n".join(block.text for block in role.context((), tools.to_specs()).instruction)
    assert f"- {_NAME}: " in prompt and "references/" not in prompt
    assert ('Skill(name="ontology-modeling")' in prompt) == (plan is None)
    assert _NAME not in "\n".join(block.text for block in role.final_context(()).instruction)
    execution = _execution(turn, config)
    execution.executor.active_plan.return_value = plan
    entry = _invoke(execution, "Skill", _ENTRY)
    assert not entry.is_error and _GUIDE["relative_path"] in entry.text
    assert "SkillRun" not in entry.text and "报销审批" not in entry.text
    guide = _invoke(execution, "SkillResource", _GUIDE)
    assert not guide.is_error and "报销审批" in guide.text
    assert require.await_count == 2
    require.assert_awaited_with(
        turn.session.id, turn.turn_id, turn.session.user_id, turn.session.workspace_id,
        EXPLORATION_KIND, lock=False,
    )
    if plan is not None:
        assert _invoke(execution, "show_diagram", {"kind": "er"}).is_error
    if custom:
        assert "已绑定" in turn.execute(config.gateway, "Skill", {"name": "unbound"}).text
        assert not turn.configure(None).allowed_skill_names


@pytest.mark.parametrize("kind", [None, APPLICATION_DEVELOPMENT_KIND, APPLICATION_RUNTIME_KIND])
def test_other_contexts_preserve_the_same_named_workspace_skill(
    monkeypatch: pytest.MonkeyPatch, kind: str | None,
) -> None:
    turn = _Turn(monkeypatch)
    config = turn.configure(kind, None)
    assert _NAME not in config.builtin_skill_names
    local = SimpleNamespace(
        name=_NAME, description="用户手册", is_enabled=True,
        content=f"---\nname: {_NAME}\ndescription: 用户手册\n---\n工作区正文",
        extra_files={_GUIDE["relative_path"]: encode_file(b"local resource")},
    )
    monkeypatch.setattr(SkillRepository, "get_by_name", AsyncMock(return_value=local))
    assert "工作区正文" in turn.execute(config.gateway, "Skill", _ENTRY).text
    assert turn.execute(config.gateway, "SkillResource", _GUIDE).text == "local resource"
    if "SkillRun" in config.tools.names:
        assert config.tools.validate_input("SkillRun", _SCRIPT)["skill_name"] == _NAME


@pytest.mark.parametrize("custom", [False, True])
def test_exploration_shadows_only_the_same_named_workspace_script(
    monkeypatch: pytest.MonkeyPatch, custom: bool,
) -> None:
    turn = _Turn(monkeypatch)
    config = turn.configure(EXPLORATION_KIND, "agent" if custom else None)
    assert "SkillRun" in config.tools.names
    local = SimpleNamespace(name=_NAME, description="同名工作区脚本")
    helper = SimpleNamespace(
        name="检查", description="已授权", is_enabled=True,
        content="---\nname: 检查\ndescription: 已授权\n---\n工作区说明",
        extra_files={"scripts/run.py": encode_file(b"# helper")},
    )
    lookup = AsyncMock(return_value=helper)
    prepare = AsyncMock(side_effect=AgentException.message("已进入工作区脚本检查"))
    monkeypatch.setattr(SkillRepository, "get_by_name", lookup)
    monkeypatch.setattr(SkillRepository, "list_enabled", AsyncMock(return_value=[local, helper]))
    monkeypatch.setattr(SessionService, "require_turn_context", AsyncMock())
    monkeypatch.setattr(skill, "prepare_script", prepare)
    catalog = asyncio.run(read_skill_catalog(
        turn.db, turn.session.workspace_id, config.skill_ids, config.builtin_skill_names,
    ))
    assert catalog.count(f"- {_NAME}:") == 1 and local.description not in catalog
    assert "检查: 已授权" in catalog
    assert "SkillRun" not in turn.execute(config.gateway, "Skill", _ENTRY).text
    assert "报销审批" in turn.execute(config.gateway, "SkillResource", _GUIDE).text
    for path in ("../SKILL.md", _SCRIPT["relative_path"]):
        result = turn.execute(config.gateway, "SkillResource", {**_GUIDE, "relative_path": path})
        assert result.text.startswith("错误:")
    lookup.assert_not_awaited()
    execution = _execution(turn, config, permission="ask")
    execution.executor.active_plan.return_value = None
    denied = _invoke(execution, "SkillRun", _SCRIPT)
    assert denied.is_error and "只读" in denied.text
    assert asyncio.run(execution._resume_tool_scope(ToolCall("old", "SkillRun", _SCRIPT))) is None
    direct = turn.execute(config.gateway, "SkillRun", _SCRIPT)
    assert direct.is_error and "只读" in direct.text
    prepare.assert_not_awaited()
    assert "SkillRun" in turn.execute(config.gateway, "Skill", {"name": "检查"}).text
    permitted = {**_SCRIPT, "skill_name": "检查"}
    result = turn.execute(config.gateway, "SkillRun", permitted)
    assert "已进入工作区脚本检查" in result.text
    prepare.assert_awaited_once_with(turn.db, turn.session.workspace_id, "检查", "scripts/run.py")


@pytest.mark.parametrize("tool,args", [("Skill", _ENTRY), ("SkillResource", _GUIDE)])
def test_exploration_skill_rejects_stale_turn_and_child_run(
    monkeypatch: pytest.MonkeyPatch, tool: str, args: dict[str, str],
) -> None:
    turn = _Turn(monkeypatch)
    gateway = turn.configure(EXPLORATION_KIND).gateway
    require = AsyncMock(side_effect=AgentException.message("上下文已失效", status_code=409))
    monkeypatch.setattr(SessionService, "require_turn_context", require)
    stale = turn.execute(gateway, tool, args)
    assert stale.is_error and "上下文已失效" in stale.text
    for caller in (ToolCaller.subagent(turn.turn_id, uuid4()), ToolCaller.lead(uuid4())):
        turn.binding.key_of.side_effect = caller.key
        denied = turn.execute(gateway, tool, args)
        assert denied.is_error and "无权" in denied.text
    require.assert_awaited_once()
