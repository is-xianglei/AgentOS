"""Team 名单成员（自建 Agent）当队友：规格的工具、Skill、MCP 与模型都按 Agent 配置，并补上协作工具；
工具再与 lead 本回合的名单取交集，按 teammate 档位裁决。另含预建成员首个周期的历史组装。

会话用内存存储，Agent 运行配置与作用域工具来源用替身，回合配置、工具集与子代理运行器走真实代码。
"""

from types import SimpleNamespace
from typing import Any

import pytest

from agent.service import AgentMcpBinding, AgentRuntimeConfig
from core.errors import AgentException
from harness.app.subagent_catalog import TEAMMATE_COLLAB_TOOLS, build_teammate_spec
from harness.domain.roles.subagent import AgentType
from harness.domain.roles.teammate import Teammate, is_identity_block
from runtime import agent as agent_module
from runtime import turn_config as turn_config_module
from runtime.turn_config import TEAM_SESSION_HIDDEN_TOOLS
from tests.fixtures.harness_factory import make_subagent_runner, platform_tools
from tests.fixtures.run_sync_session import RunSyncSession
from tests.fixtures.scoped_tools import FakeScopedSource
from tests.test_mcp_bindings_runtime import (
    _GH_ISSUE,
    _GH_PR,
    _JIRA,
    _SLACK,
    _install_agents,
    _StreamLLM,
    _tools,
)
from tests.test_scoped_tools import (
    _SESSION_ID,
    _USER_ID,
    _WORKSPACE_ID,
    _install,
    _main_runtime,
    _World,
)

pytestmark = pytest.mark.anyio

_AGENT = AgentRuntimeConfig(
    agent_id=7,
    system_prompt="你是周报写手",
    model_name="writer-model",
    tool_runtime_names=("Read", "Write", "Skill", "SendMessage"),
    skill_ids=(11,),
    skill_names=("weekly",),
    name="写手",
    description=None,
    mcp_bindings=(
        AgentMcpBinding(source="mcp:github", tool_names=frozenset({_GH_ISSUE})),
        AgentMcpBinding(source="mcp:jira", tool_names=None),
    ),
)


# ---------- 规格 ----------


def test_build_teammate_spec_adds_collab_tools_and_keeps_agent_config() -> None:
    spec = build_teammate_spec(_AGENT)

    assert spec.allowed_tools == (
        "Read",
        "Write",
        "Skill",
        "SendMessage",
        "TeamList",
        "ListMessages",
        "TaskGet",
        "TaskList",
        "TaskUpdate",
    )
    assert (spec.agent_type, spec.agent_id, spec.tool_profile) == (
        AgentType.GENERAL_PURPOSE,
        7,
        "teammate",
    )
    assert (spec.system_prompt, spec.model) == ("你是周报写手", "writer-model")
    assert spec.runtime_name == "teammate-写手"


def test_collab_tools_are_callable_in_teammate_profile() -> None:
    tools = platform_tools()

    assert tools.callable_names(TEAMMATE_COLLAB_TOOLS, "teammate") == TEAMMATE_COLLAB_TOOLS


def test_resolved_tools_are_agent_whitelist_within_lead_names_plus_collab() -> None:
    runner = make_subagent_runner(RunSyncSession())
    # lead 名单里没有 Write：Agent 白名单里的 Write 被收窄掉，协作工具都在 lead 名单里。
    lead_names = platform_tools().names - {"Write", *TEAM_SESSION_HIDDEN_TOOLS}

    registry = runner._resolve_tools(build_teammate_spec(_AGENT), lead_names, "teammate")

    assert registry.names == {"Read", "Skill", *TEAMMATE_COLLAB_TOOLS}


async def test_teammate_model_follows_agent_config() -> None:
    llm: Any = SimpleNamespace(provider="anthropic", model="claude-default")
    runner = make_subagent_runner(RunSyncSession(), llm=llm)

    settings = await runner._configure_model(_SESSION_ID, build_teammate_spec(_AGENT), None, None)

    assert settings.model_id == "writer-model"


# ---------- 激活的运行边界 ----------


def _install_roster(monkeypatch: pytest.MonkeyPatch) -> None:
    class _Teams:
        def __init__(self, db: object) -> None:
            pass

        async def list_roster(self, session_id: int) -> list[Any]:
            return [SimpleNamespace(name="writer", role="写手")]

    monkeypatch.setattr(turn_config_module, "TeamService", _Teams)


def _team_runtime(monkeypatch: pytest.MonkeyPatch, *, team_definition_id: int | None) -> Any:
    world = _World()
    _install(monkeypatch, world, {})
    _install_agents(monkeypatch, agent_module, turn_config_module, writer=_AGENT)
    _install_roster(monkeypatch)
    session = world.store.create_session(_SESSION_ID, workspace_id=_WORKSPACE_ID, user_id=_USER_ID)
    session.team_definition_id = team_definition_id
    tools = _tools()
    runtime = _main_runtime(world, _StreamLLM(), FakeScopedSource(*tools.values()))
    return runtime, tools


async def test_teammate_launch_for_agent_member_uses_agent_skills_and_mcp_bindings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runtime, tools = _team_runtime(monkeypatch, team_definition_id=5)

    launch = await runtime.teammate_launch(_SESSION_ID, None, agent_id=7)

    assert (launch.spec.agent_id, launch.spec.tool_profile) == (7, "teammate")
    assert launch.allowed_skill_names == frozenset({"weekly"})
    # lead 名单是 Team 会话本回合的工具：去掉 TeamCreate、TeamSpawn，加上全部可见的作用域工具。
    assert not set(TEAM_SESSION_HIDDEN_TOOLS) & launch.parent_allowed_tool_names
    assert {_GH_ISSUE, _GH_PR, _JIRA, _SLACK} <= launch.parent_allowed_tool_names
    # MCP 取 Agent 的 server 绑定再收窄到 lead 名单；全部作用域工具仍随 grant 下传供查策略。
    assert launch.scoped is not None
    assert launch.scoped.visible == frozenset({_GH_ISSUE, _JIRA})
    assert launch.scoped.tools == tuple(tools.values())


async def test_teammate_launch_for_builtin_member_is_unchanged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runtime, _ = _team_runtime(monkeypatch, team_definition_id=None)

    launch = await runtime.teammate_launch(_SESSION_ID, AgentType.EXPLORE)

    assert launch.spec.agent_type is AgentType.EXPLORE and launch.spec.agent_id is None
    assert launch.allowed_skill_names is None
    assert {"TeamCreate", "TeamSpawn"} <= launch.parent_allowed_tool_names
    assert launch.scoped is not None and launch.scoped.visible == frozenset()


async def test_teammate_launch_fails_when_member_agent_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runtime, _ = _team_runtime(monkeypatch, team_definition_id=5)

    class _Disabled:
        def __init__(self, db: object) -> None:
            pass

        def get_runtime_config(self, workspace_id: int, agent_id: int) -> Any:
            raise AgentException.message("Agent已停用", status_code=409)

    monkeypatch.setattr(agent_module, "AgentDefinitionService", _Disabled)

    # 激活据此按现有失败路径收尾：成员转 idle，lead 收到「[运行失败]」通知（见 runtime/team.py）。
    with pytest.raises(AgentException, match="Agent已停用"):
        await runtime.teammate_launch(_SESSION_ID, None, agent_id=7)

    with pytest.raises(AgentException, match="团队成员缺少子代理类型"):
        await runtime.teammate_launch(_SESSION_ID, None)


# ---------- 预建成员的首个工作周期 ----------


def test_member_without_task_starts_with_identity_then_inbox() -> None:
    runner = make_subagent_runner(RunSyncSession())
    member = SimpleNamespace(history=None, prompt=None)
    teammate = Teammate(
        spec=build_teammate_spec(_AGENT), session_id=_SESSION_ID, name="writer", role="写手"
    )

    messages = runner._load_history(member)
    runner._ensure_identity(messages, teammate)
    messages.append({"role": "user", "content": "[消息来自 lead] 写周报"})

    assert len(messages) == 2
    assert is_identity_block(messages[0]["content"])
    assert messages[1]["content"] == "[消息来自 lead] 写周报"


def test_member_with_task_keeps_prompt_as_first_message() -> None:
    runner = make_subagent_runner(RunSyncSession())

    assert runner._load_history(SimpleNamespace(history="", prompt="初始任务")) == [
        {"role": "user", "content": "初始任务"}
    ]
    assert runner._load_history(SimpleNamespace(history=None, prompt="  ")) == []
