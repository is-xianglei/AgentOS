"""Team 会话的 lead 回合：工具去掉 TeamCreate、TeamSpawn（策略全集不裁），成员名单作为稳定段
注入系统提示（可委派目录之后、会话指令之前），普通会话不受影响。

数据库与 LLM 全部打桩；名单取自会话的运行时团队成员，经打桩的 TeamService.list_roster 提供。
"""

from datetime import date
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from agent.service import DelegateCatalogEntry
from harness.app.ports import ModelEventKind, ModelStreamEvent, ModelTurnResult
from harness.domain.prompts.lead import DELEGATE_CATALOG_HEADER
from harness.domain.prompts.team import TEAM_ROSTER_HEADER, render_team_roster
from harness.domain.roles.assistant import Assistant
from runtime import turn_config as turn_config_module
from runtime.agent import AgentRuntime
from runtime.turn_config import TEAM_SESSION_HIDDEN_TOOLS, TurnConfiguration
from tests.fixtures.harness_factory import make_agent_runtime, platform_tools
from tests.fixtures.run_sync_session import RunSyncSession

pytestmark = pytest.mark.anyio

_ROSTER = "- 成员名:writer 角色:写手\n- 成员名:reviewer 角色:审稿 把关"


class _FakeLLM:
    """记录每次请求的 Context，返回一段无工具调用的文本。"""

    provider = "openai"
    model = "model-a"

    def __init__(self) -> None:
        self.contexts: list[Any] = []

    async def stream(self, context, settings):
        self.contexts.append(context)
        yield ModelStreamEvent(
            ModelEventKind.TURN_RESULT,
            result=ModelTurnResult(text="答案", stop_reason="end_turn"),
        )


def _install_services(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """替换回合配置用到的 agent 域与 team 域 Service，返回名单查询记录（按会话 ID）。"""
    roster_requests: list[int] = []

    class _Agents:
        def __init__(self, db: object) -> None:
            pass

        def list_delegate_catalog(
            self, workspace_id: int
        ) -> tuple[DelegateCatalogEntry, ...]:
            return (
                DelegateCatalogEntry(agent_id=7, name="审稿人", description=None, tool_names=()),
            )

    class _Teams:
        def __init__(self, db: object) -> None:
            pass

        def list_roster(self, session_id: int) -> list[Any]:
            roster_requests.append(session_id)
            return [
                SimpleNamespace(name="writer", role="写手"),
                SimpleNamespace(name="reviewer", role="审稿\n把关"),
            ]

    monkeypatch.setattr(turn_config_module, "AgentDefinitionService", _Agents)
    monkeypatch.setattr(turn_config_module, "TeamService", _Teams)
    return roster_requests


def _runtime(llm: _FakeLLM | None = None) -> AgentRuntime:
    return make_agent_runtime(RunSyncSession(), user_id=1, workspace_id=2, llm=llm or _FakeLLM())


def _session(**overrides: Any) -> SimpleNamespace:
    values = {"id": 42, "agent_id": None, "mode_slug": "standard"}
    return SimpleNamespace(**{**values, **overrides})


# ---------- 回合配置 ----------


async def test_team_session_hides_team_create_and_spawn_but_keeps_policies(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requests = _install_services(monkeypatch)
    runtime = _runtime()

    await runtime._configure_agent(_session(team_definition_id=5))
    configuration = runtime.configuration

    assert requests == [42]
    assert configuration.team_roster == _ROSTER
    assert configuration.profile == "lead" and configuration.delegate_catalog is not None
    names = configuration.tools.names
    assert names == platform_tools().names - set(TEAM_SESSION_HIDDEN_TOOLS)
    assert {"Agent", "SendMessage", "TeamList", "ListMessages"} <= names
    assert not set(TEAM_SESSION_HIDDEN_TOOLS) & configuration.tools_for_mode(False).names
    # 按名查策略的全集不裁：被隐藏的工具仍按真实策略审核，不会变成未知工具。
    assert set(TEAM_SESSION_HIDDEN_TOOLS) <= configuration.policies.names


@pytest.mark.parametrize(
    "session",
    [
        _session(),
        _session(team_definition_id=None),
        SimpleNamespace(agent_id=None, mode_slug="standard"),
    ],
    ids=["plain", "explicit_none", "stand_in_without_attribute"],
)
async def test_plain_session_keeps_full_tools_and_no_roster(
    monkeypatch: pytest.MonkeyPatch, session: Any
) -> None:
    requests = _install_services(monkeypatch)
    runtime = _runtime()

    await runtime._configure_agent(session)

    assert requests == []
    assert runtime.configuration.team_roster is None
    assert runtime.configuration.tools.names == platform_tools().names


# ---------- 系统提示 ----------


def _assistant(**overrides: Any) -> Assistant:
    values: dict[str, Any] = {
        "cwd": "/srv",
        "today": date(2026, 11, 15),
        "delegate_catalog": "- agent_id=7 名称:审稿人 描述:(无描述) 工具:(无)",
        "session_prompt": "会话指令",
    }
    return Assistant(**{**values, **overrides})


def test_roster_is_a_stable_section_between_catalog_and_session_prompt() -> None:
    blocks = _assistant(team_roster=_ROSTER).instruction()

    stable = blocks[0].text
    assert blocks[0].cache_breakpoint is True
    assert f"{TEAM_ROSTER_HEADER}\n{_ROSTER}" in stable
    assert stable.index(DELEGATE_CATALOG_HEADER) < stable.index(TEAM_ROSTER_HEADER)
    assert stable.index(TEAM_ROSTER_HEADER) < stable.index("会话指令")
    assert "SendMessage" in TEAM_ROSTER_HEADER


@pytest.mark.parametrize("roster", [None, "", "  \n"])
def test_missing_roster_leaves_instruction_unchanged(roster: str | None) -> None:
    assert _assistant(team_roster=roster).instruction() == _assistant().instruction()
    assert TEAM_ROSTER_HEADER not in _assistant(team_roster=roster).instruction()[0].text


def test_render_team_roster_lists_name_and_role_one_per_line() -> None:
    rendered = render_team_roster([("writer", "写手"), ("reviewer", "审稿\n把关")])

    assert rendered == _ROSTER


# ---------- 回合循环：发给模型的系统提示与工具 ----------


def _loop_runtime(llm: _FakeLLM, *, team_roster: str | None, mode_slug: str) -> AgentRuntime:
    """真实 __init__ 的运行时，换掉 _run_llm_loop 用到的数据库、会话、记忆与 Plan 依赖。"""
    db: Any = RunSyncSession()
    db.commit = AsyncMock()
    runtime = make_agent_runtime(db, workspace_id=2, llm=llm)
    runtime.configuration = TurnConfiguration.for_lead(
        db,
        tools=platform_tools(),
        subagents=None,
        unit_of_work=None,
        mode_slug=mode_slug,
        team_roster=team_roster,
        model=runtime.configuration.model,
        database_model=True,
    )
    runtime.bus = SimpleNamespace(emit=AsyncMock())
    runtime.sessions = SimpleNamespace(
        load_context_for_turn=AsyncMock(return_value=([], [], 1)),
        add_message=AsyncMock(return_value=SimpleNamespace(id=99)),
    )
    runtime.memory = SimpleNamespace(recall=AsyncMock(return_value=None))
    runtime.plan_records = SimpleNamespace(get_active=AsyncMock(return_value=None))
    runtime.compact_service = SimpleNamespace(maybe_compact=AsyncMock(return_value=[]))
    runtime._apply_stop_hooks = AsyncMock(return_value=None)
    return runtime


async def _one_round(runtime: AgentRuntime) -> None:
    await runtime._run_llm_loop(
        1,
        SimpleNamespace(system_prompt="会话指令"),
        SimpleNamespace(id=uuid4(), session_id=1, user_id=1, workspace_id=2),
        None,
    )


async def test_lead_round_sends_roster_and_hides_team_spawn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("runtime.lead_loop.SkillService.get_catalog", Mock(return_value=""))
    llm = _FakeLLM()

    await _one_round(_loop_runtime(llm, team_roster=_ROSTER, mode_slug="standard"))

    (context,) = llm.contexts
    stable = context.instruction[0].text
    assert f"{TEAM_ROSTER_HEADER}\n{_ROSTER}" in stable
    assert stable.index(TEAM_ROSTER_HEADER) < stable.index("会话指令")
    tool_names = {tool.name for tool in context.tools}
    assert not set(TEAM_SESSION_HIDDEN_TOOLS) & tool_names
    assert {"SendMessage", "Agent"} <= tool_names


async def test_turbo_round_never_injects_roster(monkeypatch: pytest.MonkeyPatch) -> None:
    llm = _FakeLLM()

    await _one_round(_loop_runtime(llm, team_roster=_ROSTER, mode_slug="turbo"))

    assert all(TEAM_ROSTER_HEADER not in block.text for block in llm.contexts[0].instruction)
