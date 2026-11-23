"""子代理运行记录接口的序列化契约：agent_id 须随响应返回，未关联 Agent 时为 null；
sub_run_id、parent_id、turn_id、agent_name 与事件流同源（docs/stream-attribution-design.md §7.1）。

只验证 API 层把 ORM 记录转换成响应的结果，TeamService 查询用 Fake 替换，不连接数据库。
"""

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from uuid import UUID

import httpx
import pytest

import database.registry  # noqa: F401  构造 ORM 实例前需全部映射在册
from team.models import SubAgentRunRecord
from team.service import TeamService
from tests.fixtures.request_uow import ScriptGateway, override_uow

pytestmark = pytest.mark.anyio

SESSION_ID = 10
USER_ID = 1
WORKSPACE_ID = 2
TURN_ID = UUID("00000000-0000-4000-8000-00000000a001")

# 响应每项的字段与顺序：表上的字段、父调用键（parent_id、turn_id）、显示名，最后是计算出的 sub_run_id；
# 不透出 ORM 上的 run_id、caller_key、tool_use_id 原名。
_RESPONSE_KEYS = [
    "id",
    "session_id",
    "member_name",
    "agent_id",
    "status",
    "prompt",
    "report",
    "error_message",
    "started_at",
    "finished_at",
    "parent_id",
    "turn_id",
    "agent_name",
    "sub_run_id",
]


def _build_run(
    run_id: int,
    member_name: str,
    agent_id: int | None,
    *,
    agent_name: str,
    parent: tuple[UUID, str, str] | None = (TURN_ID, "lead", "toolu_01A"),
) -> SubAgentRunRecord:
    """构造一条已结束的运行记录；id 和时间字段在内存对象上不会自动生成，需显式给出。

    parent 是父调用键 (run_id, caller_key, tool_use_id)，None 表示父调用键落库之前（迁移 0040 之前）的历史行。
    """
    run_key, caller_key, tool_use_id = parent if parent is not None else (None, None, None)
    return SubAgentRunRecord(
        id=run_id,
        session_id=SESSION_ID,
        member_name=member_name,
        agent_id=agent_id,
        agent_name=agent_name,
        status="succeeded",
        prompt="审阅方案",
        report="审阅完成",
        error_message=None,
        run_id=run_key,
        caller_key=caller_key,
        tool_use_id=tool_use_id,
        started_at=datetime(2026, 11, 4, 10, 0, tzinfo=UTC),
        finished_at=datetime(2026, 11, 4, 10, 5, tzinfo=UTC),
    )


async def _get_subagent_runs(
    monkeypatch: pytest.MonkeyPatch,
    runs: list[SubAgentRunRecord],
) -> list[dict[str, Any]]:
    """请求子代理运行记录接口，返回响应外壳中的 data 列表。"""
    from api.deps import get_current_active_user, get_current_workspace_id
    from main import create_app

    def fake_list_subagent_runs_for_user(
        self: TeamService,
        session_id: int,
        user_id: int,
        workspace_id: int,
    ) -> list[SubAgentRunRecord]:
        return runs

    monkeypatch.setattr(
        TeamService,
        "list_subagent_runs_for_user",
        fake_list_subagent_runs_for_user,
    )

    # 查询已被 Fake 替换，读脚本里 TeamService 构造时只保存会话引用，不会真正访问数据库。
    app = create_app()
    override_uow(app, ScriptGateway())
    app.dependency_overrides[get_current_active_user] = lambda: SimpleNamespace(id=USER_ID)
    app.dependency_overrides[get_current_workspace_id] = lambda: WORKSPACE_ID

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get(
            "/api/teams/subagent-runs",
            params={"session_id": SESSION_ID},
        )

    assert response.status_code == 200, response.text
    return response.json()["data"]


async def test_subagent_run_returns_agent_id(monkeypatch: pytest.MonkeyPatch) -> None:
    """委派自建 Agent 或 Workflow 成员的运行记录，接口原样返回 agent_id。"""
    runs = [_build_run(run_id=1, member_name="delegate-审稿人", agent_id=7, agent_name="审稿人")]

    data = await _get_subagent_runs(monkeypatch, runs)

    assert len(data) == 1
    assert list(data[0]) == _RESPONSE_KEYS
    assert data[0]["id"] == 1
    assert data[0]["member_name"] == "delegate-审稿人"
    assert data[0]["agent_id"] == 7
    assert data[0]["agent_name"] == "审稿人"
    assert data[0]["sub_run_id"] == "run-1"
    assert data[0]["parent_id"] == "toolu_01A"
    assert data[0]["turn_id"] == str(TURN_ID)


async def test_subagent_run_without_agent_returns_null(monkeypatch: pytest.MonkeyPatch) -> None:
    """内置子代理的运行记录没有关联 Agent，agent_id 键仍然存在且值为 null。"""
    runs = [_build_run(run_id=2, member_name="Explore", agent_id=None, agent_name="Explore")]

    data = await _get_subagent_runs(monkeypatch, runs)

    assert len(data) == 1
    assert list(data[0]) == _RESPONSE_KEYS
    assert data[0]["id"] == 2
    assert data[0]["member_name"] == "Explore"
    assert "agent_id" in data[0]
    assert data[0]["agent_id"] is None
    assert data[0]["agent_name"] == "Explore"
    assert data[0]["sub_run_id"] == "run-2"


async def test_subagent_run_carries_sub_run_id_parent_id_turn_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """sub_run_id 与流里同一个函数生成；parent_id、turn_id 取自父调用键，不透出 ORM 的原列名。"""
    from core.events import subagent_run_key

    runs = [
        _build_run(31, "general-purpose", None, agent_name="general-purpose"),
        _build_run(
            32, "Explore", None, agent_name="Explore", parent=(TURN_ID, "lead", "toolu_01B")
        ),
    ]

    data = await _get_subagent_runs(monkeypatch, runs)

    assert [
        (item["id"], item["sub_run_id"], item["parent_id"], item["turn_id"]) for item in data
    ] == [
        (31, subagent_run_key(31), "toolu_01A", str(TURN_ID)),
        (32, subagent_run_key(32), "toolu_01B", str(TURN_ID)),
    ]
    assert data[0]["sub_run_id"] == "run-31"
    for item in data:
        assert not {"run_id", "caller_key", "tool_use_id"} & set(item)


async def test_workflow_member_run_parent_id_is_member_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Workflow 成员的父调用是回合编排的成员步骤：parent_id 为 member:{agent_id}，turn_id 为本回合。"""
    runs = [
        _build_run(5, "wf-审稿人", 7, agent_name="审稿人", parent=(TURN_ID, "workflow", "member:7"))
    ]

    data = await _get_subagent_runs(monkeypatch, runs)

    assert (data[0]["parent_id"], data[0]["turn_id"], data[0]["agent_id"]) == (
        "member:7",
        str(TURN_ID),
        7,
    )


async def test_legacy_run_without_parent_returns_null_parent_and_turn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """父调用键落库之前（迁移 0040 之前）的行三列都为空：parent_id、turn_id 返回 null，键仍在。"""
    runs = [_build_run(3, "general-purpose", None, agent_name="general-purpose", parent=None)]

    data = await _get_subagent_runs(monkeypatch, runs)

    assert list(data[0]) == _RESPONSE_KEYS
    assert data[0]["parent_id"] is None
    assert data[0]["turn_id"] is None
    assert data[0]["sub_run_id"] == "run-3"


async def test_subagent_run_carries_agent_name(monkeypatch: pytest.MonkeyPatch) -> None:
    """agent_name 取自运行记录的新列（运行当时的名字），不由 member_name 剥前缀推出：
    截断过的运行标识还原不出完整名字。"""
    long_name = "审" * 128
    runs = [
        _build_run(4, f"wf-{long_name}"[:120], 7, agent_name=long_name),
        _build_run(6, "delegate-旧名", 8, agent_name="改名之前"),
    ]

    data = await _get_subagent_runs(monkeypatch, runs)

    assert [item["agent_name"] for item in data] == [long_name, "改名之前"]
    assert [item["member_name"] for item in data] == [f"wf-{long_name}"[:120], "delegate-旧名"]
