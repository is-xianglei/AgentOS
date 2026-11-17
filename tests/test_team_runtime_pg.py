"""TeamRuntime 的端到端接线（真实 PostgreSQL，执行包装层与事件流接到测试事务上）。

模型与运行器用替身，只验证编排：派生即认领并作为后台执行启动激活，激活结束后唤醒 lead；
周期数用尽时交给下一次激活；运行边界解析失败按激活失败收尾；周期兜底补上漏掉的认领与 lead 唤醒；
激活的 run_end 写在激活自己的事件流里，会话团队流收到通知。
"""

import asyncio
import uuid
from dataclasses import dataclass, field
from typing import Any

import pytest
from sqlalchemy import update

from core.errors import AgentException
from core.run_events import LocalRunEventStore
from harness.app.agent_service import ExecutionHandle
from harness.domain.roles.subagent import AgentType
from harness.app.subagent_catalog import get_subagent_spec
from runtime import execution
from runtime import team as team_module
from runtime.subagent import ActivationEnd, TeammateLaunch
from runtime.team import TeamRuntime, team_stream_key
from session.models import SessionRecord
from team.models import TeamActivationRecord, TeamMemberRecord
from team.repository import TeamRepository
from team.service import TeamService
from tests.fixtures.run_sync_session import RunSyncProxy
from tests.test_team_mailbox_pg import _Shared, pg  # noqa: F401  复用同一套事务夹具

pytestmark = pytest.mark.anyio


@dataclass
class _Lead:
    """lead 运行时替身：记录自动回合请求，运行边界可设为解析失败。"""

    fail_launch: bool = False
    team_turns: list[int] = field(default_factory=list)

    async def start_team_turn(self, session_id: int, *, max_auto_turns: int) -> ExecutionHandle:
        assert max_auto_turns == 3
        self.team_turns.append(session_id)
        return ExecutionHandle(uuid.uuid4(), session_id, 0, "0-0")

    async def teammate_launch(
        self,
        session_id: int,
        agent_type: AgentType | None,
        *,
        agent_id: int | None = None,
    ) -> TeammateLaunch:
        assert agent_type is not None and agent_id is None
        if self.fail_launch:
            raise AgentException.message("极速模式不能运行团队成员")
        return TeammateLaunch(
            spec=get_subagent_spec(agent_type),
            user_id=1,
            workspace_id=1,
            parent_turn_id=None,
            parent_allowed_tool_names=frozenset({"Read", "SendMessage"}),
            allowed_skill_names=None,
            scoped=None,
        )


@dataclass
class _Runner:
    """子代理运行器替身：按脚本给出每次激活的结局，转空闲时走真实的周期收尾。"""

    db: Any
    script: list[ActivationEnd]
    calls: list[tuple[str, uuid.UUID, str]]

    async def run_activation(
        self,
        session_id: int,
        member_name: str,
        activation_id: uuid.UUID,
        owner: str,
        launch: TeammateLaunch,
    ) -> ActivationEnd:
        assert launch.spec.runtime_name == "general-purpose"
        self.calls.append((member_name, activation_id, owner))
        end = self.script.pop(0)
        team = RunSyncProxy(self.db, TeamService)
        if end is ActivationEnd.IDLE:
            await team.finish_cycle(
                session_id,
                member_name,
                activation_id,
                owner,
                history="[]",
                heard_from_lead=True,
                report=f"{member_name} 完成了",
            )
        elif end is ActivationEnd.HANDOVER:
            await team.end_activation_for_handover(activation_id, owner)
        await self.db.commit()
        return end


@pytest.fixture
def wired(pg, monkeypatch: pytest.MonkeyPatch):  # noqa: F811
    shared, session_id = pg
    store = LocalRunEventStore(maxlen=5000)
    monkeypatch.setattr(execution, "AsyncSessionLocal", shared.session)
    monkeypatch.setattr(execution, "get_run_event_store", lambda: store)
    monkeypatch.setattr(team_module, "get_run_event_store", lambda: store)
    return shared, session_id, store


def _runtime(shared: _Shared, lead: _Lead, script: list[ActivationEnd], calls: list) -> TeamRuntime:
    return TeamRuntime(
        session_factory=shared.session,
        runners=lambda db, *, bus: _Runner(db, script, calls),
        lead=lambda db, user_id, workspace_id: lead,
        max_auto_turns=3,
    )


async def _drain_executions(activation_ids) -> None:
    """等本测试启动的激活全部收尾（含其中再次唤醒启动的激活）。"""
    for _ in range(50):
        tasks = [execution.local_execution_task(a) for a in activation_ids]
        pending = [t for t in tasks if t is not None and not t.done()]
        if not pending:
            return
        await asyncio.wait(pending, timeout=2)
    raise AssertionError("激活没有在预期时间内结束")


async def _activations(shared: _Shared, session_id: int) -> list[TeamActivationRecord]:
    async with shared.session() as db:
        activations = await RunSyncProxy(db, TeamRepository).list_activations(session_id, 10)
        return list(reversed(activations))


async def _member(shared: _Shared, session_id: int, name: str) -> TeamMemberRecord:
    async with shared.session() as db:
        member = await RunSyncProxy(db, TeamRepository).lock_member(session_id, name)
        assert member is not None
        return member


async def _wait_all(shared: _Shared, session_id: int) -> list[TeamActivationRecord]:
    """等团队工具的后台唤醒与由此启动的激活全部结束（激活里再唤醒启动的激活也算）。"""
    seen: set[uuid.UUID] = set()
    while True:
        await team_module.wait_pending_wakes()
        activations = await _activations(shared, session_id)
        ids = {a.id for a in activations}
        await _drain_executions(ids)
        if ids == seen:
            return await _activations(shared, session_id)
        seen = ids


async def test_spawn_launches_activation_then_member_idles_and_lead_is_woken(wired) -> None:
    shared, session_id, store = wired
    lead = _Lead()
    calls: list = []
    runtime = _runtime(shared, lead, [ActivationEnd.IDLE], calls)

    data = await runtime.spawn(
        session_id,
        name="writer",
        role="写手",
        prompt="写一段",
        agent_type="general-purpose",
        creator_id="lead",
    )
    (activation,) = await _wait_all(shared, session_id)

    assert (data["name"], data["status"]) == ("writer", "working")
    assert [(name, activation_id) for name, activation_id, _ in calls] == [
        ("writer", activation.id)
    ]
    assert (activation.status, activation.lease_owner) == ("completed", None)
    assert (await _member(shared, session_id, "writer")).status == "idle"
    # 激活的 run_end 写在激活自己的事件流里。
    events = [event for _, event in (await store.capture(str(activation.id))).entries]
    assert [e["type"] for e in events] == ["run_started", "run_end"]
    assert events[-1]["status"] == "completed"
    notices = [event for _, event in (await store.capture(team_stream_key(session_id))).entries]
    assert [(n["type"], n.get("member")) for n in notices] == [
        ("team_activation", "writer"),
        ("team_lead_turn", None),
    ]
    # 空闲通知留给 lead，激活结束后唤醒 lead 起自动回合。
    assert lead.team_turns == [session_id]


async def test_handover_starts_next_activation_for_same_member(wired) -> None:
    shared, session_id, _ = wired
    calls: list = []
    runtime = _runtime(shared, _Lead(), [ActivationEnd.HANDOVER, ActivationEnd.IDLE], calls)

    await runtime.spawn(
        session_id,
        name="writer",
        role="写手",
        prompt="长任务",
        agent_type="general-purpose",
        creator_id="lead",
    )
    activations = await _wait_all(shared, session_id)

    assert [a.status for a in activations] == ["completed", "completed"]
    assert [name for name, _, _ in calls] == ["writer", "writer"]
    assert len({owner for _, _, owner in calls}) == 2
    assert (await _member(shared, session_id, "writer")).status == "idle"


async def test_launch_resolution_failure_fails_activation_and_notifies_lead(wired) -> None:
    shared, session_id, _ = wired
    calls: list = []
    runtime = _runtime(shared, _Lead(fail_launch=True), [], calls)

    await runtime.spawn(
        session_id,
        name="writer",
        role="写手",
        prompt="写",
        agent_type="general-purpose",
        creator_id="lead",
    )
    (activation,) = await _wait_all(shared, session_id)

    assert calls == []
    assert (activation.status, activation.error_message) == ("failed", "极速模式不能运行团队成员")
    assert (await _member(shared, session_id, "writer")).status == "idle"
    async with shared.session() as db:
        mails = await RunSyncProxy(db, TeamService).claim_inbox(session_id, "lead")
    assert [m.content for m in mails] == ["[运行失败] 极速模式不能运行团队成员"]


async def test_sweep_reclaims_working_member_and_wakes_idle_lead(wired) -> None:
    shared, session_id, _ = wired
    lead = _Lead()
    calls: list = []
    runtime = _runtime(shared, lead, [ActivationEnd.IDLE], calls)
    # 模拟唤醒丢失：成员已 working、lead 有未读，但没人启动执行。
    async with shared.session() as db:
        team = RunSyncProxy(db, TeamService)
        await team.spawn_member(
            session_id,
            name="writer",
            role="写手",
            prompt="写",
            agent_type="general-purpose",
            creator_type="agent",
            creator_id="lead",
        )
        await team.notify_lead(session_id, "writer", "早先的结论")
        await db.execute(
            update(SessionRecord).where(SessionRecord.id == session_id).values(status="idle")
        )
        await db.commit()

    await runtime.sweep()
    (activation,) = await _wait_all(shared, session_id)

    assert activation.status == "completed"
    assert [name for name, _, _ in calls] == ["writer"]
    assert session_id in lead.team_turns
