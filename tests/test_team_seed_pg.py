"""Team 会话的预建与激活（真实 PostgreSQL，执行包装层与事件流接到测试事务上）。

- 主运行时准入先用一个写脚本取名单、建会话、预建运行时团队与 idle 成员（之后才执行 UserPromptSubmit、入队）；
  任一成员 Agent 停用或预建失败时这个脚本整体回滚，不留会话；预建成员没有激活、调度器无可认领，lead 收件箱为空不起自动回合；
- lead 用 SendMessage 分派后成员转 working 并建待认领的激活，调度器认领后按 Agent 规格激活（真实子代理运行器、
  队友执行体 + 模型替身），首个周期只有身份块与收件内容，跑完转 idle 并唤醒 lead；同一 Agent 的其他名单成员
  不受影响（这一例数据真实提交、结束物理删除，见 tests/fixtures/team_pg.py）；
- Team 会话拒绝派生队友；已关停的名单成员只有 lead 的普通消息能让它复活。
"""

import json
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

import database.engine  # noqa: F401  副作用注册全部映射与全局软删过滤
from agent.models import AgentRecord
from core.errors import AgentException
from core.event_bus import NullStreamBus
from core.run_events import LocalRunEventStore
from core.wake import WakeHint
from harness.adapters.tools.builtin.team import SendMessageInput, SendMessageTool
from harness.app.agent_service import ExecutionHandle
from harness.app.ports import ModelEventKind, ModelStreamEvent, ModelTurnResult
from harness.app.subagent_catalog import TEAMMATE_COLLAB_TOOLS
from harness.domain.messages import UserMessage
from harness.domain.roles.teammate import is_identity_block
from harness.domain.tool import ToolContext
from runtime import agent as agent_module
from runtime import execution
from runtime import team as team_module
from session.models import SessionRecord, SessionTurnRecord
from team.models import TeamActivationRecord, TeamMemberRecord, TeamMessageRecord, TeamRecord
from team.repository import TeamRepository
from team.schemas import TeamMemberResponse
from team.service import TeamService
from team_definition.models import TeamDefinitionMemberRecord, TeamDefinitionRecord
from tests.fixtures.harness_factory import harness_for_tests, make_agent_runtime
from tests.fixtures.pg_engine import pg_engine
from tests.fixtures.run_sync_session import RunSyncProxy
from tests.fixtures.shared_uow import SharedConnectionRequests
from tests.fixtures.team_pg import team_pg_env, tool_ctx
from tests.test_team_mailbox_pg import _Shared
from user.models import UserRecord
from workspace.models import WorkspaceRecord

pytestmark = pytest.mark.anyio


class _FakeLLM:
    """模型替身：记下每次请求的 Context，返回一段无工具调用的文本。"""

    provider = "anthropic"
    model = "claude-team"

    def __init__(self) -> None:
        self.contexts: list[Any] = []

    async def stream(self, context: Any, settings: Any):
        self.contexts.append(context)
        yield ModelStreamEvent(
            ModelEventKind.TURN_RESULT,
            result=ModelTurnResult(text="周报写好了", stop_reason="end_turn"),
        )


async def _seed(shared: _Shared) -> SimpleNamespace:
    """用户、工作区、两个自建 Agent，以及一个三人 Team 定义（同一 Agent 用两个成员名）。"""
    suffix = uuid.uuid4().hex[:12]
    async with shared.session() as db:
        user = UserRecord(
            email=f"seed-{suffix}@test.local", username=f"seed-{suffix}", password="x"
        )
        workspace = WorkspaceRecord(
            name=f"seed-{suffix}", slug=f"seed-{suffix}", display_name="Team预建"
        )
        db.add_all([user, workspace])
        await db.flush()
        agents = {
            key: AgentRecord(
                workspace_id=workspace.id,
                name=f"{key}-{suffix}",
                system_prompt=f"你是{key}",
                is_enabled=True,
                created_by_user_id=user.id,
            )
            for key in ("writer", "reviewer")
        }
        db.add_all(list(agents.values()))
        await db.flush()
        definition = TeamDefinitionRecord(
            workspace_id=workspace.id, name="周报小组", created_by_user_id=user.id
        )
        db.add(definition)
        await db.flush()
        for order, (name, key, role) in enumerate(
            (
                ("writer", "writer", "写手"),
                ("editor", "writer", "编辑"),
                ("reviewer", "reviewer", "审稿"),
            )
        ):
            db.add(
                TeamDefinitionMemberRecord(
                    definition_id=definition.id,
                    agent_id=agents[key].id,
                    name=name,
                    role=role,
                    sort_order=order,
                )
            )
        await db.commit()
        return SimpleNamespace(
            shared=shared,
            user_id=user.id,
            workspace_id=workspace.id,
            definition_id=definition.id,
            agents={key: agent.id for key, agent in agents.items()},
        )


@pytest.fixture
async def env(monkeypatch: pytest.MonkeyPatch):
    engine = pg_engine()
    try:
        conn = await engine.connect()
    except Exception as exc:  # noqa: BLE001  任何连接错误都只用于决定跳过
        await engine.dispose()
        pytest.skip(f"PostgreSQL 不可达(AGENTOS_DATABASE_URL): {type(exc).__name__}")
    transaction = await conn.begin()
    # 测试、执行包装层与团队运行时共用同一连接，必须共用同一把锁。
    shared = _Shared(conn)
    store = LocalRunEventStore(maxlen=5000)
    monkeypatch.setattr(execution, "get_run_event_store", lambda: store)
    monkeypatch.setattr(team_module, "get_run_event_store", lambda: store)
    try:
        yield await _seed(shared)
    finally:
        await transaction.rollback()
        await conn.close()
        await engine.dispose()


def _fake_turn_launch(monkeypatch: pytest.MonkeyPatch) -> None:
    """准入测试不跑 lead 回合：后台执行换成直接返回句柄。"""

    async def _launch(**kwargs: Any) -> ExecutionHandle:
        return ExecutionHandle(kwargs["turn_id"], kwargs["session_id"], 0, "0-0")

    monkeypatch.setattr(agent_module, "launch_turn_execution", _launch)


async def _start_team_session(env: SimpleNamespace) -> int:
    """经主运行时准入新建 Team 会话（建出 queued 的首个 lead 回合），再把回合结束、会话置回 idle，
    模拟首个 lead 回合已经结束。"""
    runtime = make_agent_runtime(
        SharedConnectionRequests(env.shared.session),
        user_id=env.user_id,
        workspace_id=env.workspace_id,
        llm=_FakeLLM(),
        harness=harness_for_tests(session_factory=env.shared.session),
    )
    handle = await runtime.start(None, "开工", team_definition_id=env.definition_id)
    assert handle.input_id is None
    async with env.shared.session() as db:
        await db.execute(
            update(SessionTurnRecord)
            .where(SessionTurnRecord.id == handle.turn_id)
            .values(status="interrupted")
        )
        await db.commit()
    return handle.session_id


async def _member(shared: _Shared, session_id: int, name: str) -> TeamMemberResponse:
    """成员的接口形状：状态由生命周期与激活派生。"""
    async with shared.session() as db:

        def read(sync_db: Session) -> TeamMemberResponse:
            team = TeamService(sync_db)
            member = team.repo.lock_member(session_id, name)
            assert member is not None
            return team.member_responses([member])[0]

        return await db.run_sync(read)


async def _session_count(env: SimpleNamespace) -> int:
    async with env.shared.session() as db:
        stmt = select(func.count(SessionRecord.id)).where(SessionRecord.user_id == env.user_id)
        return int(await db.scalar(stmt) or 0)


# ---------- 准入：预建团队与整体回滚 ----------


async def test_start_seeds_team_and_idle_roster_members(
    env, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fake_turn_launch(monkeypatch)

    session_id = await _start_team_session(env)

    async with env.shared.session() as db:
        session = await db.get(SessionRecord, session_id)
        assert session is not None
        assert (session.team_definition_id, session.agent_id, session.workflow_id) == (
            env.definition_id,
            None,
            None,
        )
        team = (
            await db.scalars(select(TeamRecord).where(TeamRecord.session_id == session_id))
        ).one()
        assert (team.team_name, team.creator_type, team.creator_id) == (
            "周报小组",
            "user",
            str(env.user_id),
        )
        members = await db.run_sync(
            lambda sync_db: (service := TeamService(sync_db)).member_responses(
                service.list_members(session_id)
            )
        )
        assert [
            (m.name, m.role, m.agent_id, m.agent_type, m.prompt, m.status) for m in members
        ] == [
            ("writer", "写手", env.agents["writer"], None, None, "idle"),
            ("editor", "编辑", env.agents["writer"], None, None, "idle"),
            ("reviewer", "审稿", env.agents["reviewer"], None, None, "idle"),
        ]
        assert all(member.team_id == team.id for member in members)
        # 预建成员没有激活，调度器无可认领；lead 收件箱为空，没有给 lead 的输入。
        activations = await db.scalar(
            select(func.count(TeamActivationRecord.id)).where(
                TeamActivationRecord.session_id == session_id
            )
        )
        assert activations == 0
        lead_mail = await db.scalar(
            select(func.count(TeamMessageRecord.id)).where(
                TeamMessageRecord.session_id == session_id, TeamMessageRecord.recipient == "lead"
            )
        )
        assert lead_mail == 0
        await db.rollback()


async def test_start_rolls_back_when_member_agent_disabled(
    env, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fake_turn_launch(monkeypatch)
    async with env.shared.session() as db:
        await db.execute(
            update(AgentRecord)
            .where(AgentRecord.id == env.agents["reviewer"])
            .values(is_enabled=False)
        )
        await db.commit()
    before = await _session_count(env)

    runtime = make_agent_runtime(
        SharedConnectionRequests(env.shared.session),
        user_id=env.user_id,
        workspace_id=env.workspace_id,
        llm=_FakeLLM(),
        harness=harness_for_tests(session_factory=env.shared.session),
    )
    with pytest.raises(AgentException) as exc_info:
        await runtime.start(None, "开工", team_definition_id=env.definition_id)

    assert exc_info.value.status_code == 409
    assert exc_info.value.details == {"member": "reviewer", "agent_id": env.agents["reviewer"]}
    assert await _session_count(env) == before


async def test_start_rolls_back_session_when_seeding_fails(
    env, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fake_turn_launch(monkeypatch)

    def _boom(self: TeamService, session_id: int, **kwargs: Any) -> None:
        raise AgentException.message("预建失败（故障注入）", status_code=500)

    monkeypatch.setattr(TeamService, "seed_roster", _boom)
    before = await _session_count(env)

    runtime = make_agent_runtime(
        SharedConnectionRequests(env.shared.session),
        user_id=env.user_id,
        workspace_id=env.workspace_id,
        llm=_FakeLLM(),
        harness=harness_for_tests(session_factory=env.shared.session),
    )
    # 建会话的写脚本遇到异常整体回滚：会话已 flush 但随之撤销。
    with pytest.raises(AgentException, match="预建失败"):
        await runtime.start(None, "开工", team_definition_id=env.definition_id)

    assert await _session_count(env) == before


# ---------- 激活：lead 分派 → 按 Agent 规格工作 → 转空闲并唤醒 lead ----------


@pytest.fixture
async def committed(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[SimpleNamespace]:
    """数据真实提交的环境：激活经工作单元网关执行，读脚本要独立的 REPEATABLE READ 事务，不能共用外层事务。"""
    async for team_env in team_pg_env(monkeypatch):
        seeded = await _seed_definition(team_env.sessions, team_env.user_id, team_env.workspace_id)
        yield SimpleNamespace(team=team_env, **seeded)


async def _seed_definition(sessions: Any, user_id: int, workspace_id: int) -> dict[str, Any]:
    """两个自建 Agent 与三人 Team 定义（同一 Agent 用两个成员名），与 _seed 同形。"""
    suffix = uuid.uuid4().hex[:12]
    async with sessions() as db:
        agents = {
            key: AgentRecord(
                workspace_id=workspace_id,
                name=f"{key}-{suffix}",
                system_prompt=f"你是{key}",
                is_enabled=True,
                created_by_user_id=user_id,
            )
            for key in ("writer", "reviewer")
        }
        db.add_all(list(agents.values()))
        await db.flush()
        definition = TeamDefinitionRecord(
            workspace_id=workspace_id, name="周报小组", created_by_user_id=user_id
        )
        db.add(definition)
        await db.flush()
        for order, (name, key, role) in enumerate(
            (
                ("writer", "writer", "写手"),
                ("editor", "writer", "编辑"),
                ("reviewer", "reviewer", "审稿"),
            )
        ):
            db.add(
                TeamDefinitionMemberRecord(
                    definition_id=definition.id,
                    agent_id=agents[key].id,
                    name=name,
                    role=role,
                    sort_order=order,
                )
            )
        ids = {"definition_id": definition.id, "agents": {k: a.id for k, a in agents.items()}}
        await db.commit()
    return ids


@dataclass
class _LeadLog:
    """各次现建的 lead 替身共用的记录：运行边界请求。"""

    launches: list[tuple[Any, int | None]] = field(default_factory=list)


@dataclass
class _Lead:
    """lead 运行时替身：运行边界与自动回合都交给真实主运行时，只记下运行边界请求。"""

    real: Any
    log: _LeadLog

    async def launch_turn(self, claim: Any) -> Any:
        return await self.real.launch_turn(claim)

    async def teammate_launch(
        self, session_id: int, agent_type: Any, *, agent_id: int | None = None
    ):
        self.log.launches.append((agent_type, agent_id))
        return await self.real.teammate_launch(session_id, agent_type, agent_id=agent_id)


async def test_lead_message_activates_member_by_agent_spec_then_idles_and_wakes_lead(
    committed,
) -> None:
    team = committed.team
    llm, log = _FakeLLM(), _LeadLog()
    harness = team.harness()

    def _lead(user_id: int, workspace_id: int) -> _Lead:
        real = make_agent_runtime(
            user_id=user_id, workspace_id=workspace_id, harness=harness, llm=llm
        )
        return _Lead(real, log)

    runtime = team.team_runtime(llm, lead=_lead, harness=harness)
    lead = make_agent_runtime(
        user_id=team.user_id, workspace_id=team.workspace_id, harness=harness, llm=llm
    )
    handle = await lead.start(None, "开工", team_definition_id=committed.definition_id)
    session_id = handle.session_id
    team.extra_sessions.add(session_id)
    async with team.sessions() as db:
        # 首个 lead 回合已经结束：轮次离开写者槽，后面的自动回合才能起。
        await db.execute(
            update(SessionTurnRecord)
            .where(SessionTurnRecord.session_id == session_id)
            .values(status="interrupted", lease_owner=None, lease_expires_at=None)
        )
        await db.commit()
    team.lead_turns.clear()

    uow = harness.unit_of_work(NullStreamBus())
    ctx = ToolContext(
        session_id=session_id,
        principal_name="lead",
        profile="lead",
        user_id=team.user_id,
        workspace_id=team.workspace_id,
    )
    args = SendMessageInput(sender="lead", recipient="writer", content="写本周周报")
    output = await SendMessageTool().run(args, tool_ctx(uow, ctx, hints=team.scheduler))
    await team.settle(runtime)

    assert json.loads(output)["recipient"] == "writer"
    assert log.launches == [(None, committed.agents["writer"])]
    activations = await team.rows(
        "SELECT a.id, a.status, a.error_message, m.name FROM team_activations a "
        "JOIN team_members m ON m.id = a.member_id WHERE a.session_id = :s",
        s=session_id,
    )
    assert [(row.status, row.error_message, row.name) for row in activations] == [
        ("completed", None, "writer")
    ]
    async with team.sessions() as db:
        members = await db.run_sync(
            lambda sync_db: (service := TeamService(sync_db)).member_responses(
                service.list_members(session_id)
            )
        )
    assert [(member.name, member.status) for member in members] == [
        ("writer", "idle"),
        ("editor", "idle"),
        ("reviewer", "idle"),
    ]
    assert members[0].activation_id == activations[0].id
    # 同一 Agent 的另一个名单成员没被唤醒。
    assert members[1].activation_id is None

    # 首个周期：没有空 user 消息，只有身份块与 lead 的消息；系统提示与工具按 Agent 规格。
    context = next(c for c in llm.contexts if c.messages and is_identity_block(c.messages[0].text))
    assert len(context.messages) == 2
    assert all(isinstance(message, UserMessage) for message in context.messages)
    assert context.messages[1].text == "[消息来自 lead] 写本周周报"
    assert "你是writer" in context.instruction
    assert {tool.name for tool in context.tools} == set(TEAMMATE_COLLAB_TOOLS)

    # 转空闲时给 lead 发了带最终答复的通知，入队建了 queued 自动回合（起始消息认领了这条通知），调度器认领。
    mails = await team.rows(
        "SELECT sender, message_type, content, read_at FROM team_messages "
        "WHERE session_id = :s AND recipient = 'lead'",
        s=session_id,
    )
    assert [(m.sender, m.message_type, m.content) for m in mails] == [
        ("writer", "idle_notification", "周报写好了")
    ]
    assert mails[0].read_at is not None
    assert len(team.lead_turns) == 1


# ---------- 名单固定：拒绝派生，关停后由 lead 复活 ----------


async def test_team_session_rejects_spawning_teammates(
    env, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fake_turn_launch(monkeypatch)
    session_id = await _start_team_session(env)

    async with env.shared.session() as db:
        with pytest.raises(AgentException) as exc_info:
            await RunSyncProxy(db, TeamService).spawn_member(
                session_id,
                name="extra",
                role="临时工",
                prompt="帮忙",
                agent_type="general-purpose",
                creator_type="agent",
                creator_id="lead",
            )
        await db.rollback()

    assert exc_info.value.status_code == 409
    assert "Team 名单固定" in exc_info.value.message
    assert await _member_names(env, session_id) == ["writer", "editor", "reviewer"]


async def _member_names(env: SimpleNamespace, session_id: int) -> list[str]:
    async with env.shared.session() as db:
        members = await RunSyncProxy(db, TeamService).list_members(session_id)
        names = [member.name for member in members]
        await db.rollback()
        return names


async def _send(env: SimpleNamespace, session_id: int, sender: str, recipient: str, **kwargs: Any):
    async with env.shared.session() as db:
        try:
            delivery = await RunSyncProxy(db, TeamService).send(
                session_id,
                sender=sender,
                recipient=recipient,
                content=kwargs.pop("content", "继续干活"),
                message_type=kwargs.pop("message_type", "message"),
            )
        except AgentException:
            await db.rollback()
            raise
        await db.commit()
        return delivery


async def test_shutdown_roster_member_is_revived_only_by_lead_message(
    env, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fake_turn_launch(monkeypatch)
    session_id = await _start_team_session(env)
    async with env.shared.session() as db:
        await db.execute(
            update(TeamMemberRecord)
            .where(TeamMemberRecord.session_id == session_id, TeamMemberRecord.name == "writer")
            .values(lifecycle="shutdown", autonomous_cycles=8)
        )
        await db.commit()

    for sender, message_type in (("editor", "message"), ("lead", "shutdown_request")):
        with pytest.raises(AgentException) as exc_info:
            await _send(env, session_id, sender, "writer", message_type=message_type)
        assert exc_info.value.message == "接收方已关停，只有 lead 发普通消息才能让它重新开工"
        assert "TeamSpawn" not in exc_info.value.message
    assert (await _member(env.shared, session_id, "writer")).status == "shutdown"

    delivery = await _send(env, session_id, "lead", "writer", content="回来继续写")

    (wake,) = delivery.wake
    assert isinstance(wake, WakeHint) and wake.kind == "activation"
    writer = await _member(env.shared, session_id, "writer")
    async with env.shared.session() as db:
        cycles = await db.scalar(
            select(TeamMemberRecord.autonomous_cycles).where(TeamMemberRecord.id == writer.id)
        )
    assert (writer.status, cycles) == ("working", 0)
    async with env.shared.session() as db:
        mails = await RunSyncProxy(db, TeamRepository).claim_unread(session_id, "writer")
        unread = [m.content for m in mails]
        await db.rollback()
    assert unread == ["回来继续写"]
