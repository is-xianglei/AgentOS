"""Team 会话的预建与激活（真实 PostgreSQL，执行包装层与事件流接到测试事务上）。

- 主运行时准入在同一事务里取名单、建会话、预建运行时团队与 idle 成员；任一成员 Agent 停用或预建失败时
  整体回滚，不留会话；预建后周期兜底不认领、lead 收件箱为空不起自动回合；
- lead 用 SendMessage 分派后成员转 working，按 Agent 规格激活（真实子代理运行器 + 模型替身），
  首个周期只有身份块与收件内容，跑完转 idle 并唤醒 lead；同一 Agent 的其他名单成员不受影响；
- Team 会话拒绝派生队友；已关停的名单成员只有 lead 的普通消息能让它复活。
"""

import uuid
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

import database.engine  # noqa: F401  副作用注册全部映射与全局软删过滤
from agent.models import AgentRecord
from core.config import settings
from core.errors import AgentException
from core.run_events import LocalRunEventStore
from harness.app.agent_service import ExecutionHandle
from harness.app.ports import ModelEventKind, ModelStreamEvent, ModelTurnResult
from harness.app.subagent_catalog import TEAMMATE_COLLAB_TOOLS
from harness.domain.messages import UserMessage
from harness.domain.roles.teammate import is_identity_block
from runtime import agent as agent_module
from runtime import execution
from runtime import team as team_module
from runtime.team import TeamRuntime
from session.models import SessionRecord
from team.models import TeamMemberRecord, TeamRecord
from team.service import TeamService
from team_definition.models import TeamDefinitionMemberRecord, TeamDefinitionRecord
from tests.fixtures.harness_factory import make_agent_runtime, make_subagent_runner
from tests.fixtures.run_sync_session import RunSyncProxy
from tests.test_team_mailbox_pg import _Shared
from tests.test_team_runtime_pg import _member, _wait_all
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
    engine = create_async_engine(settings.database_url, poolclass=NullPool)
    try:
        conn = await engine.connect()
    except Exception as exc:  # noqa: BLE001  任何连接错误都只用于决定跳过
        await engine.dispose()
        pytest.skip(f"PostgreSQL 不可达(AGENTOS_DATABASE_URL): {type(exc).__name__}")
    transaction = await conn.begin()
    # 测试、执行包装层与团队运行时共用同一连接，必须共用同一把锁。
    shared = _Shared(conn)
    store = LocalRunEventStore(maxlen=5000)
    monkeypatch.setattr(execution, "AsyncSessionLocal", shared.session)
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
    """经主运行时准入新建 Team 会话，再把会话置回 idle，模拟首个 lead 回合已经结束。"""
    async with env.shared.session() as db:
        runtime = make_agent_runtime(
            db, user_id=env.user_id, workspace_id=env.workspace_id, llm=_FakeLLM()
        )
        handle = await runtime.start(None, "开工", team_definition_id=env.definition_id)
        await db.execute(
            update(SessionRecord).where(SessionRecord.id == handle.session_id).values(status="idle")
        )
        await db.commit()
    return handle.session_id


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
        members = await RunSyncProxy(db, TeamService).list_members(session_id)
        assert [
            (m.name, m.role, m.agent_id, m.agent_type, m.prompt, m.status) for m in members
        ] == [
            ("writer", "写手", env.agents["writer"], None, None, "idle"),
            ("editor", "编辑", env.agents["writer"], None, None, "idle"),
            ("reviewer", "审稿", env.agents["reviewer"], None, None, "idle"),
        ]
        assert all(member.team_id == team.id for member in members)
        # 周期兜底的初筛与认领都不会碰预建成员，lead 收件箱为空也不会起自动回合。
        service = RunSyncProxy(db, TeamService)
        assert session_id not in await service.list_sessions_needing_activation()
        assert session_id not in await service.list_sessions_with_lead_unread()
        assert await service.has_unread(session_id, "lead") is False
        assert await service.claim_members(session_id, lambda: "owner", 60.0) == []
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

    async with env.shared.session() as db:
        runtime = make_agent_runtime(
            db, user_id=env.user_id, workspace_id=env.workspace_id, llm=_FakeLLM()
        )
        with pytest.raises(AgentException) as exc_info:
            await runtime.start(None, "开工", team_definition_id=env.definition_id)
        await db.rollback()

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

    async with env.shared.session() as db:
        runtime = make_agent_runtime(
            db, user_id=env.user_id, workspace_id=env.workspace_id, llm=_FakeLLM()
        )
        with pytest.raises(AgentException, match="预建失败"):
            await runtime.start(None, "开工", team_definition_id=env.definition_id)
        # 请求边界 get_db 遇到异常整体回滚：会话已 flush 但随之撤销。
        await db.rollback()

    assert await _session_count(env) == before


# ---------- 激活：lead 分派 → 按 Agent 规格工作 → 转空闲并唤醒 lead ----------


@dataclass
class _LeadLog:
    """各次现建的 lead 替身共用的记录：运行边界请求与自动回合。"""

    launches: list[tuple[Any, int | None]] = field(default_factory=list)
    team_turns: list[int] = field(default_factory=list)


@dataclass
class _Lead:
    """lead 运行时替身：运行边界交给真实主运行时解析，自动回合只记录。"""

    real: Any
    log: _LeadLog

    async def start_team_turn(self, session_id: int, *, max_auto_turns: int) -> ExecutionHandle:
        self.log.team_turns.append(session_id)
        return ExecutionHandle(uuid.uuid4(), session_id, 0, "0-0")

    async def teammate_launch(
        self, session_id: int, agent_type: Any, *, agent_id: int | None = None
    ):
        self.log.launches.append((agent_type, agent_id))
        return await self.real.teammate_launch(session_id, agent_type, agent_id=agent_id)


def _team_runtime(env: SimpleNamespace, llm: _FakeLLM, log: _LeadLog) -> TeamRuntime:
    def _lead(db: Any, user_id: int, workspace_id: int) -> _Lead:
        real = make_agent_runtime(db, user_id=user_id, workspace_id=workspace_id, llm=llm)
        return _Lead(real, log)

    return TeamRuntime(
        session_factory=env.shared.session,
        runners=lambda db, *, bus: make_subagent_runner(db, bus=bus, llm=llm),
        lead=_lead,
        max_auto_turns=3,
    )


async def test_lead_message_activates_member_by_agent_spec_then_idles_and_wakes_lead(
    env, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fake_turn_launch(monkeypatch)
    session_id = await _start_team_session(env)
    llm, log = _FakeLLM(), _LeadLog()
    runtime = _team_runtime(env, llm, log)

    data = await runtime.send(
        session_id,
        sender="lead",
        recipient="writer",
        content="写本周周报",
        message_type="message",
        request_id=None,
        approve=None,
    )
    (activation,) = await _wait_all(env.shared, session_id)

    assert data["recipient"] == "writer"
    assert log.launches == [(None, env.agents["writer"])]
    assert (activation.status, activation.error_message) == ("completed", None)
    writer = await _member(env.shared, session_id, "writer")
    assert (writer.status, writer.activation_id) == ("idle", activation.id)
    # 同一 Agent 的另一个名单成员没被唤醒。
    editor = await _member(env.shared, session_id, "editor")
    assert (editor.status, editor.activation_id) == ("idle", None)

    # 首个周期：没有空 user 消息，只有身份块与 lead 的消息；系统提示与工具按 Agent 规格。
    (context,) = llm.contexts
    assert len(context.messages) == 2
    assert all(isinstance(message, UserMessage) for message in context.messages)
    assert is_identity_block(context.messages[0].text)
    assert context.messages[1].text == "[消息来自 lead] 写本周周报"
    assert "你是writer" in context.instruction
    assert {tool.name for tool in context.tools} == set(TEAMMATE_COLLAB_TOOLS)

    # 转空闲时给 lead 发了带最终答复的通知，激活结束后唤醒 lead 起自动回合。
    async with env.shared.session() as db:
        mails = await RunSyncProxy(db, TeamService).claim_inbox(session_id, "lead")
        received = [(m.sender, m.message_type, m.content) for m in mails]
        await db.rollback()
    assert received == [("writer", "idle_notification", "周报写好了")]
    assert log.team_turns == [session_id]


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
            .values(status="shutdown", autonomous_cycles=8)
        )
        await db.commit()

    for sender, message_type in (("editor", "message"), ("lead", "shutdown_request")):
        with pytest.raises(AgentException) as exc_info:
            await _send(env, session_id, sender, "writer", message_type=message_type)
        assert exc_info.value.message == "接收方已关停，只有 lead 发普通消息才能让它重新开工"
        assert "TeamSpawn" not in exc_info.value.message
    assert (await _member(env.shared, session_id, "writer")).status == "shutdown"

    delivery = await _send(env, session_id, "lead", "writer", content="回来继续写")

    assert delivery.wake_members is True
    writer = await _member(env.shared, session_id, "writer")
    assert (writer.status, writer.autonomous_cycles) == ("working", 0)
    async with env.shared.session() as db:
        mails = await RunSyncProxy(db, TeamService).claim_inbox(session_id, "writer")
        unread = [m.content for m in mails]
        await db.rollback()
    assert unread == ["回来继续写"]
