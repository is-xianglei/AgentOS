"""Team 定义的真实 PostgreSQL 集成测试：部分唯一索引与软删后重名、三条 CHECK 约束、
外键的 SET NULL 与 RESTRICT，以及 Service 经真实库的创建、整体替换名单与跨工作区校验。

连接 .env 中 AGENTOS_DATABASE_URL 指向的库，整个用例包在外层事务里，结束时回滚，不留数据；
预期失败的写入包在 SAVEPOINT 里，失败只回滚到保存点。库不可达时跳过并给出原因。
"""

import uuid
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from sqlalchemy import delete, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.pool import NullPool

import database.engine  # noqa: F401  副作用注册全部映射与全局软删过滤
from agent.models import AgentRecord
from core.config import settings
from core.errors import AgentException
from session.models import SessionRecord
from team.models import TeamMemberRecord, TeamRecord
from team_definition.models import TeamDefinitionMemberRecord, TeamDefinitionRecord
from team_definition.service import TeamDefinitionMemberInput, TeamDefinitionService
from user.models import UserRecord
from workspace.models import WorkspaceMemberRecord, WorkspaceRecord

pytestmark = pytest.mark.anyio


async def _seed(db: AsyncSession) -> SimpleNamespace:
    suffix = uuid.uuid4().hex[:12]
    user = UserRecord(
        email=f"teamdef-{suffix}@test.local", username=f"teamdef-{suffix}", password="x"
    )
    workspaces = [
        WorkspaceRecord(
            name=f"teamdef-{i}-{suffix}", slug=f"teamdef-{i}-{suffix}", display_name="Team定义"
        )
        for i in range(2)
    ]
    db.add_all([user, *workspaces])
    await db.flush()
    db.add(
        WorkspaceMemberRecord(
            workspace_id=workspaces[0].id,
            user_id=user.id,
            role="owner",
            joined_at=datetime.now(UTC),
        )
    )
    agents: dict[str, AgentRecord] = {}
    for key, workspace in (
        ("writer", workspaces[0]),
        ("reviewer", workspaces[0]),
        ("outsider", workspaces[1]),
    ):
        agents[key] = AgentRecord(
            workspace_id=workspace.id,
            name=f"{key}-{suffix}",
            system_prompt=f"你是{key}",
            is_enabled=True,
            created_by_user_id=user.id,
        )
        db.add(agents[key])
    await db.flush()
    return SimpleNamespace(
        db=db,
        user_id=user.id,
        workspace_id=workspaces[0].id,
        agents={key: agent.id for key, agent in agents.items()},
    )


@pytest.fixture
async def pg():
    engine = create_async_engine(settings.database_url, poolclass=NullPool)
    try:
        conn = await engine.connect()
    except Exception as exc:  # noqa: BLE001  任何连接错误都只用于决定跳过
        await engine.dispose()
        pytest.skip(f"PostgreSQL 不可达(AGENTOS_DATABASE_URL): {type(exc).__name__}")
    transaction = await conn.begin()
    db = AsyncSession(bind=conn, expire_on_commit=False, join_transaction_mode="create_savepoint")
    try:
        yield await _seed(db)
    finally:
        await db.close()
        await transaction.rollback()
        await conn.close()
        await engine.dispose()


async def _expect_integrity_error(db: AsyncSession, *records: object) -> None:
    """在 SAVEPOINT 里写入，断言违反约束；失败只回滚到保存点，外层事务继续可用。"""
    with pytest.raises(IntegrityError):
        async with db.begin_nested():
            db.add_all(list(records))
            await db.flush()


def _definition(env: SimpleNamespace, name: str, **fields: object) -> TeamDefinitionRecord:
    return TeamDefinitionRecord(
        workspace_id=env.workspace_id, name=name, created_by_user_id=env.user_id, **fields
    )


def _member(env: SimpleNamespace, definition_id: int, name: str, **fields: object):
    return TeamDefinitionMemberRecord(
        definition_id=definition_id,
        agent_id=env.agents["writer"],
        name=name,
        role="写手",
        **fields,
    )


# ---------- 部分唯一索引 ----------


async def test_definition_name_unique_only_among_active_rows(pg) -> None:
    db = pg.db
    db.add(_definition(pg, "周报小组"))
    await db.flush()

    await _expect_integrity_error(db, _definition(pg, "周报小组"))
    # 已软删的同名定义不占名字。
    db.add(_definition(pg, "周报小组", is_deleted=True, deleted_at=datetime.now(UTC)))
    await db.flush()


async def test_member_name_unique_only_among_active_rows(pg) -> None:
    db = pg.db
    definition = _definition(pg, "周报小组")
    db.add(definition)
    await db.flush()
    # 同一个 Agent 用不同成员名出现两次是允许的。
    db.add_all([_member(pg, definition.id, "writer"), _member(pg, definition.id, "editor")])
    await db.flush()

    await _expect_integrity_error(db, _member(pg, definition.id, "writer"))
    db.add(_member(pg, definition.id, "writer", is_deleted=True, deleted_at=datetime.now(UTC)))
    await db.flush()


# ---------- CHECK 约束 ----------


@pytest.mark.parametrize("name", ["lead", "*"])
async def test_member_name_cannot_be_reserved(pg, name: str) -> None:
    definition = _definition(pg, "周报小组")
    pg.db.add(definition)
    await pg.db.flush()

    await _expect_integrity_error(pg.db, _member(pg, definition.id, name))


async def test_team_session_cannot_bind_agent_and_team_member_has_one_source(pg) -> None:
    db = pg.db
    definition = _definition(pg, "周报小组")
    db.add(definition)
    await db.flush()
    owner = {"user_id": pg.user_id, "workspace_id": pg.workspace_id}

    await _expect_integrity_error(
        db,
        SessionRecord(
            title="冲突", agent_id=pg.agents["writer"], team_definition_id=definition.id, **owner
        ),
    )
    session = SessionRecord(title="Team 会话", team_definition_id=definition.id, **owner)
    db.add(session)
    await db.flush()
    team = TeamRecord(session_id=session.id, team_name="周报小组", creator_type="user")
    db.add(team)
    await db.flush()

    await _expect_integrity_error(
        db,
        TeamMemberRecord(
            session_id=session.id,
            team_id=team.id,
            name="mixed",
            role="写手",
            status="idle",
            agent_type="general-purpose",
            agent_id=pg.agents["writer"],
        ),
    )
    for name, source in (
        ("builtin", {"agent_type": "general-purpose"}),
        ("roster", {"agent_id": pg.agents["writer"]}),
    ):
        db.add(
            TeamMemberRecord(
                session_id=session.id,
                team_id=team.id,
                name=name,
                role="写手",
                status="idle",
                **source,
            )
        )
    await db.flush()


# ---------- 外键 ----------


async def _scalar(db: AsyncSession, stmt) -> object:
    return (await db.execute(stmt.execution_options(populate_existing=True))).scalar_one()


async def test_physical_deletes_set_null_and_member_agent_is_restricted(pg) -> None:
    db = pg.db
    definition = _definition(pg, "周报小组")
    db.add(definition)
    await db.flush()
    db.add(_member(pg, definition.id, "writer"))
    session = SessionRecord(
        title="Team 会话",
        team_definition_id=definition.id,
        user_id=pg.user_id,
        workspace_id=pg.workspace_id,
    )
    db.add(session)
    await db.flush()
    team = TeamRecord(session_id=session.id, team_name="周报小组", creator_type="user")
    db.add(team)
    await db.flush()
    member = TeamMemberRecord(
        session_id=session.id,
        team_id=team.id,
        name="reviewer",
        role="审稿",
        status="idle",
        agent_id=pg.agents["reviewer"],
    )
    db.add(member)
    await db.flush()

    # 定义成员引用的 Agent 不能被物理删除（与 workflow_agents 一致）。
    with pytest.raises(IntegrityError):
        async with db.begin_nested():
            await db.execute(delete(AgentRecord).where(AgentRecord.id == pg.agents["writer"]))

    await db.execute(delete(AgentRecord).where(AgentRecord.id == pg.agents["reviewer"]))
    await db.execute(delete(TeamDefinitionRecord).where(TeamDefinitionRecord.id == definition.id))

    assert (
        await _scalar(db, select(TeamMemberRecord.agent_id).where(TeamMemberRecord.id == member.id))
        is None
    )
    assert (
        await _scalar(
            db, select(SessionRecord.team_definition_id).where(SessionRecord.id == session.id)
        )
        is None
    )
    remaining = select(func.count(TeamDefinitionMemberRecord.id)).where(
        TeamDefinitionMemberRecord.definition_id == definition.id
    )
    assert await _scalar(db, remaining.execution_options(include_deleted=True)) == 0


# ---------- Service 经真实库 ----------


def _inputs(
    env: SimpleNamespace, *members: tuple[str, str, int]
) -> list[TeamDefinitionMemberInput]:
    return [
        TeamDefinitionMemberInput(
            agent_id=env.agents[key], name=name, role=f"{name}的角色", sort_order=order
        )
        for key, name, order in members
    ]


async def test_service_replaces_members_and_reuses_name_after_soft_delete(pg) -> None:
    service = TeamDefinitionService(pg.db)
    create = {"workspace_id": pg.workspace_id, "actor_user_id": pg.user_id, "description": None}

    record = await pg.db.run_sync(
        lambda sync_db: TeamDefinitionService(sync_db).create_definition(
            name="周报小组",
            is_enabled=True,
            members=_inputs(
                pg, ("writer", "writer", 1), ("writer", "editor", 0), ("reviewer", "reviewer", 1)
            ),
            **create,
        )
    )
    assert [(m.name, m.agent_id) for m in record.members] == [
        ("editor", pg.agents["writer"]),
        ("writer", pg.agents["writer"]),
        ("reviewer", pg.agents["reviewer"]),
    ]
    assert record.members[0].agent is not None

    with pytest.raises(AgentException) as exc_info:
        await pg.db.run_sync(
            lambda sync_db: TeamDefinitionService(sync_db).create_definition(
                name="周报小组",
                is_enabled=True,
                members=_inputs(pg, ("writer", "a", 0)),
                **create,
            )
        )
    assert exc_info.value.status_code == 409

    # 整体替换：旧成员全部软删，同名成员换角色重新插入，不撞部分唯一索引。
    updated = await pg.db.run_sync(
        lambda sync_db: TeamDefinitionService(sync_db).update_definition(
            pg.workspace_id,
            record.id,
            pg.user_id,
            {},
            members=_inputs(pg, ("reviewer", "writer", 0)),
        )
    )
    assert [(m.name, m.agent_id, m.role) for m in updated.members] == [
        ("writer", pg.agents["reviewer"], "writer的角色")
    ]
    all_rows = select(func.count(TeamDefinitionMemberRecord.id)).where(
        TeamDefinitionMemberRecord.definition_id == record.id
    )
    assert await _scalar(pg.db, all_rows.execution_options(include_deleted=True)) == 4

    await pg.db.run_sync(
        lambda sync_db: TeamDefinitionService(sync_db).delete_definition(
            pg.workspace_id,
            record.id,
            pg.user_id,
        )
    )
    again = await pg.db.run_sync(
        lambda sync_db: TeamDefinitionService(sync_db).create_definition(
            name="周报小组",
            is_enabled=False,
            members=_inputs(pg, ("writer", "writer", 0)),
            **create,
        )
    )
    assert again.id != record.id

    with pytest.raises(AgentException) as exc_info:
        await pg.db.run_sync(
            lambda sync_db: TeamDefinitionService(sync_db).require_launch_roster(
                again.id,
                pg.workspace_id,
            )
        )
    assert (exc_info.value.message, exc_info.value.status_code) == ("Team已停用", 409)


async def test_service_rejects_agent_from_other_workspace(pg) -> None:
    with pytest.raises(AgentException) as exc_info:
        await pg.db.run_sync(
            lambda sync_db: TeamDefinitionService(sync_db).create_definition(
                workspace_id=pg.workspace_id,
                actor_user_id=pg.user_id,
                name="跨工作区",
                description=None,
                is_enabled=True,
                members=_inputs(pg, ("writer", "writer", 0), ("outsider", "outsider", 0)),
            )
        )

    assert exc_info.value.status_code == 404
    assert exc_info.value.details == {"agent_ids": [pg.agents["outsider"]]}
