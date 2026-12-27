"""在独立 PostgreSQL 测试 schema 验证名单切换的锁、回滚、软删除与通知隔离。"""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.schema import CreateIndex, CreateSchema, CreateTable, DropSchema

from core.config import settings
from core.errors import AgentException
from database.engine import connect_args
from sandbox.models import SandboxCommandRecord
from sandbox.service import SandboxService
from session.service import SessionService
from task.models import TaskRecord
from team.models import (
    TeamActivationRecord,
    TeamMemberMessageRecord,
    TeamMemberRecord,
    TeamMessageRecord,
    TeamRecord,
    TeamRequestRecord,
)
from team.service import TeamService
from team_definition.service import TeamLaunchRoster, TeamRosterMember


@asynccontextmanager
async def _database(*extra_models: type) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if settings.database_url and url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")

    schema = f"team_switch_{uuid4().hex[:20]}"
    engine = create_async_engine(url, connect_args=connect_args(settings, application_name=schema))
    sessions = async_sessionmaker(
        engine.execution_options(schema_translate_map={"runtime": schema}),
        autoflush=False,
        expire_on_commit=False,
    )
    models = (
        TeamRecord, TeamMemberRecord, TeamActivationRecord, TeamMessageRecord,
        TeamRequestRecord, TeamMemberMessageRecord, SandboxCommandRecord, TaskRecord,
        *extra_models,
    )
    try:
        async with sessions.begin() as db:
            await db.execute(CreateSchema(schema))
            for model in models:
                table = model.__table__
                await db.execute(CreateTable(table, include_foreign_key_constraints=[]))
                for index in table.indexes:
                    if index.unique:
                        await db.execute(CreateIndex(index))
        try:
            yield sessions
        finally:
            async with engine.begin() as connection:
                await connection.execute(DropSchema(schema, cascade=True))
    finally:
        await engine.dispose()


def _roster(name: str) -> TeamLaunchRoster:
    member = TeamRosterMember("同名", "协作", uuid4())
    return TeamLaunchRoster(uuid4(), name, (member,))


def _background_command(session_id: UUID) -> SandboxCommandRecord:
    return SandboxCommandRecord(
        session_id=session_id,
        sandbox_id=uuid4(),
        command="echo example",
        cwd="/tmp",
        run_as="agent",
        timeout_seconds=30,
        state="running",
        recipient="teammate:同名",
        background=True,
        watch_after=datetime.now(UTC),
    )


def test_switch_preserves_history_but_new_namesakes_cannot_claim_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    access = AsyncMock()
    monkeypatch.setattr(SessionService, "require_read_access", access)

    async def run() -> None:
        first, second = _roster("最初团队"), _roster("新团队")
        session_id, user_id, workspace_id = uuid4(), uuid4(), uuid4()
        async with _database() as sessions:
            async with sessions.begin() as db:
                teams = TeamService(db)
                await teams.replace_roster(session_id, first, str(user_id))
                team = await teams.repo.get_team(session_id)
                old, = await teams.list_roster(session_id)
                message = await teams.repo.add_message(
                    session_id,
                    sender="lead",
                    recipient=old.name,
                    content="原团队的未读消息",
                    message_type="message",
                )
                request = await teams.repo.create_request(
                    session_id,
                    kind="shutdown",
                    requester="lead",
                    target=old.name,
                    reason="先前的请求",
                )
                await teams.repo.add_member_messages(old, None, [("user", "原始历史")])
                activation = TeamActivationRecord(
                    session_id=session_id, member_id=old.id, status="completed"
                )
                task = TaskRecord(session_id=session_id, subject="保留任务", owner=old.name)
                command = _background_command(session_id)
                command.state = "exited"
                command.notice_state = "pending"
                command.stdout_tail = "原命令输出"
                command.finished_at = datetime.now(UTC)
                db.add_all([task, activation, command])

            async with sessions.begin() as db:
                teams = TeamService(db)
                await teams.replace_roster(session_id, second, str(user_id))
                changed = await teams.repo.get_team(session_id)
                assert changed.id == team.id and changed.team_name == second.name
                new, = await teams.list_roster(session_id)
                assert new.id != old.id and new.name == old.name
                assert new.agent_id == second.members[0].agent_id
                assert await teams.repo.get_member_by_id(old.id) is None
                assert await teams.repo.lock_request(session_id, request.id) is None
                assert await teams.repo.claim_unread(session_id, new.name) == []
                assert not await teams.repo.has_unread(session_id, new.name)
                assert await teams.repo.list_messages(session_id) == []
                assert not await teams.repo.has_member_messages(new.id)
                history = await teams.repo.list_member_message_bodies(old.id)
                assert history[0] == ("user", "原始历史")
                assert len(history) == 2 and "原命令输出" in history[1][1]
                sandbox = SandboxService(db)
                assert not await sandbox.has_pending_notice(session_id, command.recipient)

            async with sessions.begin() as db:
                teams = TeamService(db)
                messages = await teams.list_messages_for_user(session_id, user_id, workspace_id)
                access.assert_awaited_once_with(session_id, user_id, workspace_id)
                archived, = messages
                assert archived.id == message.id and archived.content == message.content
                assert archived.read_at is None and archived.is_deleted
                assert (await db.get(TaskRecord, task.id)).owner == old.name
                assert (await db.get(TeamActivationRecord, activation.id)).member_id == old.id
                assert (await db.get(SandboxCommandRecord, command.id)).notice_state == "consumed"
                await teams.replace_roster(session_id, None, str(user_id))
                assert await teams.repo.get_team(session_id) is None
                assert not await teams.list_roster(session_id)
                await teams.replace_roster(session_id, first, str(user_id))
                restored, = await teams.list_roster(session_id)
                assert restored.id not in (old.id, new.id)
                assert restored.agent_id == old.agent_id
                all_teams = select(TeamRecord.id).execution_options(include_deleted=True)
                assert list(await db.scalars(all_teams)) == [team.id]

    asyncio.run(run())


def test_switch_checks_member_locks_activations_and_pending_commands() -> None:
    async def run() -> None:
        first, second = _roster("初始名单"), _roster("新名单")
        session_id, creator_id = uuid4(), str(uuid4())
        async with _database() as sessions:
            async with sessions.begin() as db:
                await TeamService(db).replace_roster(session_id, first, creator_id)
            async with sessions.begin() as writer, sessions() as contender:
                repo = TeamService(writer).repo
                member = await repo.lock_member(session_id, "同名")
                with pytest.raises(AgentException) as busy:
                    await TeamService(contender).require_idle_for_switch(session_id)
                assert busy.value.status_code == 409 and busy.value.error_code == "team_busy"
                activation_id = await repo.insert_queued_activation(member)
            for status in ("queued", "running"):
                async with sessions.begin() as db:
                    activation = await db.get(TeamActivationRecord, activation_id)
                    activation.status = status
                async with sessions() as db:
                    with pytest.raises(AgentException) as busy:
                        await TeamService(db).replace_roster(session_id, second, creator_id)
                    assert busy.value.status_code == 409
            async with sessions.begin() as db:
                activation = await db.get(TeamActivationRecord, activation_id)
                activation.status = "completed"
                command = _background_command(session_id)
                db.add(command)
            async with sessions() as db:
                with pytest.raises(AgentException, match="后台命令") as busy:
                    await TeamService(db).replace_roster(session_id, second, creator_id)
                assert busy.value.status_code == 409
            async with sessions.begin() as db:
                completed = await db.get(SandboxCommandRecord, command.id)
                completed.state = "exited"
            async with sessions() as db:
                await TeamService(db).replace_roster(session_id, second, creator_id)
                await db.rollback()
            async with sessions() as db:
                original, = await TeamService(db).list_roster(session_id)
                assert original.id == member.id
                assert (await TeamService(db).repo.get_team(session_id)).team_name == first.name

    asyncio.run(run())
