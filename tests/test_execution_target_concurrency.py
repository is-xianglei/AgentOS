"""用两个 PostgreSQL 连接验证空开发会话首发与执行对象切换的竞争。"""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.schema import CreateIndex, CreateSchema, CreateTable, DropSchema

from authorization.service import AuthorizationService
from core.config import settings
from core.errors import AgentException
from database.engine import connect_args
from harness.domain.execution import ExecutionTarget
from interaction.service import InteractionService
from model_service.service import ModelService
from runtime.operations.admission import Admitted, MessageTarget, admit_message
from sandbox.models import SandboxCommandRecord
from session.models import (
    APPLICATION_DEVELOPMENT_KIND,
    APPLICATION_TARGET_KIND,
    SessionContextRecord,
    SessionInputRecord,
    SessionMessage,
    SessionRecord,
    SessionTurnRecord,
)
from session.repository import SessionRepository
from session.schemas import SessionSendMessageRequest
from session.service import SessionService
from team.models import TeamActivationRecord, TeamMemberRecord, TeamMessageRecord, TeamRecord
from team.service import TeamService
from team_definition.service import TeamDefinitionService, TeamLaunchRoster, TeamRosterMember
from workflow.service import WorkflowService
from workspace.service import WorkspaceService

SESSION_ID, USER_ID, WORKSPACE_ID, CONTEXT_ID = uuid4(), uuid4(), uuid4(), uuid4()
TEAM = ExecutionTarget("team", uuid4())
WORKFLOW = ExecutionTarget("workflow", uuid4())
ROSTER = TeamLaunchRoster(TEAM.id, "设计组", (TeamRosterMember("设计师", "设计", uuid4()),))


@asynccontextmanager
async def _database(
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")

    monkeypatch.setattr(WorkspaceService, "is_active_member", AsyncMock(return_value=True))
    monkeypatch.setattr(AuthorizationService, "require", AsyncMock())
    monkeypatch.setattr(ModelService, "select_provider", AsyncMock(return_value=None))
    monkeypatch.setattr(WorkflowService, "require_runnable", AsyncMock())
    launch_roster = AsyncMock(return_value=ROSTER)
    monkeypatch.setattr(TeamDefinitionService, "require_launch_roster", launch_roster)
    schema = f"target_race_{uuid4().hex[:20]}"
    engine = create_async_engine(url, connect_args=connect_args(settings, application_name=schema))
    sessions = async_sessionmaker(
        engine.execution_options(schema_translate_map={"runtime": schema}),
        autoflush=False,
        expire_on_commit=False,
    )
    models = (
        SessionRecord,
        SessionContextRecord,
        SessionMessage,
        SessionTurnRecord,
        SessionInputRecord,
        TeamRecord,
        TeamMemberRecord,
        TeamActivationRecord,
        TeamMessageRecord,
        SandboxCommandRecord,
    )
    try:
        async with sessions.begin() as db:
            await db.execute(CreateSchema(schema))
            created = set()
            for model in models:
                table = model.__table__
                # 保留输入、消息和轮次对会话行的外键锁，省略与其他领域的依赖。
                keys = [fk for fk in table.foreign_key_constraints if fk.referred_table in created]
                await db.execute(CreateTable(table, include_foreign_key_constraints=keys))
                created.add(table)
                for index in table.indexes:
                    if index.unique:
                        await db.execute(CreateIndex(index))
            db.add(SessionRecord(id=SESSION_ID, user_id=USER_ID, workspace_id=WORKSPACE_ID))
            await db.flush()
            context = SessionContextRecord(
                id=CONTEXT_ID,
                session_id=SESSION_ID,
                kind=APPLICATION_DEVELOPMENT_KIND,
                target_kind=APPLICATION_TARGET_KIND,
                target_id=uuid4(),
            )
            db.add(context)
        try:
            yield sessions
        finally:
            async with engine.begin() as connection:
                await connection.execute(DropSchema(schema, cascade=True))
    finally:
        await engine.dispose()


async def _post(db: AsyncSession, chosen: ExecutionTarget | None) -> Admitted:
    payload = SessionSendMessageRequest(
        session_id=SESSION_ID,
        content=f"执行 {chosen.type}" if chosen else "请继续开发",
        execution_target=chosen.to_dict() if chosen else None,
    )
    routing = await SessionService(db).resolve_message_routing(payload, USER_ID, WORKSPACE_ID)
    assert routing.default is None and routing.target == chosen
    assert routing.temporary == routing.mentioned == (chosen is not None)
    target = MessageTarget(
        session_id=SESSION_ID,
        user_id=USER_ID,
        workspace_id=WORKSPACE_ID,
        routing=routing,
        client_input_id=str(uuid4()),
    )
    admitted = await admit_message(db, target, payload.content, None)
    assert isinstance(admitted, Admitted)
    return admitted


@pytest.mark.parametrize("winner", [TEAM, WORKFLOW], ids=["team", "workflow"])
def test_concurrent_first_mentions_queue_separately_and_leave_default_unchanged(
    monkeypatch: pytest.MonkeyPatch, winner: ExecutionTarget,
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as sessions:
            monkeypatch.setattr(InteractionService, "end_turn_suspensions", AsyncMock())
            monkeypatch.setattr(TeamService, "interrupt_subagent_runs", AsyncMock())
            inserted = asyncio.Event()
            competing = asyncio.Event()
            insert_turn = SessionRepository.insert_queued_turn

            async def compete(
                repo: SessionRepository, *args: Any, **kwargs: Any,
            ) -> SessionTurnRecord:
                # 让指定连接先写活跃轮次索引，另一连接在它提交前也尝试创建首轮。
                if ExecutionTarget.from_dict(kwargs["execution_target"]) == winner:
                    turn = await insert_turn(repo, *args, **kwargs)
                    inserted.set()
                    await asyncio.wait_for(competing.wait(), timeout=10)
                    return turn
                await asyncio.wait_for(inserted.wait(), timeout=10)
                competing.set()
                return await insert_turn(repo, *args, **kwargs)

            monkeypatch.setattr(SessionRepository, "insert_queued_turn", compete)

            async def post(chosen: ExecutionTarget) -> Admitted:
                async with sessions.begin() as db:
                    return await _post(db, chosen)

            other = WORKFLOW if winner == TEAM else TEAM
            accepted, queued = await asyncio.gather(post(winner), post(other))
            assert accepted.input_id is None and queued.input_id is not None
            assert queued.turn_id == accepted.turn_id
            async with sessions() as db:
                session = await db.get(SessionRecord, SESSION_ID)
                assert session.agent_id is None and session.team_definition_id is None
                assert session.workflow_id is None
                turn = (await db.scalars(select(SessionTurnRecord))).one()
                consumed = select(SessionInputRecord).where(
                    SessionInputRecord.consumed_turn_id == turn.id
                )
                record = (await db.scalars(consumed)).one()
                pending = await db.get(SessionInputRecord, queued.input_id)
                assert pending.consumed_turn_id is None
                assert ExecutionTarget.from_dict(pending.execution_target) == other
                message = (await db.scalars(select(SessionMessage))).one()
                assert turn.id == accepted.turn_id == record.consumed_turn_id
                assert record.execution_target == turn.execution_target
                assert ExecutionTarget.from_dict(turn.execution_target) == winner
                assert message.content == record.content == f"执行 {winner.type}"
                assert session.title == message.content
                service = SessionService(db)
                first = await service.start_queued_turn(turn.id)
                body = [{"kind": "text", "text": "已处理"}]
                reply = await service.add_message(SESSION_ID, "assistant", body, turn_id=turn.id)
                wake, = await service.complete_turn(SESSION_ID, turn.id, reply.id)
                second = await service.start_queued_turn(wake.run_id)
                await db.refresh(pending)
                assert pending.consumed_turn_id == second.turn_id != first.turn_id
                assert (await service.started_message(second.turn_id)).text == f"执行 {other.type}"
                for launch, target in ((first, winner), (second, other)):
                    assert launch.context_id == CONTEXT_ID
                    view = (await service.turn_start(SESSION_ID, launch.turn_id)).session
                    assert view.temporary
                    if target == TEAM:
                        assert launch.workflow_id is None and launch.delegated_team == ROSTER
                    else:
                        assert launch.workflow_id == WORKFLOW.id and launch.delegated_team is None
                assert not await TeamService(db).list_roster(SESSION_ID)

    asyncio.run(run())


def test_patch_after_input_insert_rejects_stale_implicit_post(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as sessions:
            add_input = SessionRepository.add_input

            async def switch_after_insert(
                repo: SessionRepository, *args: Any, **kwargs: Any,
            ) -> SessionInputRecord:
                # 发言已通过初检并持有会话外键锁。另一个连接此时仍能提交默认对象修改。
                received = await add_input(repo, *args, **kwargs)
                async with sessions.begin() as writer:
                    changes = {"default_execution_target": WORKFLOW.to_dict()}
                    await SessionService(writer).update_options(
                        SESSION_ID, USER_ID, WORKSPACE_ID, changes
                    )
                return received

            monkeypatch.setattr(SessionRepository, "add_input", switch_after_insert)
            with pytest.raises(AgentException) as conflict:
                async with sessions.begin() as posting:
                    await _post(posting, None)
            assert conflict.value.status_code == 409
            async with sessions() as db:
                session = await db.get(SessionRecord, SESSION_ID)
                assert session.workflow_id == WORKFLOW.id
                for model in (SessionMessage, SessionInputRecord, SessionTurnRecord):
                    assert await db.scalar(select(model.id)) is None

    asyncio.run(run())


def test_post_before_patch_lock_keeps_original_executor(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as sessions:
            lock_session = SessionRepository.get_for_update
            async with sessions() as writer:
                async def post_before_lock(
                    repo: SessionRepository, session_id: UUID,
                ) -> SessionRecord | None:
                    # PATCH 已读旧会话，等它真正取行锁前让普通发言抢先建立回合。
                    if repo.db is writer:
                        async with sessions.begin() as posting:
                            await _post(posting, None)
                    return await lock_session(repo, session_id)

                monkeypatch.setattr(SessionRepository, "get_for_update", post_before_lock)
                changes = {"default_execution_target": WORKFLOW.to_dict()}
                with pytest.raises(AgentException) as conflict:
                    await SessionService(writer).update_options(
                        SESSION_ID, USER_ID, WORKSPACE_ID, changes
                    )
                assert conflict.value.status_code == 409
            async with sessions() as db:
                session = await db.get(SessionRecord, SESSION_ID)
                assert session.workflow_id is None
                turn = (await db.scalars(select(SessionTurnRecord))).one()
                assert turn.execution_target is None
                launch = await SessionService(db).start_queued_turn(turn.id)
                assert launch.workflow_id is None and launch.context_id == CONTEXT_ID

    asyncio.run(run())
