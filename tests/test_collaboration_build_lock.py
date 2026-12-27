"""用两个 PostgreSQL 连接验证团队验收与草稿保存的事务边界。"""

import asyncio
from datetime import UTC, datetime
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import func, select, update
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.schema import CreateSchema, CreateTable, DropSchema

from application.context import APPLICATION_DEVELOPMENT_CONTEXT_KIND
from application.models import (
    ApplicationBuildRecord,
    ApplicationRecord,
    ApplicationRuntimeRecord,
    ApplicationTemplateReleaseRecord,
    ApplicationVersionOntologyBindingRecord,
    ApplicationVersionRecord,
    ApplicationWorkspaceRecord,
)
from application.repository import ApplicationRepository
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.config import settings
from database.engine import connect_args
from harness.domain.collaboration import Collaboration
from harness.domain.execution import ExecutionTarget
from runtime.collaboration_context import verify_collaboration_build
from session.models import SessionContextRecord, SessionRecord, SessionTurnRecord
from session.service import SessionService, SessionView, session_view
from workspace.service import WorkspaceService

TURN_ID, VERSION_ID, BUILD_ID = uuid4(), uuid4(), uuid4()


async def _seed(db: AsyncSession) -> SessionView:
    """建立真实开发上下文、活跃轮次和当前已成功的草稿构建。"""
    user_id, workspace_id = uuid4(), uuid4()
    session = SessionRecord(id=uuid4(), user_id=user_id, workspace_id=workspace_id)
    kind = APPLICATION_DEVELOPMENT_CONTEXT_KIND
    context = SessionContextRecord(
        id=uuid4(), session_id=session.id, kind=kind.key, target_kind=kind.target_kind,
        target_id=VERSION_ID, state={"expected_edit_sequence": 1},
    )
    turn = SessionTurnRecord(
        id=TURN_ID, session_id=session.id, user_id=user_id, workspace_id=workspace_id,
        context_id=context.id, started_message_id=uuid4(),
        execution_target=ExecutionTarget("team", uuid4()).to_dict(),
    )
    app = ApplicationRecord(
        id=uuid4(), workspace_id=workspace_id, developer_user_id=user_id, name="销售管理",
    )
    now = datetime.now(UTC)
    template = ApplicationTemplateReleaseRecord(
        id=uuid4(), template_name="页面", version_number="1.0.0", sandbox_template_id="test",
        image_digest="test", source_artifact_id=uuid4(), runtime_sdk_version="1",
        protected_files=["index.html"], published_at=now,
    )
    draft = ApplicationVersionRecord(
        id=VERSION_ID, application_id=app.id, template_release_id=template.id,
        source_artifact_id=uuid4(), edit_sequence=1,
    )
    build = ApplicationBuildRecord(
        id=BUILD_ID, application_id=app.id, application_version_id=VERSION_ID,
        template_release_id=template.id, source_artifact_id=draft.source_artifact_id,
        edit_sequence=1, input_hash="a" * 64, status="succeeded", output_artifact_id=uuid4(),
        started_at=now, finished_at=now,
    )
    runtime = ApplicationRuntimeRecord(
        application_version_id=VERSION_ID, latest_build_id=BUILD_ID,
        active_build_id=BUILD_ID, status="ready",
    )
    db.add_all([session, context, turn, app, template, draft, build, runtime])
    await db.flush()
    return session_view(session, "running")


async def _verify_before_edit(
    sessions: async_sessionmaker[AsyncSession], session: SessionView,
) -> None:
    state = Collaboration(
        team_name="开发组", phase="completed", note="完成验收", members=(),
        requires_changes=True, edit_sequence=1, build_id=BUILD_ID, build_status="succeeded",
    )
    async with sessions() as verifier, sessions.begin() as writer:
        assert await verify_collaboration_build(verifier, session, TURN_ID, 1, BUILD_ID)
        assert verifier.in_transaction()
        holder_pid = await verifier.scalar(select(func.pg_backend_pid()))
        writer_pid = await writer.scalar(select(func.pg_backend_pid()))
        assert holder_pid != writer_pid
        edit = (
            update(ApplicationVersionRecord)
            .where(ApplicationVersionRecord.id == VERSION_ID)
            .values(edit_sequence=2)
            .returning(ApplicationVersionRecord.edit_sequence)
        )
        # 直接更新草稿行，确保即使写者没有先锁应用，也无法越过验收到回执提交的窗口。
        async with asyncio.TaskGroup() as group:
            pending = group.create_task(writer.scalar(edit))
            blocked_by = select(func.pg_blocking_pids(writer_pid))
            while not pending.done():
                if holder_pid in await verifier.scalar(blocked_by):
                    break
            else:
                pytest.fail("草稿在验收提交前已被并发修改")
            await SessionService(verifier).save_collaboration(TURN_ID, state)
            assert holder_pid in await verifier.scalar(blocked_by)
            await verifier.commit()
        assert pending.result() == 2
        turn = await writer.get(SessionTurnRecord, TURN_ID)
        assert turn.collaboration == state.model_dump(mode="json")
        draft = await writer.get(ApplicationVersionRecord, VERSION_ID)
        next_id = uuid4()
        next_build = ApplicationBuildRecord(
            id=next_id, application_id=draft.application_id, application_version_id=VERSION_ID,
            template_release_id=draft.template_release_id,
            source_artifact_id=draft.source_artifact_id,
            edit_sequence=2, input_hash="b" * 64,
        )
        await ApplicationRepository(writer).enqueue_build(next_build)

    async with sessions() as check:
        # 旧回执、借用新序号的旧构建、最新但仍在排队的构建都不能通过。
        assert not await verify_collaboration_build(check, session, TURN_ID, 1, BUILD_ID)
        assert not await verify_collaboration_build(check, session, TURN_ID, 2, BUILD_ID)
        assert not await verify_collaboration_build(check, session, TURN_ID, 2, next_id)

    async with sessions.begin() as builder:
        completed = await builder.get(ApplicationBuildRecord, next_id)
        completed.status = "succeeded"
        completed.started_at = completed.finished_at = datetime.now(UTC)
        completed.output_artifact_id = uuid4()

    async with sessions() as check:
        assert not await verify_collaboration_build(check, session, TURN_ID, 1, next_id)
        assert await verify_collaboration_build(check, session, TURN_ID, 2, next_id)

    async with sessions.begin() as editor:
        workspace = ApplicationWorkspaceRecord(
            application_version_id=VERSION_ID, edit_sequence=2, owner_session_id=session.id,
        )
        editor.add(workspace)
    async with sessions() as check:
        assert not await verify_collaboration_build(check, session, TURN_ID, 2, next_id)


def test_collaboration_build_locks_draft_until_receipt_commits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")

    permission = AsyncMock()
    monkeypatch.setattr(AuthorizationService, "require", permission)
    monkeypatch.setattr(WorkspaceService, "is_active_member", AsyncMock(return_value=True))

    async def run() -> None:
        # 两个连接不能共享 pg_temp，仅为本次测试创建独占 schema。
        schema = f"build_lock_{uuid4().hex}"
        mapping = {"application": schema, "runtime": schema}
        args = connect_args(settings, application_name=schema)
        engine = create_async_engine(url, connect_args=args)
        sessions = async_sessionmaker(
            engine.execution_options(schema_translate_map=mapping), expire_on_commit=False,
        )
        models = (
            SessionRecord, SessionContextRecord, SessionTurnRecord, ApplicationRecord,
            ApplicationVersionRecord, ApplicationTemplateReleaseRecord,
            ApplicationVersionOntologyBindingRecord, ApplicationBuildRecord,
            ApplicationRuntimeRecord, ApplicationWorkspaceRecord,
        )
        try:
            async with sessions.begin() as setup:
                await setup.execute(CreateSchema(schema))
                for model in models:
                    table = model.__table__
                    await setup.execute(CreateTable(table, include_foreign_key_constraints=[]))
                session = await _seed(setup)
            try:
                await _verify_before_edit(sessions, session)
                permission.assert_awaited_with(
                    session.workspace_id, session.user_id, Permission.APPLICATION_READ,
                )
            finally:
                async with engine.begin() as connection:
                    await connection.execute(DropSchema(schema, cascade=True))
        finally:
            await engine.dispose()

    asyncio.run(run())
