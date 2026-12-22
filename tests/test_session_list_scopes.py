import asyncio
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from core.config import settings
from database.engine import connect_args
from session.models import (
    APPLICATION_DEVELOPMENT_KIND,
    APPLICATION_RUNTIME_KIND,
    APPLICATION_TARGET_KIND,
    SessionContextRecord,
    SessionRecord,
)
from session.repository import SessionRepository


def test_postgresql_separates_ordinary_and_application_sessions() -> None:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")

    async def verify() -> None:
        engine = create_async_engine(url, connect_args=connect_args(settings))
        try:
            async with engine.connect() as connection, connection.begin():
                await connection.execute(
                    text(
                        "CREATE TEMP TABLE sessions (id uuid PRIMARY KEY, title text, "
                        "lifecycle text, model_name text, model_provider_id uuid, "
                        "thinking_effort text, system_prompt text, metadata jsonb, "
                        "last_active_at timestamptz DEFAULT now(), user_id uuid, "
                        "workspace_id uuid, agent_id uuid, workflow_id uuid, "
                        "team_definition_id uuid, visibility text, shared_with jsonb, "
                        "shared_with_departments jsonb, shared_with_groups jsonb, "
                        "created_at timestamptz DEFAULT now(), updated_at timestamptz DEFAULT now(), "
                        "is_deleted boolean, deleted_at timestamptz)"
                    )
                )
                await connection.execute(
                    text(
                        "CREATE TEMP TABLE session_contexts (id uuid PRIMARY KEY, session_id uuid, "
                        "kind text, target_kind text, target_id uuid, state jsonb, "
                        "state_version integer DEFAULT 1, revision integer DEFAULT 0, "
                        "status text, created_by uuid, created_at timestamptz DEFAULT now(), "
                        "updated_at timestamptz DEFAULT now(), is_deleted bool, deleted_at timestamptz)"
                    )
                )
                await connection.execute(
                    text(
                        "CREATE TEMP TABLE session_turns (session_id uuid, sequence bigint, "
                        "status text, end_reason text, is_deleted boolean)"
                    )
                )
                await connection.execution_options(schema_translate_map={"runtime": "pg_temp"})

                async with AsyncSession(bind=connection) as db:
                    await _verify_scope(db)
        finally:
            await engine.dispose()

    asyncio.run(verify())


async def _verify_scope(db: AsyncSession) -> None:
    user_id, other_user_id, workspace_id, other_workspace_id = (uuid4() for _ in range(4))
    draft_id, release_id, another_app_version_id = (uuid4() for _ in range(3))
    now = datetime.now(UTC)
    titles = (
        "当前普通会话",
        "已删除上下文",
        "其他领域上下文",
        "仅旧应用ID元数据",
        "元数据旧会话",
        "任意扩展元数据",
        "开发会话",
        "正式会话",
        "已切换应用",
        "其他人的私有会话",
        "跨工作区会话",
        "跨工作区开发会话",
        "同版本正式会话",
        "共享应用正式会话",
        "仅开发元数据",
        "已删除会话",
    )
    sessions = {
        title: SessionRecord(id=uuid4(), title=title, user_id=user_id, workspace_id=workspace_id)
        for title in titles
    }
    sessions["当前普通会话"].last_active_at = now + timedelta(minutes=1)
    sessions["当前普通会话"].lifecycle = "archived"
    sessions["仅旧应用ID元数据"].extra = {"app_id": str(uuid4())}
    sessions["元数据旧会话"].extra = {
        "application_version_id": str(release_id),
        "mode": "production",
    }
    sessions["任意扩展元数据"].extra = {"application_id": "not-an-application"}
    sessions["仅开发元数据"].extra = {
        "application_version_id": str(draft_id),
        "mode": "development",
    }
    sessions["其他人的私有会话"].user_id = other_user_id
    sessions["共享应用正式会话"].user_id = other_user_id
    sessions["共享应用正式会话"].shared_with = [str(user_id)]
    sessions["跨工作区会话"].workspace_id = other_workspace_id
    sessions["跨工作区开发会话"].workspace_id = other_workspace_id
    sessions["已删除会话"].is_deleted = True
    db.add_all(sessions.values())

    bindings = (
        ("已删除上下文", draft_id, APPLICATION_DEVELOPMENT_KIND, "active", True),
        ("其他领域上下文", draft_id, "ontology_exploration", "active", False),
        ("开发会话", draft_id, APPLICATION_DEVELOPMENT_KIND, "suspended", False),
        ("正式会话", release_id, APPLICATION_RUNTIME_KIND, "active", False),
        ("已切换应用", draft_id, APPLICATION_DEVELOPMENT_KIND, "suspended", False),
        (
            "已切换应用",
            another_app_version_id,
            APPLICATION_DEVELOPMENT_KIND,
            "active",
            False,
        ),
        ("其他人的私有会话", draft_id, APPLICATION_DEVELOPMENT_KIND, "active", False),
        ("跨工作区会话", release_id, APPLICATION_RUNTIME_KIND, "active", False),
        ("跨工作区开发会话", draft_id, APPLICATION_DEVELOPMENT_KIND, "active", False),
        ("同版本正式会话", draft_id, APPLICATION_RUNTIME_KIND, "active", False),
        (
            "共享应用正式会话",
            another_app_version_id,
            APPLICATION_RUNTIME_KIND,
            "active",
            False,
        ),
        ("已删除会话", draft_id, APPLICATION_DEVELOPMENT_KIND, "active", False),
    )
    for title, version_id, kind, status, is_deleted in bindings:
        target_kind = APPLICATION_TARGET_KIND
        if kind == "ontology_exploration":
            target_kind = "ontology_draft_version"
        db.add(
            SessionContextRecord(
                session_id=sessions[title].id,
                target_id=version_id,
                target_kind=target_kind,
                kind=kind,
                status=status,
                is_deleted=is_deleted,
            )
        )
    await db.flush()
    turn_sql = text("INSERT INTO pg_temp.session_turns VALUES (:id, 1, 'running', NULL, false)")
    await db.execute(turn_sql, {"id": sessions["正式会话"].id})

    repo = SessionRepository(db)
    ordinary = await repo.list_accessible(
        user_id, workspace_id, department_scope_ids=[], group_ids=[]
    )
    assert ordinary[0][0].title == "当前普通会话"
    assert {session.title for session, _, _ in ordinary} == {
        "当前普通会话",
        "已删除上下文",
        "其他领域上下文",
        "任意扩展元数据",
        "仅旧应用ID元数据",
    }

    version_ids = {draft_id, release_id}
    application = await repo.list_application_sessions(
        user_id,
        workspace_id,
        application_version_ids=version_ids,
        context_kind=None,
        department_scope_ids=[],
        group_ids=[],
    )
    assert {
        (session.title, status, target_id) for session, status, _, target_id, _ in application
    } == {
        ("正式会话", "running", release_id),
        ("开发会话", None, draft_id),
        ("元数据旧会话", None, release_id),
        ("同版本正式会话", None, draft_id),
        ("仅开发元数据", None, draft_id),
    }
    published = await repo.list_application_sessions(
        user_id,
        workspace_id,
        application_version_ids=version_ids,
        context_kind=APPLICATION_RUNTIME_KIND,
        department_scope_ids=[],
        group_ids=[],
    )
    assert {session.title for session, *_ in published} == {
        "正式会话",
        "元数据旧会话",
        "同版本正式会话",
    }

    grouped_versions = version_ids | {another_app_version_id}
    grouped = await repo.list_application_sessions(
        user_id,
        workspace_id,
        application_version_ids=grouped_versions,
        development_target_ids={draft_id},
        department_scope_ids=[],
        group_ids=[],
    )
    assert {(session.title, version_id, kind) for session, _, _, version_id, kind in grouped} == {
        ("开发会话", draft_id, APPLICATION_DEVELOPMENT_KIND),
        ("仅开发元数据", draft_id, APPLICATION_DEVELOPMENT_KIND),
        ("同版本正式会话", draft_id, APPLICATION_RUNTIME_KIND),
        ("正式会话", release_id, APPLICATION_RUNTIME_KIND),
        ("元数据旧会话", release_id, APPLICATION_RUNTIME_KIND),
        ("共享应用正式会话", another_app_version_id, APPLICATION_RUNTIME_KIND),
    }
    shared_only = await repo.list_application_sessions(
        user_id,
        workspace_id,
        application_version_ids=grouped_versions,
        development_target_ids=set(),
        department_scope_ids=[],
        group_ids=[],
    )
    assert {session.title for session, *_ in shared_only} == {
        "同版本正式会话",
        "正式会话",
        "元数据旧会话",
        "共享应用正式会话",
    }

    development_ids = await repo.list_application_development_session_ids(workspace_id, draft_id)
    assert set(development_ids) == {sessions["开发会话"].id, sessions["其他人的私有会话"].id}
