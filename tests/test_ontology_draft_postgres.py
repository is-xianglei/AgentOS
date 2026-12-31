"""在专用 PostgreSQL 库验证草稿重生成与推理期间的并发编辑。"""

import asyncio
from functools import partial
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid7

import pytest
import sqlalchemy as sa
from pydantic import BaseModel
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from authorization.service import AuthorizationService
from core.config import settings
from core.errors import AgentException
from database.engine import build_engine
from harness.app.ports import ModelClient, ModelResolver, ModelSettings, ResolvedModel
from harness.domain.context import Context
from model_service.service import ModelService
from ontology.exploration import EXPLORATION_KIND, TARGET_KIND, service
from ontology.exploration.canvas import normalize_canvas
from ontology.exploration.models import (
    OntologyExplorationDocumentRecord,
    OntologyExplorationDraftRecord,
    OntologyExplorationQuestionRecord,
)
from ontology.exploration.schemas import ExplorationState
from session.models import SessionContextRecord, SessionRecord
from session.service import ModelOptionsView
from workspace.service import WorkspaceService


def _leave_state() -> ExplorationState:
    canvas = {
        "actors": [{"name": "manager", "kind": "role"}],
        "objects": [
            {
                "name": "leave",
                "key_attribute": "id",
                "attributes": [
                    {"name": "id", "display_name": "单号", "type_hint": "string"},
                    {
                        "name": "status",
                        "display_name": "状态",
                        "type_hint": "enum",
                        "enum": ["pending", "approved"],
                    },
                ],
            }
        ],
        "behaviors": [
            {
                "name": "approve",
                "actor": "manager",
                "object": "leave",
                "from_state": "pending",
                "to_state": "approved",
                "outcome": "将 status 更新为 approved",
            }
        ],
        "scenarios": [
            {
                "name": "review",
                "goal": "完成请假审批",
                "objects": ["leave"],
                "actors": ["manager"],
                "behaviors": ["approve"],
                "expected_outcome": "请假单变为已通过",
            }
        ],
    }
    return ExplorationState(
        ontology_id=uuid7(),
        ontology_name="人事",
        version_id=uuid7(),
        version_number="0.1",
        canvas=normalize_canvas(canvas),
    )


async def _verify_generation(
    sessions: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    edit: str,
) -> None:
    state = _leave_state()
    workspace_id, user_id = uuid7(), uuid7()
    exploration = SessionContextRecord(
        session_id=uuid7(),
        kind=EXPLORATION_KIND,
        target_kind=TARGET_KIND,
        target_id=state.version_id,
        state=state.model_dump(mode="json"),
    )
    version = SimpleNamespace(
        id=state.version_id,
        snapshot={},
        lifecycle_status="editing",
        node_kind="draft",
        revision=1,
        snapshot_hash="sample",
    )
    monkeypatch.setattr(service, "_resolve_target", AsyncMock(return_value=version))
    monkeypatch.setattr(AuthorizationService, "require", AsyncMock())
    monkeypatch.setattr(WorkspaceService, "is_active_member", AsyncMock(return_value=True))
    saved_provider, panel_provider = uuid7(), uuid7()
    session = SessionRecord(
        id=exploration.session_id,
        workspace_id=workspace_id,
        user_id=user_id,
        model_provider_id=saved_provider,
        thinking_effort="high",
        extra={"model_provider_override": True},
    )
    async with sessions() as db:
        db.add(session)
        await db.flush()
        db.add(exploration)
        await db.flush()
        document = await service.generate_document(db, exploration, user_id)
        assert "生成时间：" in document.markdown
        await db.commit()
        edit_during_inference = False

        async def complete(context: Context[BaseModel], settings: ModelSettings) -> BaseModel:
            assert not db.in_transaction()
            if edit_during_inference and edit == "document":
                async with sessions.begin() as writer:
                    active = await writer.get(SessionContextRecord, exploration.id)
                    assert active is not None
                    new_doc = await service.generate_document(writer, active, user_id, "新版需求")
                    assert new_doc.version == document.version + 1
            elif edit_during_inference:
                # 独立事务提交真实画布变化，原会话仍缓存旧的上下文对象。
                updated = state.model_dump(mode="json")
                updated["canvas"]["scenarios"][0]["goal"] = "审批完成后通知申请人"
                updated["canvas"]["revision"] += 1
                updated["canvas_version"] += 1
                async with sessions.begin() as writer:
                    stmt = sa.update(SessionContextRecord).where(
                        SessionContextRecord.id == exploration.id,
                    )
                    stmt = stmt.values(state=updated, revision=SessionContextRecord.revision + 1)
                    edited = await writer.scalar(stmt.returning(SessionContextRecord.id))
                    assert edited == exploration.id
            action = {"behavior": "approve", "checks": [], "effects": [], "unresolved": None}
            plan = {"actions": [action], "functions": [], "sentinels": [], "warnings": []}
            return context.require_output_type().model_validate(plan)

        client = Mock(spec=ModelClient)
        client.complete_structured.side_effect = complete
        models = Mock(spec=ModelResolver)
        models.for_session.return_value = ResolvedModel.from_client(client, "test")
        generate = partial(
            service.generate_draft,
            db,
            exploration,
            user_id,
            document.id,
            workspace_id=workspace_id,
            models=models,
            before_inference=db.commit,
        )
        first = await generate()
        models.for_session.assert_awaited_once_with(db, ModelOptionsView.of(session), "agent")
        await db.commit()

        # 尚未发送消息就从面板切换模型时，只覆盖本次推理。
        provider = SimpleNamespace(provider_id=panel_provider, provider="openai", extra_config={})
        select_provider = AsyncMock(return_value=provider)
        monkeypatch.setattr(ModelService, "select_provider", select_provider)
        selection = {"model_provider_id": panel_provider, "thinking_effort": "fast"}
        second = await service.generate_session_draft(
            db, workspace_id, user_id, state.ontology_id, session.id, document.id,
            models=models, before_inference=db.commit, model_options=selection,
        )
        select_provider.assert_awaited_once_with(workspace_id, user_id, panel_provider, "agent")
        _, selected_options, scenario = models.for_session.await_args.args
        assert scenario == "agent"
        assert selected_options.model_provider_id == panel_provider
        assert selected_options.thinking_effort == "fast"
        models.resolve.assert_not_awaited()
        await db.commit()
        await db.refresh(session)
        assert session.model_provider_id == saved_provider and session.thinking_effort == "high"

        assert first.version == 1 and second.version == 2 and first.id != second.id
        for key in ("object_types", "actions"):
            assert first.snapshot[key][0]["id"] == second.snapshot[key][0]["id"]
        rules = first.snapshot["actions"][0]["rules"]
        assert [rule["type"] for rule in rules] == ["validation", "update_property"]
        assert rules[0]["config"]["condition"] == "object.status == 'pending'"
        assert rules[1]["config"]["value"] == "approved"
        assert [rule["id"] for rule in rules] == [
            rule["id"] for rule in second.snapshot["actions"][0]["rules"]
        ]

        stored = await db.get(OntologyExplorationDraftRecord, second.id)
        assert stored is not None
        selected = stored.compilation["selected"]
        attempt = stored.compilation["attempts"][selected]
        assert attempt["plan"]["actions"][0]["behavior"] == "approve"
        assert second.coverage["actions"] == {"total": 1, "passed": 1}
        assert second.coverage["paths"] == {"total": 1, "passed": 1, "gaps": []}
        assert stored.compilation["coverage"]["paths"] == second.coverage["paths"]
        assert stored.snapshot["actions"][0]["source"]["actor_name"] == "manager"
        assert second.coverage["compile_ready"] and not second.coverage["trial_verified"]
        await db.commit()
        edit_during_inference = True
        with pytest.raises(AgentException) as caught:
            await generate()
        models.for_session.assert_awaited_with(db, ModelOptionsView.of(session), "agent")
        assert caught.value.error_code == "exploration_draft_document_stale"
        assert client.complete_structured.await_count == 3
        # 在回滚前检查，避免由事务回滚掩盖错误的提前废弃或写入。
        draft = OntologyExplorationDraftRecord
        rows = sa.select(draft.id, draft.status, draft.snapshot).order_by(draft.version)
        assert (await db.execute(rows)).all() == [
            (first.id, "discarded", first.snapshot),
            (second.id, "pending", second.snapshot),
        ]


async def _run_postgres(monkeypatch: pytest.MonkeyPatch, edit: str) -> None:
    if not settings.test_database_url:
        pytest.skip("未配置 AGENTOS_TEST_DATABASE_URL")
    test = make_url(settings.test_database_url)
    main = make_url(settings.database_url or "")
    assert test.get_backend_name() == "postgresql"
    assert (test.host, test.port, test.database) != (main.host, main.port, main.database)
    config = settings.model_copy(update={"database_url": settings.test_database_url})
    schema = f"test_ontology_draft_{uuid7().hex}"
    schemas = {"runtime": schema, "ontology": schema}
    engine = build_engine(config).execution_options(schema_translate_map=schemas)
    models = (
        SessionRecord,
        SessionContextRecord,
        OntologyExplorationQuestionRecord,
        OntologyExplorationDocumentRecord,
        OntologyExplorationDraftRecord,
    )
    tables = [model.__table__ for model in models]
    try:
        async with engine.begin() as conn:
            await conn.execute(sa.schema.CreateSchema(schema))
            for table in tables:
                # 只保留本次测试所建表之间的外键，不创建无关的用户和会话表。
                keys = [fk for fk in table.foreign_key_constraints if fk.referred_table in tables]
                create = sa.schema.CreateTable(table, include_foreign_key_constraints=keys)
                await conn.execute(create)
        try:
            sessions = async_sessionmaker(engine, autoflush=False, expire_on_commit=False)
            await _verify_generation(sessions, monkeypatch, edit)
        finally:
            async with engine.begin() as conn:
                await conn.execute(sa.schema.DropSchema(schema, cascade=True))
    finally:
        await engine.dispose()


@pytest.mark.parametrize("edit", ["canvas", "document"])
def test_draft_regeneration_and_concurrent_edit(monkeypatch: pytest.MonkeyPatch, edit: str) -> None:
    asyncio.run(_run_postgres(monkeypatch, edit))


async def _verify_compilation_migration() -> None:
    from io import StringIO
    from pathlib import Path

    from alembic.config import Config
    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    from alembic.script import ScriptDirectory

    if not settings.test_database_url:
        pytest.skip("未配置 AGENTOS_TEST_DATABASE_URL")
    main, test = make_url(settings.database_url or ""), make_url(settings.test_database_url)
    assert (test.host, test.port, test.database) != (main.host, main.port, main.database)
    config = Config()
    config.set_main_option("script_location", str(Path(__file__).resolve().parents[1] / "alembic"))
    scripts = ScriptDirectory.from_config(config)
    migration = scripts.get_revision("0030_draft_compilation")
    assert migration is not None and migration.down_revision == "0029_workspace_memory_settings"
    schema = f"test_compilation_{uuid7().hex}"
    table = f"{schema}.ontology_exploration_drafts"
    engine_settings = settings.model_copy(update={"database_url": settings.test_database_url})
    engine = build_engine(engine_settings)
    try:
        async with engine.connect() as conn:
            # 本测试的建表、迁移和降级全部在同一个回滚事务中完成。
            await conn.execute(sa.schema.CreateSchema(schema))
            await conn.execute(sa.text(f"CREATE TABLE {table} (version integer)"))
            await conn.execute(sa.text(f"INSERT INTO {table} (version) VALUES (1)"))
            for step in (migration.module.upgrade, migration.module.downgrade):
                output = StringIO()
                opts = {"as_sql": True, "literal_binds": True, "output_buffer": output}
                ctx = MigrationContext.configure(dialect_name="postgresql", opts=opts)
                with Operations.context(ctx):
                    step()
                sql = output.getvalue().replace("ontology.", schema + ".")
                for statement in sql.split(";"):
                    if statement.strip():
                        await conn.execute(sa.text(statement))
                row = (await conn.execute(sa.text(f"SELECT * FROM {table}"))).one()
                if step == migration.module.upgrade:
                    assert tuple(row) == (1, {})
                else:
                    assert tuple(row) == (1,)
    finally:
        await engine.dispose()


def test_compilation_migration_preserves_historical_rows() -> None:
    asyncio.run(_verify_compilation_migration())
