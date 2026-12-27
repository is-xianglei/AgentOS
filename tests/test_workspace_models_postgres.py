"""在专用 PostgreSQL 测试库的临时 schema 内验证模型管理与迁移，结束后整笔回滚。"""

import asyncio
from io import StringIO
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
import sqlalchemy as sa
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from cryptography.fernet import Fernet
from pydantic import SecretStr
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

from agent.models import AgentRecord
from authorization.models import PermissionRecord, RolePermissionRecord, RoleRecord
from core.config import settings
from core.errors import AgentException
from database.engine import build_engine
from model_service import actions
from model_service.models import ModelProviderRecord, ModelRoleRecord
from model_service.schemas import ModelBatchRequest, ModelProviderUpdate, ModelTestResponse
from model_service.service import ModelService, select_model_endpoint
from user.models import UserRecord
from workspace.models import WorkspaceRecord


async def _migrate(conn: AsyncConnection, schema: str, *, upgrade: bool) -> None:
    # Alembic 中的原生 SQL 不参与 schema_translate_map，离线生成后定向到本测试的空 schema。
    config = Config()
    config.set_main_option("script_location", str(Path(__file__).resolve().parents[1] / "alembic"))
    scripts = ScriptDirectory.from_config(config)
    output = StringIO()
    opts = {"as_sql": True, "output_buffer": output}
    revisions = ["0024_admin_model_management", "0025_agent_model_provider"]
    with Operations.context(MigrationContext.configure(dialect_name="postgresql", opts=opts)):
        for revision in revisions if upgrade else reversed(revisions):
            module = scripts.get_revision(revision).module
            if upgrade:
                module.upgrade()
            else:
                module.downgrade()
    sql = output.getvalue().replace("permission.", schema + ".").replace("agent.", schema + ".")
    for statement in sql.split(";"):
        if statement.strip():
            assert schema + "." in statement
            await conn.exec_driver_sql(statement)


async def _exercise(db: AsyncSession, monkeypatch: pytest.MonkeyPatch) -> None:
    workspace, other, user = uuid7(), uuid7(), uuid7()
    db.add(WorkspaceRecord(id=workspace, name="demo", slug="demo", display_name="示例"))
    db.add(UserRecord(id=user, email="example@example.invalid", username="demo", password="unused"))
    await db.flush()
    extra = {
        "supports_reasoning_effort": True,
        "reasoning_effort_levels": [{"key": "high", "value": "high"}],
        "default_reasoning_effort": "high",
    }
    rows = [
        {"model_name": "alpha", "display_name": "甲", "extra_config": extra},
        {"model_name": "beta", "display_name": "乙"},
    ]
    payload = ModelBatchRequest(
        provider="openai", base_url="https://example.invalid/v1", api_key=SecretStr("test"),
        models=rows,
    )
    check = ModelTestResponse(success=True, latency_ms=1)
    ping = AsyncMock(return_value=check)
    monkeypatch.setattr(actions, "ping", ping)
    first, second = await actions.batch_create_providers(db, workspace, payload)
    assert first.api_key == "********" and second.api_key == "********"
    assert ping.await_count == 2
    stored = await db.get(ModelProviderRecord, first.provider_id)
    assert stored.api_key.startswith("fernet:v1:") and stored.extra_config == extra
    service = ModelService(db)
    assert not await service.list_providers(other)
    with pytest.raises(AgentException, match="当前工作区"):
        await service.require_assignable(other, first.provider_id)
    await service.assign_role(workspace, "agent", second.provider_id)
    await service.assign_role(workspace, "workflow", first.provider_id)
    capabilities = await service.capabilities(workspace, user)
    assert capabilities["main_provider_id"] == second.provider_id
    assert capabilities["workflow_provider_id"] == first.provider_id
    assert all("api_key" not in row and "base_url" not in row for row in capabilities["models"])
    endpoint = await select_model_endpoint(db, workspace, user, None, "workflow")
    assert endpoint is not None and endpoint.api_key == "test"
    with pytest.raises(AgentException, match="角色"):
        await service.delete_provider(workspace, first.provider_id)
    await service.assign_role(workspace, "workflow", None)
    patch = ModelProviderUpdate(display_name="甲改")
    await actions.save_provider(db, workspace, patch, first.provider_id)
    assert ping.await_count == 2
    patch = ModelProviderUpdate(base_url="https://new.invalid/v1")
    with pytest.raises(AgentException, match="重新填写密钥"):
        await actions.save_provider(db, workspace, patch, first.provider_id)
    agent = AgentRecord(
        workspace_id=workspace, name="示例", system_prompt="test", created_by_user_id=user,
        model_provider_id=first.provider_id,
    )
    db.add(agent)
    await db.flush()
    with pytest.raises(AgentException, match="Agent"):
        await service.delete_provider(workspace, first.provider_id)
    agent.model_provider_id = None
    await db.flush()
    await actions.save_provider(db, workspace, ModelProviderUpdate(is_active=False), first.provider_id)
    assert len((await service.capabilities(workspace, user))["models"]) == 1
    await service.delete_provider(workspace, first.provider_id)
    assert len(await service.list_providers(workspace)) == 1


async def _run(monkeypatch: pytest.MonkeyPatch) -> None:
    if not settings.test_database_url:
        pytest.skip("未配置 AGENTOS_TEST_DATABASE_URL")
    test = make_url(settings.test_database_url)
    main = make_url(settings.database_url or "")
    assert test.get_backend_name() == "postgresql"
    assert (test.host, test.port, test.database) != (main.host, main.port, main.database)
    monkeypatch.setattr(settings, "model_encryption_key", SecretStr(Fernet.generate_key().decode()))
    config = settings.model_copy(update={"database_url": settings.test_database_url})
    engine = build_engine(config)
    schema = "test_models_" + uuid7().hex
    schemas = {"organization": schema, "agent": schema, "permission": schema}
    try:
        async with engine.connect() as conn:
            await conn.execute(sa.schema.CreateSchema(schema))
            await conn.execution_options(schema_translate_map=schemas)
            tables = (
                WorkspaceRecord, UserRecord, ModelProviderRecord, ModelRoleRecord, AgentRecord,
                PermissionRecord, RoleRecord, RolePermissionRecord,
            )
            for record in tables:
                await conn.run_sync(record.__table__.create)
            await conn.exec_driver_sql(f"ALTER TABLE {schema}.agents DROP COLUMN model_provider_id")
            # 检查已有自定义角色授权被撤销，同时系统管理员原有授权仍有效。
            async with AsyncSession(conn, join_transaction_mode="create_savepoint") as db:
                privilege = PermissionRecord(
                    code="model.manage", name="管理模型", category="模型", delegable=True,
                )
                workspace = WorkspaceRecord(name="access", slug="access", display_name="授权")
                db.add_all([workspace, privilege])
                await db.flush()
                for system in (True, False):
                    code = "admin" if system else "custom"
                    role = RoleRecord(
                        workspace_id=workspace.id, code=code, name=code, is_system=system,
                        description=code,
                    )
                    db.add(role)
                    await db.flush()
                    db.add(RolePermissionRecord(role_id=role.id, permission_id=privilege.id))
                await db.commit()
            await _migrate(conn, schema, upgrade=True)
            async with AsyncSession(conn, join_transaction_mode="create_savepoint") as db:
                assert not await db.scalar(sa.select(PermissionRecord.delegable))
                grants = sa.select(RoleRecord.code).join(
                    RolePermissionRecord, RolePermissionRecord.role_id == RoleRecord.id,
                )
                assert list(await db.scalars(grants)) == ["admin"]
            async with AsyncSession(conn, join_transaction_mode="create_savepoint") as db:
                await _exercise(db, monkeypatch)
                await db.commit()
            await _migrate(conn, schema, upgrade=False)
            await conn.rollback()
    finally:
        await engine.dispose()


def test_workspace_model_postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    asyncio.run(_run(monkeypatch))
