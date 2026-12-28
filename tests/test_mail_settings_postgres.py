"""在专用 PostgreSQL 测试库的独立 schema 验证邮件权限、租户隔离和并发初始化。"""

import asyncio
from argparse import Namespace
from io import StringIO
from pathlib import Path
from uuid import UUID, uuid7

import pytest
import sqlalchemy as sa
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.runtime.environment import EnvironmentContext
from alembic.script import ScriptDirectory
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker

from authorization.models import PermissionRecord, RolePermissionRecord, RoleRecord
from core.config import settings
from core.errors import AgentException
from database.engine import build_engine
from mail_service.models import MailSettingsRecord
from mail_service.repository import MailSettingsRepository
from mail_service.schemas import MailSettingsRequest
from mail_service.service import MailSettingsService
from user.models import UserRecord
from workspace.models import WorkspaceRecord


async def _migrate(
    db: AsyncConnection,
    schema: str,
    revision: str = "0028_workspace_mail_settings",
    *,
    upgrade: bool = True,
    target: UUID | None = None,
) -> None:
    # 迁移包含原生 SQL 和匿名代码块，离线渲染后整段重定向到本次测试的私有 schema。
    args = [f"mail_workspace_id={target}"] if target else []
    config = Config(cmd_opts=Namespace(x=args))
    config.set_main_option("script_location", str(Path(__file__).resolve().parents[1] / "alembic"))
    scripts = ScriptDirectory.from_config(config)
    script = scripts.get_revision(revision)
    assert script is not None
    output = StringIO()
    opts = {"as_sql": True, "output_buffer": output}
    migration = MigrationContext.configure(dialect_name="postgresql", opts=opts)
    with EnvironmentContext(config, scripts), Operations.context(migration):
        if upgrade:
            script.module.upgrade()
        else:
            script.module.downgrade()
    sql = output.getvalue().replace("organization.", schema + ".")
    sql = sql.replace("permission.", schema + ".")
    await db.exec_driver_sql(sql)


async def _add_workspace(conn: AsyncConnection, name: str) -> UUID:
    workspace_id = uuid7()
    workspace = {"id": workspace_id, "name": name, "slug": name, "display_name": name}
    await conn.execute(sa.insert(WorkspaceRecord), workspace)
    for code in ("admin", "custom"):
        role = {
            "workspace_id": workspace_id,
            "code": code,
            "name": code,
            "is_system": code == "admin",
            "description": code,
        }
        await conn.execute(sa.insert(RoleRecord), role)
    return workspace_id


async def _verify_migration(conn: AsyncConnection, schema: str) -> tuple[UUID, UUID]:
    for model in (WorkspaceRecord, UserRecord, PermissionRecord, RoleRecord, RolePermissionRecord):
        await conn.run_sync(model.__table__.create)
    owner = await _add_workspace(conn, "owner")
    await _migrate(conn, schema, "0027_mail_settings")
    await conn.exec_driver_sql(
        f"INSERT INTO {schema}.mail_settings "
        "(id, enabled, host, port, security, from_email, username, encrypted_password, "
        "timeout_seconds) "
        "VALUES (1, true, 'smtp.example.org', 587, 'starttls', 'user@example.org', 'user', "
        "'original-ciphertext', 10)"
    )
    await _migrate(conn, schema)
    assert await conn.scalar(sa.select(MailSettingsRecord.workspace_id)) == owner
    await _migrate(conn, schema, upgrade=False)
    assert await conn.scalar(sa.select(sa.func.count()).select_from(PermissionRecord)) == 0
    assert await conn.scalar(sa.text(f"SELECT id FROM {schema}.mail_settings")) == 1

    other = await _add_workspace(conn, "other")
    with pytest.raises(sa.exc.DBAPIError, match="明确指定"):
        async with conn.begin_nested():
            await _migrate(conn, schema)
    with pytest.raises(sa.exc.DBAPIError, match="不存在或已停用"):
        async with conn.begin_nested():
            await _migrate(conn, schema, target=uuid7())
    await _migrate(conn, schema, target=owner)
    assert await conn.scalar(sa.select(MailSettingsRecord.workspace_id)) == owner
    privilege = sa.select(PermissionRecord.delegable).where(PermissionRecord.code == "mail.manage")
    assert await conn.scalar(privilege) is False
    grants = sa.select(RoleRecord.code).join(
        RolePermissionRecord, RolePermissionRecord.role_id == RoleRecord.id,
    )
    assert list(await conn.scalars(grants)) == ["admin", "admin"]
    with pytest.raises(sa.exc.DBAPIError, match="不能安全回退"):
        async with conn.begin_nested():
            await _migrate(conn, schema, upgrade=False)
    return owner, other


async def _verify_initialization(
    sessions: async_sessionmaker[AsyncSession], owner: UUID, other: UUID,
) -> None:
    async with sessions() as db:
        repo = MailSettingsRepository(db, other)
        assert await repo.get() is None
        service = MailSettingsService(db, other)
        # 两个工作区使用同一服务器和账号时也不能借用原工作区的密码。
        payload = MailSettingsRequest(
            host="smtp.example.org", from_email="user@example.org", username="user",
        )
        with pytest.raises(AgentException, match="请输入 SMTP"):
            await service.save(payload)
        with pytest.raises(AgentException, match="尚未配置"):
            await service.outgoing()
        skipped = await repo.skip()
        assert skipped.workspace_id == other and not skipped.enabled
        assert skipped.host == skipped.from_email == ""
        assert skipped.username == skipped.encrypted_password == ""
        assert (skipped.port, skipped.security, skipped.timeout_seconds) == (587, "starttls", 10)
        saved = await repo.save(
            enabled=True,
            host="smtp.example.invalid",
            port=465,
            security="tls",
            from_email="sender@example.invalid",
            username="sender",
            encrypted_password="sample-ciphertext",
            timeout_seconds=120,
        )
        assert saved.enabled and saved.host == "smtp.example.invalid"
        assert saved.encrypted_password == "sample-ciphertext" and saved.timeout_seconds == 120
        assert (await repo.skip()).enabled
        assert await db.scalar(sa.select(sa.func.count()).select_from(MailSettingsRecord)) == 2
        await db.rollback()

    async def save() -> None:
        async with sessions.begin() as writer:
            await MailSettingsRepository(writer, other).save(
                enabled=True,
                host="mail.example.invalid",
                port=587,
                security="starttls",
                from_email="sender@example.invalid",
                username="",
                encrypted_password="",
                timeout_seconds=1,
            )

    async def skip() -> None:
        async with sessions.begin() as writer:
            await MailSettingsRepository(writer, other).skip()

    # 两个独立事务竞争写入同一工作区，先后次序不影响最终生效的配置。
    await asyncio.gather(save(), skip())
    async with sessions() as db:
        repo = MailSettingsRepository(db, other)
        current = await repo.get(for_update=True)
        assert current is not None and current.enabled
        # 写锁只覆盖目标工作区，其他工作区仍可以读写自己的配置。
        async with sessions() as reader:
            assert await MailSettingsRepository(reader, other).get() is not None
            unlocked = sa.select(MailSettingsRecord.workspace_id).with_for_update(skip_locked=True)
            assert list(await reader.scalars(unlocked)) == [owner]
        updated_at = current.updated_at
        again = await repo.skip()
        assert again.updated_at == updated_at and again.host == "mail.example.invalid"
        assert again.timeout_seconds == 1 and again.enabled
        invalid_values = (
            {"workspace_id": uuid7()},
            {"port": 65536},
            {"security": "plain"},
            {"timeout_seconds": 121},
        )
        update = sa.update(MailSettingsRecord).where(MailSettingsRecord.workspace_id == other)
        for invalid in invalid_values:
            with pytest.raises(sa.exc.IntegrityError):
                async with db.begin_nested():
                    await db.execute(update.values(invalid))
        again.is_deleted = True
        await db.flush()
        assert await repo.get() is None
        restored = await repo.skip()
        assert not restored.is_deleted and not restored.enabled and restored.host == ""
        original = await MailSettingsRepository(db, owner).get()
        assert original is not None and original.encrypted_password == "original-ciphertext"
        assert original.enabled and original.host == "smtp.example.org"


async def _run_postgres() -> None:
    if not settings.test_database_url:
        pytest.skip("未配置 AGENTOS_TEST_DATABASE_URL")
    test = make_url(settings.test_database_url)
    main = make_url(settings.database_url or "")
    assert test.get_backend_name() == "postgresql"
    assert (test.host, test.port, test.database) != (main.host, main.port, main.database)
    config = settings.model_copy(update={"database_url": settings.test_database_url})
    schema = f"test_mail_{uuid7().hex}"
    schemas = {"organization": schema, "permission": schema}
    engine = build_engine(config).execution_options(schema_translate_map=schemas)
    try:
        async with engine.begin() as conn:
            await conn.execute(sa.schema.CreateSchema(schema))
            owner, other = await _verify_migration(conn, schema)
        try:
            await _verify_initialization(async_sessionmaker(engine), owner, other)
        finally:
            async with engine.begin() as conn:
                await conn.execute(sa.schema.DropSchema(schema, cascade=True))
    finally:
        await engine.dispose()


def test_mail_settings_postgres() -> None:
    asyncio.run(_run_postgres())
