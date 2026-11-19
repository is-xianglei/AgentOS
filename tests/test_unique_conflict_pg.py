"""用户操作能撞上的唯一索引：写脚本按约束名转成 409 中文错误的真实 PostgreSQL 回归。

- 顺序冲突：已提交的行（含已软删除、仍占着非部分索引的行）占着 → 写脚本抛 409，事务回滚不留半截数据；
- 并发冲突：两个连接各跑一次同一写脚本——先到者插入未提交，后到者的前置检查查不到它，插入在唯一索引上等待，
  先到者提交后后到者撞索引得 409；
- Workflow 名单里重复的 Agent 是请求校验失败，422。
其他完整性错误不转换见 tests/test_register_conflict.py；注册与建团队工作区的 HTTP 状态码见 tests/test_http_uow_pg.py。
数据真实提交，结束时物理删除（本用例建出的工作区与用户都带同一后缀）。
"""

import asyncio
import uuid
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import pytest
from sqlalchemy import delete, func, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

import database.engine  # noqa: F401  副作用注册全部映射与全局软删过滤
from core.errors import AgentException
from group import service as group_scripts
from group.models import GroupMemberRecord, GroupRecord
from group.schemas import GroupCreateRequest
from harness.app.uow_port import DetachedUnitOfWork
from harness.bootstrap import detached_unit_of_work
from harness.domain.mcp_oauth import McpOAuthClient
from mcp_server import service as mcp_scripts
from mcp_server.models import McpOAuthClientRecord, McpServerRecord
from model_service import service as model_scripts
from model_service.models import ModelProviderRecord, ModelRoleRecord
from tests.fixtures.pg_engine import pg_engine
from user import service as user_scripts
from user.models import UserRecord
from user.schemas import UserCreateRequest
from workspace import service as workspace_scripts
from workspace.models import WorkspaceMemberRecord, WorkspaceRecord
from workspace.schemas import WorkspaceCreateRequest

pytestmark = pytest.mark.anyio

# 等后到者进入锁等待的上限；超时说明它没有被先到者未提交的行挡住。
LOCK_WAIT_SECONDS = 5.0
# 测试专用假密码，不对应任何真实账号。
FAKE_PASSWORD = "fake-password-123"


@dataclass
class Pg:
    """一次用例的环境：测试引擎、经真实网关的写入口，工作区 owner、已加入的成员与一个还不在工作区里的用户。"""

    engine: AsyncEngine
    sessions: async_sessionmaker[AsyncSession]
    uow: DetachedUnitOfWork
    app_name: str
    suffix: str
    workspace_id: int
    owner_id: int
    member_id: int
    outsider_email: str

    def name(self, label: str) -> str:
        return f"uq-{label}-{self.suffix}"


@pytest.fixture
async def pg() -> AsyncIterator[Pg]:
    app_name = f"agentos-unique-test-{uuid.uuid4().hex[:8]}"
    engine = pg_engine(application_name=app_name)
    sessions = async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
    suffix = uuid.uuid4().hex[:10]
    try:
        async with sessions() as db:
            users = {
                label: UserRecord(
                    email=f"uq-{label}-{suffix}@example.com",
                    username=f"uq-{label}-{suffix}",
                    password="x",
                )
                for label in ("owner", "member", "outsider")
            }
            workspace = WorkspaceRecord(
                name=f"uq-ws-{suffix}", slug=f"uq-ws-{suffix}", display_name="唯一约束测试"
            )
            db.add_all([*users.values(), workspace])
            await db.flush()
            joined_at = datetime.now(UTC)
            db.add_all(
                [
                    WorkspaceMemberRecord(
                        workspace_id=workspace.id,
                        user_id=users[label].id,
                        role=role,
                        joined_at=joined_at,
                    )
                    for label, role in (("owner", "owner"), ("member", "member"))
                ]
            )
            await db.commit()
    except Exception as exc:  # noqa: BLE001  任何连接错误都只用于决定跳过
        await engine.dispose()
        pytest.skip(f"PostgreSQL 不可达(AGENTOS_DATABASE_URL): {type(exc).__name__}")
    try:
        yield Pg(
            engine=engine,
            sessions=sessions,
            uow=detached_unit_of_work(sessions),
            app_name=app_name,
            suffix=suffix,
            workspace_id=workspace.id,
            owner_id=users["owner"].id,
            member_id=users["member"].id,
            outsider_email=users["outsider"].email,
        )
    finally:
        # 删工作区级联删掉成员、群组、模型配置与 MCP server，之后才能删用户（群组按 RESTRICT 引用 owner）。
        async with engine.begin() as conn:
            await conn.execute(delete(WorkspaceRecord).where(WorkspaceRecord.name.contains(suffix)))
            await conn.execute(delete(UserRecord).where(UserRecord.username.contains(suffix)))
        await engine.dispose()


async def _wait_until_blocked(pg: Pg) -> None:
    """轮询 pg_stat_activity，直到本测试有一条连接在等锁（后到者的插入在唯一索引上等先到者的事务）。"""
    sql = text(
        "SELECT count(*) FROM pg_stat_activity "
        "WHERE application_name = :app AND wait_event_type = 'Lock'"
    )
    loop = asyncio.get_running_loop()
    deadline = loop.time() + LOCK_WAIT_SECONDS
    async with pg.engine.connect() as probe:
        while loop.time() < deadline:
            if await probe.scalar(sql, {"app": pg.app_name}):
                return
            await asyncio.sleep(0.02)
    raise AssertionError("后到者没有在唯一索引上等待先到者")


async def _race(
    pg: Pg,
    script: Callable[..., Any],
    first: tuple[Any, ...],
    later: tuple[Any, ...],
) -> AgentException:
    """两个连接各跑一次写脚本：先到者在自己的事务里跑完但不提交，后到者经网关执行、在唯一索引上等待；
    先到者提交后，返回后到者的业务错误。"""
    async with pg.sessions() as db:
        await db.run_sync(lambda sync_db: script(sync_db, *first))
        waiting = asyncio.create_task(pg.uow.write(script, *later))
        try:
            await _wait_until_blocked(pg)
        finally:
            await db.commit()
    with pytest.raises(AgentException) as caught:
        await waiting
    return caught.value


async def _fails(pg: Pg, script: Callable[..., Any], *args: Any) -> AgentException:
    with pytest.raises(AgentException) as caught:
        await pg.uow.write(script, *args)
    return caught.value


def _error(error: AgentException) -> tuple[int, str, dict[str, Any]]:
    return error.status_code, error.message, error.details


async def _count(pg: Pg, model: Any, *where: Any, deleted: bool = False) -> int:
    stmt = select(func.count()).select_from(model).where(*where)
    if not deleted:
        stmt = stmt.where(model.is_deleted.is_(False))
    async with pg.engine.connect() as conn:
        return (await conn.execute(stmt)).scalar_one()


# ---------- 用户：管理员建用户 ----------


def _user(pg: Pg, label: str, email_label: str | None = None) -> UserCreateRequest:
    return UserCreateRequest(
        username=pg.name(label),
        email=f"{pg.name(email_label or label)}@example.com",
        password=FAKE_PASSWORD,
    )


async def test_admin_create_user_concurrent_same_username_is_409(pg: Pg) -> None:
    error = await _race(
        pg, user_scripts.create_user, (_user(pg, "dup", "dup-a"),), (_user(pg, "dup", "dup-b"),)
    )

    assert _error(error) == (409, "用户名已被占用，请换一个用户名", {"username": pg.name("dup")})
    assert await _count(pg, UserRecord, UserRecord.username == pg.name("dup")) == 1


async def test_admin_create_user_email_held_by_deleted_user_is_409(pg: Pg) -> None:
    """已软删除的用户仍占着邮箱索引：按软删除过滤的前置查询查不到它，以前落成 500。"""
    await pg.uow.write(user_scripts.create_user, _user(pg, "gone"))
    async with pg.engine.begin() as conn:
        await conn.execute(
            update(UserRecord).where(UserRecord.username == pg.name("gone")).values(is_deleted=True)
        )

    error = await _fails(pg, user_scripts.create_user, _user(pg, "again", "gone"))

    email = f"{pg.name('gone')}@example.com"
    assert _error(error) == (409, "邮箱已被注册，请换一个邮箱", {"email": email})
    assert await _count(pg, UserRecord, UserRecord.username == pg.name("again")) == 0


# ---------- 工作区：建团队工作区、邀请成员 ----------


def _workspace(pg: Pg, name: str, slug: str) -> WorkspaceCreateRequest:
    return WorkspaceCreateRequest(name=pg.name(name), slug=pg.name(slug), display_name="团队")


async def test_create_workspace_concurrent_same_name_is_409(pg: Pg) -> None:
    error = await _race(
        pg,
        workspace_scripts.create_workspace,
        (pg.owner_id, _workspace(pg, "team", "team-a")),
        (pg.member_id, _workspace(pg, "team", "team-b")),
    )

    assert _error(error) == (409, "工作区名称已被占用，请换一个名称", {"name": pg.name("team")})
    # 后到者的工作区与 owner 成员随事务回滚。
    assert await _count(pg, WorkspaceRecord, WorkspaceRecord.slug == pg.name("team-b")) == 0
    assert (
        await _count(
            pg,
            WorkspaceMemberRecord,
            WorkspaceMemberRecord.user_id == pg.member_id,
            WorkspaceMemberRecord.role == "owner",
        )
        == 0
    )


async def test_create_workspace_slug_held_by_deleted_workspace_is_409(pg: Pg) -> None:
    await pg.uow.write(
        workspace_scripts.create_workspace, pg.owner_id, _workspace(pg, "old", "taken")
    )
    async with pg.engine.begin() as conn:
        await conn.execute(
            update(WorkspaceRecord)
            .where(WorkspaceRecord.slug == pg.name("taken"))
            .values(is_deleted=True)
        )

    error = await _fails(
        pg, workspace_scripts.create_workspace, pg.owner_id, _workspace(pg, "new", "taken")
    )

    assert _error(error) == (409, "工作区标识已被占用，请换一个标识", {"slug": pg.name("taken")})
    assert await _count(pg, WorkspaceRecord, WorkspaceRecord.name == pg.name("new")) == 0


async def test_invite_workspace_member_twice_is_409(pg: Pg) -> None:
    args = (pg.workspace_id, pg.owner_id, pg.outsider_email, "member")
    expected = (409, "用户已经有工作区成员或邀请记录", {"email": pg.outsider_email})

    raced = await _race(pg, workspace_scripts.invite_member, args, args)
    again = await _fails(pg, workspace_scripts.invite_member, *args)

    assert _error(raced) == expected
    assert _error(again) == expected
    assert (
        await _count(
            pg, WorkspaceMemberRecord, WorkspaceMemberRecord.workspace_id == pg.workspace_id
        )
        == 3
    )


# ---------- 群组：标识、成员 ----------


def _group(pg: Pg, slug: str, **overrides: Any) -> dict[str, Any]:
    return GroupCreateRequest(name="小组", slug=pg.name(slug), **overrides).model_dump()


async def _create_group(pg: Pg, slug: str, **overrides: Any) -> int:
    group = await pg.uow.write(
        group_scripts.create_group, pg.workspace_id, pg.owner_id, _group(pg, slug, **overrides)
    )
    return group.id


async def test_create_group_concurrent_same_slug_is_409(pg: Pg) -> None:
    args = (pg.workspace_id, pg.owner_id, _group(pg, "squad"))

    error = await _race(pg, group_scripts.create_group, args, args)

    assert _error(error) == (409, "群组标识已被占用，请换一个标识", {"slug": pg.name("squad")})
    assert await _count(pg, GroupRecord, GroupRecord.slug == pg.name("squad")) == 1


async def test_update_group_to_taken_slug_is_409(pg: Pg) -> None:
    await _create_group(pg, "alpha")
    beta = await _create_group(pg, "beta")

    error = await _fails(
        pg,
        group_scripts.update_group,
        pg.workspace_id,
        beta,
        pg.owner_id,
        {"slug": pg.name("alpha")},
    )

    assert _error(error) == (409, "群组标识已被占用，请换一个标识", {"slug": pg.name("alpha")})
    assert await _count(pg, GroupRecord, GroupRecord.slug == pg.name("beta")) == 1


async def test_invite_group_member_concurrently_is_409(pg: Pg) -> None:
    group_id = await _create_group(pg, "invite")
    args = (pg.workspace_id, group_id, pg.owner_id, pg.member_id, "member")
    expected = (409, "用户已经有群组成员或申请记录", {"user_id": pg.member_id})

    raced = await _race(pg, group_scripts.invite_member, args, args)
    again = await _fails(pg, group_scripts.invite_member, *args)

    assert (_error(raced), _error(again)) == (expected, expected)
    assert await _count(pg, GroupMemberRecord, GroupMemberRecord.group_id == group_id) == 2


async def test_join_group_concurrently_is_409(pg: Pg) -> None:
    group_id = await _create_group(pg, "open", join_mode="open")
    args = (pg.workspace_id, group_id, pg.member_id)
    expected = (409, "已经加入或申请过该群组", {})

    raced = await _race(pg, group_scripts.join_group, args, args)
    again = await _fails(pg, group_scripts.join_group, *args)

    assert (_error(raced), _error(again)) == (expected, expected)
    assert await _count(pg, GroupMemberRecord, GroupMemberRecord.group_id == group_id) == 2


# ---------- 模型角色指派 ----------


async def test_assign_model_role_concurrently_first_time_is_409(pg: Pg) -> None:
    """还没有指派行时没有行可锁，并发首次指派都插入，后到者撞唯一约束；之后再指派复用同一行。"""
    async with pg.sessions() as db:
        provider = ModelProviderRecord(
            workspace_id=pg.workspace_id,
            display_name="测试模型",
            provider_type="chat",
            provider="openai_compatible",
            base_url="https://test.local/v1",
            model_name="test",
        )
        db.add(provider)
        await db.commit()
    args = (pg.workspace_id, "agent", provider.provider_id)

    error = await _race(pg, model_scripts.assign_role, args, args)
    await pg.uow.write(model_scripts.assign_role, *args)

    assert _error(error) == (
        409,
        "该模型角色正被其他请求同时指派，请刷新后重试",
        {"role_key": "agent"},
    )
    assert await _count(pg, ModelRoleRecord, ModelRoleRecord.workspace_id == pg.workspace_id) == 1


# ---------- MCP OAuth 客户端注册 ----------


async def test_save_oauth_client_concurrently_is_409(pg: Pg) -> None:
    """同一 server 还没有有效注册时并发发起授权，后到的注册撞部分唯一索引，有效注册只有先到的一条。"""
    async with pg.sessions() as db:
        server = McpServerRecord(
            workspace_id=pg.workspace_id,
            server_key=pg.name("oauth"),
            name="oauth",
            url="https://oauth.example.com/mcp",
            auth_type="oauth",
            approval_mode="always",
            tool_allowlist=[],
            tool_denylist=[],
            config_rev=1,
            is_enabled=True,
            tools_snapshot=[],
        )
        db.add(server)
        await db.commit()

    def client(client_id: str) -> McpOAuthClient:
        return McpOAuthClient(
            client_id=client_id, issuer="https://auth.example.com", info={"client_id": client_id}
        )

    error = await _race(
        pg, mcp_scripts.write_oauth_client, (server.id, client("c-1")), (server.id, client("c-2"))
    )

    assert _error(error) == (
        409,
        "该 MCP server 的 OAuth 客户端正由另一个授权请求注册，请稍后重新发起授权",
        {"server_id": server.id},
    )
    async with pg.engine.connect() as conn:
        rows = (
            await conn.execute(
                select(McpOAuthClientRecord.client_info, McpOAuthClientRecord.is_deleted).where(
                    McpOAuthClientRecord.server_id == server.id
                )
            )
        ).all()
    assert [(row.client_info["client_id"], row.is_deleted) for row in rows] == [("c-1", False)]
