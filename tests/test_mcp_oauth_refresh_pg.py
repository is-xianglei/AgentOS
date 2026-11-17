"""MCP OAuth 刷新租约的真实 PostgreSQL 回归（docs/short-transaction-design.md §12.1、§18 第 4 步）。

- 两个实例（各自的 McpOAuth 与 McpOAuthCatalog）同时刷新同一份 token，假授权服务器只收到一次刷新请求；
  刷新的 HTTP 往返期间本测试的连接没有 idle in transaction，后到者在轮询而不是等锁；
- 持有者失联（取了租约不写回）：租约过期后由别人接手；等一个活着的租约有上界；
- 授权服务器拒绝：同条件软删；刷新失败或超时放手租约；
- 条件写回落空（租约被接手、重新授权）丢弃本次结果并重读；
- 取租约不等行锁：外层事务持有 token 行锁时按「别人在刷」轮询；标记失效不动正在刷新的 token。
数据真实提交，结束时物理删除；连接设 application_name 与 lock_timeout，pg_stat_activity 只看本测试的连接。
"""

import asyncio
import uuid
from collections import Counter
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy import delete, func, select, text, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

import database.engine  # noqa: F401  副作用注册全部映射与全局软删过滤
import mcp_server.actions as actions_module
from core.config import settings
from harness.adapters.mcp.oauth import McpAuthRequired
from harness.app.uow_port import UnitOfWork
from harness.bootstrap import detached_unit_of_work
from harness.domain.mcp_oauth import McpOAuthGrant, McpOAuthToken, OAuthCallback
from mcp_server.actions import McpOAuthCatalog, McpTokenRefreshTimeout
from mcp_server.models import McpOAuthTokenRecord, McpServerRecord
from mcp_server.service import McpServerService, claim_oauth_refresh
from tests.fixtures.mcp_oauth_fake import FakeAuthServer, OAuthHarness, oauth_config, oauth_harness
from user.models import UserRecord
from workspace.models import WorkspaceMemberRecord, WorkspaceRecord

pytestmark = pytest.mark.anyio

# 等某个状态出现的上限：远大于用例里的轮询间隔，超时说明行为不对。
WAIT_SECONDS = 5.0
_TOKENS = McpOAuthTokenRecord


def _token(access: str, *, refresh: str | None = "rt-old") -> McpOAuthToken:
    return McpOAuthToken(
        access_token=access,
        refresh_token=refresh,
        scope="tools.read",
        expires_at=datetime.now(UTC) + timedelta(minutes=1),
        issuer="https://auth.example.com",
    )


class FakeTokenEndpoint:
    """假授权服务器的 token 端点（刷新回调）：记下收到的 refresh_token，签发 at-{name}-{n}；

    gated 时停在 HTTP 往返中间，等测试放行；reject 时按授权服务器明确拒绝返回 None。
    """

    def __init__(self, name: str, *, gated: bool = False, reject: bool = False) -> None:
        self.name = name
        self.reject = reject
        self.calls: list[str | None] = []
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        if not gated:
            self.release.set()

    async def __call__(self, current: McpOAuthToken) -> McpOAuthToken | None:
        self.calls.append(current.refresh_token)
        self.entered.set()
        await self.release.wait()
        if self.reject:
            return None
        count = len(self.calls)
        return _token(f"at-{self.name}-{count}", refresh=f"rt-{self.name}-{count}")


class CountingUow:
    """网关包装：按脚本名计数，用来确认另一个实例在轮询取租约，而不是卡在锁上。"""

    def __init__(self, inner: UnitOfWork) -> None:
        self._inner = inner
        self.calls: Counter[str] = Counter()

    async def write(self, fence: Any, script: Any, /, *args: Any, **kwargs: Any) -> Any:
        self.calls[script.__name__] += 1
        return await self._inner.write(fence, script, *args, **kwargs)

    async def read(self, script: Any, /, *args: Any, **kwargs: Any) -> Any:
        self.calls[script.__name__] += 1
        return await self._inner.read(script, *args, **kwargs)


@pytest.fixture
async def env() -> Any:
    """已提交的用户、工作区（用户是成员）与一个共享 OAuth server；结束后物理删除（token 随 server 级联删除）。"""
    app_name = f"agentos-oauth-refresh-{uuid.uuid4().hex[:8]}"
    # lock_timeout 远大于用例里的等待，只在回归时让锁等待到点报错，不让测试连接一直挂着。
    engine = create_async_engine(
        settings.database_url,
        poolclass=NullPool,
        connect_args={"application_name": app_name, "options": "-c lock_timeout=10s"},
    )
    sessions = async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
    suffix = uuid.uuid4().hex[:12]
    try:
        async with sessions() as db:
            user = UserRecord(
                email=f"oref-{suffix}@test.local", username=f"oref-{suffix}", password="x"
            )
            workspace = WorkspaceRecord(
                name=f"oref-{suffix}", slug=f"oref-{suffix}", display_name="刷新租约测试"
            )
            db.add_all([user, workspace])
            await db.flush()
            server = McpServerRecord(
                workspace_id=workspace.id,
                server_key=f"oref{suffix[:8]}",
                name="刷新租约",
                url="https://mcp.example.com/mcp",
                auth_type="oauth",
                approval_mode="always",
                tool_allowlist=[],
                tool_denylist=[],
                config_rev=1,
                is_enabled=True,
                tools_snapshot=[],
            )
            member = WorkspaceMemberRecord(
                workspace_id=workspace.id,
                user_id=user.id,
                role="admin",
                joined_at=datetime.now(UTC),
            )
            db.add_all([server, member])
            await db.commit()
    except Exception as exc:  # noqa: BLE001  任何连接错误都只用于决定跳过
        await engine.dispose()
        pytest.skip(f"PostgreSQL 不可达(AGENTOS_DATABASE_URL): {type(exc).__name__}")
    try:
        yield SimpleNamespace(
            engine=engine,
            app_name=app_name,
            sessions=sessions,
            uow=detached_unit_of_work(sessions),
            user_id=user.id,
            workspace_id=workspace.id,
            server_id=server.id,
        )
    finally:
        async with engine.begin() as conn:
            await conn.execute(delete(WorkspaceRecord).where(WorkspaceRecord.id == workspace.id))
            await conn.execute(delete(UserRecord).where(UserRecord.id == user.id))
        await engine.dispose()


def _catalog(uow: Any, owner: str, *, refresh_timeout: float = 2.0) -> McpOAuthCatalog:
    return McpOAuthCatalog(uow, refresh_timeout=refresh_timeout, lease_owner=lambda: owner)


async def _insert_token(env: SimpleNamespace, token: McpOAuthToken) -> None:
    async with env.sessions() as db:
        db.add(
            _TOKENS(
                server_id=env.server_id,
                user_id=env.user_id,
                token=token.payload(),
                issuer=token.issuer,
                expires_at=token.expires_at,
                scope=token.scope,
            )
        )
        await db.commit()


async def _rows(env: SimpleNamespace) -> list[tuple[bool, str, int, str | None]]:
    """本用户的全部 token 行（含软删），按 ID 排序：(已删除, access_token, 版本, 租约持有者)。"""
    stmt = (
        select(
            _TOKENS.is_deleted,
            _TOKENS.token["access_token"].astext,
            _TOKENS.version,
            _TOKENS.refresh_lease_owner,
        )
        .where(_TOKENS.server_id == env.server_id, _TOKENS.user_id == env.user_id)
        .order_by(_TOKENS.id)
    )
    async with env.engine.connect() as conn:
        return [tuple(row) for row in await conn.execute(stmt)]  # type: ignore[misc]


async def _count_own_connections(env: SimpleNamespace, condition: str) -> int:
    """本测试（同一 application_name）其他连接里满足条件的个数；不看共享库里无关的连接。"""
    sql = text(
        "SELECT count(*) FROM pg_stat_activity "
        f"WHERE application_name = :app AND pid <> pg_backend_pid() AND {condition}"
    )
    async with env.engine.connect() as probe:
        return int(await probe.scalar(sql, {"app": env.app_name}) or 0)


async def _idle_in_transaction(env: SimpleNamespace) -> int:
    return await _count_own_connections(env, "state LIKE 'idle in transaction%'")


async def _lock_waiters(env: SimpleNamespace) -> int:
    return await _count_own_connections(env, "wait_event_type = 'Lock'")


async def _expire_lease(env: SimpleNamespace) -> None:
    """让当前租约按数据库时钟已经过期（模拟持有者写回前被拖过了租约时长）。"""
    async with env.engine.begin() as conn:
        await conn.execute(
            update(_TOKENS)
            .where(_TOKENS.server_id == env.server_id, _TOKENS.user_id == env.user_id)
            .values(refresh_lease_expires_at=func.clock_timestamp() - timedelta(seconds=1))
        )


async def _wait_until(predicate: Callable[[], bool], what: str) -> None:
    deadline = asyncio.get_running_loop().time() + WAIT_SECONDS
    while not predicate():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError(f"等待超时：{what}")
        await asyncio.sleep(0.02)


async def _authorize(h: OAuthHarness, env: SimpleNamespace) -> tuple[Any, McpOAuthToken]:
    """经真实适配器跑完授权（客户端注册经 McpOAuthCatalog 写进 PG），把换到的 token 写库。"""
    config = oauth_config(server_id=env.server_id, workspace_id=env.workspace_id)

    async def config_for(server_id: int) -> Any:
        return config

    url = await h.oauth.begin(config, workspace_id=env.workspace_id, user_id=env.user_id)
    state, code, iss = h.auth.authorize(url)
    grant = await h.oauth.complete(
        OAuthCallback(state=state, code=code, iss=iss),
        workspace_id=env.workspace_id,
        user_id=env.user_id,
        config_for=config_for,
    )
    await _insert_token(env, grant.token)
    return config, grant.token


async def _reauthorize(env: SimpleNamespace, token: McpOAuthToken) -> None:
    """另一个请求完成了重新授权：软删旧行、插入新行，并提交。"""
    grant = McpOAuthGrant(server_id=env.server_id, config_rev=1, token=token)
    async with env.sessions() as db:
        await db.run_sync(
            lambda sync_db: McpServerService(sync_db).save_oauth_token(
                env.workspace_id,
                env.user_id,
                grant,
            )
        )
        await db.commit()


def _gate_refresh_grant(auth: FakeAuthServer) -> tuple[list[str], asyncio.Event]:
    """让假授权服务器的刷新请求停在处理中，等测试放行；授权码换 token 不受影响。须在装配之前调用。

    返回到达的刷新请求（refresh_token）与放行开关。
    """
    arrivals: list[str] = []
    release = asyncio.Event()
    original = auth._token

    async def gated(request: Any) -> Any:
        form = await request.form()  # Starlette 缓存表单，原处理函数照常读得到
        if form.get("grant_type") == "refresh_token":
            arrivals.append(str(form.get("refresh_token")))
            await release.wait()
        return await original(request)

    auth._token = gated  # type: ignore[method-assign]
    return arrivals, release


# ---------- 并发刷新：只发一次 HTTP，HTTP 期间不占事务 ----------


async def test_two_instances_refresh_once_without_holding_a_transaction(env) -> None:
    """两个实例同时刷新同一份 token：先到者持租约在事务外发刷新请求，后到者轮询重读，拿到同一份新 token。"""
    auth = FakeAuthServer()
    arrivals, release = _gate_refresh_grant(auth)
    uow_a, uow_b = CountingUow(env.uow), CountingUow(env.uow)
    async with (
        oauth_harness(auth=auth, store=_catalog(uow_a, "instance-a")) as a,
        oauth_harness(auth=auth, store=_catalog(uow_b, "instance-b")) as b,
    ):
        config, stale = await _authorize(a, env)
        first = asyncio.create_task(a.oauth.refresh(config, env.user_id, stale))
        try:
            await _wait_until(lambda: bool(arrivals), "先到的实例发出刷新请求")
            # 刷新的 HTTP 往返正在进行：取租约的短事务已提交，本测试没有连接停在事务里。
            idle_during_http = await _idle_in_transaction(env)
            second = asyncio.create_task(b.oauth.refresh(config, env.user_id, stale))
            await _wait_until(
                lambda: uow_b.calls["claim_oauth_refresh"] >= 3,
                "后到的实例反复重读（取不到租约）",
            )
            waiters_during_http = await _lock_waiters(env)
            arrivals_before_release = list(arrivals)
            second_done_early = second.done()
        finally:
            release.set()
        fresh_a = await first
        fresh_b = await second

    assert idle_during_http == 0
    assert waiters_during_http == 0
    assert arrivals_before_release == [stale.refresh_token] and not second_done_early
    assert arrivals == [stale.refresh_token] and auth.refresh_calls == 1
    assert fresh_a.access_token == fresh_b.access_token != stale.access_token
    assert fresh_a.refresh_token != stale.refresh_token
    assert await _rows(env) == [(False, fresh_a.access_token, 2, None)]


async def test_rejected_refresh_soft_deletes_the_token(env) -> None:
    """授权服务器明确拒绝（4xx）：按租约条件软删，判为需要重新授权。"""
    auth = FakeAuthServer(refresh_status=400)
    async with oauth_harness(auth=auth, store=_catalog(env.uow, "instance-a")) as a:
        config, stale = await _authorize(a, env)
        with pytest.raises(McpAuthRequired):
            await a.oauth.refresh(config, env.user_id, stale)
    assert auth.refresh_calls == 1
    assert await _rows(env) == [(True, stale.access_token, 1, None)]


# ---------- 持有者失联与等待上界 ----------


async def _claim_and_vanish(env: SimpleNamespace, owner: str, seconds: float) -> None:
    """另一个进程取了租约后失联：只跑取租约的脚本，永不写回。"""
    claim = await env.uow.write(
        None,
        claim_oauth_refresh,
        env.server_id,
        env.user_id,
        "at-old",
        owner,
        seconds,
    )
    assert claim.lease is not None


async def test_lost_holder_lease_expires_and_is_taken_over(env) -> None:
    await _insert_token(env, _token("at-old"))
    await _claim_and_vanish(env, "vanished", 1.0)
    endpoint = FakeTokenEndpoint("b")
    loop = asyncio.get_running_loop()
    started = loop.time()
    fresh = await _catalog(env.uow, "instance-b").refresh_token_leased(
        env.server_id,
        env.user_id,
        "at-old",
        endpoint,
    )
    waited = loop.time() - started

    # 等到失联者的租约过期才接手，只发一次刷新请求。
    assert 0.7 <= waited < WAIT_SECONDS
    assert fresh is not None and fresh.access_token == "at-b-1"
    assert endpoint.calls == ["rt-old"]
    assert await _rows(env) == [(False, "at-b-1", 2, None)]


async def test_waiting_for_a_live_lease_is_bounded(env, monkeypatch) -> None:
    """持有者的租约一直有效（还没到期）：等满本实例的租约时长就放弃，不发刷新请求、不动 token。"""
    monkeypatch.setattr(actions_module, "REFRESH_LEASE_MARGIN_SECONDS", 0.3)
    await _insert_token(env, _token("at-old"))
    await _claim_and_vanish(env, "slow-holder", 60.0)
    endpoint = FakeTokenEndpoint("b")
    catalog = _catalog(env.uow, "instance-b", refresh_timeout=0.3)
    loop = asyncio.get_running_loop()
    started = loop.time()
    with pytest.raises(McpTokenRefreshTimeout):
        await catalog.refresh_token_leased(env.server_id, env.user_id, "at-old", endpoint)
    waited = loop.time() - started

    assert 0.5 <= waited < 3
    assert endpoint.calls == []
    assert await _rows(env) == [(False, "at-old", 1, "slow-holder")]


# ---------- 条件写回落空：丢弃本次结果并重读 ----------


async def _refresh_in_background(
    env: SimpleNamespace,
    owner: str,
    endpoint: FakeTokenEndpoint,
) -> asyncio.Task[McpOAuthToken | None]:
    """起一次刷新并等它停在刷新请求中间（已持租约、事务已提交）。"""
    catalog = _catalog(env.uow, owner)
    task = asyncio.create_task(
        catalog.refresh_token_leased(env.server_id, env.user_id, "at-old", endpoint),
    )
    await asyncio.wait_for(endpoint.entered.wait(), WAIT_SECONDS)
    return task


async def test_write_back_after_takeover_is_discarded(env) -> None:
    """A 的租约在刷新中途过期、被 B 接手并写回：A 的写回落空，丢弃自己的结果，重读后用 B 的新 token。"""
    await _insert_token(env, _token("at-old"))
    endpoint_a = FakeTokenEndpoint("a", gated=True)
    first = await _refresh_in_background(env, "instance-a", endpoint_a)
    try:
        await _expire_lease(env)
        endpoint_b = FakeTokenEndpoint("b")
        fresh_b = await _catalog(env.uow, "instance-b").refresh_token_leased(
            env.server_id,
            env.user_id,
            "at-old",
            endpoint_b,
        )
    finally:
        endpoint_a.release.set()
    fresh_a = await first

    assert fresh_b is not None and fresh_b.access_token == "at-b-1"
    assert fresh_a is not None and fresh_a.access_token == "at-b-1"
    assert endpoint_a.calls == endpoint_b.calls == ["rt-old"]
    assert await _rows(env) == [(False, "at-b-1", 2, None)]


async def test_write_back_after_reauthorization_is_discarded(env) -> None:
    """刷新中途用户重新授权（旧行软删、插入新行）：写回落空，丢弃结果，重读到重新授权的 token。"""
    await _insert_token(env, _token("at-old"))
    endpoint = FakeTokenEndpoint("a", gated=True)
    task = await _refresh_in_background(env, "instance-a", endpoint)
    try:
        await _reauthorize(env, _token("at-reauth", refresh="rt-reauth"))
    finally:
        endpoint.release.set()
    fresh = await task

    assert fresh is not None and fresh.access_token == "at-reauth"
    rows = await _rows(env)
    assert [(deleted, access, version) for deleted, access, version, _ in rows] == [
        (True, "at-old", 1),
        (False, "at-reauth", 1),
    ]


async def test_rejection_after_takeover_does_not_delete_the_new_token(env) -> None:
    """A 被拒绝时租约已被接手、B 已写回新 token：A 的软删同样以租约为条件，落空，不误删 B 的 token。"""
    await _insert_token(env, _token("at-old"))
    endpoint_a = FakeTokenEndpoint("a", gated=True, reject=True)
    first = await _refresh_in_background(env, "instance-a", endpoint_a)
    try:
        await _expire_lease(env)
        await _catalog(env.uow, "instance-b").refresh_token_leased(
            env.server_id,
            env.user_id,
            "at-old",
            FakeTokenEndpoint("b"),
        )
    finally:
        endpoint_a.release.set()
    fresh_a = await first

    assert fresh_a is not None and fresh_a.access_token == "at-b-1"
    assert await _rows(env) == [(False, "at-b-1", 2, None)]


async def test_lost_write_back_reuses_result_when_taker_gave_up(env) -> None:
    """A 的租约被 B 接手，但 B 的刷新请求失败、放手了：A 写回落空后重读，token 未变、租约空闲，
    用已拿到的结果写回，不再发第二次刷新请求（refresh_token 已被 A 那次轮换）。"""
    await _insert_token(env, _token("at-old"))
    endpoint_a = FakeTokenEndpoint("a", gated=True)
    first = await _refresh_in_background(env, "instance-a", endpoint_a)

    async def broken(current: McpOAuthToken) -> McpOAuthToken | None:
        raise ConnectionError("授权服务器连不上")

    try:
        await _expire_lease(env)
        with pytest.raises(ConnectionError):
            await _catalog(env.uow, "instance-b").refresh_token_leased(
                env.server_id,
                env.user_id,
                "at-old",
                broken,
            )
    finally:
        endpoint_a.release.set()
    fresh_a = await first

    assert fresh_a is not None and fresh_a.access_token == "at-a-1"
    assert endpoint_a.calls == ["rt-old"]
    assert await _rows(env) == [(False, "at-a-1", 2, None)]


# ---------- 外层事务、失败放手、标记失效 ----------


async def test_claim_does_not_wait_for_outer_transaction_lock(env) -> None:
    """外层事务持有 token 行锁（如完成授权的请求刚软删旧行）：取租约不等锁，按「别人在刷」轮询，锁放开后照常刷新。"""
    await _insert_token(env, _token("at-old"))
    endpoint = FakeTokenEndpoint("a")
    uow = CountingUow(env.uow)
    async with env.engine.connect() as holder:
        await holder.execute(
            select(_TOKENS.id)
            .where(_TOKENS.server_id == env.server_id, _TOKENS.user_id == env.user_id)
            .with_for_update()
        )
        task = asyncio.create_task(
            _catalog(uow, "instance-a").refresh_token_leased(
                env.server_id,
                env.user_id,
                "at-old",
                endpoint,
            ),
        )
        try:
            await _wait_until(lambda: uow.calls["claim_oauth_refresh"] >= 3, "反复重读")
            waiters = await _lock_waiters(env)
            calls_while_locked = list(endpoint.calls)
        finally:
            await holder.rollback()
    fresh = await task

    assert waiters == 0
    assert calls_while_locked == []
    assert fresh is not None and fresh.access_token == "at-a-1"
    assert await _rows(env) == [(False, "at-a-1", 2, None)]


async def test_failed_or_timed_out_refresh_releases_the_lease(env) -> None:
    """刷新请求失败或超时：不写 token，放手租约，下一次刷新立即取得租约，不必等它到期。"""
    await _insert_token(env, _token("at-old"))

    async def broken(current: McpOAuthToken) -> McpOAuthToken | None:
        raise ConnectionError("授权服务器连不上")

    async def hanging(current: McpOAuthToken) -> McpOAuthToken | None:
        await asyncio.sleep(WAIT_SECONDS)
        raise AssertionError("应在刷新时限内被打断")

    catalog = _catalog(env.uow, "instance-a", refresh_timeout=0.3)
    with pytest.raises(ConnectionError):
        await catalog.refresh_token_leased(env.server_id, env.user_id, "at-old", broken)
    after_error = await _rows(env)
    with pytest.raises(McpTokenRefreshTimeout):
        await catalog.refresh_token_leased(env.server_id, env.user_id, "at-old", hanging)
    after_timeout = await _rows(env)
    loop = asyncio.get_running_loop()
    started = loop.time()
    fresh = await _catalog(env.uow, "instance-b").refresh_token_leased(
        env.server_id,
        env.user_id,
        "at-old",
        FakeTokenEndpoint("b"),
    )

    assert after_error == after_timeout == [(False, "at-old", 1, None)]
    assert loop.time() - started < 0.5
    assert fresh is not None and fresh.access_token == "at-b-1"


async def test_cancelled_refresh_releases_the_lease(env) -> None:
    """调用方在刷新请求中途被取消（如回合解析超时）：网关把放手跑完再重抛取消。"""
    await _insert_token(env, _token("at-old"))
    endpoint = FakeTokenEndpoint("a", gated=True)
    task = await _refresh_in_background(env, "instance-a", endpoint)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert await _rows(env) == [(False, "at-old", 1, None)]


async def test_invalidate_leaves_a_token_under_refresh_alone(env) -> None:
    """标记失效是条件写：有未过期的刷新租约时不动（交给刷新者），租约过期后照常软删。"""
    await _insert_token(env, _token("at-old"))
    await _claim_and_vanish(env, "refreshing", 60.0)
    catalog = _catalog(env.uow, "instance-a")

    during_refresh = await catalog.invalidate_token(env.server_id, env.user_id, "at-old")
    await _expire_lease(env)
    stale_token = await catalog.invalidate_token(env.server_id, env.user_id, "at-other")
    after_expiry = await catalog.invalidate_token(env.server_id, env.user_id, "at-old")

    assert (during_refresh, stale_token, after_expiry) == (False, False, True)
    assert await _rows(env) == [(True, "at-old", 1, "refreshing")]
    assert await catalog.get_token(env.server_id, env.user_id) is None
