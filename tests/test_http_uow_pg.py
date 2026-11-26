"""HTTP 请求路径经工作单元网关的真实 PostgreSQL 回归（docs/short-transaction-design.md §5.6、§18 第 10 步）。

经真实 FastAPI 应用、真实 JWT 与真实网关（测试引擎，数据真实提交、用例结束物理删除）：
- 鉴权依赖各是一个读脚本：用户、工作区成员与管理员角色都经网关的读，失效即 401 / 403；
- 注册是一个组合脚本：建工作区失败时用户一并回滚，不留半截数据；邮箱、用户名或个人工作区标识被占用（含已软删除
  的账号与并发注册）是 409；建团队工作区名称被占用是 409；
- 夹着外部 I/O 的接口（模型服务的手动测试）在事务外测试，测试期间配置被改过则条件写回报 409、结果不记；
- 请求期间（外部 I/O 与 SSE 跟随）本测试的连接没有 idle in transaction；
- 模型解析经读脚本取工作区模型配置，不持连接跨模型调用；
- 发言准入与轮次取消各是「读脚本 → 事务之外的动作 → 写脚本」，UserPromptSubmit 期间不持有事务。
"""

import asyncio
import json
import uuid
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

import hooks as hooks_module
from api.deps import get_request_uow, get_uow
from core.events import RunEvent
from database import uow as uow_module
from harness.adapters.models.resolver import DatabaseModelResolver
from harness.app.uow_port import DetachedUnitOfWork
from model_service import actions as model_actions
from model_service.models import ModelProviderRecord
from model_service.schemas import ModelTestResponse
from hooks import HookContext, HookEvent, HookOutcome, HookRegistry
from runtime import turn_follow
from session import api as session_api
from session.models import SessionRecord
from session.service import SessionService
from tests.fixtures.team_pg import TeamPg, cleanup, idle_in_transaction, team_pg_env
from user.repository import FIRST_USER_LOCK_ID, FIRST_USER_LOCK_NAMESPACE
from workspace.models import WorkspaceRecord

pytestmark = pytest.mark.anyio

# 测试专用假密码与假密钥，不对应任何真实账号或服务。
FAKE_PASSWORD = "fake-password-123"
FAKE_API_KEY = "fake-provider-key"


@pytest.fixture
async def env(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[TeamPg]:
    async for environment in team_pg_env(monkeypatch):
        yield environment


@dataclass
class RecordingGateway:
    """真实网关外面记下每次读写的脚本名，用来断言鉴权依赖与接口各走了哪种工作单元。"""

    inner: DetachedUnitOfWork
    calls: list[tuple[str, str]] = field(default_factory=list)

    async def write(self, script: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        self.calls.append(("write", script.__name__))
        return await self.inner.write(script, *args, **kwargs)

    async def read(self, script: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        self.calls.append(("read", script.__name__))
        return await self.inner.read(script, *args, **kwargs)


@dataclass
class Http:
    """一个经真实路由与真实网关的客户端，以及本用例注册出的账号（用例结束物理删除）。"""

    client: httpx.AsyncClient
    gateway: RecordingGateway
    app: Any = None
    accounts: list[tuple[int, int]] = field(default_factory=list)

    async def register(self, username: str) -> dict[str, Any]:
        response = await self.client.post(
            "/api/auth/register",
            json={
                "email": f"{username}@example.com",
                "username": username,
                "password": FAKE_PASSWORD,
            },
        )
        assert response.status_code == 201, response.text
        body = response.json()
        self.accounts.append((body["user"]["id"], body["workspace_id"]))
        return body


@pytest.fixture
async def http(env: TeamPg, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Http]:
    from main import create_app

    gateway = RecordingGateway(env.harness().detached_uow())
    app = create_app()
    app.dependency_overrides[get_uow] = lambda: gateway
    monkeypatch.setattr(turn_follow, "get_run_event_store", lambda: env.store)
    monkeypatch.setattr(turn_follow, "STREAM_BLOCK_MS", 100)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        holder = Http(client, gateway, app)
        try:
            yield holder
        finally:
            for user_id, workspace_id in holder.accounts:
                await cleanup(env.engine, user_id, workspace_id)


def _bearer(account: dict[str, Any]) -> dict[str, str]:
    return {"Authorization": f"Bearer {account['access_token']}"}


async def _idle_in_transaction(env: TeamPg) -> int:
    """本测试的连接里停在事务中（超过 HELD_IDLE_MS）的个数：跟随期间的探测读与采样并发，瞬时快照可能落在读脚本的
    两条语句之间，那不算持着事务等待。"""
    return await idle_in_transaction(env.engine, env.app_name)


def _suffix() -> str:
    return uuid.uuid4().hex[:10]


# ---------- 注册：一个组合脚本 ----------


async def test_register_failing_midway_leaves_no_user(env: TeamPg, http: Http) -> None:
    """建个人工作区失败（标识已被占用）时返回 409，同一脚本里已经插入的用户随事务回滚，不留孤儿用户。"""
    username = f"uowreg-{_suffix()}"
    async with env.sessions() as db:
        occupied = WorkspaceRecord(
            name=f"taken-{_suffix()}", slug=f"{username}-personal", display_name="占位"
        )
        db.add(occupied)
        await db.commit()
        taken = occupied.id
    try:
        response = await http.client.post(
            "/api/auth/register",
            json={
                "email": f"{username}@example.com",
                "username": username,
                "password": FAKE_PASSWORD,
            },
        )
        users = await env.scalar(
            "SELECT count(*) FROM users WHERE email = :email", email=f"{username}@example.com"
        )
    finally:
        async with env.engine.begin() as conn:
            await conn.execute(text("DELETE FROM workspaces WHERE id = :id"), {"id": taken})

    assert response.status_code == 409, response.text
    assert response.json()["error"] == {
        "message": "个人工作区标识已被占用（由用户名生成），请换一个用户名重新注册",
        "details": {"username": username},
    }
    assert users == 0
    assert http.gateway.calls == [("write", "register_account")]


async def _register_queued(
    env: TeamPg, http: Http, payloads: list[dict[str, str]]
) -> list[httpx.Response]:
    """并发注册：持首个用户咨询锁，让各请求都过了前置步骤、在锁上排队，再放开；先提交的账号登记清理。"""
    holder = await env.engine.connect()
    await holder.begin()
    await holder.execute(
        text("SELECT pg_advisory_xact_lock(:ns, :id)"),
        {"ns": FIRST_USER_LOCK_NAMESPACE, "id": FIRST_USER_LOCK_ID},
    )
    try:
        requests = [
            asyncio.create_task(http.client.post("/api/auth/register", json=payload))
            for payload in payloads
        ]
        for _ in range(200):
            waiting = await env.scalar(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted "
                "AND classid::bigint = :ns AND objid::bigint = :id",
                ns=FIRST_USER_LOCK_NAMESPACE,
                id=FIRST_USER_LOCK_ID,
            )
            if waiting == len(payloads):
                break
            await asyncio.sleep(0.01)
        assert waiting == len(payloads)
    finally:
        await holder.rollback()
        await holder.close()
    responses = await asyncio.gather(*requests)
    for response in responses:
        if response.status_code == 201:
            body = response.json()
            http.accounts.append((body["user"]["id"], body["workspace_id"]))
    return responses


async def test_concurrent_register_same_username_one_wins_other_409(
    env: TeamPg, http: Http
) -> None:
    """并发注册同一用户名（个人工作区标识随之相同）：两个请求都过了前置检查、在首个用户咨询锁上排队，
    放开后先到者提交，后到者插入时撞唯一索引得 409，库里只有一份用户、个人工作区与 owner 成员。"""
    username = f"uowrace-{_suffix()}"
    emails = [f"{username}-a@example.com", f"{username}-b@example.com"]

    responses = await _register_queued(
        env,
        http,
        [{"email": email, "username": username, "password": FAKE_PASSWORD} for email in emails],
    )

    assert sorted(response.status_code for response in responses) == [201, 409]
    loser = next(response for response in responses if response.status_code == 409)
    assert loser.json()["error"] == {
        "message": "用户名已被占用，请换一个用户名重新注册",
        "details": {"username": username},
    }
    users = await env.scalar(
        "SELECT count(*) FROM users WHERE username = :name OR email IN (:a, :b)",
        name=username,
        a=emails[0],
        b=emails[1],
    )
    workspaces = await env.scalar(
        "SELECT count(*) FROM workspaces WHERE slug = :slug", slug=f"{username}-personal"
    )
    owners = await env.scalar(
        "SELECT count(*) FROM workspace_members m JOIN workspaces w ON w.id = m.workspace_id "
        "WHERE w.slug = :slug",
        slug=f"{username}-personal",
    )
    assert (users, workspaces, owners) == (1, 1, 1)


async def test_concurrent_register_same_email_one_wins_other_409(env: TeamPg, http: Http) -> None:
    """并发注册同一邮箱：都在咨询锁上排队，放开后后到者插入撞邮箱索引得 409，只留先到者的用户与个人工作区。"""
    prefix = f"uowmail-{_suffix()}"
    email = f"{prefix}@example.com"
    usernames = [f"{prefix}-a", f"{prefix}-b"]

    responses = await _register_queued(
        env,
        http,
        [{"email": email, "username": name, "password": FAKE_PASSWORD} for name in usernames],
    )

    assert sorted(response.status_code for response in responses) == [201, 409]
    loser = next(response for response in responses if response.status_code == 409)
    assert loser.json()["error"] == {
        "message": "邮箱已被注册，请换一个邮箱重新注册",
        "details": {"email": email},
    }
    users = await env.scalar("SELECT count(*) FROM users WHERE email = :email", email=email)
    workspaces = await env.scalar(
        "SELECT count(*) FROM workspaces WHERE slug IN (:a, :b)",
        a=f"{usernames[0]}-personal",
        b=f"{usernames[1]}-personal",
    )
    assert (users, workspaces) == (1, 1)


@pytest.mark.parametrize("holder_deleted", [False, True])
async def test_register_taken_email_is_409(env: TeamPg, http: Http, holder_deleted: bool) -> None:
    """邮箱已被注册（含已软删除的账号，它仍占着唯一索引）：返回 409，不建用户与个人工作区。

    以前前置查询报 500；已软删除的账号查不到，插入时撞索引同样落成 500。
    """
    holder = await http.register(f"uowtaken-{_suffix()}")
    email = holder["user"]["email"]
    if holder_deleted:
        async with env.engine.begin() as conn:
            await conn.execute(
                text("UPDATE users SET is_deleted = true WHERE id = :id"),
                {"id": holder["user"]["id"]},
            )
    username = f"uowsecond-{_suffix()}"

    response = await http.client.post(
        "/api/auth/register",
        json={"email": email, "username": username, "password": FAKE_PASSWORD},
    )

    assert response.status_code == 409, response.text
    assert response.json()["error"] == {
        "message": "邮箱已被注册，请换一个邮箱重新注册",
        "details": {"email": email},
    }
    assert await env.scalar("SELECT count(*) FROM users WHERE username = :u", u=username) == 0
    assert (
        await env.scalar(
            "SELECT count(*) FROM workspaces WHERE slug = :s", s=f"{username}-personal"
        )
        == 0
    )


async def test_create_team_workspace_with_taken_name_is_409(env: TeamPg, http: Http) -> None:
    """建团队工作区：名称已被占用返回 409 中文错误（以前前置查询报 500），不建工作区与 owner 成员。"""
    account = await http.register(f"uowteam-{_suffix()}")
    name = f"uowteam-{_suffix()}"
    created: list[int] = []
    try:
        first = await http.client.post(
            "/api/workspaces",
            json={"name": name, "slug": f"{name}-a", "display_name": "团队"},
            headers=_bearer(account),
        )
        assert first.status_code == 200, first.text
        created.append(first.json()["data"]["id"])

        second = await http.client.post(
            "/api/workspaces",
            json={"name": name, "slug": f"{name}-b", "display_name": "团队"},
            headers=_bearer(account),
        )

        assert second.status_code == 409, second.text
        assert second.json()["error"] == {
            "message": "工作区名称已被占用，请换一个名称",
            "details": {"name": name},
        }
        assert (
            await env.scalar("SELECT count(*) FROM workspaces WHERE slug = :s", s=f"{name}-b") == 0
        )
    finally:
        async with env.engine.begin() as conn:
            for workspace_id in created:
                await conn.execute(
                    text("DELETE FROM workspaces WHERE id = :id"), {"id": workspace_id}
                )


async def test_register_commits_user_workspace_and_owner_together(env: TeamPg, http: Http) -> None:
    account = await http.register(f"uowok-{_suffix()}")

    role = await env.scalar(
        "SELECT role FROM workspace_members WHERE user_id = :u AND workspace_id = :w "
        "AND joined_at IS NOT NULL",
        u=account["user"]["id"],
        w=account["workspace_id"],
    )
    assert role == "owner"
    assert http.gateway.calls == [("write", "register_account")]


# ---------- 鉴权依赖：读脚本 ----------


async def test_auth_dependencies_are_read_scripts(env: TeamPg, http: Http) -> None:
    """用户、工作区成员、管理员角色各是一次读；成员关系失效 403，用户停用 401，文案不变。"""
    account = await http.register(f"uowauth-{_suffix()}")
    http.gateway.calls.clear()

    me = await http.client.get("/api/users/me", headers=_bearer(account))
    assert me.status_code == 200, me.text
    assert me.json()["data"]["email"] == account["user"]["email"]
    assert http.gateway.calls == [("read", "authenticate")]

    http.gateway.calls.clear()
    users = await http.client.get("/api/users", headers=_bearer(account))
    assert users.status_code == 200, users.text
    assert http.gateway.calls == [
        ("read", "authenticate"),
        ("read", "check_active_member"),
        ("read", "check_workspace_role"),
        ("read", "list_users"),
    ]

    # 移出工作区（成员行软删）：仍能认证，但当前工作区已无权访问。
    async with env.engine.begin() as conn:
        await conn.execute(
            text("UPDATE workspace_members SET is_deleted = true WHERE user_id = :u"),
            {"u": account["user"]["id"]},
        )
    denied = await http.client.get("/api/sessions", headers=_bearer(account))
    assert denied.status_code == 403
    assert denied.json()["error"]["message"] == "当前用户不是该工作区的有效成员"

    async with env.engine.begin() as conn:
        await conn.execute(
            text("UPDATE users SET suspended = true WHERE id = :u"), {"u": account["user"]["id"]}
        )
    suspended = await http.client.get("/api/users/me", headers=_bearer(account))
    assert suspended.status_code == 401
    assert suspended.json()["error"]["message"] == "用户不存在或已被禁用"


# ---------- 夹着外部 I/O 的接口：读脚本 → 事务外测试 → 条件写回 ----------


async def test_manual_provider_test_runs_outside_transaction_and_conflicts_on_change(
    env: TeamPg, http: Http, monkeypatch: pytest.MonkeyPatch
) -> None:
    """手动测试在事务之外调上游：期间本测试的连接都不在事务里；测试期间别人改了地址，结果不记、报 409。"""
    account = await http.register(f"uowmodel-{_suffix()}")
    created_with: list[str] = []

    async def create_ping(endpoint: Any) -> ModelTestResponse:
        created_with.append(endpoint.base_url)
        return ModelTestResponse(success=True, latency_ms=1)

    monkeypatch.setattr(model_actions, "ping", create_ping)
    created = await http.client.post(
        "/api/models/providers",
        headers=_bearer(account),
        json={
            "display_name": "测试模型",
            "provider": "openai_compatible",
            "model_name": "test",
            "base_url": "https://test.local/v1",
            "api_key": FAKE_API_KEY,
        },
    )
    assert created.status_code == 200, created.text
    provider_id = created.json()["data"]["provider_id"]
    assert created_with == ["https://test.local/v1"]

    idle_during: list[int] = []

    async def changed_during_ping(endpoint: Any) -> ModelTestResponse:
        idle_during.append(await _idle_in_transaction(env))
        async with env.engine.begin() as conn:
            await conn.execute(
                text("UPDATE model_providers SET base_url = :url WHERE provider_id = :id"),
                {"url": "https://other.local/v1", "id": provider_id},
            )
        return ModelTestResponse(success=False, latency_ms=1, error="上游 HTTP 500")

    monkeypatch.setattr(model_actions, "ping", changed_during_ping)
    http.gateway.calls.clear()
    tested = await http.client.post(
        f"/api/models/providers/{provider_id}/test", headers=_bearer(account)
    )

    assert tested.status_code == 409, tested.text
    assert tested.json()["error"]["message"] == "测试期间模型服务配置已被修改，请重新测试"
    assert idle_during == [0]
    status = await env.scalar(
        "SELECT last_test_status FROM model_providers WHERE provider_id = :id", id=provider_id
    )
    assert status == "success"
    assert http.gateway.calls[-2:] == [
        ("read", "read_provider_endpoint"),
        ("write", "record_provider_test"),
    ]


# ---------- SSE：请求不持有会话，跟随时的探测各是一次读 ----------


def _admit(db: Session, session_id: int, user_id: int, workspace_id: int) -> UUID:
    """测试用写脚本：发言入队，会话空闲时建出 queued 回合（本测试不启动调度器，回合一直待认领）。"""
    return SessionService(db).admit_message(session_id, "你好", user_id, workspace_id).turn_id


async def test_sse_subscription_holds_no_transaction_while_following(
    env: TeamPg, http: Http
) -> None:
    """订阅待认领的回合：跟随期间按读脚本探测执行状态，本测试的连接里始终没有停在事务中的；
    写入 run_end 后流正常结束。"""
    account = await http.register(f"uowsse-{_suffix()}")
    user_id, workspace_id = account["user"]["id"], account["workspace_id"]
    async with env.sessions() as db:
        session = SessionRecord(title="订阅", user_id=user_id, workspace_id=workspace_id)
        db.add(session)
        await db.commit()
        session_id = session.id
    turn_id = await env.harness().detached_uow().write(_admit, session_id, user_id, workspace_id)
    idle_during: list[int] = []

    async def follow_then_end() -> None:
        # 跟随方每 100 毫秒读超时一次、按读脚本探测；探测之间查本测试连接的事务状态。
        for _ in range(5):
            await asyncio.sleep(0.1)
            idle_during.append(await _idle_in_transaction(env))
        end = RunEvent.run_end(str(turn_id), "completed")
        end.sequence = 1
        await env.store.append(str(turn_id), json.dumps(end.to_dict()))

    http.gateway.calls.clear()
    ending = asyncio.create_task(follow_then_end())
    response = await http.client.get(
        f"/api/sessions/{session_id}/turns/{turn_id}/subscription", headers=_bearer(account)
    )
    await ending

    frames = [
        json.loads(line[len("data: ") :])
        for line in response.text.splitlines()
        if line.startswith("data: ")
    ]
    assert response.status_code == 200
    assert [frame["type"] for frame in frames] == ["run_snapshot", "run_end"]
    assert idle_during == [0] * 5
    assert await _idle_in_transaction(env) == 0
    reads = [name for kind, name in http.gateway.calls if kind == "read"]
    assert reads[:3] == ["authenticate", "check_active_member", "check_turn_subscription"]
    assert "turn_execution" in reads[3:]
    assert all(kind == "read" for kind, _ in http.gateway.calls)


# ---------- 模型解析：经读脚本取工作区模型配置，不持连接跨模型调用 ----------


async def test_model_resolver_reads_endpoint_by_script_and_holds_no_connection(
    env: TeamPg,
) -> None:
    """模型解析器不绑定会话：工作区模型配置经一次读脚本取出（读完事务即结束），客户端在事务之外建；随后的模型调用
    期间本测试的连接里没有打开的事务，也不在任何事务脚本里。"""
    async with env.sessions() as db:
        db.add(
            ModelProviderRecord(
                provider_id=f"uowmodel-{_suffix()}",
                workspace_id=env.workspace_id,
                display_name="工作区模型",
                provider_type="chat",
                provider="openai_compatible",
                base_url="https://model.test/v1",
                api_key=FAKE_API_KEY,
                model_name="workspace-model",
                extra_config={},
                is_active=True,
            )
        )
        await db.commit()
    reads = RecordingGateway(env.harness().detached_uow())
    resolver = env.harness(models=lambda read: DatabaseModelResolver(reads.read)).model_resolver()

    resolved = await resolver.resolve(env.workspace_id, env.user_id, "agent")
    during_call = (await _idle_in_transaction(env), uow_module._ACTIVE_SCRIPT.get())

    assert reads.calls == [("read", "select_model_endpoint")]
    assert (resolved.settings.model_id, resolved.client.provider) == ("workspace-model", "openai")
    assert resolved.provider_record_id is not None
    assert during_call == (0, None)


# ---------- 发言准入与轮次取消：每一步一个工作单元，请求不持有事务 ----------


@dataclass
class RecordingRequests:
    """真实的请求网关外面记下每次读写的脚本名（准入与取消经它）。"""

    inner: Any
    calls: list[tuple[str, str]] = field(default_factory=list)

    async def write(self, fence: Any, script: Callable[..., Any], /, *args: Any) -> Any:
        self.calls.append(("write", script.__name__))
        return await self.inner.write(fence, script, *args)

    async def read(self, script: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        self.calls.append(("read", script.__name__))
        return await self.inner.read(script, *args, **kwargs)


async def _own_session(env: TeamPg, account: dict[str, Any]) -> int:
    async with env.sessions() as db:
        session = SessionRecord(
            title="准入",
            user_id=account["user"]["id"],
            workspace_id=account["workspace_id"],
        )
        db.add(session)
        await db.commit()
        return session.id


async def test_message_admission_and_cancel_hold_no_transaction(
    env: TeamPg, http: Http, monkeypatch: pytest.MonkeyPatch
) -> None:
    """发言接口：校验目标与模型选项、回合配置各是一次读，入队是一次写，UserPromptSubmit 夹在读与写之间，执行期间
    本测试的连接没有停在事务中；建出的 queued 回合随即可取消，取消也是「读 → 写」，期间同样不持有事务。"""
    account = await http.register(f"uowadmit-{_suffix()}")
    session_id = await _own_session(env, account)
    requests = RecordingRequests(env.harness().request_uow())
    http.app.dependency_overrides[get_request_uow] = lambda: requests
    during_hook: list[int] = []

    async def hook(ctx: HookContext) -> HookOutcome:
        requests.calls.append(("hook", "UserPromptSubmit"))
        during_hook.append(await _idle_in_transaction(env))
        return HookOutcome(additional_context="[补充]")

    registry = HookRegistry()
    registry.register(HookEvent.USER_PROMPT_SUBMIT, hook)
    monkeypatch.setattr(hooks_module, "_registry", registry)
    # 准入之后的流式跟随换成直接结束：本用例只看准入与取消的工作单元。
    monkeypatch.setattr(session_api, "follow_execution", _no_follow)

    sent = await http.client.post(
        "/api/sessions/messages",
        json={"session_id": session_id, "content": "你好", "thinking_effort": "fast"},
        headers=_bearer(account),
    )
    assert sent.status_code == 200, sent.text
    turn_id = await env.scalar(
        "SELECT id FROM session_turns WHERE session_id = :s AND status = 'queued'", s=session_id
    )
    admitted = list(requests.calls)
    requests.calls.clear()

    cancelled = await http.client.post(
        f"/api/sessions/{session_id}/turns/{turn_id}/cancel", headers=_bearer(account)
    )

    # 校验目标与模型选项（读）→ 按会话解析回合配置、校验模型配置（读）→ hook（事务之外）→ 入队（写）。
    assert admitted == [
        ("read", "preview_message"),
        ("read", "read_turn_config"),
        ("hook", "UserPromptSubmit"),
        ("write", "admit_message"),
    ]
    assert during_hook == [0]
    assert cancelled.status_code == 200, cancelled.text
    assert cancelled.json()["data"]["status"] == "interrupted"
    assert requests.calls == [
        ("read", "read_turn_execution"),
        ("write", "cancel_turn_execution"),
    ]
    stored = await env.scalar(
        "SELECT additional_context FROM session_inputs WHERE session_id = :s", s=session_id
    )
    assert stored == "[补充]"
    assert await _idle_in_transaction(env) == 0


async def _no_follow(handle: Any, read: Any) -> Any:
    yield {"type": "run_started", "turn_id": str(handle.turn_id)}
