"""数据库兜底的真实 PostgreSQL 回归（docs/short-transaction-design.md §5.4、§14、§18 第 11 步）。

- 新连接上的各项时限（pg_settings，即 SHOW 的取值）与配置一致：生产引擎（开发后端用的同一个 database.engine，测试进程里连测试库）、三种网关、
  Memory Worker 的保留清理、测试引擎；连接池大小按并发执行数推导；
- 等锁超时：等待方报错而不是挂起，网关换新事务重做一次（持锁方及时放手时重做成功），连接回到池里可复用；
  HTTP 请求得到 503 与中文错误；
- 单条语句超时报错、不重做；显式放宽的脚本（含记忆保留清理）不被误伤，放宽只在本事务内；
- 事务总时长：网关在语句边界截断并整体回滚，声明了更长总时长的脚本照常提交；
- 事务内空闲：卡住的工作单元被数据库断开、换新连接；超过 idle 超时的假模型调用期间回合照常完成（模型调用不在事务里）；
- 等连接超时报错。
时限取短值（Settings 的副本或 monkeypatch），数据真实提交、结束物理删除（team_pg 搭法）。
"""

import asyncio
import logging
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from sqlalchemy import text, update
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlalchemy.orm import Session

from core.config import Settings, settings
from core.errors import DatabaseTimeoutError
from core.event_bus import NullStreamBus
from database.engine import build_engine, milliseconds
from database.engine import engine as process_engine
from harness.app.ports import ModelEventKind, ModelStreamEvent, ModelTurnResult
from harness.app.uow_port import DetachedUnitOfWork, declared_limits, script_limits
from harness.bootstrap import default_harness, detached_unit_of_work
from harness.domain.messages import ToolCall
from memory.jobs.actions import MemoryRetentionRunner
from memory.jobs.retention import MemoryRetentionResult, MemoryRetentionService
from memory.jobs.service import cleanup_retention
from memory.repository import MemoryPhysicalDeleteCounts
from runtime import agent as agent_module
from runtime import execution
from session.models import SessionRecord
from session.repository import SessionRepository
from tests.fixtures.harness_factory import make_agent_runtime
from tests.fixtures.pg_engine import pg_engine
from tests.fixtures.request_uow import override_uow
from tests.fixtures.team_pg import TeamPg, team_pg_env
from workspace.models import WorkspaceMemberRecord

pytestmark = pytest.mark.anyio

_LIMIT_NAMES = ["lock_timeout", "statement_timeout", "idle_in_transaction_session_timeout"]
_RETRY_LOG = "换新事务重做一次"
# 不该挂住的等待与整个回合的时限。
LIMIT_SECONDS = 10.0


@pytest.fixture
async def env(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[TeamPg]:
    async for value in team_pg_env(monkeypatch):
        yield value


def _short(**overrides: Any) -> Settings:
    """短时限的配置副本：连接池 1 条常驻、溢出 1 条（run_max_local_executions=1）。"""
    values: dict[str, Any] = {
        "db_pool_size": 1,
        "run_max_local_executions": 1,
        "db_pool_timeout_seconds": 1,
        "db_lock_timeout_seconds": 0.5,
        "db_statement_timeout_seconds": 1.5,
        "db_idle_in_transaction_timeout_seconds": 1,
    }
    return settings.model_copy(update=values | overrides)


def _expected(config: Settings) -> dict[str, int]:
    return {
        "lock_timeout": milliseconds(config.db_lock_timeout_seconds),
        "statement_timeout": milliseconds(config.db_statement_timeout_seconds),
        "idle_in_transaction_session_timeout": milliseconds(
            config.db_idle_in_transaction_timeout_seconds
        ),
    }


@asynccontextmanager
async def _gateway(config: Settings) -> AsyncIterator[DetachedUnitOfWork]:
    """按 config 用生产的 build_engine 建引擎，交给组装根的独立网关（事务总时长取当时的 Settings）。"""
    engine = build_engine(config)
    try:
        yield detached_unit_of_work(
            async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
        )
    finally:
        await engine.dispose()


async def _state(env: TeamPg, pid: int) -> str | None:
    """另一条连接看到的 pid 的状态；连接已断开时为 None。"""
    return await env.scalar("SELECT state FROM pg_stat_activity WHERE pid = :pid", pid=pid)


async def _join_workspace(env: TeamPg) -> None:
    """用户成为工作区的正式成员：会话写权限按真实规则校验。"""
    async with env.sessions() as db:
        db.add(
            WorkspaceMemberRecord(
                workspace_id=env.workspace_id,
                user_id=env.user_id,
                role="owner",
                joined_at=datetime.now(UTC),
            )
        )
        await db.commit()


@asynccontextmanager
async def _holding_session_row(env: TeamPg) -> AsyncIterator[None]:
    """另一条连接在事务里持会话行的 FOR UPDATE，退出时回滚放锁。"""
    async with env.engine.connect() as holder:
        await holder.execute(
            text("SELECT id FROM sessions WHERE id = :id FOR UPDATE"), {"id": env.session_id}
        )
        try:
            yield
        finally:
            await holder.rollback()


# ---------- 事务脚本 ----------


def _limits_in_effect(db: Session) -> dict[str, int]:
    rows = db.execute(
        text("SELECT name, setting FROM pg_settings WHERE name = ANY(:names)"),
        {"names": _LIMIT_NAMES},
    )
    return {name: int(setting) for name, setting in rows}


def _backend_pid(db: Session) -> int:
    return int(db.execute(text("SELECT pg_backend_pid()")).scalar_one())


def _lock_session(db: Session, session_id: int) -> int:
    """生产的会话行加锁（FOR NO KEY UPDATE），被 FOR UPDATE 挡住。"""
    session = SessionRepository(db).get_for_update(session_id)
    assert session is not None
    return session.id


def _sleep(db: Session, seconds: float) -> str:
    db.execute(text("SELECT pg_sleep(:s)"), {"s": seconds})
    return "slept"


@script_limits(statement_seconds=3, transaction_seconds=5)
def _sleep_widened(db: Session, seconds: float) -> dict[str, int]:
    db.execute(text("SELECT pg_sleep(:s)"), {"s": seconds})
    return _limits_in_effect(db)


def _rename_then_sleep(
    db: Session, session_id: int, title: str, rounds: int, seconds: float
) -> None:
    db.execute(update(SessionRecord).where(SessionRecord.id == session_id).values(title=title))
    for _ in range(rounds):
        db.execute(text("SELECT pg_sleep(:s)"), {"s": seconds})


@script_limits(statement_seconds=1, transaction_seconds=5)
def _rename_then_sleep_widened(
    db: Session, session_id: int, title: str, rounds: int, seconds: float
) -> None:
    _rename_then_sleep(db, session_id, title, rounds, seconds)


def _stall(db: Session, seconds: float) -> str:
    """两条语句之间卡住（模拟脚本里的 CPU 或被阻塞的事件循环），事务停在 idle in transaction。"""
    db.execute(text("SELECT 1"))
    time.sleep(seconds)
    db.execute(text("SELECT 1"))
    return "stalled"


# ---------- 新连接上的时限与配置一致 ----------


async def test_new_connections_carry_configured_limits(
    env: TeamPg, monkeypatch: pytest.MonkeyPatch
) -> None:
    expected = _expected(settings)
    # 生产引擎：开发后端用的就是这一个（本进程的 database_url 已切到测试库），连接池按并发执行数推导。
    async with process_engine.connect() as conn:
        assert await conn.run_sync(_limits_in_effect) == expected
    assert process_engine.pool.size() == settings.db_pool_size
    assert process_engine.pool._max_overflow == settings.run_max_local_executions
    assert process_engine.pool._timeout == settings.db_pool_timeout_seconds

    # 三种网关都由组装根经同一个会话工厂构造，事务总时长取 Settings。
    harness = default_harness()
    detached = harness.detached_uow()
    assert await detached.read(_limits_in_effect) == expected
    assert await harness.request_uow().read(_limits_in_effect) == expected
    assert await harness.unit_of_work(NullStreamBus()).read(_limits_in_effect) == expected
    assert detached._transaction_seconds == settings.db_transaction_timeout_seconds

    # Memory Worker：main.py 把组装根的独立网关交给它；保留清理在脚本声明的放宽下执行。
    seen: dict[str, int] = {}

    def observe(self: MemoryRetentionService, **kwargs: Any) -> MemoryRetentionResult:
        seen.update(_limits_in_effect(self.repo.db))
        return MemoryRetentionResult(spaces_scanned=0, counts=MemoryPhysicalDeleteCounts())

    monkeypatch.setattr(MemoryRetentionService, "cleanup_batch", observe)
    await MemoryRetentionRunner(uow=detached).run_once(after_space_id=0)
    widened = declared_limits(cleanup_retention)
    assert widened is not None
    assert seen == expected | {"statement_timeout": milliseconds(widened.statement_seconds)}
    # 放宽只在那个事务里：同一个连接池的下一个工作单元回到全局值。
    assert await detached.read(_limits_in_effect) == expected

    # 测试引擎：tests/fixtures/pg_engine.py 与生产同源（共享连接的 PG 夹具都经它建引擎）。
    async with env.engine.connect() as conn:
        assert await conn.run_sync(_limits_in_effect) == expected
    probe = pg_engine(application_name=f"{env.app_name}-probe")
    try:
        async with probe.connect() as conn:
            assert await conn.run_sync(_limits_in_effect) == expected
    finally:
        await probe.dispose()


# ---------- 等锁 ----------


async def test_lock_wait_fails_instead_of_hanging_and_connection_is_reused(
    env: TeamPg, caplog: pytest.LogCaptureFixture
) -> None:
    async with _gateway(_short(db_lock_timeout_seconds=0.5)) as uow:
        pid = await uow.read(_backend_pid)
        async with _holding_session_row(env):
            started = time.monotonic()
            with pytest.raises(DatabaseTimeoutError) as caught:
                await uow.write(_lock_session, env.session_id)
            elapsed = time.monotonic() - started
        assert caught.value.details == {"reason": "lock_timeout"}
        assert caught.value.message == "数据库繁忙：等待数据锁超时，请稍后重试"
        # 两次尝试各等一个 lock_timeout 就报错，而不是一直挂着。
        assert 1.0 <= elapsed < LIMIT_SECONDS
        assert len([r for r in caplog.records if _RETRY_LOG in r.getMessage()]) == 1
        # 事务已回滚，连接回到池里、没有作废：下一个工作单元仍是同一个后端，且不停在事务中。
        assert await uow.read(_backend_pid) == pid
        assert await _state(env, pid) == "idle"
        assert await uow.write(_lock_session, env.session_id) == env.session_id


async def test_lock_conflict_succeeds_when_retried_after_holder_releases(env: TeamPg) -> None:
    retried = asyncio.Event()

    class _OnRetry(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            if _RETRY_LOG in record.getMessage():
                retried.set()

    handler = _OnRetry()
    logging.getLogger("database.uow").addHandler(handler)
    try:
        async with _gateway(_short(db_lock_timeout_seconds=1)) as uow:
            async with _holding_session_row(env):
                waiter = asyncio.create_task(uow.write(_lock_session, env.session_id))
                await asyncio.wait_for(retried.wait(), LIMIT_SECONDS)
            # 第一次等锁超时后持锁方放手：重做的事务拿到锁，调用方拿到结果，而不是错误。
            assert await asyncio.wait_for(waiter, LIMIT_SECONDS) == env.session_id
    finally:
        logging.getLogger("database.uow").removeHandler(handler)


async def test_http_request_blocked_on_a_lock_returns_503(env: TeamPg) -> None:
    from api.deps import get_current_active_user, get_current_workspace_id
    from main import create_app

    await _join_workspace(env)
    async with _gateway(_short(db_lock_timeout_seconds=0.3)) as uow:
        app = create_app()
        override_uow(app, uow)
        app.dependency_overrides[get_current_active_user] = lambda: SimpleNamespace(id=env.user_id)
        app.dependency_overrides[get_current_workspace_id] = lambda: env.workspace_id
        transport = httpx.ASGITransport(app=app)
        async with _holding_session_row(env):
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                response = await client.patch(
                    f"/api/sessions/{env.session_id}", json={"title": "改名"}
                )
    assert response.status_code == 503
    body = response.json()
    assert body["data"] is None
    assert body["error"] == {
        "message": "数据库繁忙：等待数据锁超时，请稍后重试",
        "details": {"reason": "lock_timeout"},
    }
    assert await env.scalar("SELECT title FROM sessions WHERE id = :id", id=env.session_id) == "团队"


async def test_database_timeout_during_authentication_is_503_not_401(env: TeamPg) -> None:
    """鉴权依赖把业务错误改写成 401 / 403；数据库时限不是业务结论，不能让客户端当作登录失效。"""
    from auth.actions import issue_tokens
    from auth.schemas import UserInfo
    from main import create_app

    await _join_workspace(env)
    user = UserInfo(
        id=env.user_id, username="tpg", email="tpg@test.local", created_at=datetime.now(UTC)
    )
    token = issue_tokens(user, env.workspace_id).access_token
    config = _short(db_pool_timeout_seconds=0.3)
    engine = build_engine(config)
    try:
        app = create_app()
        override_uow(app, detached_unit_of_work(async_sessionmaker(engine, expire_on_commit=False)))
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # 常驻与溢出各一条都被占着：鉴权的读脚本等不到连接。
            async with engine.connect() as first, engine.connect() as second:
                await first.execute(text("SELECT 1"))
                await second.execute(text("SELECT 1"))
                busy = await client.get(
                    "/api/sessions", headers={"Authorization": f"Bearer {token}"}
                )
            ok = await client.get("/api/sessions", headers={"Authorization": f"Bearer {token}"})
    finally:
        await engine.dispose()
    assert busy.status_code == 503
    assert busy.json()["error"] == {
        "message": "数据库繁忙：等待数据库连接超时，请稍后重试",
        "details": {"reason": "pool_timeout"},
    }
    assert ok.status_code == 200


# ---------- 单条语句与事务总时长 ----------


async def test_statement_timeout_fails_without_retry_and_widened_scripts_survive(
    env: TeamPg, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = _short(db_statement_timeout_seconds=0.6)
    async with _gateway(config) as uow:
        pid = await uow.read(_backend_pid)
        with pytest.raises(DatabaseTimeoutError) as caught:
            await uow.write(_sleep, 1.0)
        assert caught.value.details == {"reason": "statement_timeout"}
        assert not [r for r in caplog.records if _RETRY_LOG in r.getMessage()]

        # 显式放宽的脚本：同样长的语句照常完成；SET LOCAL 只在本事务内，同一连接的下一个工作单元回到全局值。
        assert (await uow.write(_sleep_widened, 1.0))["statement_timeout"] == 3000
        assert await uow.read(_limits_in_effect) == _expected(config)
        assert await uow.read(_backend_pid) == pid

        # 记忆保留清理（Memory Worker 的批量删除脚本）在同样的全局时限下不被误伤。
        def slow_cleanup(self: MemoryRetentionService, **kwargs: Any) -> MemoryRetentionResult:
            self.repo.db.execute(text("SELECT pg_sleep(1.0)"))
            return MemoryRetentionResult(spaces_scanned=0, counts=MemoryPhysicalDeleteCounts())

        monkeypatch.setattr(MemoryRetentionService, "cleanup_batch", slow_cleanup)
        result = await MemoryRetentionRunner(uow=uow).run_once(after_space_id=0)
        assert result.spaces_scanned == 0


async def test_transaction_deadline_rolls_back_and_widened_script_commits(
    env: TeamPg, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "db_transaction_timeout_seconds", 1.0)
    async with _gateway(_short()) as uow:
        started = time.monotonic()
        with pytest.raises(DatabaseTimeoutError) as caught:
            await uow.write(_rename_then_sleep, env.session_id, "超时改名", 8, 0.3)
        # 每条语句都在单条语句上限之内，是总时长在语句边界截断：第 5 条之前已过 1 秒。
        assert caught.value.details == {"reason": "transaction_timeout"}
        assert time.monotonic() - started < 2.0
        title = "SELECT title FROM sessions WHERE id = :id"
        assert await env.scalar(title, id=env.session_id) == "团队"

        await uow.write(_rename_then_sleep_widened, env.session_id, "放宽改名", 8, 0.3)
        assert await env.scalar(title, id=env.session_id) == "放宽改名"


# ---------- 事务内空闲 ----------


async def test_stalled_unit_is_disconnected_and_replaced(env: TeamPg) -> None:
    async with _gateway(_short(db_idle_in_transaction_timeout_seconds=0.5)) as uow:
        pid = await uow.read(_backend_pid)
        with pytest.raises(DatabaseTimeoutError) as caught:
            await uow.write(_stall, 1.0)
        assert caught.value.details == {"reason": "idle_in_transaction_timeout"}
        # 被数据库断开的连接已作废，下一个工作单元换新连接，没有停在事务中的连接。
        replaced = await uow.read(_backend_pid)
        assert replaced != pid
        assert await _state(env, replaced) == "idle"


class _SlowLLM:
    """模型替身：每次调用先等 seconds（比事务内空闲上限还长），再按脚本给出终局结果。"""

    provider = "anthropic"
    model = "claude-lead"

    def __init__(self, seconds: float, *steps: ModelTurnResult) -> None:
        self.seconds = seconds
        self.steps = list(steps)
        self.calls = 0

    async def stream(self, context: Any, settings: Any) -> AsyncIterator[ModelStreamEvent]:
        self.calls += 1
        await asyncio.sleep(self.seconds)
        step = ModelTurnResult(text="完成", stop_reason="end_turn")
        if self.steps:
            step = self.steps.pop(0)
        yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=step)


async def test_model_calls_longer_than_idle_timeout_leave_the_turn_intact(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """模型调用不在事务里：两次各 1.5 秒的模型调用（中间夹一次工具）都超过 1 秒的 idle 超时，回合照常完成。"""
    # 先改配置再建环境：本测试引擎（执行用的网关、调度器都在它上面）带 1 秒的 idle 超时。
    monkeypatch.setattr(settings, "db_idle_in_transaction_timeout_seconds", 1.0)
    monkeypatch.setattr(settings, "memory_recall_rollout_percent", 0)
    monkeypatch.setattr(settings, "memory_extraction_enabled", False)
    async for env in team_pg_env(monkeypatch):
        monkeypatch.setattr(
            agent_module, "launch_turn_execution", execution.launch_turn_execution
        )
        await _join_workspace(env)
        async with env.engine.connect() as conn:
            limits = await conn.run_sync(_limits_in_effect)
        assert limits["idle_in_transaction_session_timeout"] == 1000

        echo = ToolCall(id="e1", tool_name="echo", arguments={"text": "你好"})
        llm = _SlowLLM(
            1.5,
            ModelTurnResult(tool_calls=[echo], stop_reason="tool_use"),
            ModelTurnResult(text="写好了", stop_reason="end_turn"),
        )
        harness = env.harness()
        runtime = make_agent_runtime(
            user_id=env.user_id, workspace_id=env.workspace_id, harness=harness, llm=llm
        )
        handle = await runtime.start(env.session_id, "写本周周报")
        await env.scheduler.run_once(env.team_runtime(llm, harness=harness))
        running = execution._executions.get(handle.turn_id)
        if running is not None and running.task is not None:
            await asyncio.wait_for(
                asyncio.gather(running.task, return_exceptions=True), LIMIT_SECONDS
            )

        (turn,) = await env.rows(
            "SELECT status, end_reason FROM session_turns WHERE id = :t", t=handle.turn_id
        )
        assert (turn.status, turn.end_reason) == ("completed", "completed")
        assert llm.calls == 2
        roles = await env.rows(
            "SELECT role FROM session_messages WHERE turn_id = :t AND is_deleted = false "
            "ORDER BY id",
            t=handle.turn_id,
        )
        assert [row.role for row in roles] == ["user", "assistant", "tool", "assistant"]
        assert not [r for r in caplog.records if "idle_in_transaction" in r.getMessage()]


# ---------- 等连接 ----------


async def test_waiting_for_a_connection_is_bounded() -> None:
    config = _short(db_pool_timeout_seconds=0.3)
    engine = build_engine(config)
    uow = detached_unit_of_work(async_sessionmaker(engine, expire_on_commit=False))
    try:
        # 常驻 1 条加溢出 1 条都被占着：工作单元在 pool_timeout 内拿不到连接就报错。
        async with engine.connect() as first, engine.connect() as second:
            await first.execute(text("SELECT 1"))
            await second.execute(text("SELECT 1"))
            started = time.monotonic()
            with pytest.raises(DatabaseTimeoutError) as caught:
                await uow.read(_backend_pid)
            assert caught.value.details == {"reason": "pool_timeout"}
            assert time.monotonic() - started < LIMIT_SECONDS
        assert await uow.read(_backend_pid) > 0
    finally:
        await engine.dispose()
