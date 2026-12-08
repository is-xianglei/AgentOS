"""团队与队友激活的真实 PostgreSQL 测试搭法（docs/short-transaction-design.md §18）。

数据真实提交、用例结束物理删除；测试引擎设 application_name，数据库时限与生产同源（tests/fixtures/pg_engine.py），
锁等待到点报错而不是挂住，pg_stat_activity 的断言只看本测试的连接。执行包装层与事件流接到测试引擎与进程内事件流上；
调度器是测试自己的 RunScheduler（不启动后台循环，由 settle 逐轮驱动），装配走组装根的 Harness。
lead 回合由调度器认领后启动：默认把 lead 回合的执行接住（只记轮次、交还租约之前直接按完成收尾），需要真实跑
lead 的用例传 run_leads=True 的 team_runtime。
"""

import asyncio
import uuid
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field, replace
from typing import Any

import pytest
from sqlalchemy import delete, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.orm import Session

import database.engine  # noqa: F401  副作用注册全部映射与全局软删过滤
from agent.models import AgentRecord
from core.run_events import LocalRunEventStore
from harness.app.agent_service import ExecutionHandle
from harness.app.uow_port import Outcome
from harness.bootstrap import Harness, default_harness, run_scheduler_for
from runtime import agent as agent_module
from runtime import execution
from runtime import team as team_module
from runtime.scheduler import RunScheduler
from runtime.team import TeamRuntime
from sandbox.models import SandboxCommandRecord, SandboxRecord, SandboxReleaseRecord
from session.models import SessionRecord
from session.repository import SessionRepository
from session.service import derive_session_status
from team.repository import TeamRepository
from team.service import derive_member_status
from team_definition.models import TeamDefinitionRecord
from tools.models import ToolCallRecord
from tests.fixtures.fake_sandbox_driver import FakeSandboxDriver, fake_sandbox_config
from tests.fixtures.harness_factory import make_agent_runtime
from tests.fixtures.pg_engine import pg_engine
from user.models import UserRecord
from workflow.models import WorkflowRecord
from workspace.models import WorkspaceRecord

# 等本测试的执行全部结束的上限。
SETTLE_SECONDS = 10.0


@dataclass
class TeamPg:
    """一次用例的环境：测试引擎与会话工厂、事件流、调度器、装配，以及要清理的数据。"""

    engine: AsyncEngine
    sessions: async_sessionmaker[AsyncSession]
    app_name: str
    store: LocalRunEventStore
    scheduler: RunScheduler
    user_id: int
    workspace_id: int
    session_id: int
    lead_turns: list[uuid.UUID] = field(default_factory=list)
    # 用例里经准入新建的会话（Team 会话），认领范围要包含它们。
    extra_sessions: set[int] = field(default_factory=set)
    # 会话沙箱的内存替身驱动：本用例的沙箱、命令与文件都在它里面。
    sandbox_driver: FakeSandboxDriver = field(default_factory=FakeSandboxDriver)

    def harness(self, **overrides: Any) -> Harness:
        """组装根的默认装配，会话、调度器换成本测试的；默认不带作用域工具来源，会话沙箱用本用例的内存替身驱动
        （overrides 可换）。"""
        fields: dict[str, Any] = {
            "scoped_tools": (),
            "session_factory": self.sessions,
            "scheduler": self.scheduler,
            "sandbox_driver": lambda: self.sandbox_driver,
            "sandbox_config": fake_sandbox_config,
        }
        return replace(default_harness(), **{**fields, **overrides})

    def team_runtime(
        self,
        llm: Any,
        *,
        lead: Callable[[int, int], Any] | None = None,
        harness: Harness | None = None,
    ) -> TeamRuntime:
        """真实团队运行时：子代理运行器注入模型替身，lead 默认是真实主运行时（回合的执行是否被接住
        见 team_pg_env 的 run_leads）。"""
        built = harness or self.harness()

        def real_lead(user_id: int, workspace_id: int) -> Any:
            return make_agent_runtime(
                user_id=user_id, workspace_id=workspace_id, harness=built, llm=llm
            )

        def workflow(user_id: int, workspace_id: int) -> Any:
            raise AssertionError("团队测试没有 Workflow 会话")

        return TeamRuntime(
            uow=built.detached_uow(),
            runners=lambda *, bus: built.subagent_runner(bus=bus, llm=llm),
            teammates=built.teammate_runner,
            lead=lead or real_lead,
            workflow=workflow,
            leases=built.activation_leases(),
        )

    async def settle(self, runtime: TeamRuntime, *, seconds: float = SETTLE_SECONDS) -> None:
        """逐轮驱动调度器，直到没有新认领、本测试的执行全部结束、也没有待转发的提示。"""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + seconds
        while True:
            claimed = await self.scheduler.run_once(runtime)
            pending = [task for task in _local_tasks() if not task.done()]
            if pending:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    raise AssertionError("队友激活没有在限时内结束")
                await asyncio.wait(pending, timeout=remaining)
                continue
            if claimed == 0 and not self.scheduler._event.is_set():
                return
            self.scheduler._event.clear()
            if loop.time() > deadline:
                raise AssertionError("调度器在限时内一直有新认领")

    async def scalar(self, sql: str, **params: Any) -> Any:
        async with self.engine.connect() as conn:
            return (await conn.execute(text(sql), params)).scalar()

    async def rows(self, sql: str, **params: Any) -> list[Any]:
        async with self.engine.connect() as conn:
            return list((await conn.execute(text(sql), params)).all())


def _local_tasks() -> list[asyncio.Task[None]]:
    return [
        item.task for item in execution._executions.values() if item.task is not None
    ]


async def open_transactions(probe: AsyncEngine, app_name: str) -> list[tuple[int, str]]:
    """本测试的连接里正在事务中的（含 idle in transaction）：probe 是另一个 application_name 的引擎。"""
    sql = text(
        "SELECT pid, state FROM pg_stat_activity "
        "WHERE application_name = :app AND xact_start IS NOT NULL"
    )
    async with probe.connect() as conn:
        return [(row.pid, row.state) for row in await conn.execute(sql, {"app": app_name})]


# 判定「持着事务等待」的空闲下限：合法的事务脚本只在两条语句之间短暂空闲（毫秒级），超过这个时长才算挂着事务等别的。
HELD_IDLE_MS = 50


async def idle_in_transaction(engine: AsyncEngine, app_name: str) -> int:
    """本测试的连接里停在事务中超过 HELD_IDLE_MS 的个数（共享库里另有别的连接，只按 application_name 查）。

    探测与被测的短事务并发时，瞬时快照可能落在某个读脚本的两条语句之间；那不是「持着事务等待」，按空闲时长排除。
    """
    sql = text(
        "SELECT count(*) FROM pg_stat_activity WHERE application_name = :app "
        "AND state = 'idle in transaction' "
        "AND clock_timestamp() - state_change > make_interval(secs => :held / 1000.0)"
    )
    async with engine.connect() as conn:
        return int((await conn.execute(sql, {"app": app_name, "held": HELD_IDLE_MS})).scalar())


async def seed_user_session(sessions: async_sessionmaker[AsyncSession]) -> tuple[int, int, int]:
    suffix = uuid.uuid4().hex[:12]
    async with sessions() as db:
        user = UserRecord(email=f"tpg-{suffix}@test.local", username=f"tpg-{suffix}", password="x")
        workspace = WorkspaceRecord(
            name=f"tpg-{suffix}", slug=f"tpg-{suffix}", display_name="团队测试"
        )
        db.add_all([user, workspace])
        await db.flush()
        session = SessionRecord(title="团队", user_id=user.id, workspace_id=workspace.id)
        db.add(session)
        await db.flush()
        ids = (user.id, workspace.id, session.id)
        await db.commit()
    return ids


async def cleanup(engine: AsyncEngine, user_id: int, workspace_id: int) -> None:
    """物理删除本测试的数据：会话（级联消息、轮次、团队、成员、激活、任务、Workflow 回合）、Team 定义、Workflow、
    Agent、用户与工作区（Workflow 成员绑定按 RESTRICT 引用 Agent，先删 Workflow）。"""
    async with engine.begin() as conn:
        # 沙箱三张表按 RESTRICT 引用会话与工作区：先删它们，再删会话。
        sessions = select(SessionRecord.id).where(SessionRecord.user_id == user_id)
        sandboxes = select(SandboxRecord.id).where(SandboxRecord.session_id.in_(sessions))
        await conn.execute(
            delete(SandboxReleaseRecord).where(SandboxReleaseRecord.sandbox_id.in_(sandboxes))
        )
        await conn.execute(
            delete(SandboxCommandRecord).where(SandboxCommandRecord.session_id.in_(sessions))
        )
        await conn.execute(delete(SandboxRecord).where(SandboxRecord.session_id.in_(sessions)))
        await conn.execute(delete(SessionRecord).where(SessionRecord.user_id == user_id))
        await conn.execute(
            delete(TeamDefinitionRecord).where(TeamDefinitionRecord.workspace_id == workspace_id)
        )
        await conn.execute(
            delete(WorkflowRecord).where(WorkflowRecord.workspace_id == workspace_id)
        )
        await conn.execute(delete(AgentRecord).where(AgentRecord.workspace_id == workspace_id))
        await conn.execute(delete(UserRecord).where(UserRecord.id == user_id))
        await conn.execute(delete(WorkspaceRecord).where(WorkspaceRecord.id == workspace_id))


def scope_activation_claims(
    monkeypatch: pytest.MonkeyPatch, session_ids: Callable[[], set[int]]
) -> None:
    """共享开发库上只认领本测试会话的激活：别的会话的行在认领事务里只被短暂锁住、不被改动。

    认领脚本按全库扫描（生产语义）；测试在它锁出的行里只留本测试的，其余随事务结束放开。
    """
    original = TeamRepository.lock_runnable_activations

    def scoped(self: TeamRepository, limit: int) -> list[Any]:
        return [row for row in original(self, limit) if row.session_id in session_ids()]

    monkeypatch.setattr(TeamRepository, "lock_runnable_activations", scoped)


def scope_turn_claims(
    monkeypatch: pytest.MonkeyPatch, session_ids: Callable[[], set[int]]
) -> None:
    """只认领本测试会话里的 lead 回合：同一测试库上并发的其他用例的回合不被本测试的调度器启动。"""
    original = SessionRepository.lock_claimable_turns

    def scoped(self: SessionRepository, limit: int) -> list[Any]:
        return [row for row in original(self, limit) if row[0].session_id in session_ids()]

    monkeypatch.setattr(SessionRepository, "lock_claimable_turns", scoped)


async def team_pg_env(
    monkeypatch: pytest.MonkeyPatch, *, run_leads: bool = False
) -> AsyncIterator[TeamPg]:
    """用例环境：测试引擎、本测试的调度器，执行包装层与事件流接上。

    run_leads 为 False 时 lead 回合的执行被接住：调度器认领后只记下轮次，不跑模型；回合保持 running、租约交还，
    下一轮认领时不会再被启动（只认领一次，见 _launch_turn）。为 True 时真实启动 lead 执行。
    """
    app_name = f"agentos-team-test-{uuid.uuid4().hex[:8]}"
    engine = pg_engine(application_name=app_name)
    sessions = async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
    try:
        user_id, workspace_id, session_id = await seed_user_session(sessions)
    except Exception as exc:  # noqa: BLE001  任何连接错误都只用于决定跳过
        await engine.dispose()
        pytest.skip(f"PostgreSQL 不可达(AGENTOS_DATABASE_URL): {type(exc).__name__}")
    store = LocalRunEventStore(maxlen=5000)
    monkeypatch.setattr(execution, "get_run_event_store", lambda: store)
    monkeypatch.setattr(team_module, "get_run_event_store", lambda: store)
    env = TeamPg(
        engine=engine,
        sessions=sessions,
        app_name=app_name,
        store=store,
        scheduler=run_scheduler_for(sessions),
        user_id=user_id,
        workspace_id=workspace_id,
        session_id=session_id,
    )

    real_launch = agent_module.launch_turn_execution

    async def _launch_turn(**kwargs: Any) -> ExecutionHandle:
        # 认领照常提交；不真的跑 lead 时记下轮次即可（租约保持到用例结束，不会被再认领）。
        env.lead_turns.append(kwargs["turn_id"])
        if run_leads:
            return await real_launch(**kwargs)
        return ExecutionHandle(kwargs["turn_id"], kwargs["session_id"], 0, "0-0")

    monkeypatch.setattr(agent_module, "launch_turn_execution", _launch_turn)
    scope_activation_claims(monkeypatch, lambda: _owned_sessions(env))
    scope_turn_claims(monkeypatch, lambda: _owned_sessions(env))
    try:
        yield env
    finally:
        await execution.shutdown_executions()
        await cleanup(engine, user_id, workspace_id)
        await engine.dispose()


def _owned_sessions(env: TeamPg) -> set[int]:
    """本测试的会话：种下的那个，加上用例里经准入新建的（同一用户）。"""
    return {env.session_id, *env.extra_sessions}


def tool_ctx(uow: Any, base: Any, *, hints: Any = None) -> Any:
    """测试用的工具上下文：读写各经一次短事务执行，唤醒提示交给调度器（模拟运行时的注入）。"""

    def as_outcome(db: Any, script: Any, /, *args: Any, **kwargs: Any) -> Any:
        return Outcome(script(db, *args, **kwargs))

    async def write(script: Any, /, *args: Any, **kwargs: Any) -> Any:
        return await uow.write(None, as_outcome, script, *args, **kwargs)

    async def read(script: Any, /, *args: Any, **kwargs: Any) -> Any:
        return await uow.read(script, *args, **kwargs)

    return replace(base, read=read, write=write, wake=None if hints is None else hints.hint)


def insert_tool_call(
    db: Session, session_id: int, tool_name: str, input_args: dict[str, Any]
) -> None:
    """在调用方的事务里插一条 tool_calls 行（不提交）：外键检查对会话行持 KEY SHARE，模拟持有它的长事务。"""
    db.add(
        ToolCallRecord(
            session_id=session_id, tool_name=tool_name, input_args=input_args, status="running"
        )
    )
    db.flush()


async def member_activation(env: TeamPg, name: str) -> uuid.UUID | None:
    """成员最近一次激活的 ID（写者槽里的就是最近一次），与团队接口的 activation_id 同一口径。"""
    return await env.scalar(
        "SELECT a.id FROM team_activations a JOIN team_members m ON m.id = a.member_id "
        "WHERE m.session_id = :s AND m.name = :n "
        "ORDER BY a.created_at DESC, a.status IN ('queued', 'running') DESC LIMIT 1",
        s=env.session_id,
        n=name,
    )


async def member_status(env: TeamPg, name: str) -> str | None:
    """成员的派生状态（与团队接口同一个函数）：生命周期加最近一次激活的状态。"""
    row = await env.rows(
        "SELECT m.lifecycle, (SELECT a.status FROM team_activations a WHERE a.member_id = m.id "
        "ORDER BY a.created_at DESC, a.status IN ('queued', 'running') DESC LIMIT 1) "
        "AS activation_status "
        "FROM team_members m WHERE m.session_id = :s AND m.name = :n",
        s=env.session_id,
        n=name,
    )
    if not row:
        return None
    return derive_member_status(row[0].lifecycle, row[0].activation_status)


async def session_status(engine: AsyncEngine, session_id: int) -> str:
    """会话的派生状态（与会话接口同一个函数）：生命周期加最近一轮的状态与终态原因。"""
    async with engine.connect() as conn:
        row = (
            await conn.execute(
                text(
                    "SELECT s.lifecycle, t.status, t.end_reason FROM sessions s "
                    "LEFT JOIN LATERAL (SELECT status, end_reason FROM session_turns "
                    "WHERE session_id = s.id ORDER BY started_message_id DESC LIMIT 1) t ON true "
                    "WHERE s.id = :s"
                ),
                {"s": session_id},
            )
        ).one()
    return derive_session_status(row.lifecycle, row.status, row.end_reason)


async def history(env: TeamPg, member_name: str) -> list[tuple[str, Any]]:
    """成员按写入顺序的历史。"""
    rows = await env.rows(
        "SELECT m.role, m.content FROM team_member_messages m "
        "JOIN team_members t ON t.id = m.member_id "
        "WHERE t.session_id = :s AND t.name = :n AND m.is_deleted = false ORDER BY m.id",
        s=env.session_id,
        n=member_name,
    )
    return [(row.role, row.content) for row in rows]


__all__ = [
    "TeamPg",
    "tool_ctx",
    "cleanup",
    "history",
    "idle_in_transaction",
    "insert_tool_call",
    "member_activation",
    "member_status",
    "open_transactions",
    "scope_activation_claims",
    "scope_turn_claims",
    "seed_user_session",
    "session_status",
    "team_pg_env",
]
