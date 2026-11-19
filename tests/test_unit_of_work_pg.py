"""工作单元网关（database/uow.py）的真实 PostgreSQL 回归（docs/short-transaction-design.md §18 第 1 步）。

- 围栏：持有者不符、租约过期、状态不允许任一不满足即抛 LeaseLostError，脚本不执行、事件总线停写；
- 取消方持轮次 FOR UPDATE 时，checkpoint 围栏等它提交后发现失租；检查点与 KEY SHARE 兼容、终态不兼容；
- 事件与唤醒提示只在提交之后按序交出，回滚（脚本异常、提交失败）一条不发；
- 读脚本跑在 REPEATABLE READ 只读事务里，任何写入都被数据库拒绝；
- 脚本交回的值（直接、嵌在容器或 dataclass 里）含 ORM 实例即抛 TypeError 并回滚；由实例构造的值对象照常通过；
- 调用方被取消时工作单元照常跑完再重抛，之后本测试的连接没有 idle in transaction；工作单元的异常结局（含失租）
  由网关取走并记日志，不交给事件循环的异常处理器；
- 脚本里再检出连接被 G1 拦下；慢脚本记 G2 告警；
- 不属于任何执行的网关：脚本交回事件或唤醒提示、带围栏写入都报错回滚，不静默丢弃。
数据真实提交，结束时物理删除；连接设 application_name、带与生产同源的 lock_timeout，pg_stat_activity 只看本测试的连接
（共享开发库里另有无关的连接，按全局计数会误报）。
"""

import asyncio
import contextlib
import logging
import uuid
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass
from datetime import timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import BaseModel
from sqlalchemy import delete, func, select, text, update
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import Session

import database.engine  # noqa: F401  副作用注册全部映射与全局软删过滤
from core.config import settings
from core.errors import AgentException, LeaseLostError
from core.events import BusEvent, RunEvent, RuntimeEvent
from core.wake import RunKind, WakeHint
from database.uow import NestedConnectionError, SqlUnitOfWork
from harness.app.uow_port import Outcome, RunFence
from harness.bootstrap import detached_unit_of_work, sql_unit_of_work
from session.models import SessionMessage, SessionRecord, SessionTurnRecord
from team.models import TeamActivationRecord, TeamMemberRecord
from tests.fixtures.pg_engine import pg_engine
from user.models import UserRecord
from workspace.models import WorkspaceRecord

pytestmark = pytest.mark.anyio

OWNER = "uow-test-owner"
# 等另一条连接进入锁等待的上限；超时说明它没有被行锁挡住。
LOCK_WAIT_SECONDS = 5.0
# 外层取消后观察工作单元是否仍在等锁的时长。
CANCEL_SETTLE_SECONDS = 0.3
_RUN_MODELS = {"turn": SessionTurnRecord, "activation": TeamActivationRecord}


class RecordingBus:
    """事件总线替身：按序记下事件与失租通知；probe 在每次 emit 时另开连接读库，验证事件晚于提交。"""

    def __init__(self) -> None:
        self.events: list[BusEvent] = []
        self.lease_lost = 0
        self.probe: Callable[[], Awaitable[Any]] | None = None
        self.probed: list[Any] = []

    async def emit(self, event: BusEvent) -> None:
        if self.probe is not None:
            self.probed.append(await self.probe())
        self.events.append(event)

    def mark_lease_lost(self) -> None:
        self.lease_lost += 1


class RecordingHints:
    """调度器提示口替身：只记录。"""

    def __init__(self) -> None:
        self.wakes: list[WakeHint] = []

    def hint(self, wake: WakeHint) -> None:
        self.wakes.append(wake)


def _lease_until(seconds: float) -> Any:
    """以数据库时钟计算的租约到期时间，避免本机与数据库时钟漂移影响判定。"""
    return func.clock_timestamp() + timedelta(seconds=seconds)


async def _seed(db: AsyncSession) -> dict[str, Any]:
    """用户、工作区、会话、一个持租约的轮次，以及一个持租约的队友激活。"""
    suffix = uuid.uuid4().hex[:12]
    user = UserRecord(email=f"uow-{suffix}@test.local", username=f"uow-{suffix}", password="x")
    workspace = WorkspaceRecord(
        name=f"uow-{suffix}", slug=f"uow-{suffix}", display_name="工作单元测试"
    )
    db.add_all([user, workspace])
    await db.flush()
    session = SessionRecord(title="工作单元", user_id=user.id, workspace_id=workspace.id)
    db.add(session)
    await db.flush()
    message = SessionMessage(session_id=session.id, role="user", content="开始")
    member = TeamMemberRecord(session_id=session.id, name="reviewer", role="审阅")
    db.add_all([message, member])
    await db.flush()
    turn = SessionTurnRecord(
        session_id=session.id,
        user_id=user.id,
        workspace_id=workspace.id,
        status="running",
        started_message_id=message.id,
        lease_owner=OWNER,
        lease_expires_at=_lease_until(60),
    )
    activation = TeamActivationRecord(
        session_id=session.id,
        member_id=member.id,
        status="running",
        lease_owner=OWNER,
        lease_expires_at=_lease_until(60),
    )
    db.add_all([turn, activation])
    await db.flush()
    return {
        "user_id": user.id,
        "workspace_id": workspace.id,
        "session_id": session.id,
        "run_ids": {"turn": turn.id, "activation": activation.id},
    }


@pytest.fixture
async def env():
    app_name = f"agentos-uow-test-{uuid.uuid4().hex[:8]}"
    engine = pg_engine(application_name=app_name)
    sessions = async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
    try:
        async with sessions() as db:
            seeded = await _seed(db)
            await db.commit()
    except Exception as exc:  # noqa: BLE001  任何连接错误都只用于决定跳过
        await engine.dispose()
        pytest.skip(f"PostgreSQL 不可达(AGENTOS_DATABASE_URL): {type(exc).__name__}")
    bus = RecordingBus()
    hints = RecordingHints()
    uow = sql_unit_of_work(sessions, bus=bus, hints=hints)
    try:
        yield SimpleNamespace(
            engine=engine,
            app_name=app_name,
            sessions=sessions,
            uow=uow,
            bus=bus,
            hints=hints,
            **seeded,
        )
    finally:
        # 会话删除时级联删掉消息、轮次、成员与激活，之后才能删用户与工作区。
        async with engine.begin() as conn:
            await conn.execute(
                delete(SessionRecord).where(SessionRecord.id == seeded["session_id"])
            )
            await conn.execute(delete(UserRecord).where(UserRecord.id == seeded["user_id"]))
            await conn.execute(
                delete(WorkspaceRecord).where(WorkspaceRecord.id == seeded["workspace_id"])
            )
        await engine.dispose()


async def _update_run(env: SimpleNamespace, kind: RunKind, **values: Any) -> None:
    model = _RUN_MODELS[kind]
    async with env.engine.begin() as conn:
        await conn.execute(update(model).where(model.id == env.run_ids[kind]).values(**values))


async def _event_offset(env: SimpleNamespace, kind: RunKind) -> int:
    """另开连接读运行行的 last_event_offset：只看得到已提交的数据。"""
    model = _RUN_MODELS[kind]
    async with env.engine.connect() as conn:
        stmt = select(model.last_event_offset).where(model.id == env.run_ids[kind])
        return (await conn.execute(stmt)).scalar_one()


async def _backend_pid(conn: Any) -> int:
    return (await conn.execute(text("SELECT pg_backend_pid()"))).scalar_one()


async def _wait_until_blocked(env: SimpleNamespace, *, other_than: int) -> None:
    """轮询 pg_stat_activity，直到本测试另一条连接（工作单元的连接）进入锁等待。"""
    sql = text(
        "SELECT count(*) FROM pg_stat_activity "
        "WHERE application_name = :app AND wait_event_type = 'Lock' AND pid <> :pid"
    )
    loop = asyncio.get_running_loop()
    deadline = loop.time() + LOCK_WAIT_SECONDS
    async with env.engine.connect() as probe:
        while loop.time() < deadline:
            if await probe.scalar(sql, {"app": env.app_name, "pid": other_than}):
                return
            await asyncio.sleep(0.05)
    raise AssertionError("工作单元的连接没有进入锁等待")


# ---- 事务脚本：同步函数，收同步 Session ----


def _bump_offset(
    db: Session, kind: RunKind, run_id: uuid.UUID, calls: list[str], events: int = 0
) -> Outcome[str]:
    """写脚本：运行行的 last_event_offset 加一，交回 events 个事件与一个唤醒提示。"""
    calls.append(kind)
    model = _RUN_MODELS[kind]
    db.execute(
        update(model)
        .where(model.id == run_id)
        .values(last_event_offset=model.last_event_offset + 1)
    )
    return Outcome(
        value="done",
        events=tuple(RunEvent(type=f"probe-{i}", turn_id=str(run_id)) for i in range(events)),
        wake=(WakeHint(kind, run_id),),
    )


def _bump_then_raise(db: Session, run_id: uuid.UUID, calls: list[str]) -> Outcome[str]:
    _bump_offset(db, "turn", run_id, calls, events=2)
    raise RuntimeError("脚本执行到一半失败")


def _bump_with_dangling_message(db: Session, run_id: uuid.UUID, calls: list[str]) -> Outcome[str]:
    """flush 成功、提交失败：started_message_id 的外键延迟到提交时检查。"""
    outcome = _bump_offset(db, "turn", run_id, calls, events=2)
    db.execute(
        update(SessionTurnRecord)
        .where(SessionTurnRecord.id == run_id)
        .values(started_message_id=-1)
    )
    return outcome


def _lock_session_row(db: Session, session_id: int) -> Outcome[None]:
    """写脚本：锁会话行；会话行被别的连接锁着时，脚本带着围栏锁在这里等。"""
    db.execute(select(SessionRecord.id).where(SessionRecord.id == session_id).with_for_update())
    return Outcome(None)


def _not_an_outcome(db: Session) -> str:
    return "plain"


def _outcome_from_read(db: Session) -> Outcome[int]:
    return Outcome(db.execute(text("SELECT 1")).scalar_one())


def _transaction_settings(db: Session) -> tuple[str, str]:
    row = db.execute(
        text(
            "SELECT current_setting('transaction_isolation'), "
            "current_setting('transaction_read_only')"
        )
    ).one()
    return row[0], row[1]


def _write_in_read(db: Session, run_id: uuid.UUID, how: str) -> None:
    if how == "statement":
        db.execute(
            update(SessionTurnRecord)
            .where(SessionTurnRecord.id == run_id)
            .values(last_event_offset=SessionTurnRecord.last_event_offset + 1)
        )
        return
    turn = db.get(SessionTurnRecord, run_id)
    assert turn is not None
    turn.last_event_offset += 1


def _second_connection_in_write(db: Session, run_id: uuid.UUID, calls: list[str]) -> Outcome[str]:
    """绕过静态规则在脚本里另开连接：G1 应在检出时拦下，前面的写入随之回滚。"""
    outcome = _bump_offset(db, "turn", run_id, calls, events=1)
    with db.get_bind().connect() as conn:
        conn.execute(text("SELECT 1"))
    return outcome


def _second_connection_in_read(db: Session) -> int:
    with db.get_bind().connect() as conn:
        return conn.execute(text("SELECT 1")).scalar_one()


def _sleep_briefly(db: Session) -> None:
    db.execute(text("SELECT pg_sleep(0.15)"))


# ---- 围栏 ----


@pytest.mark.parametrize("kind", ["turn", "activation"])
async def test_fenced_write_commits_before_events_and_hints(env: SimpleNamespace, kind: RunKind):
    """围栏通过：脚本执行并提交，事件按序发出时数据已提交，之后交出唤醒提示。"""
    calls: list[str] = []
    env.bus.probe = lambda: _event_offset(env, kind)
    fence = RunFence(kind, env.run_ids[kind], OWNER)

    value = await env.uow.write(fence, _bump_offset, kind, env.run_ids[kind], calls, events=3)

    assert value == "done"
    assert calls == [kind]
    assert [event.type for event in env.bus.events] == ["probe-0", "probe-1", "probe-2"]
    assert env.bus.probed == [1, 1, 1]
    assert env.hints.wakes == [WakeHint(kind, env.run_ids[kind])]
    assert env.bus.lease_lost == 0


@pytest.mark.parametrize("kind", ["turn", "activation"])
@pytest.mark.parametrize(
    ("violation", "values"),
    [
        ("owner", {"lease_owner": "another-owner"}),
        ("owner", {"lease_owner": None, "lease_expires_at": None}),
        ("expired", {"lease_expires_at": _lease_until(-1)}),
        ("status", {"status": "interrupted"}),
    ],
)
async def test_fence_violation_rejects_before_script(
    env: SimpleNamespace, kind: RunKind, violation: str, values: dict[str, Any]
):
    """围栏三项任一不满足：抛 LeaseLostError，脚本不执行，回滚后通知事件总线，事件与提示一条不发。"""
    await _update_run(env, kind, **values)
    calls: list[str] = []
    fence = RunFence(kind, env.run_ids[kind], OWNER)

    with pytest.raises(LeaseLostError) as caught:
        await env.uow.write(fence, _bump_offset, kind, env.run_ids[kind], calls, events=1)

    assert caught.value.details["reason"] == violation
    assert calls == []
    assert env.bus.lease_lost == 1
    assert env.bus.events == []
    assert env.hints.wakes == []
    assert await _event_offset(env, kind) == 0


async def test_fence_on_missing_run_is_lease_lost(env: SimpleNamespace):
    calls: list[str] = []
    fence = RunFence("turn", uuid.uuid4(), OWNER)

    with pytest.raises(LeaseLostError) as caught:
        await env.uow.write(fence, _bump_offset, "turn", env.run_ids["turn"], calls)

    assert caught.value.details["reason"] == "missing"
    assert calls == []
    assert env.bus.lease_lost == 1


async def test_fence_allows_listed_statuses(env: SimpleNamespace):
    """allow 决定哪些状态可写：终态脚本可以显式放行挂起中的轮次。"""
    await _update_run(env, "turn", status="awaiting_interaction")
    calls: list[str] = []
    fence = RunFence(
        "turn",
        env.run_ids["turn"],
        OWNER,
        lock="terminal",
        allow=frozenset({"running", "awaiting_interaction"}),
    )

    assert await env.uow.write(fence, _bump_offset, "turn", env.run_ids["turn"], calls) == "done"
    assert calls == ["turn"]


async def test_checkpoint_waits_for_canceller_then_loses_lease(env: SimpleNamespace):
    """取消方持轮次 FOR UPDATE 清租约：checkpoint 围栏等它提交，随后读到新值而失租，脚本不执行。"""
    turn_id = env.run_ids["turn"]
    calls: list[str] = []
    async with env.engine.connect() as canceller:
        canceller_pid = await _backend_pid(canceller)
        await canceller.execute(
            select(SessionTurnRecord.id).where(SessionTurnRecord.id == turn_id).with_for_update()
        )
        await canceller.execute(
            update(SessionTurnRecord)
            .where(SessionTurnRecord.id == turn_id)
            .values(status="interrupted", lease_owner=None, lease_expires_at=None)
        )
        fence = RunFence("turn", turn_id, OWNER)
        task = asyncio.create_task(
            env.uow.write(fence, _bump_offset, "turn", turn_id, calls, events=1)
        )
        await _wait_until_blocked(env, other_than=canceller_pid)
        assert not task.done()
        await canceller.commit()

    with pytest.raises(LeaseLostError) as caught:
        await task
    assert caught.value.details["reason"] == "owner"
    assert calls == []
    assert env.bus.lease_lost == 1
    assert env.bus.events == []


@pytest.mark.parametrize(("lock", "key_share_blocked"), [("checkpoint", False), ("terminal", True)])
async def test_fence_lock_level_against_key_share(
    env: SimpleNamespace, lock: str, key_share_blocked: bool
):
    """检查点取 FOR NO KEY UPDATE，与外键检查、入队握手的 KEY SHARE 兼容；终态取 FOR UPDATE，排斥它。"""
    turn_id = env.run_ids["turn"]
    fence = RunFence("turn", turn_id, OWNER, lock=lock)
    key_share = text("SELECT id FROM session_turns WHERE id = :id FOR KEY SHARE NOWAIT")
    async with env.engine.connect() as blocker:
        blocker_pid = await _backend_pid(blocker)
        await blocker.execute(
            select(SessionRecord.id).where(SessionRecord.id == env.session_id).with_for_update()
        )
        task = asyncio.create_task(env.uow.write(fence, _lock_session_row, env.session_id))
        # 工作单元已过围栏、持着轮次行锁，在脚本里等会话行。
        await _wait_until_blocked(env, other_than=blocker_pid)
        async with env.engine.connect() as prober:
            if key_share_blocked:
                with pytest.raises(DBAPIError) as caught:
                    await prober.execute(key_share, {"id": turn_id})
                assert caught.value.orig.sqlstate == "55P03"
            else:
                await prober.execute(key_share, {"id": turn_id})
            await prober.rollback()
        await blocker.commit()

    assert await task is None


# ---- 提交后才交出事件与提示 ----


@pytest.mark.parametrize(
    ("script", "error"),
    [(_bump_then_raise, RuntimeError), (_bump_with_dangling_message, IntegrityError)],
)
async def test_rollback_emits_nothing(
    env: SimpleNamespace, script: Callable[..., Outcome[str]], error: type[Exception]
):
    """脚本抛错或提交失败都回滚：写入不可见，事件与提示一条不发，也不算失租。"""
    calls: list[str] = []
    fence = RunFence("turn", env.run_ids["turn"], OWNER)

    with pytest.raises(error):
        await env.uow.write(fence, script, env.run_ids["turn"], calls)

    assert calls == ["turn"]
    assert await _event_offset(env, "turn") == 0
    assert env.bus.events == []
    assert env.hints.wakes == []
    assert env.bus.lease_lost == 0


async def test_write_requires_outcome(env: SimpleNamespace):
    with pytest.raises(TypeError, match="必须返回 Outcome"):
        await env.uow.write(None, _not_an_outcome)


# ---- 读脚本 ----


async def test_read_runs_in_repeatable_read_read_only(env: SimpleNamespace):
    assert await env.uow.read(_transaction_settings) == ("repeatable read", "on")


@pytest.mark.parametrize("how", ["statement", "orm"])
async def test_read_script_cannot_write(env: SimpleNamespace, how: str):
    """读脚本里的写语句与未 flush 的 ORM 改动都由只读事务拒绝，而不是被静默丢弃。"""
    with pytest.raises(DBAPIError) as caught:
        await env.uow.read(_write_in_read, env.run_ids["turn"], how)

    assert caught.value.orig.sqlstate == "25006"
    assert await _event_offset(env, "turn") == 0


async def test_read_rejects_outcome(env: SimpleNamespace):
    with pytest.raises(TypeError, match="不得返回 Outcome"):
        await env.uow.read(_outcome_from_read)


# ---- R8 运行时部分：ORM 实例不得离开会话 ----


@dataclass(frozen=True)
class _Holder:
    label: str
    item: Any


class _TurnView(BaseModel):
    """由 ORM 实例经 from_attributes 构造的值对象。"""

    model_config = {"from_attributes": True}

    id: uuid.UUID
    status: str
    last_event_offset: int


# 把轮次实例放进各种形状：直接返回、嵌在容器里、嵌在 dataclass 里、多层混合。
_ENTITY_SHAPES: dict[str, Callable[[SessionTurnRecord], Any]] = {
    "direct": lambda turn: turn,
    "list": lambda turn: [1, "a", turn],
    "dict_value": lambda turn: {"turns": (turn,)},
    "dict_key": lambda turn: {turn: 1},
    "set": lambda turn: frozenset({turn}),
    "dataclass": lambda turn: _Holder("x", turn),
    "nested": lambda turn: {"page": [_Holder("x", [turn])]},
}


def _load_turn(db: Session, run_id: uuid.UUID) -> SessionTurnRecord:
    turn = db.get(SessionTurnRecord, run_id)
    assert turn is not None
    return turn


def _bump_returning(db: Session, run_id: uuid.UUID, shape: str) -> Outcome[Any]:
    """写脚本：先改运行行，再按 shape 交回含实例的值；检查失败时这次改动随事务回滚。"""
    turn = _load_turn(db, run_id)
    turn.last_event_offset += 1
    return Outcome(_ENTITY_SHAPES[shape](turn))


def _bump_with_entity_event(db: Session, run_id: uuid.UUID) -> Outcome[None]:
    turn = _load_turn(db, run_id)
    turn.last_event_offset += 1
    return Outcome(None, events=(RuntimeEvent("probe", data={"turn": turn}),))


def _read_returning(db: Session, run_id: uuid.UUID, shape: str) -> Any:
    return _ENTITY_SHAPES[shape](_load_turn(db, run_id))


def _bump_returning_view(db: Session, run_id: uuid.UUID) -> Outcome[_TurnView]:
    turn = _load_turn(db, run_id)
    turn.last_event_offset += 1
    db.flush()
    return Outcome(_TurnView.model_validate(turn))


def _read_views(db: Session, run_id: uuid.UUID) -> list[Any]:
    """读脚本：值对象放进容器与 dataclass，再带一个自引用的列表，检查不得因环而不停。"""
    view = _TurnView.model_validate(_load_turn(db, run_id))
    cyclic: list[Any] = [view]
    cyclic.append(cyclic)
    return [view, {"views": (view,)}, _Holder("x", view), cyclic]


@pytest.mark.parametrize("shape", sorted(_ENTITY_SHAPES))
async def test_write_rejects_entity_in_value(env: SimpleNamespace, shape: str):
    """写脚本的返回值含 ORM 实例：抛 TypeError（带脚本名与位置），写入回滚，事件与提示一条不发。"""
    with pytest.raises(TypeError, match=r"_bump_returning 的返回值.* 是 ORM 实例 SessionTurnRecord"):
        await env.uow.write(None, _bump_returning, env.run_ids["turn"], shape)

    assert await _event_offset(env, "turn") == 0
    assert env.bus.events == []
    assert env.hints.wakes == []


async def test_write_rejects_entity_in_events(env: SimpleNamespace):
    with pytest.raises(TypeError, match=r"_bump_with_entity_event 的事件\[0\]\.data\['turn'\]"):
        await env.uow.write(None, _bump_with_entity_event, env.run_ids["turn"])

    assert await _event_offset(env, "turn") == 0
    assert env.bus.events == []


@pytest.mark.parametrize("shape", sorted(_ENTITY_SHAPES))
async def test_read_rejects_entity_in_value(env: SimpleNamespace, shape: str):
    with pytest.raises(TypeError, match=r"_read_returning 的返回值.* 是 ORM 实例 SessionTurnRecord"):
        await env.uow.read(_read_returning, env.run_ids["turn"], shape)


async def test_value_objects_built_from_entities_pass(env: SimpleNamespace):
    """经 from_attributes 由实例构造的 Pydantic 值对象照常通过；容器里的环不让检查卡住。"""
    turn_id = env.run_ids["turn"]

    view = await env.uow.write(None, _bump_returning_view, turn_id)
    values = await env.uow.read(_read_views, turn_id)

    assert view == _TurnView(id=turn_id, status="running", last_event_offset=1)
    assert await _event_offset(env, "turn") == 1
    assert values[0] == view
    assert values[3][1] is values[3]


# ---- 取消延后到工作单元结束 ----


async def _idle_in_transaction(env: SimpleNamespace) -> int:
    sql = text(
        "SELECT count(*) FROM pg_stat_activity "
        "WHERE application_name = :app AND state LIKE 'idle in transaction%'"
    )
    async with env.engine.connect() as probe:
        return await probe.scalar(sql, {"app": env.app_name})


async def test_cancelled_caller_waits_for_unit_then_reraises(env: SimpleNamespace):
    """脚本等锁时调用方被取消（两次）：工作单元照常跑完、提交并发出事件，之后才把取消重抛给调用方。"""
    turn_id = env.run_ids["turn"]
    calls: list[str] = []
    async with env.engine.connect() as blocker:
        blocker_pid = await _backend_pid(blocker)
        await blocker.execute(
            select(SessionTurnRecord.id).where(SessionTurnRecord.id == turn_id).with_for_update()
        )
        task = asyncio.create_task(
            env.uow.write(None, _bump_offset, "turn", turn_id, calls, events=1)
        )
        await _wait_until_blocked(env, other_than=blocker_pid)
        task.cancel()
        await asyncio.sleep(CANCEL_SETTLE_SECONDS)
        task.cancel()
        await asyncio.sleep(CANCEL_SETTLE_SECONDS)
        assert not task.done()
        await blocker.commit()

    with pytest.raises(asyncio.CancelledError):
        await task
    assert calls == ["turn"]
    assert await _event_offset(env, "turn") == 1
    assert [event.type for event in env.bus.events] == ["probe-0"]
    assert env.hints.wakes == [WakeHint("turn", turn_id)]
    assert await _idle_in_transaction(env) == 0


@contextlib.contextmanager
def _loop_exceptions() -> Iterator[list[dict[str, Any]]]:
    """记下交给事件循环异常处理器的上下文（未取走的任务异常、shield 另报的异常都走这里）。"""
    loop = asyncio.get_running_loop()
    previous = loop.get_exception_handler()
    seen: list[dict[str, Any]] = []
    loop.set_exception_handler(lambda _loop, context: seen.append(context))
    try:
        yield seen
    finally:
        loop.set_exception_handler(previous)


def _discarded(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    """网关为已取消的调用方记下的工作单元结局（等锁时另有慢脚本告警，不在此列）。"""
    return [
        r
        for r in caplog.records
        if r.name == "database.uow" and r.getMessage().startswith("调用方已取消")
    ]


async def test_cancelled_caller_takes_lease_lost_outcome_itself(
    env: SimpleNamespace, caplog: pytest.LogCaptureFixture
):
    """执行体先从事件总线发现失租、取消了自己（_lose_lease 在执行任务里调 cancel），紧接着的写在内部任务开始前
    就被取消：围栏失租的结局由网关取走、记一条信息日志，不交给事件循环；调用方照常收到取消。"""
    turn_id = env.run_ids["turn"]
    await _update_run(env, "turn", lease_owner="another-owner")
    calls: list[str] = []

    async def lose_then_write() -> None:
        current = asyncio.current_task()
        assert current is not None
        current.cancel()
        await env.uow.write(RunFence("turn", turn_id, OWNER), _bump_offset, "turn", turn_id, calls)

    with _loop_exceptions() as seen, caplog.at_level(logging.INFO, logger="database.uow"):
        task = asyncio.create_task(lose_then_write())
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0)

    assert seen == []
    assert calls == []
    assert env.bus.lease_lost == 1
    [record] = _discarded(caplog)
    assert (record.levelno, record.exc_info) == (logging.INFO, None)
    script = "test_unit_of_work_pg._bump_offset"
    assert (
        record.getMessage()
        == f"调用方已取消，工作单元因执行租约失效未提交：脚本={script}，原因=owner"
    )
    assert (record.script, record.run_id, record.reason) == (script, str(turn_id), "owner")


async def test_cancelled_caller_logs_other_failure_once(
    env: SimpleNamespace, caplog: pytest.LogCaptureFixture
):
    """脚本等锁时调用方被取消、工作单元随后以其他异常结束：网关记一条带堆栈的告警，不交给事件循环。"""
    turn_id = env.run_ids["turn"]
    calls: list[str] = []
    with _loop_exceptions() as seen, caplog.at_level(logging.INFO, logger="database.uow"):
        async with env.engine.connect() as blocker:
            blocker_pid = await _backend_pid(blocker)
            await blocker.execute(
                select(SessionTurnRecord.id)
                .where(SessionTurnRecord.id == turn_id)
                .with_for_update()
            )
            fence = RunFence("turn", turn_id, OWNER)
            task = asyncio.create_task(env.uow.write(fence, _bump_then_raise, turn_id, calls))
            await _wait_until_blocked(env, other_than=blocker_pid)
            task.cancel()
            await asyncio.sleep(CANCEL_SETTLE_SECONDS)
            await blocker.commit()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0)

    assert seen == []
    assert calls == ["turn"]
    assert await _event_offset(env, "turn") == 0
    [record] = _discarded(caplog)
    assert record.levelno == logging.WARNING
    assert record.getMessage() == (
        "调用方已取消，工作单元随后以异常结束：脚本=test_unit_of_work_pg._bump_then_raise，"
        "错误类型=RuntimeError"
    )
    assert record.exc_info is not None and record.exc_info[0] is RuntimeError


# ---- 运行时守卫 ----


async def test_second_connection_in_write_script_is_rejected(env: SimpleNamespace):
    """G1：写脚本里另开连接在检出时被拦，前面的写入随之回滚；守卫只作用于脚本作用域。"""
    turn_id = env.run_ids["turn"]
    calls: list[str] = []
    fence = RunFence("turn", turn_id, OWNER)

    with pytest.raises(NestedConnectionError, match="_second_connection_in_write"):
        await env.uow.write(fence, _second_connection_in_write, turn_id, calls)

    assert calls == ["turn"]
    assert await _event_offset(env, "turn") == 0
    assert env.bus.events == []
    assert env.hints.wakes == []
    assert await env.uow.write(fence, _bump_offset, "turn", turn_id, calls) == "done"
    assert await _event_offset(env, "turn") == 1


async def test_second_connection_in_read_script_is_rejected(env: SimpleNamespace):
    with pytest.raises(NestedConnectionError, match="_second_connection_in_read"):
        await env.uow.read(_second_connection_in_read)


async def test_slow_script_logs_warning(env: SimpleNamespace, caplog: pytest.LogCaptureFixture):
    """G2：脚本耗时超过阈值记告警，带脚本名、耗时与行数。"""
    with caplog.at_level(logging.WARNING, logger="database.uow"):
        await env.uow.read(_sleep_briefly)

    [record] = [r for r in caplog.records if r.name == "database.uow"]
    assert "_sleep_briefly" in record.getMessage()
    assert record.elapsed_ms >= 150
    assert record.rows == 1


async def test_gateway_requires_every_run_kind_fenced():
    """围栏注册表缺种类在构造时就失败，而不是等到第一次带该种类围栏的写。"""

    def fence_turn_only(db: Session, fence: RunFence) -> None:
        return None

    with pytest.raises(AgentException, match="activation"):
        SqlUnitOfWork(
            async_sessionmaker(),
            bus=RecordingBus(),
            hints=RecordingHints(),
            fences={"turn": fence_turn_only},
            transaction_seconds=settings.db_transaction_timeout_seconds,
        )


def _bump_quietly(db: Session, run_id: uuid.UUID) -> str:
    """独立网关的写脚本：轮次的 last_event_offset 加一，直接返回值。"""
    db.execute(
        update(SessionTurnRecord)
        .where(SessionTurnRecord.id == run_id)
        .values(last_event_offset=SessionTurnRecord.last_event_offset + 1)
    )
    return "quiet"


def _bump_as_outcome(db: Session, run_id: uuid.UUID) -> Outcome[str]:
    """误把执行网关的脚本交给独立网关：写入后交回 Outcome。"""
    _bump_quietly(db, run_id)
    return Outcome("loud")


def _bump_returning_turn(db: Session, run_id: uuid.UUID) -> SessionTurnRecord:
    _bump_quietly(db, run_id)
    return db.get_one(SessionTurnRecord, run_id)


async def test_detached_gateway_rejects_outcome_and_entities(env):
    """不属于任何执行的网关：写脚本直接返回值；交回 Outcome 或 ORM 实例都在提交前报错回滚。"""
    detached = detached_unit_of_work(env.sessions)
    turn_id = env.run_ids["turn"]
    before = await _event_offset(env, "turn")

    with pytest.raises(TypeError, match="不得返回 Outcome"):
        await detached.write(_bump_as_outcome, turn_id)
    with pytest.raises(TypeError, match="ORM 实例"):
        await detached.write(_bump_returning_turn, turn_id)
    rejected = await _event_offset(env, "turn")
    value = await detached.write(_bump_quietly, turn_id)

    assert rejected == before
    assert value == "quiet"
    assert await _event_offset(env, "turn") == before + 1
    assert await detached.read(_read_offset, turn_id) == before + 1


def _read_offset(db: Session, run_id: uuid.UUID) -> int:
    stmt = select(SessionTurnRecord.last_event_offset).where(SessionTurnRecord.id == run_id)
    return db.execute(stmt).scalar_one()
