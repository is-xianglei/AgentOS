"""执行租约、取消与调度器认领（新回合、续跑、就地收尾）的真实 PostgreSQL 集成测试。

连接 .env 中 AGENTOS_DATABASE_URL 指向的库,整个用例包在外层事务里,结束时回滚;
各会话以 create_savepoint 方式共享同一连接,commit 只释放 SAVEPOINT,不落库。
共享连接上的并发访问由 _SerialScope 的锁串行化(psycopg 单连接不支持并发语句)。
"""

import asyncio
import uuid
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any

import pytest
from sqlalchemy import func, update
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.pool import NullPool

import database.engine  # noqa: F401  副作用注册全部映射与全局软删过滤
from core.config import settings
from core.errors import AgentException, LeaseLostError
from core.run_events import LocalRunEventStore
from harness.app.uow_port import RunFence
from runtime import execution
from runtime import scheduler as scheduler_module
from runtime.scheduler import RunScheduler
from runtime.scripts.execution import cancel_turn_execution
from runtime.scripts.turn import fail_turn
from session.models import SessionRecord, SessionTurnRecord
from session.repository import SessionRepository
from session.service import SessionService, TurnClaim
from tests.fixtures.harness_factory import RecordingHints
from tests.fixtures.lead_turns import LeaseTestStore, complete_lead_turn
from tests.fixtures.shared_uow import SharedConnectionGateway, SharedConnectionUnitOfWork
from tests.fixtures.team_pg import scope_activation_claims
from user.models import UserRecord
from workspace.models import WorkspaceRecord

pytestmark = pytest.mark.anyio


class _Shared:
    def __init__(self, conn) -> None:
        self.conn = conn
        self.lock = asyncio.Lock()

    @asynccontextmanager
    async def session(self):
        async with self.lock:
            db = AsyncSession(
                bind=self.conn,
                expire_on_commit=False,
                join_transaction_mode="create_savepoint",
            )
            try:
                yield db
            finally:
                await db.close()


@pytest.fixture
async def pg():
    engine = create_async_engine(settings.database_url, poolclass=NullPool)
    try:
        conn = await engine.connect()
    except Exception as exc:  # noqa: BLE001  任何连接错误都只用于决定跳过
        await engine.dispose()
        pytest.skip(f"PostgreSQL 不可达(AGENTOS_DATABASE_URL): {type(exc).__name__}")
    transaction = await conn.begin()
    shared = _Shared(conn)
    suffix = uuid.uuid4().hex[:12]
    async with shared.session() as db:
        user = UserRecord(
            email=f"lease-{suffix}@test.local", username=f"lease-{suffix}", password="x"
        )
        workspace = WorkspaceRecord(
            name=f"lease-{suffix}", slug=f"lease-{suffix}", display_name="租约测试"
        )
        db.add_all([user, workspace])
        await db.flush()
        await db.commit()
        ids = (user.id, workspace.id)
    try:
        yield shared, ids
    finally:
        await transaction.rollback()
        await conn.close()
        await engine.dispose()


async def _new_turn(
    shared: _Shared,
    ids,
    *,
    session_status: str = "running",
) -> tuple[int, uuid.UUID]:
    """准入建 queued 回合（发言即起始消息），会话状态按需改写；租约由各用例自己认领。"""
    user_id, workspace_id = ids
    async with shared.session() as db:
        service = LeaseTestStore(db)
        session = SessionRecord(
            title="t", status="idle", user_id=user_id, workspace_id=workspace_id
        )
        db.add(session)
        await db.flush()
        admission = await service.admit_message(session.id, "问题", user_id, workspace_id)
        session.status = session_status
        await db.commit()
        return session.id, admission.turn_id


async def _call(shared: _Shared, action, *, commit: bool = True):
    async with shared.session() as db:
        result = await action(LeaseTestStore(db))
        if commit:
            await db.commit()
        return result


async def _cancel(shared: _Shared, session_id: int, turn_id) -> Any:
    """用户取消的写脚本（runtime/scripts/execution.py，生产路径经请求网关提交）：在测试连接里执行并提交。"""
    async with shared.session() as db:
        outcome = await db.run_sync(
            lambda sync_db: cancel_turn_execution(sync_db, session_id, turn_id, ())
        )
        await db.commit()
        return outcome.value


async def _turn(shared: _Shared, turn_id) -> SessionTurnRecord:
    async with shared.session() as db:
        return await db.run_sync(
            lambda sync_db: SessionRepository(sync_db).get_turn_for_update(turn_id)
        )


async def _session_status(shared: _Shared, session_id: int) -> str:
    async with shared.session() as db:
        return (await LeaseTestStore(db).get_required(session_id)).status


async def _expire(shared: _Shared, turn_id) -> None:
    """把租约改成已过期(模拟持有者进程崩溃后不再续约)。"""
    async with shared.session() as db:
        await db.execute(
            update(SessionTurnRecord)
            .where(SessionTurnRecord.id == turn_id)
            .values(lease_expires_at=func.clock_timestamp() - timedelta(seconds=60))
        )
        await db.commit()


async def test_claim_conflict_and_reclaim_after_expiry(pg) -> None:
    shared, ids = pg
    _, turn_id = await _new_turn(shared, ids)

    assert await _call(shared, lambda s: s.claim_turn_lease(turn_id, "owner-a", 90)) == 0
    with pytest.raises(AgentException) as conflict:
        await _call(shared, lambda s: s.claim_turn_lease(turn_id, "owner-b", 90))
    assert conflict.value.status_code == 409

    await _expire(shared, turn_id)
    await _call(shared, lambda s: s.claim_turn_lease(turn_id, "owner-b", 90))
    assert (await _turn(shared, turn_id)).lease_owner == "owner-b"


async def test_renew_and_offsets_are_owner_fenced_and_continuous(pg) -> None:
    shared, ids = pg
    _, turn_id = await _new_turn(shared, ids)
    await _call(shared, lambda s: s.claim_turn_lease(turn_id, "owner-a", 90))
    before = (await _turn(shared, turn_id)).lease_expires_at

    assert await _call(shared, lambda s: s.renew_turn_lease(turn_id, "owner-a", 300))
    assert (await _turn(shared, turn_id)).lease_expires_at > before
    assert not await _call(shared, lambda s: s.renew_turn_lease(turn_id, "stranger", 300))
    assert await _call(shared, lambda s: s.reserve_turn_offsets(turn_id, "owner-a", 64)) == 1
    assert await _call(shared, lambda s: s.reserve_turn_offsets(turn_id, "owner-a", 64)) == 65
    with pytest.raises(LeaseLostError):
        await _call(shared, lambda s: s.reserve_turn_offsets(turn_id, "stranger", 64))

    # 下一次执行(交互恢复)从 last_event_offset 继续,预留后未用的 offset 不复用。
    await _call(shared, lambda s: s.release_turn_lease(turn_id, "owner-a"))
    assert await _call(shared, lambda s: s.claim_turn_lease(turn_id, "owner-b", 90)) == 128
    assert await _call(shared, lambda s: s.reserve_turn_offsets(turn_id, "owner-b", 1)) == 129


async def test_cancel_running_turn_sets_interrupted_and_idle(pg) -> None:
    shared, ids = pg
    session_id, turn_id = await _new_turn(shared, ids)
    await _call(shared, lambda s: s.claim_turn_lease(turn_id, "owner-a", 90))

    termination = await _cancel(shared, session_id, turn_id)

    turn = await _turn(shared, turn_id)
    assert (termination.status, termination.session_status) == ("interrupted", "idle")
    assert turn.status == "interrupted" and turn.lease_owner is None
    assert termination.offset == turn.last_event_offset == 1
    assert await _session_status(shared, session_id) == "idle"
    # 被取消的持有者在提交终态前加锁隔离,发现租约已不属于自己。
    with pytest.raises(LeaseLostError):
        await _call(shared, lambda s: s.lock_owned_turn(session_id, turn_id, "owner-a"))
    with pytest.raises(LeaseLostError):
        await _call(shared, lambda s: s.verify_turn_lease(turn_id, "owner-a"))


async def test_cancel_rejects_finished_and_awaiting_turns(pg) -> None:
    """已结束、没有执行中任务的轮次 409；等待人工交互的须走交互取消接口（409）；不属于该会话的按不存在处理。
    还没被认领的 queued 轮次可以取消（见 tests/test_input_queue_pg.py）。"""
    shared, ids = pg
    finished_session, finished_turn = await _new_turn(shared, ids)
    await _call(shared, lambda s: s.claim_turn_lease(finished_turn, "owner-f", 90))
    await _complete(shared, finished_session, finished_turn)
    await _call(shared, lambda s: s.release_turn_lease(finished_turn, "owner-f"))
    with pytest.raises(AgentException) as idle:
        await _cancel(shared, finished_session, finished_turn)
    assert idle.value.status_code == 409

    session_id, turn_id = await _new_turn(shared, ids)
    await _call(shared, lambda s: s.claim_turn_lease(turn_id, "owner-a", 90))
    await _await_interaction(shared, turn_id)
    with pytest.raises(AgentException) as awaiting:
        await _cancel(shared, session_id, turn_id)
    assert awaiting.value.status_code == 409 and "交互取消接口" in awaiting.value.message
    assert (await _turn(shared, turn_id)).lease_owner == "owner-a"

    with pytest.raises(AgentException) as other:
        await _cancel(shared, session_id + 10_000, turn_id)
    assert other.value.status_code in {404, 500}


async def _complete(shared: _Shared, session_id: int, turn_id) -> None:
    async with shared.session() as db:
        service = LeaseTestStore(db)
        message = await service.add_message(session_id, "assistant", [], turn_id=turn_id)
        await complete_lead_turn(db, session_id, turn_id, message.id)
        await db.commit()


async def test_cancel_completed_turn_only_stops_execution(pg) -> None:
    """已 completed 但还在收尾(run_end 未写):只清租约,不改轮次与会话状态。"""
    shared, ids = pg
    session_id, turn_id = await _new_turn(shared, ids)
    await _call(shared, lambda s: s.claim_turn_lease(turn_id, "owner-a", 90))
    await _complete(shared, session_id, turn_id)

    termination = await _cancel(shared, session_id, turn_id)

    assert (termination.status, termination.session_status) == ("completed", "idle")
    assert (await _turn(shared, turn_id)).lease_owner is None


async def test_finish_marks_still_running_turn_interrupted(pg) -> None:
    shared, ids = pg
    session_id, turn_id = await _new_turn(shared, ids)
    await _call(shared, lambda s: s.claim_turn_lease(turn_id, "owner-a", 90))

    termination = await _call(
        shared, lambda s: s.finish_turn_execution(session_id, turn_id, "owner-a")
    )

    assert (termination.status, termination.session_status) == ("interrupted", "failed")
    # run_end 写入之前租约仍在,保证下一次执行的事件排在本次 run_end 之后。
    assert (await _turn(shared, turn_id)).lease_owner == "owner-a"
    with pytest.raises(LeaseLostError):
        await _call(shared, lambda s: s.finish_turn_execution(session_id, turn_id, "stranger"))


async def _await_interaction(shared: _Shared, turn_id) -> None:
    """把轮次改成等待人工交互（挂起已提交，持有者还没写出 run_end、清租约）。"""
    async with shared.session() as db:
        await db.execute(
            update(SessionTurnRecord)
            .where(SessionTurnRecord.id == turn_id)
            .values(status="awaiting_interaction")
        )
        await db.commit()


def _scope_turn_claims(monkeypatch: pytest.MonkeyPatch, turn_ids: set) -> None:
    """只认领本测试的轮次：认领脚本按全库扫描（生产语义），这里在它锁出的行里只留本测试的。"""
    original = SessionRepository.lock_claimable_turns

    def scoped(self: SessionRepository, limit: int) -> list:
        return [row for row in original(self, 1000) if row[0].id in turn_ids][:limit]

    monkeypatch.setattr(SessionRepository, "lock_claimable_turns", scoped)


async def _decided(shared: _Shared, turn_id) -> None:
    """把轮次改成人工交互已决定、待认领（queued，阶段 awaiting_interaction，没有租约，挂起时尝试次数清零）。"""
    async with shared.session() as db:
        await db.execute(
            update(SessionTurnRecord)
            .where(SessionTurnRecord.id == turn_id)
            .values(
                status="queued",
                phase="awaiting_interaction",
                attempt=0,
                lease_owner=None,
                lease_expires_at=None,
            )
        )
        await db.commit()


async def _legacy_running(shared: _Shared, turn_id) -> None:
    """改成阶段记录上线前遗留的执行中轮次：running、没有持有者、没有阶段。"""
    async with shared.session() as db:
        await db.execute(
            update(SessionTurnRecord)
            .where(SessionTurnRecord.id == turn_id)
            .values(status="running", phase=None, lease_owner=None, lease_expires_at=None)
        )
        await db.commit()


async def test_scheduler_claim_handles_each_kind_of_turn(pg, monkeypatch) -> None:
    """调度器认领（§6.3、§9、§11.3）：queued 的新回合进入 running、阶段 preparing；人工交互已决定的回合进入 running、
    阶段 tools（interaction）；租约过期的执行中回合续跑（新持有者、尝试次数加一、保留最后提交的阶段）；执行中且租约
    有效的不碰；挂起后写出 run_end 之前失联的只清租约（等用户决定）；遗留的无租约 running 回合按中断收尾
    （补配对、会话 failed）。"""
    shared, ids = pg
    queued_session, queued_turn = await _new_turn(shared, ids)
    live_session, live_turn = await _new_turn(shared, ids)
    await _call(shared, lambda s: s.claim_turn_lease(live_turn, "alive", 90))
    dead_session, dead_turn = await _new_turn(shared, ids)
    await _call(shared, lambda s: s.claim_turn_lease(dead_turn, "crashed", 90))
    await _expire(shared, dead_turn)
    resuming_session, resuming_turn = await _new_turn(
        shared, ids, session_status="awaiting_interaction"
    )
    await _call(shared, lambda s: s.claim_turn_lease(resuming_turn, "resumer", 90))
    await _await_interaction(shared, resuming_turn)
    await _expire(shared, resuming_turn)
    legacy_session, legacy_turn = await _new_turn(shared, ids)
    await _legacy_running(shared, legacy_turn)
    decided_session, decided_turn = await _new_turn(
        shared, ids, session_status="awaiting_interaction"
    )
    await _decided(shared, decided_turn)
    _scope_turn_claims(
        monkeypatch,
        {queued_turn, live_turn, dead_turn, resuming_turn, legacy_turn, decided_turn},
    )

    async with shared.session() as db:
        claims = await db.run_sync(
            lambda sync_db: SessionService(sync_db).claim_turns(
                ("c1", "c2", "c3", "c4", "c5", "c6"), 30.0, 3
            )
        )
        await db.commit()

    by_turn = {claim.turn_id: claim for claim in claims.claims}
    assert set(by_turn) == {queued_turn, dead_turn, decided_turn}
    assert (by_turn[queued_turn].fresh, by_turn[queued_turn].attempt) == (True, 1)
    assert (by_turn[dead_turn].fresh, by_turn[dead_turn].attempt) == (False, 2)
    decided = by_turn[decided_turn]
    assert (decided.fresh, decided.interaction, decided.attempt) == (False, True, 1)
    claimed = await _turn(shared, decided_turn)
    assert (claimed.status, claimed.phase, claimed.lease_owner) == (
        "running",
        "tools",
        decided.owner,
    )
    fresh = await _turn(shared, queued_turn)
    assert (fresh.status, fresh.phase, fresh.lease_owner) == (
        "running",
        "preparing",
        by_turn[queued_turn].owner,
    )
    resumed = await _turn(shared, dead_turn)
    assert (resumed.status, resumed.phase, resumed.lease_owner) == (
        "running",
        "preparing",
        by_turn[dead_turn].owner,
    )
    assert (await _turn(shared, live_turn)).lease_owner == "alive"
    stopped = {termination.turn_id: termination for termination in claims.terminations}
    assert set(stopped) == {resuming_turn, legacy_turn}
    assert (stopped[resuming_turn].status, stopped[resuming_turn].session_status) == (
        "awaiting_interaction",
        "awaiting_interaction",
    )
    assert (await _turn(shared, resuming_turn)).lease_owner is None
    assert (stopped[legacy_turn].status, stopped[legacy_turn].session_status) == (
        "interrupted",
        "failed",
    )
    assert (await _turn(shared, legacy_turn)).end_reason == "failed"


async def test_crash_loop_turn_is_stopped_by_scheduler_claim(pg, monkeypatch) -> None:
    """尝试次数到上限的过期回合：认领脚本按 crash_loop 失败收尾、清租约并为 run_end 分配 offset，不再认领。"""
    shared, ids = pg
    session_id, turn_id = await _new_turn(shared, ids)
    for owner in ("first", "second", "third"):
        await _call(shared, lambda s, o=owner: s.claim_turn_lease(turn_id, o, 90))
        await _expire(shared, turn_id)
    _scope_turn_claims(monkeypatch, {turn_id})

    async with shared.session() as db:
        claims = await db.run_sync(
            lambda sync_db: SessionService(sync_db).claim_turns(("claimer",), 30.0, 3)
        )
        await db.commit()

    assert claims.claims == ()
    (stopped,) = claims.terminations
    assert (stopped.turn_id, stopped.status, stopped.session_status) == (
        turn_id,
        "failed",
        "failed",
    )
    turn = await _turn(shared, turn_id)
    assert (turn.status, turn.end_reason, turn.lease_owner) == ("failed", "crash_loop", None)
    assert turn.last_event_offset == stopped.offset


@pytest.fixture
def wired(pg, monkeypatch: pytest.MonkeyPatch):
    """执行模块的事件流存储与租约时长接到测试上；租约存储由用例按测试连接构造（_leases）。"""
    shared, ids = pg
    store = LocalRunEventStore(maxlen=5000)
    monkeypatch.setattr(execution, "get_run_event_store", lambda: store)
    monkeypatch.setattr(execution, "lease_seconds", lambda: 0.6)
    return shared, ids, store


async def _stream(store: LocalRunEventStore, turn_id) -> list[dict]:
    return [event for _, event in (await store.capture(str(turn_id))).entries]


async def test_heartbeat_renews_then_cleared_lease_cancels_execution(wired) -> None:
    shared, ids, store = wired
    session_id, turn_id = await _new_turn(shared, ids)
    owner = execution.new_lease_owner()
    offset = await _call(shared, lambda s: s.claim_turn_lease(turn_id, owner, 0.6))
    gate = asyncio.Event()

    async def body(bus) -> None:
        await gate.wait()

    await execution.launch_turn_execution(
        turn_id=turn_id,
        session_id=session_id,
        owner=owner,
        start_offset=offset,
        body=body,
        leases=execution.TurnLeases(SharedConnectionGateway(shared.session)),
        hints=RecordingHints(),
    )
    claimed_until = (await _turn(shared, turn_id)).lease_expires_at
    await asyncio.sleep(0.5)
    assert (await _turn(shared, turn_id)).lease_expires_at > claimed_until

    # 模拟其他进程的取消:直接清除租约,心跳续约影响 0 行后取消本次执行。
    async with shared.session() as db:
        await db.execute(
            update(SessionTurnRecord)
            .where(SessionTurnRecord.id == turn_id)
            .values(lease_owner=None, lease_expires_at=None)
        )
        await db.commit()
    task = execution.local_execution_task(turn_id)
    assert task is not None
    await asyncio.wait({task}, timeout=3)

    assert task.done() and task.cancelled()
    types = [event["type"] for event in await _stream(store, turn_id)]
    assert types == ["run_started"]  # run_end 由清除租约的一方负责,持有者不再写入
    assert execution.local_execution_task(turn_id) is None


class _DetachedShared:
    """调度器认领用的不属于任何执行的网关替身：脚本在夹具的共享连接上执行，commit 只释放 SAVEPOINT。"""

    def __init__(self, shared: _Shared) -> None:
        self._shared = shared

    async def write(self, script, /, *args):
        async with self._shared.session() as db:
            value = await db.run_sync(lambda sync_db: script(sync_db, *args))
            await db.commit()
        return value


class _NoLaunch:
    def __init__(self) -> None:
        self.turns: list[TurnClaim] = []

    async def launch_turn(self, claim: TurnClaim) -> None:
        self.turns.append(claim)

    async def launch_activation(self, claim) -> None:
        raise AssertionError("本用例没有激活")


async def test_scheduler_releases_expired_resuming_turn_and_writes_run_end(
    wired, monkeypatch: pytest.MonkeyPatch
) -> None:
    """挂起已提交、持有者写出 run_end 之前失联（轮次等待交互、租约过期）：调度器认领时只清租约、补写
    run_end(awaiting_interaction)，回合继续等用户决定（挂起本来就不持租约，§6.3）。决定之后回合回到待认领、
    由调度器认领续跑，见 tests/test_interaction_resume_pg.py。"""
    shared, ids, store = wired
    session_id, turn_id = await _new_turn(shared, ids, session_status="awaiting_interaction")
    await _call(shared, lambda s: s.claim_turn_lease(turn_id, "crashed-process", 90))
    await _call(shared, lambda s: s.reserve_turn_offsets(turn_id, "crashed-process", 64))
    await _await_interaction(shared, turn_id)
    await _expire(shared, turn_id)
    _scope_turn_claims(monkeypatch, {turn_id})
    scope_activation_claims(monkeypatch, lambda: set())
    monkeypatch.setattr(scheduler_module, "local_execution_count", lambda: 0)
    scheduler = RunScheduler(
        uow=_DetachedShared(shared),  # type: ignore[arg-type]
        new_owner=execution.new_lease_owner,
        poll_seconds=1.0,
        max_local=4,
        lease_seconds=lambda: 30.0,
        max_attempts=3,
    )
    starter = _NoLaunch()

    assert await scheduler.run_once(starter) == 0

    assert starter.turns == []
    turn = await _turn(shared, turn_id)
    assert turn.status == "awaiting_interaction" and turn.lease_owner is None
    assert await _session_status(shared, session_id) == "awaiting_interaction"
    (run_end,) = await _stream(store, turn_id)
    assert run_end == {
        "type": "run_end",
        "turn_id": str(turn_id),
        "status": "awaiting_interaction",
        "sequence": turn.last_event_offset,
    }
    assert turn.last_event_offset == 65


async def test_abnormal_end_does_not_override_user_cancel(pg) -> None:
    """用户取消已提交 interrupted+idle;被取消的执行再写失败终态时被终态围栏挡住,不得改成 failed。"""
    shared, ids = pg
    session_id, turn_id = await _new_turn(shared, ids)
    await _call(shared, lambda s: s.claim_turn_lease(turn_id, "owner-a", 90))
    await _cancel(shared, session_id, turn_id)
    uow = SharedConnectionUnitOfWork(shared.session)

    with pytest.raises(LeaseLostError):
        await uow.write(_terminal(turn_id, "owner-a"), fail_turn, session_id, turn_id)

    turn = await _turn(shared, turn_id)
    assert (turn.status, turn.end_reason) == ("interrupted", "user_cancelled")
    assert await _session_status(shared, session_id) == "idle"


async def test_abnormal_end_still_applies_while_lease_is_owned(pg) -> None:
    shared, ids = pg
    session_id, turn_id = await _new_turn(shared, ids)
    await _call(shared, lambda s: s.claim_turn_lease(turn_id, "owner-a", 90))
    uow = SharedConnectionUnitOfWork(shared.session)

    await uow.write(_terminal(turn_id, "owner-a"), fail_turn, session_id, turn_id)

    turn = await _turn(shared, turn_id)
    assert (turn.status, turn.end_reason) == ("failed", "failed")
    assert await _session_status(shared, session_id) == "failed"


def _terminal(turn_id, owner: str) -> RunFence:
    return RunFence("turn", turn_id, owner, lock="terminal")
