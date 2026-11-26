"""Team 邮箱机制的真实 PostgreSQL 集成测试（团队服务的并发契约，docs/short-transaction-design.md §8.3、§10）。

- 派生与投递在成员没有活跃激活时建待认领的激活并交回唤醒提示，调度器认领后执行中的激活不会被重复认领；
- 周期收尾：有未读则继续，没有则原子转空闲并给 lead 发空闲通知；带激活围栏的写在租约不属于自己时什么都不写；
- 投递与转空闲持同一把成员行锁，转空闲之后到达的消息会建新的待认领激活，不会错过唤醒；
- 认领即入史：收件的已读标记与历史行同一次提交，提交之后不再回到未读；
- 自主周期用尽后只被 lead 唤醒；关停握手持久化，已关停成员拒收消息，重新派生可复活；
- 激活租约：持有者收尾时没走到终态的只交还租约，过期的激活由调度器认领原地续跑，尝试到上限转 failed；
- 发给 lead 的消息走入队握手（§8.3）：lead 空闲时建 queued 回合认领它；自动回合上限按派生计数（§8.4），
  到上限的队友输入停放到用户下次发言，由用户发言的回合一并认领；Workflow 会话不收队友消息。

语义类用例包在外层事务里结束回滚；并发用例需要两个真实连接，数据提交后在结束时物理删除。
"""

import asyncio
import uuid
from contextlib import asynccontextmanager
from datetime import timedelta

import pytest
from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session

import database.engine  # noqa: F401  副作用注册全部映射与全局软删过滤
from core.config import settings
from core.errors import AgentException, LeaseLostError
from core.wake import WakeHint
from harness.app.uow_port import RunFence
from harness.bootstrap import sql_unit_of_work
from memory.recall.repository import MemoryRecallRepository
from runtime.scripts.activation import end_activation_cycle
from session.models import SessionMessage, SessionRecord, SessionTurnRecord
from team.models import (
    TeamActivationRecord,
    TeamMemberRecord,
    TeamMessageRecord,
    TeamRequestRecord,
)
from team.repository import TeamRepository
from team.schemas import TeamMemberResponse
from team.service import TEAMMATE_MAX_AUTONOMOUS_CYCLES, CycleOutcome, TeamService
from tests.fixtures.harness_factory import RecordingHints
from tests.fixtures.lead_turns import start_lead_turn
from tests.fixtures.pg_engine import pg_engine
from tests.fixtures.run_sync_session import RunSyncProxy
from tests.fixtures.team_pg import scope_activation_claims
from user.models import UserRecord
from workflow.models import WorkflowRecord
from workspace.models import WorkspaceRecord

pytestmark = pytest.mark.anyio

_LEASE = 60.0


class _Shared:
    """各会话以 create_savepoint 共享同一连接，commit 只释放 SAVEPOINT；锁保证同一连接上不并发执行语句。"""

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

    @asynccontextmanager
    async def nested(self):
        """调用方已持锁时顺序使用的第二个会话（如准入请求里先执行的工作单元网关），不再取锁，避免自锁。"""
        db = AsyncSession(
            bind=self.conn,
            expire_on_commit=False,
            join_transaction_mode="create_savepoint",
        )
        try:
            yield db
        finally:
            await db.close()


async def _seed(db: AsyncSession) -> int:
    suffix = uuid.uuid4().hex[:12]
    user = UserRecord(email=f"team-{suffix}@test.local", username=f"team-{suffix}", password="x")
    workspace = WorkspaceRecord(
        name=f"team-{suffix}", slug=f"team-{suffix}", display_name="团队邮箱测试"
    )
    db.add_all([user, workspace])
    await db.flush()
    session = SessionRecord(title="团队", user_id=user.id, workspace_id=workspace.id)
    db.add(session)
    await db.flush()
    return session.id


@pytest.fixture
async def pg(monkeypatch: pytest.MonkeyPatch):
    engine = pg_engine()
    try:
        conn = await engine.connect()
    except Exception as exc:  # noqa: BLE001  任何连接错误都只用于决定跳过
        await engine.dispose()
        pytest.skip(f"PostgreSQL 不可达(AGENTOS_DATABASE_URL): {type(exc).__name__}")
    transaction = await conn.begin()
    shared = _Shared(conn)
    async with shared.session() as db:
        session_id = await _seed(db)
        await db.commit()
    # 共享开发库上只认领本测试会话的激活（见 tests/fixtures/team_pg.py）。
    scope_activation_claims(monkeypatch, lambda: {session_id})
    try:
        yield shared, session_id
    finally:
        await transaction.rollback()
        await conn.close()
        await engine.dispose()


async def _team(shared: _Shared, action, *, commit: bool = True):
    async with shared.session() as db:
        result = await db.run_sync(lambda sync_db: action(TeamService(sync_db)))
        if commit:
            await db.commit()
        return result


async def _spawn(shared: _Shared, session_id: int, name: str) -> None:
    await _team(
        shared,
        lambda team: team.spawn_member(
            session_id,
            name=name,
            role="写手",
            prompt=f"{name} 的初始任务",
            agent_type="general-purpose",
            creator_type="agent",
            creator_id="lead",
        ),
    )


async def _member(shared: _Shared, session_id: int, name: str) -> TeamMemberResponse:
    """成员的接口形状：状态与最近一次激活由激活表派生（与团队接口同一口径）。"""
    async with shared.session() as db:

        def read(sync_db: Session) -> TeamMemberResponse:
            team = TeamService(sync_db)
            member = team.repo.lock_member(session_id, name)
            assert member is not None
            return team.member_responses([member])[0]

        return await db.run_sync(read)


async def _claim(shared: _Shared, session_id: int, owner: str = "owner-a", max_attempts: int = 3):
    """调度器认领：本测试会话的待执行激活（库里可能有别的会话的，按会话过滤）。"""
    owners = (owner, f"{owner}-2", f"{owner}-3")
    claimed = await _team(shared, lambda team: team.claim_activations(owners, _LEASE, max_attempts))
    return [claim for claim in claimed.claims if claim.session_id == session_id]


async def _send(
    shared: _Shared,
    session_id: int,
    sender: str,
    recipient: str,
    content: str,
    *,
    message_type: str = "message",
    request_id: uuid.UUID | None = None,
    approve: bool | None = None,
):
    return await _team(
        shared,
        lambda team: team.send(
            session_id,
            sender=sender,
            recipient=recipient,
            content=content,
            message_type=message_type,
            request_id=request_id,
            approve=approve,
        ),
    )


async def _finish(shared: _Shared, claim, *, report: str = "做完了", last_cycle: bool = False):
    end = await _team(
        shared,
        lambda team: team.end_cycle(
            claim.member_id, claim.activation_id, report=report, last_cycle=last_cycle
        ),
    )
    return end.outcome


async def _round(shared: _Shared, claim) -> list[tuple[str, object]]:
    """轮次边界：认领收件与任务入史，返回写进历史的行。"""
    start = await _team(
        shared, lambda team: team.begin_round(claim.member_id, claim.activation_id, identity="身份")
    )
    return list(start.rows)


async def _lead_inbox(shared: _Shared, session_id: int) -> list[tuple[str, str, str]]:
    """发给 lead 的全部消息（不论是否已被认领入史）。"""
    async with shared.session() as db:
        rows = await db.execute(
            select(
                TeamMessageRecord.sender, TeamMessageRecord.message_type, TeamMessageRecord.content
            )
            .where(
                TeamMessageRecord.session_id == session_id, TeamMessageRecord.recipient == "lead"
            )
            .order_by(TeamMessageRecord.id)
        )
        return [(sender, kind, content) for sender, kind, content in rows.all()]


async def _lead_turns(shared: _Shared, session_id: int) -> list[tuple[str, str, str]]:
    """会话的 lead 回合：(状态, 来源, 起始消息正文)，按建立先后。

    整个用例在一个外层事务里，created_at（事务时间）全部相同，按起始消息 ID（单调递增）定先后。
    """
    async with shared.session() as db:
        rows = await db.execute(
            select(SessionTurnRecord.status, SessionTurnRecord.origin, SessionMessage.content)
            .join(SessionMessage, SessionMessage.id == SessionTurnRecord.started_message_id)
            .where(SessionTurnRecord.session_id == session_id)
            .order_by(SessionTurnRecord.created_at, SessionTurnRecord.started_message_id)
        )
        return [(status, origin, content) for status, origin, content in rows.all()]


async def _unread_lead_mail(shared: _Shared, session_id: int) -> int:
    async with shared.session() as db:
        return int(
            await db.scalar(
                select(func.count(TeamMessageRecord.id)).where(
                    TeamMessageRecord.session_id == session_id,
                    TeamMessageRecord.recipient == "lead",
                    TeamMessageRecord.read_at.is_(None),
                )
            )
        )


async def _end_turns(shared: _Shared, session_id: int) -> None:
    """把会话的活跃回合结束掉（模拟它已跑完），会话回到空闲。"""
    async with shared.session() as db:
        await db.execute(
            update(SessionTurnRecord)
            .where(
                SessionTurnRecord.session_id == session_id,
                SessionTurnRecord.status.in_(("queued", "running")),
            )
            .values(status="interrupted", lease_owner=None, lease_expires_at=None)
        )
        await db.commit()


async def _activation(shared: _Shared, activation_id) -> TeamActivationRecord:
    async with shared.session() as db:
        found = await RunSyncProxy(db, TeamRepository).get_activation(activation_id)
        assert found is not None
        return found


# ---------- 派生、投递与认领 ----------


async def test_spawn_then_claim_once_and_running_member_is_not_reclaimed(pg) -> None:
    shared, session_id = pg
    await _spawn(shared, session_id, "writer")
    queued = (await _member(shared, session_id, "writer")).activation_id

    claims = await _claim(shared, session_id)
    again = await _claim(shared, session_id, owner="owner-b")

    assert [(c.member_name, c.agent_type, c.owner, c.attempt) for c in claims] == [
        ("writer", "general-purpose", "owner-a", 1)
    ]
    assert claims[0].activation_id == queued
    assert again == []
    member = await _member(shared, session_id, "writer")
    assert (member.status, member.activation_id) == ("working", claims[0].activation_id)
    activation = await _activation(shared, claims[0].activation_id)
    assert (activation.status, activation.phase, activation.lease_owner, activation.attempt) == (
        "running",
        "preparing",
        "owner-a",
        1,
    )


async def test_spawning_a_working_member_again_is_rejected(pg) -> None:
    shared, session_id = pg
    await _spawn(shared, session_id, "writer")
    with pytest.raises(AgentException, match="正在工作"):
        await _spawn(shared, session_id, "writer")


async def test_message_wakes_idle_member_and_claim_starts_new_activation(pg) -> None:
    shared, session_id = pg
    await _spawn(shared, session_id, "writer")
    (first,) = await _claim(shared, session_id)
    assert await _finish(shared, first) is CycleOutcome.IDLE

    delivery = await _send(shared, session_id, "lead", "writer", "再写一段")
    claims = await _claim(shared, session_id)

    (wake,) = delivery.wake
    assert isinstance(wake, WakeHint) and wake.kind == "activation"
    assert [(c.member_name, c.activation_id) for c in claims] == [("writer", wake.run_id)]
    assert wake.run_id != first.activation_id
    assert (await _member(shared, session_id, "writer")).status == "working"


async def test_broadcast_skips_sender_and_shutdown_members(pg) -> None:
    shared, session_id = pg
    for name in ("a", "b", "c"):
        await _spawn(shared, session_id, name)
    async with shared.session() as db:
        await db.execute(
            update(TeamMemberRecord)
            .where(TeamMemberRecord.session_id == session_id, TeamMemberRecord.name == "c")
            .values(lifecycle="shutdown")
        )
        await db.commit()

    delivery = await _send(shared, session_id, "a", "*", "大家注意")

    assert [(m.recipient, m.message_type) for m in delivery.messages] == [("b", "broadcast")]


async def test_invalid_sends_are_rejected(pg) -> None:
    shared, session_id = pg
    await _spawn(shared, session_id, "writer")
    with pytest.raises(AgentException, match="不能给自己发消息"):
        await _send(shared, session_id, "writer", "writer", "自言自语")
    with pytest.raises(AgentException, match="接收方不存在"):
        await _send(shared, session_id, "lead", "ghost", "在吗")
    with pytest.raises(AgentException, match="发送方不存在"):
        await _send(shared, session_id, "ghost", "lead", "在吗")
    with pytest.raises(AgentException, match="广播只支持普通消息"):
        await _send(shared, session_id, "lead", "*", "关停", message_type="shutdown_request")
    with pytest.raises(AgentException, match="只有 lead"):
        await _send(shared, session_id, "writer", "lead", "关停", message_type="shutdown_request")


# ---------- 周期收尾与收件 ----------


async def test_finish_cycle_continues_while_unread_then_goes_idle_and_notifies_lead(pg) -> None:
    shared, session_id = pg
    await _spawn(shared, session_id, "writer")
    (claim,) = await _claim(shared, session_id)
    await _send(shared, session_id, "lead", "writer", "补充一点")

    first = await _finish(shared, claim)
    phase_after_continue = (await _activation(shared, claim.activation_id)).phase
    await _round(shared, claim)
    second = await _finish(shared, claim, report="写好了")

    assert (first, second) == (CycleOutcome.CONTINUE, CycleOutcome.IDLE)
    # 继续时阶段回到周期边界：在下一个轮次边界之前续跑，从新周期开始。
    assert phase_after_continue == "preparing"
    member = await _member(shared, session_id, "writer")
    assert member.status == "idle"
    activation = await _activation(shared, claim.activation_id)
    assert (activation.status, activation.end_reason) == ("completed", "completed")
    assert await _lead_inbox(shared, session_id) == [("writer", "idle_notification", "写好了")]


async def test_last_cycle_with_unread_hands_over_to_deterministic_successor(pg) -> None:
    """本激活周期数用尽时还有未读：激活结束、建确定性 ID 的后继激活，成员保持 working。"""
    shared, session_id = pg
    await _spawn(shared, session_id, "writer")
    (claim,) = await _claim(shared, session_id)
    await _send(shared, session_id, "lead", "writer", "还有一件事")

    end = await _team(
        shared,
        lambda team: team.end_cycle(
            claim.member_id, claim.activation_id, report="先做到这", last_cycle=True
        ),
    )
    (successor,) = await _claim(shared, session_id, owner="owner-b")

    assert end.outcome is CycleOutcome.HANDOVER
    assert end.wake == (WakeHint("activation", successor.activation_id),)
    assert (await _activation(shared, claim.activation_id)).status == "completed"
    assert (await _member(shared, session_id, "writer")).status == "working"
    assert await _lead_inbox(shared, session_id) == []


async def test_fenced_cycle_end_with_lost_lease_writes_nothing(pg) -> None:
    """带激活围栏的周期收尾：租约不属于本执行时网关在脚本之前就拒绝，成员与 lead 收件箱都不变。"""
    shared, session_id = pg
    await _spawn(shared, session_id, "writer")
    (claim,) = await _claim(shared, session_id)
    uow = sql_unit_of_work(shared.session, bus=_NullRunBus(), hints=RecordingHints())

    with pytest.raises(LeaseLostError):
        await uow.write(
            RunFence("activation", claim.activation_id, "someone-else", lock="terminal"),
            end_activation_cycle,
            claim.member_id,
            claim.activation_id,
            "做完了",
            False,
        )

    member = await _member(shared, session_id, "writer")
    assert member.status == "working"
    assert await _lead_inbox(shared, session_id) == []


class _NullRunBus:
    async def emit(self, event) -> None:
        return None

    def mark_lease_lost(self) -> None:
        return None


async def test_claimed_mail_enters_history_with_the_claim_and_is_not_redelivered(pg) -> None:
    """认领即入史：已读与历史行同一次提交；没提交的认领一起回滚，提交之后激活失败也不重投递。"""
    shared, session_id = pg
    await _spawn(shared, session_id, "writer")
    (claim,) = await _claim(shared, session_id)
    await _send(shared, session_id, "lead", "writer", "第一条")

    rolled_back = await _team(
        shared,
        lambda team: team.begin_round(claim.member_id, claim.activation_id, identity="身份"),
        commit=False,
    )
    history_after_rollback = await _history(shared, claim.member_id)
    rows = await _round(shared, claim)
    await _team(
        shared, lambda team: team.fail_activation(claim.member_id, claim.activation_id, "模型故障")
    )
    async with shared.session() as db:
        redelivered = await RunSyncProxy(db, TeamRepository).claim_unread(session_id, "writer")

    assert [content for _, content in rolled_back.rows][-1] == "[消息来自 lead] 第一条"
    assert history_after_rollback == []
    assert rows == [
        ("user", "身份"),
        ("user", "writer 的初始任务"),
        ("user", "[消息来自 lead] 第一条"),
    ]
    assert await _history(shared, claim.member_id) == rows
    assert redelivered == []


async def _history(shared: _Shared, member_id: int) -> list[tuple[str, object]]:
    async with shared.session() as db:
        return await RunSyncProxy(db, TeamRepository).list_member_message_bodies(member_id)


async def test_exhausted_autonomy_is_woken_only_by_lead(pg) -> None:
    shared, session_id = pg
    await _spawn(shared, session_id, "a")
    await _spawn(shared, session_id, "b")
    # b 的激活已结束（空闲）且自主周期用尽。
    b = await _member(shared, session_id, "b")
    async with shared.session() as db:
        await db.execute(
            update(TeamMemberRecord)
            .where(TeamMemberRecord.id == b.id)
            .values(autonomous_cycles=TEAMMATE_MAX_AUTONOMOUS_CYCLES)
        )
        await db.execute(
            update(TeamActivationRecord)
            .where(TeamActivationRecord.member_id == b.id)
            .values(status="completed", end_reason="completed")
        )
        await db.commit()

    await _send(shared, session_id, "a", "b", "再聊聊")
    after_peer = (await _member(shared, session_id, "b")).status
    await _send(shared, session_id, "lead", "b", "继续干活")
    after_lead = (await _member(shared, session_id, "b")).status

    assert (after_peer, after_lead) == ("idle", "working")


async def test_cycle_reaching_autonomy_limit_goes_idle_with_notice(pg) -> None:
    shared, session_id = pg
    await _spawn(shared, session_id, "b")
    (claim,) = await _claim(shared, session_id)
    async with shared.session() as db:
        await db.execute(
            update(TeamMemberRecord)
            .where(TeamMemberRecord.session_id == session_id, TeamMemberRecord.name == "b")
            .values(autonomous_cycles=TEAMMATE_MAX_AUTONOMOUS_CYCLES - 1)
        )
        await db.commit()
    await _spawn(shared, session_id, "a")
    await _send(shared, session_id, "a", "b", "还有一个问题")

    outcome = await _finish(shared, claim)

    assert outcome is CycleOutcome.IDLE
    ((sender, kind, content),) = await _lead_inbox(shared, session_id)
    assert (sender, kind) == ("b", "idle_notification")
    assert "等待 lead 指示" in content


# ---------- 关停握手 ----------


async def test_shutdown_handshake_is_persisted_and_blocks_further_messages(pg) -> None:
    shared, session_id = pg
    await _spawn(shared, session_id, "writer")
    request = await _send(
        shared, session_id, "lead", "writer", "收尾吧", message_type="shutdown_request"
    )
    (asked,) = request.messages
    request_id = asked.request_id

    with pytest.raises(AgentException, match="必须提供 request_id"):
        await _send(shared, session_id, "writer", "lead", "好", message_type="shutdown_response")
    response = await _send(
        shared,
        session_id,
        "writer",
        "lead",
        "已收尾",
        message_type="shutdown_response",
        request_id=request_id,
        approve=True,
    )

    assert request_id is not None
    # 回给 lead：lead 空闲，入队握手建了 queued 回合，起始消息认领了这条回应。
    (wake,) = response.wake
    assert wake.kind == "turn"
    ((status, origin, started),) = await _lead_turns(shared, session_id)
    assert (status, origin) == ("queued", "team")
    assert started.startswith("<team-inbox>\n") and "同意关停：已收尾" in started
    async with shared.session() as db:
        record = await db.get(TeamRequestRecord, request_id)
        assert (record.status, record.response) == ("approved", "已收尾")
    assert (await _member(shared, session_id, "writer")).status == "shutdown"
    assert await _lead_inbox(shared, session_id) == [
        ("writer", "shutdown_response", "同意关停：已收尾")
    ]
    with pytest.raises(AgentException, match="已关停"):
        await _send(shared, session_id, "lead", "writer", "还在吗")
    with pytest.raises(AgentException, match="已回应过"):
        await _send(
            shared,
            session_id,
            "writer",
            "lead",
            "再回一次",
            message_type="shutdown_response",
            request_id=request_id,
            approve=False,
        )


async def test_rejected_shutdown_keeps_member_and_respawn_revives_shutdown_member(pg) -> None:
    shared, session_id = pg
    await _spawn(shared, session_id, "writer")
    first = await _send(shared, session_id, "lead", "writer", "停", message_type="shutdown_request")
    await _send(
        shared,
        session_id,
        "writer",
        "lead",
        "还没写完",
        message_type="shutdown_response",
        request_id=first.messages[0].request_id,
        approve=False,
    )
    rejected = await _member(shared, session_id, "writer")
    async with shared.session() as db:
        await db.execute(
            update(TeamMemberRecord)
            .where(TeamMemberRecord.id == rejected.id)
            .values(lifecycle="shutdown")
        )
        await db.run_sync(
            lambda sync_db: TeamRepository(sync_db).add_member_messages(
                sync_db.get(TeamMemberRecord, rejected.id), None, [("user", "旧历史")]
            )
        )
        await db.commit()

    await _spawn(shared, session_id, "writer")

    member = await _member(shared, session_id, "writer")
    assert rejected.status == "working"
    # 复活保留历史：追加表里的行原样还在。
    assert (member.status, await _history(shared, member.id)) == ("working", [("user", "旧历史")])
    async with shared.session() as db:
        mails = await RunSyncProxy(db, TeamRepository).claim_unread(session_id, "writer")
    assert [(m.sender, m.message_type) for m in mails][-1] == ("lead", "message")
    assert mails[-1].content == "writer 的初始任务"


# ---------- 激活租约与回收 ----------


async def test_holder_finish_hands_back_lease_of_unfinished_activation(pg) -> None:
    """持有者收尾时激活没走到终态（进程关闭、被取消）：只交还租约、不写 run_end，调度器随即原地续跑。"""
    shared, session_id = pg
    await _spawn(shared, session_id, "writer")
    (claim,) = await _claim(shared, session_id)
    await _round(shared, claim)

    termination = await _team(
        shared,
        lambda team: team.finish_activation_execution(claim.activation_id, claim.owner),
    )
    (resumed,) = await _claim(shared, session_id, owner="owner-b")

    assert (termination.status, termination.offset) == ("running", None)
    assert (resumed.activation_id, resumed.owner, resumed.attempt) == (
        claim.activation_id,
        "owner-b",
        2,
    )
    activation = await _activation(shared, claim.activation_id)
    # 续跑保留最后提交的阶段，执行体据此接着已落库的历史跑。
    assert (activation.status, activation.phase, activation.lease_owner) == (
        "running",
        "model",
        "owner-b",
    )


async def test_finished_activation_reserves_run_end_offset(pg) -> None:
    """走到终态的激活：持有者收尾为 run_end 分配 offset，清除租约后不再被认领。"""
    shared, session_id = pg
    await _spawn(shared, session_id, "writer")
    (claim,) = await _claim(shared, session_id)
    await _finish(shared, claim)

    termination = await _team(
        shared,
        lambda team: team.finish_activation_execution(claim.activation_id, claim.owner),
    )
    await _team(
        shared, lambda team: team.release_activation_lease(claim.activation_id, claim.owner)
    )

    assert (termination.status, termination.offset) == ("completed", 1)
    assert (await _activation(shared, claim.activation_id)).lease_owner is None
    assert await _claim(shared, session_id, owner="owner-b") == []


async def test_expired_activation_is_resumed_in_place_until_attempts_run_out(pg) -> None:
    """租约过期的激活由调度器原地续跑（同一激活、尝试次数加一）；尝试到上限转 failed（crash_loop）。"""
    shared, session_id = pg
    await _spawn(shared, session_id, "writer")
    (claim,) = await _claim(shared, session_id, max_attempts=2)

    await _expire(shared, claim.activation_id)
    (resumed,) = await _claim(shared, session_id, owner="owner-b", max_attempts=2)
    await _expire(shared, claim.activation_id)
    exhausted = await _claim(shared, session_id, owner="owner-c", max_attempts=2)

    assert (resumed.activation_id, resumed.attempt) == (claim.activation_id, 2)
    assert exhausted == []
    activation = await _activation(shared, claim.activation_id)
    assert (activation.status, activation.end_reason, activation.attempt) == (
        "failed",
        "crash_loop",
        2,
    )
    assert (await _member(shared, session_id, "writer")).status == "idle"
    assert await _lead_inbox(shared, session_id) == [
        ("writer", "idle_notification", "[运行失败] 多次执行中断，已停止重试")
    ]


async def _expire(shared: _Shared, activation_id) -> None:
    async with shared.session() as db:
        await db.execute(
            update(TeamActivationRecord)
            .where(TeamActivationRecord.id == activation_id)
            .values(lease_expires_at=func.clock_timestamp() - timedelta(seconds=5))
        )
        await db.commit()


async def test_failed_activation_turns_member_idle_and_notifies_lead(pg) -> None:
    shared, session_id = pg
    await _spawn(shared, session_id, "writer")
    (claim,) = await _claim(shared, session_id)

    await _team(
        shared,
        lambda team: team.fail_activation(claim.member_id, claim.activation_id, "模型服务不可用"),
    )

    activation = await _activation(shared, claim.activation_id)
    assert (activation.status, activation.end_reason, activation.error_message) == (
        "failed",
        "failed",
        "模型服务不可用",
    )
    assert (await _member(shared, session_id, "writer")).status == "idle"
    assert await _lead_inbox(shared, session_id) == [
        ("writer", "idle_notification", "[运行失败] 模型服务不可用")
    ]


# ---------- 发给 lead 的输入：入队握手与自动回合上限 ----------


async def _notify(shared: _Shared, session_id: int, content: str) -> tuple[WakeHint, ...]:
    return await _team(shared, lambda team: team.notify_lead(session_id, "writer", content))


async def test_lead_mail_opens_queued_turn_until_auto_turn_limit_then_parks(
    pg, monkeypatch: pytest.MonkeyPatch
) -> None:
    """lead 空闲时队友消息建 queued 自动回合；自上次用户发言以来的自动回合数到上限（这里设 1）后，队友消息停放
    （不建回合、保持未读）；用户发言建的回合把发言与停放的消息一并认领，计数随之清零。"""
    shared, session_id = pg
    monkeypatch.setattr(settings, "team_max_auto_turns", 1)

    first = await _notify(shared, session_id, "第一份结论")
    await _end_turns(shared, session_id)
    parked = await _notify(shared, session_id, "第二份结论")
    parked_unread = await _unread_lead_mail(shared, session_id)
    async with shared.session() as db:
        owner = await _owner(db, session_id)
        user_turn = await start_lead_turn(db, session_id, *owner, "继续", "o")
        await db.commit()
    await _end_turns(shared, session_id)
    again = await _notify(shared, session_id, "第三份结论")

    assert [wake.kind for wake in first] == ["turn"]
    assert (parked, parked_unread) == ((), 1)
    assert [wake.kind for wake in again] == ["turn"]
    turns = await _lead_turns(shared, session_id)
    assert [(status, origin) for status, origin, _ in turns] == [
        ("interrupted", "team"),
        ("interrupted", "user"),
        ("queued", "team"),
    ]
    # 用户发言的回合：发言原文在前、停放的队友消息在后，按到达先后合成一条起始消息。
    assert turns[1][2].startswith("继续\n\n<team-inbox>\n[writer 已转为空闲] 第二份结论")
    assert await _unread_lead_mail(shared, session_id) == 0
    async with shared.session() as db:
        assert (await db.get(SessionTurnRecord, user_turn)).origin == "user"


async def test_recall_ignores_team_turn_starting_message(pg) -> None:
    """记忆选择器只看用户原话：自动回合的起始消息是队友消息摘要，不算用户请求。"""
    shared, session_id = pg
    async with shared.session() as db:
        user_turn = await start_lead_turn(
            db, session_id, *(await _owner(db, session_id)), "帮我写一份周报", "o"
        )
        await db.commit()
    # 用户回合先结束、会话回到空闲，队友消息才建自动回合（每会话至多一个活跃轮次）。
    await _end_turns(shared, session_id)
    (wake,) = await _notify(shared, session_id, "写手已完成")
    async with shared.session() as db:
        team_turn = await db.get(SessionTurnRecord, wake.run_id)
        owner = await _owner(db, session_id)
        texts = await db.run_sync(
            lambda sync_db: MemoryRecallRepository(sync_db).list_recent_user_texts(
                owner[1], owner[0], session_id, team_turn.started_message_id, limit=3
            )
        )
        assert (await db.get(SessionTurnRecord, user_turn)).origin == "user"

    assert team_turn.origin == "team"
    assert texts == ["帮我写一份周报"]


async def _owner(db: AsyncSession, session_id: int) -> tuple[int, int]:
    session = await db.get(SessionRecord, session_id)
    assert session is not None
    return session.user_id, session.workspace_id


async def test_workflow_session_parks_team_mail_and_user_turn_skips_it(pg) -> None:
    """Workflow 会话没有团队、不收队友消息：入队不建回合，用户发言建的回合也不认领它，消息保持未读。"""
    shared, session_id = pg
    async with shared.session() as db:
        user_id, workspace_id = await _owner(db, session_id)
        workflow = WorkflowRecord(
            workspace_id=workspace_id,
            name=f"流程-{uuid.uuid4().hex[:8]}",
            mode="sequential",
            is_enabled=True,
            created_by_user_id=user_id,
        )
        db.add(workflow)
        await db.flush()
        await db.execute(
            update(SessionRecord)
            .where(SessionRecord.id == session_id)
            .values(workflow_id=workflow.id)
        )
        await db.commit()

    assert await _notify(shared, session_id, "结论") == ()
    async with shared.session() as db:
        await start_lead_turn(db, session_id, user_id, workspace_id, "开始编排", "o")
        await db.commit()

    assert [(origin, content) for _, origin, content in await _lead_turns(shared, session_id)] == [
        ("user", "开始编排")
    ]
    assert await _unread_lead_mail(shared, session_id) == 1


# ---------- 并发：投递与转空闲互斥（两个真实连接） ----------


@pytest.fixture
async def committed(monkeypatch: pytest.MonkeyPatch):
    """两个真实连接并发；数据真实提交，结束时删除会话（级联删团队数据）与用户、工作区。"""
    engine = pg_engine()
    try:
        async with AsyncSession(engine, expire_on_commit=False) as db:
            session_id = await _seed(db)
            owner = await _owner(db, session_id)
            await db.commit()
        scope_activation_claims(monkeypatch, lambda: {session_id})
    except Exception as exc:  # noqa: BLE001  任何连接错误都只用于决定跳过
        await engine.dispose()
        pytest.skip(f"PostgreSQL 不可达(AGENTOS_DATABASE_URL): {type(exc).__name__}")
    try:
        yield engine, session_id
    finally:
        async with AsyncSession(engine) as db:
            await db.execute(delete(SessionRecord).where(SessionRecord.id == session_id))
            await db.execute(delete(UserRecord).where(UserRecord.id == owner[0]))
            await db.execute(delete(WorkspaceRecord).where(WorkspaceRecord.id == owner[1]))
            await db.commit()
        await engine.dispose()


async def _prepare_running_member(engine, session_id: int):
    async with AsyncSession(engine, expire_on_commit=False) as db:
        team = RunSyncProxy(db, TeamService)
        await team.spawn_member(
            session_id,
            name="writer",
            role="写手",
            prompt="写",
            agent_type="general-purpose",
            creator_type="agent",
            creator_id="lead",
        )
        claimed = await team.claim_activations(("owner-a",), _LEASE, 3)
        await db.commit()
    (claim,) = [claim for claim in claimed.claims if claim.session_id == session_id]
    return claim


async def _deliver(engine, session_id: int, started: asyncio.Event) -> None:
    async with AsyncSession(engine, expire_on_commit=False) as db:
        started.set()
        await RunSyncProxy(db, TeamService).send(
            session_id,
            sender="lead",
            recipient="writer",
            content="又来一条",
            message_type="message",
        )
        await db.commit()


async def test_delivery_after_idle_transition_wakes_member_again(committed) -> None:
    engine, session_id = committed
    claim = await _prepare_running_member(engine, session_id)

    async with AsyncSession(engine, expire_on_commit=False) as idle_db:
        end = await RunSyncProxy(idle_db, TeamService).end_cycle(
            claim.member_id, claim.activation_id, report="完成", last_cycle=False
        )
        started = asyncio.Event()
        sender = asyncio.create_task(_deliver(engine, session_id, started))
        await started.wait()
        await asyncio.sleep(0.3)
        # 转空闲持有成员行锁期间，投递在锁上等待。
        blocked = not sender.done()
        await idle_db.commit()
    await asyncio.wait_for(sender, timeout=5)

    async with AsyncSession(engine, expire_on_commit=False) as db:
        status = await RunSyncProxy(db, TeamService).member_status(session_id, "writer")
        claimed = await RunSyncProxy(db, TeamService).claim_activations(("owner-b",), _LEASE, 3)
        await db.commit()
    reclaimed = [c for c in claimed.claims if c.session_id == session_id]
    assert (end.outcome, blocked) == (CycleOutcome.IDLE, True)
    assert status == "working"
    # 投递在转空闲提交之后看到激活已结束，自己建了待认领的激活。
    assert [(c.owner, c.activation_id != claim.activation_id) for c in reclaimed] == [
        ("owner-b", True)
    ]


async def test_delivery_before_idle_transition_keeps_member_working(committed) -> None:
    engine, session_id = committed
    claim = await _prepare_running_member(engine, session_id)

    async with AsyncSession(engine, expire_on_commit=False) as send_db:
        await RunSyncProxy(send_db, TeamService).send(
            session_id, sender="lead", recipient="writer", content="先到", message_type="message"
        )

        async def finish() -> CycleOutcome:
            async with AsyncSession(engine, expire_on_commit=False) as db:
                result = await RunSyncProxy(db, TeamService).end_cycle(
                    claim.member_id, claim.activation_id, report="完成", last_cycle=False
                )
                await db.commit()
                return result.outcome

        finisher = asyncio.create_task(finish())
        await asyncio.sleep(0.3)
        blocked = not finisher.done()
        await send_db.commit()
    outcome = await asyncio.wait_for(finisher, timeout=5)

    async with AsyncSession(engine, expire_on_commit=False) as db:
        status = await RunSyncProxy(db, TeamService).member_status(session_id, "writer")
    # 投递先拿到锁并提交，转空闲锁后看到未读，同一激活继续工作。
    assert (blocked, outcome, status) == (True, CycleOutcome.CONTINUE, "working")
