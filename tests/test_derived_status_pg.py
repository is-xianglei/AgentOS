"""会话运行态改派生之后，会话列表与详情的 status 取值与改派生之前一致（真实 PostgreSQL，§6.1、P4，§18 第 12 步）。

会话表只存生命周期（active / archived），status 由最近一轮的状态与终态原因派生。逐个构造各种回合状态的会话，
经真实的会话服务走到该状态（准入建回合、认领、挂起、决定、完成、失败、需要人工处理、用户停止、交互取消、
执行中断、反复崩溃、后继回合、归档），比对会话列表、单个会话的派生值、归档与 PATCH 的响应、取消返回的
session_status 与改派生之前各写入点存下的值；最后活跃时间仍随这些时点刷新，列表按它排序。
整个用例包在外层事务里，结束时回滚；连接带与生产同源的时限。
"""

import uuid
from typing import Any

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session

import database.engine  # noqa: F401  副作用注册全部映射与全局软删过滤
from core.errors import AgentException
from session.models import SessionRecord
from session.repository import SessionRepository
from session.service import (
    SessionService,
    archive_session,
    list_sessions,
    update_session,
)
from tests.fixtures.pg_engine import pg_engine
from user.models import UserRecord
from workspace.service import WorkspaceService

pytestmark = pytest.mark.anyio

_OWNER = "owner-derived"
_LEASE_SECONDS = 90


@pytest.fixture
async def pg():
    engine = pg_engine(application_name=f"agentos-derived-status-{uuid.uuid4().hex[:8]}")
    try:
        conn = await engine.connect()
    except Exception as exc:  # noqa: BLE001  任何连接错误都只用于决定跳过
        await engine.dispose()
        pytest.skip(f"PostgreSQL 不可达(AGENTOS_DATABASE_URL): {type(exc).__name__}")
    transaction = await conn.begin()
    db = AsyncSession(bind=conn, expire_on_commit=False, join_transaction_mode="create_savepoint")
    try:
        yield db
    finally:
        await db.close()
        await transaction.rollback()
        await conn.close()
        await engine.dispose()


class _World:
    """在同一个同步会话里经真实会话服务布置现场（不提交，随外层事务回滚）。"""

    def __init__(self, db: Session) -> None:
        self.db = db
        suffix = uuid.uuid4().hex[:12]
        user = UserRecord(email=f"ds-{suffix}@test.local", username=f"ds-{suffix}", password="x")
        db.add(user)
        db.flush()
        workspace = WorkspaceService(db).create_workspace(
            creator_user_id=user.id,
            name=f"ds-{suffix}",
            slug=f"ds-{suffix}",
            display_name="派生状态测试",
        )
        self.user_id, self.workspace_id = user.id, workspace.id
        self.sessions = SessionService(db)

    def session(self, title: str) -> SessionRecord:
        return self.sessions.create(
            title=title, user_id=self.user_id, workspace_id=self.workspace_id
        )

    def admit(self, session: SessionRecord, text: str = "问题") -> uuid.UUID:
        admission = self.sessions.admit_message(session.id, text, self.user_id, self.workspace_id)
        return admission.turn_id

    def running(self, title: str) -> tuple[SessionRecord, uuid.UUID]:
        """准入建回合，像调度器那样认领进入 running。"""
        session = self.session(title)
        turn_id = self.admit(session)
        offset = SessionRepository(self.db).claim_turn_lease(turn_id, _OWNER, _LEASE_SECONDS)
        assert offset is not None
        return session, turn_id

    def awaiting(self, title: str) -> tuple[SessionRecord, uuid.UUID]:
        session, turn_id = self.running(title)
        self.sessions.suspend_turn(session.id, turn_id)
        return session, turn_id


def _build(db: Session) -> tuple[_World, dict[int, str], dict[str, Any]]:
    """各种回合状态的会话 → 改派生之前会话列存下的值（session/service.py 各写入点的旧取值）。"""
    world = _World(db)
    sessions = world.sessions
    expected: dict[int, str] = {}
    extra: dict[str, Any] = {}

    expected[world.session("没有回合").id] = "idle"

    queued = world.session("待认领")
    world.admit(queued)
    expected[queued.id] = "running"

    running, running_turn = world.running("执行中")
    expected[running.id] = "running"
    extra["running"] = running.id

    awaiting, _ = world.awaiting("等待交互")
    expected[awaiting.id] = "awaiting_interaction"

    decided, decided_turn = world.awaiting("已决定")
    sessions.queue_decided_turn(SessionRepository(db).get_turn_for_update(decided_turn))
    expected[decided.id] = "running"

    completed, completed_turn = world.running("已完成")
    reply = sessions.append_turn_message(
        completed.id, completed_turn, "assistant", [{"kind": "text", "text": "好"}], phase=None
    )
    sessions.complete_turn(completed.id, completed_turn, reply)
    expected[completed.id] = "idle"

    failed, failed_turn = world.running("失败")
    sessions.fail_turn(failed.id, failed_turn)
    expected[failed.id] = "failed"
    extra["failed"] = failed.id

    attention, attention_turn = world.running("需要人工处理")
    sessions.abandon_turn(attention.id, attention_turn, "toolu_unknown")
    expected[attention.id] = "failed"

    crashed, crashed_turn = world.running("反复崩溃")
    sessions.end_workflow_turn(crashed.id, crashed_turn, "crash_loop")
    expected[crashed.id] = "failed"

    cancelled, cancelled_turn = world.running("用户停止")
    locked_session, locked_turn = sessions.lock_turn_for_cancel(cancelled.id, cancelled_turn)
    extra["cancel"] = sessions.finish_turn_cancel(locked_session, locked_turn, [])
    expected[cancelled.id] = "idle"

    interaction, interaction_turn = world.awaiting("交互取消")
    sessions.cancel_interaction_turn(interaction_turn, "interaction_cancelled")
    expected[interaction.id] = "idle"

    interrupted, interrupted_turn = world.running("执行中断")
    extra["interrupted"] = sessions.finish_turn_execution(
        interrupted.id, interrupted_turn, _OWNER, cancelled=False
    )
    expected[interrupted.id] = "failed"

    successor, successor_turn = world.running("失败后有排队发言")
    world.admit(successor, "排队的补充")
    sessions.fail_turn(successor.id, successor_turn)
    expected[successor.id] = "running"

    archived_running, _ = world.running("执行中归档")
    sessions.archive(archived_running.id, world.user_id, world.workspace_id)
    expected[archived_running.id] = "archived"

    archived_idle = world.session("空闲归档")
    extra["archived"] = archive_session(db, archived_idle.id, world.user_id, world.workspace_id)
    expected[archived_idle.id] = "archived"
    return world, expected, extra


async def test_list_and_detail_status_match_values_before_derivation(pg) -> None:
    world, expected, extra = await pg.run_sync(_build)

    def read(db: Session) -> tuple[list[Any], dict[int, str], list[int]]:
        listed = list_sessions(db, world.user_id, world.workspace_id)
        service = SessionService(db)
        single = {sid: service.status_of(service.get_required(sid)) for sid in expected}
        ordered = list(
            db.scalars(
                select(SessionRecord.id)
                .where(SessionRecord.user_id == world.user_id)
                .order_by(SessionRecord.last_active_at.desc(), SessionRecord.id.desc())
            )
        )
        return listed, single, ordered

    listed, single, ordered = await pg.run_sync(read)

    assert {item.id: item.status for item in listed} == expected
    assert single == expected
    # 列表仍按最后活跃时间排序：建回合、挂起、决定、终态与归档都刷新它。
    assert [item.id for item in listed] == ordered
    assert (extra["cancel"].status, extra["cancel"].session_status) == ("interrupted", "idle")
    assert (extra["interrupted"].status, extra["interrupted"].session_status) == (
        "interrupted",
        "failed",
    )
    assert extra["archived"].status == "archived"


async def test_patch_response_status_and_model_options_follow_derived_status(pg) -> None:
    world, expected, extra = await pg.run_sync(_build)

    def patch(db: Session, session_id: int, changes: dict[str, Any]) -> Any:
        return update_session(db, session_id, world.user_id, world.workspace_id, changes)

    renamed = await pg.run_sync(patch, extra["running"], {"title": "改名"})
    assert (renamed.title, renamed.status) == ("改名", "running")
    # 执行中不能改模型选项；失败后可以（与改派生之前同一组允许的状态）。
    with pytest.raises(AgentException) as exc_info:
        await pg.run_sync(patch, extra["running"], {"thinking_effort": "low"})
    assert (exc_info.value.status_code, exc_info.value.message) == (
        409,
        "会话执行或等待交互期间不能修改模型选项",
    )
    updated = await pg.run_sync(patch, extra["failed"], {"thinking_effort": "fast"})
    assert updated.status == expected[extra["failed"]] == "failed"
