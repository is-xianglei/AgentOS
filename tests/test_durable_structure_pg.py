"""持久化执行结构迁移 0037 的真实 PostgreSQL 回归（docs/short-transaction-design.md §18 第 3 步）。

- 迁移往返：downgrade 撤掉全部新结构，upgrade 原样建回；
- 建写者槽索引前先查违反行：同会话两个活跃轮次时 upgrade 失败并列出，不改数据；
- 写者槽：同会话第二个活跃轮次、同成员第二个活跃激活插入被拒；终态与软删的行不占槽；
- 账本键：同一 (run_id, caller_key, tool_use_id) 第二条撞唯一键，发起方不同可共存，键三列须同有同无；
- team_members.history 回填成 team_member_messages，顺序与内容一致；无法回填的成员列出后失败；
- 双写：周期收尾写回 history 时追加表随之追加、不是末尾追加时整段重写、新表收不下时旧字段照常写回。
整个用例包在外层事务里，结束时回滚，迁移的 DDL 与测试数据一起撤销；连接设 application_name 与 lock_timeout，
拿不到锁即报错，不堵住共享开发库。
"""

import importlib.util
import json
import logging
import uuid
from collections.abc import Callable
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from uuid import UUID

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import Connection, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.pool import NullPool

import database.engine  # noqa: F401  副作用注册全部映射与全局软删过滤
from core.config import settings
from session.models import SessionMessage, SessionRecord, SessionTurnRecord
from team.models import TeamActivationRecord, TeamMemberRecord
from team.service import TeamService
from tools.models import ToolCallRecord
from user.models import UserRecord
from workspace.models import WorkspaceRecord

pytestmark = pytest.mark.anyio

_MIGRATION_PATH = (
    Path(__file__).resolve().parent.parent / "alembic" / "versions" / "0037_durable_execution.py"
)
_NEW_COLUMNS = {
    "session_turns": {"phase", "attempt", "end_reason"},
    "team_activations": {"phase", "attempt", "end_reason"},
    "tool_calls": {"run_id", "caller_key", "tool_use_id", "replay", "attempt"},
    "session_messages": {"stream_offset"},
    "mcp_oauth_tokens": {"refresh_lease_owner", "refresh_lease_expires_at", "version"},
}
_NEW_TABLES = {"session_inputs", "team_member_messages"}
_NEW_INDEXES = {
    "uq_session_turns_active_session",
    "ix_session_turns_queued",
    "uq_team_activations_active_member",
    "ix_team_activations_queued",
    "uq_tool_calls_run_caller_tool_use",
    "ix_tool_calls_run_id",
}


def _load_migration() -> ModuleType:
    """按文件路径加载迁移脚本：文件名以数字开头，不能用普通 import。"""
    spec = importlib.util.spec_from_file_location("migration_0037", _MIGRATION_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
async def pg():
    app_name = f"agentos-structure-test-{uuid.uuid4().hex[:8]}"
    engine = create_async_engine(
        settings.database_url,
        poolclass=NullPool,
        connect_args={"application_name": app_name, "options": "-c lock_timeout=5s"},
    )
    try:
        conn = await engine.connect()
    except Exception as exc:  # noqa: BLE001  任何连接错误都只用于决定跳过
        await engine.dispose()
        pytest.skip(f"PostgreSQL 不可达(AGENTOS_DATABASE_URL): {type(exc).__name__}")
    transaction = await conn.begin()
    db = AsyncSession(bind=conn, expire_on_commit=False)
    suffix = uuid.uuid4().hex[:12]
    user = UserRecord(email=f"st-{suffix}@test.local", username=f"st-{suffix}", password="x")
    workspace = WorkspaceRecord(
        name=f"st-{suffix}", slug=f"st-{suffix}", display_name="结构迁移测试"
    )
    db.add_all([user, workspace])
    await db.flush()
    session = SessionRecord(
        title="结构", status="idle", user_id=user.id, workspace_id=workspace.id
    )
    db.add(session)
    await db.flush()
    member = TeamMemberRecord(session_id=session.id, name="writer", role="写手", status="working")
    db.add(member)
    await db.flush()
    try:
        yield SimpleNamespace(
            db=db,
            conn=conn,
            user_id=user.id,
            workspace_id=workspace.id,
            session_id=session.id,
            member_id=member.id,
        )
    finally:
        await db.close()
        await transaction.rollback()
        await conn.close()
        await engine.dispose()


async def _migrate(pg: SimpleNamespace, direction: str) -> None:
    """在外层事务里执行迁移的 upgrade() 或 downgrade()，随用例结束一起回滚。"""
    migration = _load_migration()

    def run(sync_connection: Connection) -> None:
        context = MigrationContext.configure(sync_connection)
        with Operations.context(context):
            getattr(migration, direction)()

    await pg.db.flush()
    # 轮次的起始消息外键是延迟约束：先把挂起的约束检查做完，否则 ALTER TABLE 会因待触发事件被拒。
    await pg.conn.execute(text("SET CONSTRAINTS ALL IMMEDIATE"))
    await pg.conn.run_sync(run)
    # 迁移绕过 ORM 直接改库，会话里已加载的对象作废。
    pg.db.expire_all()


async def _scalars(pg: SimpleNamespace, sql: str, **params: Any) -> set[Any]:
    return set((await pg.conn.execute(text(sql), params)).scalars())


async def _structure(pg: SimpleNamespace) -> tuple[dict[str, set[str]], set[str], set[str]]:
    """新结构涉及的列、表与索引的现状。"""
    columns = {
        table: await _scalars(
            pg,
            "SELECT column_name FROM information_schema.columns WHERE table_name = :t",
            t=table,
        )
        for table in _NEW_COLUMNS
    }
    tables = await _scalars(
        pg,
        "SELECT table_name FROM information_schema.tables WHERE table_name = ANY(:names)",
        names=list(_NEW_TABLES),
    )
    indexes = await _scalars(
        pg,
        "SELECT indexname FROM pg_indexes WHERE indexname = ANY(:names)",
        names=list(_NEW_INDEXES),
    )
    return columns, tables, indexes


async def _insert_raw(pg: SimpleNamespace, sql: str, **params: Any) -> Any:
    return (await pg.conn.execute(text(sql), params)).scalar()


async def _raw_turn(pg: SimpleNamespace, status: str) -> uuid.UUID:
    """降级后的表结构下直接写 SQL 建一个轮次（ORM 已带新列，不能用）。"""
    message_id = await _insert_raw(
        pg,
        "INSERT INTO session_messages (session_id, role, content, token_estimate) "
        "VALUES (:s, 'user', '\"开始\"'::jsonb, 0) RETURNING id",
        s=pg.session_id,
    )
    turn_id = uuid.uuid4()
    await pg.conn.execute(
        text(
            "INSERT INTO session_turns (id, session_id, user_id, workspace_id, status, "
            "started_message_id) VALUES (:id, :s, :u, :w, :status, :m)"
        ),
        {
            "id": turn_id,
            "s": pg.session_id,
            "u": pg.user_id,
            "w": pg.workspace_id,
            "status": status,
            "m": message_id,
        },
    )
    return turn_id


async def _rejected(pg: SimpleNamespace, build: Callable[[], Any]) -> str | None:
    """在 SAVEPOINT 里插入一行：被约束拒绝时返回约束名并回到 SAVEPOINT，成功时返回 None。"""
    try:
        async with pg.db.begin_nested():
            pg.db.add(build())
            await pg.db.flush()
    except IntegrityError as exc:
        return exc.orig.diag.constraint_name  # type: ignore[union-attr]
    return None


async def _message_id(pg: SimpleNamespace) -> int:
    message = SessionMessage(session_id=pg.session_id, role="user", content="开始")
    pg.db.add(message)
    await pg.db.flush()
    return message.id


async def _turn(pg: SimpleNamespace, status: str, **extra: Any) -> Callable[[], Any]:
    message_id = await _message_id(pg)

    def build() -> SessionTurnRecord:
        return SessionTurnRecord(
            session_id=pg.session_id,
            user_id=pg.user_id,
            workspace_id=pg.workspace_id,
            status=status,
            started_message_id=message_id,
            **extra,
        )

    return build


def _activation(pg: SimpleNamespace, status: str, **extra: Any) -> Callable[[], Any]:
    def build() -> TeamActivationRecord:
        return TeamActivationRecord(
            session_id=pg.session_id, member_id=pg.member_id, status=status, **extra
        )

    return build


def _tool_call(pg: SimpleNamespace, **ledger: Any) -> Callable[[], Any]:
    def build() -> ToolCallRecord:
        return ToolCallRecord(
            session_id=pg.session_id, tool_name="Read", input_args={}, status="running", **ledger
        )

    return build


async def test_migration_round_trip_removes_and_restores_structure(pg) -> None:
    """downgrade 撤掉全部新列、新表与新索引，upgrade 原样建回。"""
    columns, tables, indexes = await _structure(pg)
    assert all(_NEW_COLUMNS[table] <= columns[table] for table in _NEW_COLUMNS)
    assert (tables, indexes) == (_NEW_TABLES, _NEW_INDEXES)

    await _migrate(pg, "downgrade")
    columns, tables, indexes = await _structure(pg)
    assert all(not (_NEW_COLUMNS[table] & columns[table]) for table in _NEW_COLUMNS)
    assert (tables, indexes) == (set(), set())

    await _migrate(pg, "upgrade")
    columns, tables, indexes = await _structure(pg)
    assert all(_NEW_COLUMNS[table] <= columns[table] for table in _NEW_COLUMNS)
    assert (tables, indexes) == (_NEW_TABLES, _NEW_INDEXES)


async def test_upgrade_lists_writer_slot_violations_and_fails(pg) -> None:
    """同会话已有两个活跃轮次时，建写者槽索引前失败并列出会话与轮次，不改数据。"""
    await _migrate(pg, "downgrade")
    first = await _raw_turn(pg, "running")
    second = await _raw_turn(pg, "awaiting_interaction")
    await _raw_turn(pg, "failed")

    with pytest.raises(RuntimeError) as exc_info:
        await _migrate(pg, "upgrade")

    message = str(exc_info.value)
    assert "session_turns 有违反写者槽" in message
    assert str(pg.session_id) in message
    assert str(first) in message and str(second) in message
    statuses = await _scalars(
        pg, "SELECT status FROM session_turns WHERE session_id = :s", s=pg.session_id
    )
    assert statuses == {"running", "awaiting_interaction", "failed"}


async def test_second_active_turn_in_session_is_rejected(pg) -> None:
    """每会话至多一个活跃轮次（queued / running / awaiting_interaction）；终态与软删的行不占槽。"""
    assert await _rejected(pg, await _turn(pg, "running")) is None
    for status in ("queued", "running", "awaiting_interaction"):
        assert await _rejected(pg, await _turn(pg, status)) == "uq_session_turns_active_session"
    for status in ("failed", "interrupted", "needs_attention"):
        assert await _rejected(pg, await _turn(pg, status, end_reason="failed")) is None
    assert await _rejected(pg, await _turn(pg, "running", is_deleted=True)) is None
    assert await _rejected(pg, await _turn(pg, "running", phase="sleeping")) == (
        "ck_session_turns_phase"
    )


async def test_second_active_activation_for_member_is_rejected(pg) -> None:
    """每成员至多一个活跃激活（queued / running）；终态的激活不占槽。"""
    assert await _rejected(pg, _activation(pg, "queued", phase="queued")) is None
    for status in ("queued", "running"):
        assert await _rejected(pg, _activation(pg, status)) == "uq_team_activations_active_member"
    for status in ("completed", "failed", "interrupted", "needs_attention"):
        assert await _rejected(pg, _activation(pg, status)) is None
    assert await _rejected(pg, _activation(pg, "completed", end_reason="handover")) == (
        "ck_team_activations_end_reason"
    )


async def test_duplicate_tool_intent_hits_ledger_unique_key(pg) -> None:
    """同一 (run_id, caller_key, tool_use_id) 只能有一条；发起方不同可共存；键三列同有同无。"""
    run_id = uuid.uuid4()
    lead = {"run_id": run_id, "caller_key": "lead", "tool_use_id": "toolu_1", "replay": "safe"}

    assert await _rejected(pg, _tool_call(pg, **lead)) is None
    assert await _rejected(pg, _tool_call(pg, **{**lead, "replay": "never"})) == (
        "uq_tool_calls_run_caller_tool_use"
    )
    assert await _rejected(pg, _tool_call(pg, **{**lead, "caller_key": "subagent:7"})) is None
    assert await _rejected(pg, _tool_call(pg)) is None
    assert await _rejected(pg, _tool_call(pg)) is None
    assert await _rejected(pg, _tool_call(pg, run_id=run_id, caller_key="lead")) == (
        "ck_tool_calls_ledger_key"
    )
    assert await _rejected(pg, _tool_call(pg, replay="maybe")) == "ck_tool_calls_replay"


_HISTORY = [
    {"role": "user", "content": "<identity>你是 writer</identity>"},
    {"role": "user", "content": "<team-inbox>\n起草周报\n</team-inbox>"},
    {
        "role": "assistant",
        "content": [
            {"kind": "text", "text": "先查天气"},
            {"kind": "tool_use", "id": "toolu_w1", "name": "Weather", "input": {"city": "北京"}},
        ],
    },
    {
        "role": "tool",
        "content": {
            "tool_use_id": "toolu_w1",
            "tool_name": "Weather",
            "input_args": {"city": "北京"},
            "output": "晴",
            "is_error": False,
        },
    },
    {"role": "assistant", "content": [{"kind": "text", "text": "周报写好了"}]},
]


async def _set_history(
    pg: SimpleNamespace, history: str | None, member_id: int | None = None
) -> None:
    await pg.conn.execute(
        text("UPDATE team_members SET history = :h WHERE id = :m"),
        {"h": history, "m": member_id or pg.member_id},
    )


async def _member_rows(pg: SimpleNamespace, member_id: int) -> list[Any]:
    result = await pg.conn.execute(
        text(
            "SELECT session_id, role, content, activation_id, token_estimate "
            "FROM team_member_messages WHERE member_id = :m ORDER BY id"
        ),
        {"m": member_id},
    )
    return list(result.all())


async def test_upgrade_backfills_member_history_in_order(pg) -> None:
    """history 按顺序展开成追加表的行，内容原样；空历史与非数组历史不产生行。"""
    other = TeamMemberRecord(session_id=pg.session_id, name="idle", role="空闲", status="idle")
    legacy = TeamMemberRecord(session_id=pg.session_id, name="legacy", role="旧", status="idle")
    pg.db.add_all([other, legacy])
    await pg.db.flush()
    other_id, legacy_id = other.id, legacy.id
    await _migrate(pg, "downgrade")
    await _set_history(pg, json.dumps(_HISTORY, ensure_ascii=False))
    await _set_history(pg, "  ", other_id)
    await _set_history(pg, json.dumps({"role": "user"}), legacy_id)

    await _migrate(pg, "upgrade")

    rows = await _member_rows(pg, pg.member_id)
    assert [(row.role, row.content) for row in rows] == [
        (item["role"], item["content"]) for item in _HISTORY
    ]
    assert {row.session_id for row in rows} == {pg.session_id}
    assert {row.activation_id for row in rows} == {None}
    assert [row.token_estimate for row in rows] == [
        len(str(item["content"])) // 4 for item in _HISTORY
    ]
    assert await _member_rows(pg, other_id) == []
    assert await _member_rows(pg, legacy_id) == []


async def test_upgrade_lists_unreadable_histories_and_fails(pg) -> None:
    """无法回填的成员（非法 JSON、元素不是消息、含 NUL）列出后整体失败，不跳过。"""
    broken = TeamMemberRecord(session_id=pg.session_id, name="broken", role="坏", status="idle")
    nul = TeamMemberRecord(session_id=pg.session_id, name="nul", role="空字符", status="idle")
    pg.db.add_all([broken, nul])
    await pg.db.flush()
    broken_id, nul_id = broken.id, nul.id
    await _migrate(pg, "downgrade")
    await _set_history(pg, json.dumps([{"role": "user", "content": "ok"}, "裸字符串"]))
    await _set_history(pg, "[{", broken_id)
    await _set_history(pg, json.dumps([{"role": "user", "content": "a\x00b"}]), nul_id)

    with pytest.raises(RuntimeError) as exc_info:
        await _migrate(pg, "upgrade")

    message = str(exc_info.value)
    assert "team_members.history 无法回填" in message
    assert f"成员 {pg.member_id}：history 第 1 项不是带 role 的消息对象" in message
    assert f"成员 {broken_id}：history 不是合法 JSON" in message
    assert f"成员 {nul_id}：history 含 NUL 字符" in message


async def _finish_cycle(pg: SimpleNamespace, history: list[Any], owner: str = "owner-1") -> UUID:
    """真实的 TeamService.finish_cycle 写回历史：每次新建一个持租约的激活。"""
    activation = TeamActivationRecord(
        session_id=pg.session_id, member_id=pg.member_id, status="running", lease_owner=owner
    )
    pg.db.add(activation)
    await pg.db.flush()
    activation_id = activation.id
    encoded = json.dumps(history, ensure_ascii=False)
    await pg.db.run_sync(
        lambda sync_db: TeamService(sync_db).finish_cycle(
            pg.session_id,
            "writer",
            activation_id,
            owner,
            history=encoded,
            heard_from_lead=True,
            report="完成",
        )
    )
    return activation_id


async def _live_rows(pg: SimpleNamespace) -> list[Any]:
    result = await pg.conn.execute(
        text(
            "SELECT id, role, content, activation_id FROM team_member_messages "
            "WHERE member_id = :m AND is_deleted = false ORDER BY id"
        ),
        {"m": pg.member_id},
    )
    return list(result.all())


async def _stored_history(pg: SimpleNamespace) -> list[Any]:
    raw = (
        await pg.conn.execute(
            text("SELECT history FROM team_members WHERE id = :m"), {"m": pg.member_id}
        )
    ).scalar_one()
    return json.loads(raw)


async def test_finish_cycle_appends_new_messages_to_member_table(pg) -> None:
    """周期收尾写回 history 时，追加表只追加本周期的新消息，已有行不动，两份内容逐条一致。"""
    first = await _finish_cycle(pg, _HISTORY[:3])
    rows_after_first = await _live_rows(pg)
    second = await _finish_cycle(pg, _HISTORY)

    rows = await _live_rows(pg)
    assert [(row.role, row.content) for row in rows] == [
        (item["role"], item["content"]) for item in await _stored_history(pg)
    ]
    assert rows[:3] == rows_after_first
    assert [row.activation_id for row in rows] == [first] * 3 + [second] * 2


async def test_finish_cycle_rewrites_member_table_when_history_is_not_appended(pg, caplog) -> None:
    """旧历史缺身份块、本周期补在最前面：不是末尾追加，软删旧行后整段重写，内容仍逐条一致。"""
    await _finish_cycle(pg, _HISTORY[1:3])
    replaced = {row.id for row in await _live_rows(pg)}

    with caplog.at_level(logging.WARNING, logger="team.service"):
        await _finish_cycle(pg, _HISTORY)

    rows = await _live_rows(pg)
    assert [(row.role, row.content) for row in rows] == [
        (item["role"], item["content"]) for item in _HISTORY
    ]
    assert {row.activation_id for row in rows} == {None}
    assert not replaced & {row.id for row in rows}
    deleted = await _scalars(
        pg,
        "SELECT id FROM team_member_messages WHERE member_id = :m AND is_deleted = true",
        m=pg.member_id,
    )
    assert deleted == replaced
    assert "追加表已整段重写" in caplog.text


async def test_finish_cycle_keeps_history_when_member_table_rejects_message(pg, caplog) -> None:
    """新表收不下的消息（JSONB 不收 \\u0000）不影响旧字段写回，追加表停在上一次对齐的位置。"""
    await _finish_cycle(pg, _HISTORY[:2])
    before = await _live_rows(pg)
    history = [*_HISTORY[:2], {"role": "user", "content": "二进制\x00输出"}]

    with caplog.at_level(logging.WARNING, logger="team.service"):
        await _finish_cycle(pg, history)

    assert await _stored_history(pg) == history
    assert await _live_rows(pg) == before
    assert "队友历史写入追加表失败" in caplog.text
