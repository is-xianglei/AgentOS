"""业务澄清上下文与工具的 PostgreSQL 集成测试。

整个用例包在外层事务里，各工作单元以 create_savepoint 共享同一连接，结束时回滚。
"""

from __future__ import annotations

import asyncio
import json
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

import database.engine  # noqa: F401  副作用注册全部映射与软删过滤
from core.errors import AgentException
from harness.domain.tool import ToolContext
from ontology import service as ontology_scripts
from ontology.exploration import service as exploration_scripts
from ontology.exploration.tools import (
    GetCanvasElementsTool,
    GetCanvasInput,
    RaiseQuestionsInput,
    RaiseQuestionsTool,
    ToolOutput,  # noqa: F401  供类型阅读
    UpsertElementsInput,
    UpsertElementsTool,
)
from ontology.schemas import DraftCreateRequest, OntologyCreateRequest
from tests.fixtures.pg_engine import pg_engine
from tests.fixtures.shared_uow import SharedConnectionGateway
from user.models import UserRecord
from workspace.models import WorkspaceMemberRecord, WorkspaceRecord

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
async def env():
    engine = pg_engine()
    try:
        conn = await engine.connect()
    except Exception as exc:  # noqa: BLE001  任何连接错误都只用于决定跳过
        await engine.dispose()
        pytest.skip(f"PostgreSQL 不可达: {type(exc).__name__}")
    transaction = await conn.begin()
    shared = _Shared(conn)
    suffix = uuid.uuid4().hex[:12]
    async with shared.session() as db:
        user = UserRecord(
            email=f"explore-{suffix}@test.local",
            username=f"explore-{suffix}",
            password="x",
        )
        workspace = WorkspaceRecord(
            name=f"explore-{suffix}",
            slug=f"explore-{suffix}",
            display_name="业务澄清测试",
        )
        db.add_all([user, workspace])
        await db.flush()
        db.add(
            WorkspaceMemberRecord(
                workspace_id=workspace.id,
                user_id=user.id,
                role="owner",
                joined_at=datetime.now(UTC),
            )
        )
        await db.commit()
        ids = (user.id, workspace.id)
    try:
        yield SharedConnectionGateway(shared.session), ids
    finally:
        await transaction.rollback()
        await conn.close()
        await engine.dispose()


def _seed(db, workspace_id: int, user_id: int):
    """建本体、取初始发布、分出编辑中草稿；返回本体 / 草稿 / 发布 ID。"""
    item = ontology_scripts.create_ontology(
        db,
        workspace_id,
        user_id,
        OntologyCreateRequest(name="订单履约", domain="交易"),
    )
    service = ontology_scripts.OntologyService(db)
    record = service.get_ontology(workspace_id, item.id)
    release = service.effective_version(record)
    draft = service.create_draft(
        workspace_id,
        item.id,
        release.id,
        user_id,
        DraftCreateRequest(version_label="业务澄清"),
    )
    return item.id, draft.id, release.id


async def test_context_canvas_and_question_flow(env):
    gateway, (user_id, workspace_id) = env
    ontology_id, draft_id, _release_id = await gateway.write(_seed, workspace_id, user_id)
    detail = await gateway.write(
        exploration_scripts.create_session,
        workspace_id,
        user_id,
        ontology_id,
        draft_id,
        None,
    )
    assert detail.context.status == "active"
    assert detail.editable is True
    assert detail.canvas["revision"] == 0
    session_id = detail.session_id
    tool_ctx = ToolContext(
        session_id=session_id, user_id=user_id, workspace_id=workspace_id
    )
    upsert = UpsertElementsTool()

    def _upsert(db):
        outcome = upsert.apply(
            db,
            UpsertElementsInput(
                kind="objects",
                elements=[
                    {
                        "name": "order",
                        "display_name": "订单",
                        "attributes": [
                            {"name": "order_no", "type_hint": "string", "required": True}
                        ],
                    }
                ],
            ),
            tool_ctx,
        )
        assert not outcome.value.is_error, outcome.value.text
        return json.loads(outcome.value.text)

    result = await gateway.write(_upsert)
    assert result["created_ids"] == [1]
    assert result["canvas_version"] == 1

    def _read(db):
        outcome = GetCanvasElementsTool().apply(db, GetCanvasInput(kind="objects"), tool_ctx)
        assert not outcome.value.is_error, outcome.value.text
        return json.loads(outcome.value.text)

    data = await gateway.read(_read)
    assert data["counts"]["objects"] == 1
    assert data["canvas_version"] == 1
    assert data["items"][0]["name"] == "order"

    def _stale(db):
        outcome = upsert.apply(
            db,
            UpsertElementsInput(
                kind="objects",
                elements=[{"name": "customer"}],
                expected_canvas_version=99,
            ),
            tool_ctx,
        )
        return outcome.value

    stale = await gateway.write(_stale)
    assert stale.is_error
    assert "exploration_canvas_conflict" in stale.text

    def _raise(db):
        outcome = RaiseQuestionsTool().apply(
            db,
            RaiseQuestionsInput(
                questions=[
                    {
                        "question": "签收时间从哪来？",
                        "kind": "blocking",
                        "target": {"kind": "objects", "name": "order"},
                        "options": ["物流回传", "客户确认"],
                    }
                ]
            ),
            tool_ctx,
        )
        assert not outcome.value.is_error, outcome.value.text
        return json.loads(outcome.value.text)

    questions = await gateway.write(_raise)
    assert questions[0]["status"] == "open"
    assert questions[0]["kind"] == "blocking"

    resolved = await gateway.write(
        exploration_scripts.resolve_question,
        workspace_id,
        user_id,
        ontology_id,
        session_id,
        questions[0]["id"],
        "物流签收回传时间",
    )
    assert resolved.status == "resolved"

    current = await gateway.read(
        exploration_scripts.session_detail,
        workspace_id,
        user_id,
        ontology_id,
        session_id,
    )
    assert current.counts["objects"] == 1
    assert current.blocking_open == 0
    assert current.questions[0].status == "resolved"


async def test_release_version_cannot_bind(env):
    gateway, (user_id, workspace_id) = env
    ontology_id, _draft_id, release_id = await gateway.write(_seed, workspace_id, user_id)
    with pytest.raises(AgentException) as exc:
        await gateway.write(
            exploration_scripts.create_session,
            workspace_id,
            user_id,
            ontology_id,
            release_id,
            None,
        )
    assert exc.value.code == "exploration_target_not_editable"


async def test_question_dedupes_and_reopens(env):
    gateway, (user_id, workspace_id) = env
    ontology_id, draft_id, _release_id = await gateway.write(_seed, workspace_id, user_id)
    detail = await gateway.write(
        exploration_scripts.create_session,
        workspace_id,
        user_id,
        ontology_id,
        draft_id,
        None,
    )
    tool_ctx = ToolContext(
        session_id=detail.session_id, user_id=user_id, workspace_id=workspace_id
    )

    def _raise(db):
        outcome = RaiseQuestionsTool().apply(
            db,
            RaiseQuestionsInput(
                questions=[
                    {"question": "仓储员是不是主体？", "kind": "blocking"},
                    {"question": "  仓储员是不是主体？ ", "kind": "blocking"},
                ]
            ),
            tool_ctx,
        )
        assert not outcome.value.is_error, outcome.value.text
        return json.loads(outcome.value.text)

    questions = await gateway.write(_raise)
    assert len({item["id"] for item in questions}) == 1

    await gateway.write(
        exploration_scripts.resolve_question,
        workspace_id,
        user_id,
        ontology_id,
        detail.session_id,
        questions[0]["id"],
        "是，仓储员也是主体",
    )
    reopened = await gateway.write(_raise)
    assert reopened[0]["status"] == "open"
