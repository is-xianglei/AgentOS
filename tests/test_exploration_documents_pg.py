"""需求文档版本的 PostgreSQL 集成测试：门禁拦截、版本递增、过期与强制留痕。"""

from __future__ import annotations

import asyncio
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

import database.engine  # noqa: F401  副作用注册全部映射与软删过滤
from core.errors import AgentException
from ontology import service as ontology_scripts
from ontology.exploration import canvas as canvas_ops
from ontology.exploration import service as exploration_scripts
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
            email=f"explore-doc-{suffix}@test.local",
            username=f"explore-doc-{suffix}",
            password="x",
        )
        workspace = WorkspaceRecord(
            name=f"explore-doc-{suffix}",
            slug=f"explore-doc-{suffix}",
            display_name="需求文档测试",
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
        DraftCreateRequest(version_label="需求文档"),
    )
    return item.id, draft.id


def _complete_canvas() -> dict[str, Any]:
    canvas = canvas_ops.empty_canvas()
    canvas = canvas_ops.merge_elements(
        canvas,
        "objects",
        [
            {
                "name": "order",
                "display_name": "订单",
                "description": "客户下单产生的履约单",
                "key_attribute": "order_no",
                "attributes": [
                    {"name": "order_no", "type_hint": "string", "required": True},
                    {"name": "amount", "type_hint": "decimal"},
                    {
                        "name": "status",
                        "type_hint": "string",
                        "enum": ["created", "paid", "shipped"],
                    },
                ],
                "relations": [
                    {
                        "target": "customer",
                        "name": "下单客户",
                        "cardinality": "many-to-one",
                    }
                ],
            },
            {
                "name": "customer",
                "display_name": "客户",
                "description": "下订单的个人或组织",
                "key_attribute": "customer_id",
                "attributes": [
                    {"name": "customer_id", "type_hint": "string", "required": True},
                    {"name": "name", "type_hint": "string"},
                ],
                "relations": [
                    {
                        "target": "order",
                        "name": "历史订单",
                        "cardinality": "one-to-many",
                    }
                ],
            },
        ],
    )
    canvas = canvas_ops.merge_elements(
        canvas,
        "actors",
        [
            {
                "name": "clerk",
                "display_name": "销售员",
                "kind": "role",
                "responsibilities": ["创建订单", "跟进付款"],
            }
        ],
    )
    canvas = canvas_ops.merge_elements(
        canvas,
        "behaviors",
        [
            {
                "name": "create_order",
                "display_name": "创建订单",
                "actor": "clerk",
                "object": "order",
                "trigger": "客户提交购买意向",
                "outcome": "生成待支付订单",
                "to_state": "created",
            },
            {
                "name": "pay_order",
                "display_name": "支付订单",
                "actor": "clerk",
                "object": "order",
                "trigger": "收到客户付款",
                "outcome": "订单变为已支付",
                "from_state": "created",
                "to_state": "paid",
            },
        ],
    )
    canvas = canvas_ops.merge_elements(
        canvas,
        "rules",
        [
            {
                "name": "amount_positive",
                "display_name": "金额必须为正",
                "kind": "validation",
                "applies_to": "order",
                "statement": "订单金额必须大于 0",
                "error_message": "订单金额必须大于 0",
            }
        ],
    )
    canvas = canvas_ops.merge_elements(
        canvas,
        "events",
        [
            {
                "name": "order_created",
                "display_name": "订单已创建",
                "source": "behavior",
                "payload": ["order_no", "amount"],
                "consequences": ["通知客户"],
            }
        ],
    )
    canvas = canvas_ops.merge_elements(
        canvas,
        "scenarios",
        [
            {
                "name": "pay_flow",
                "display_name": "完成订单支付",
                "goal": "客户完成订单支付并进入发货",
                "actors": ["clerk"],
                "objects": ["order"],
                "behaviors": ["create_order", "pay_order"],
                "steps": ["创建订单", "完成支付"],
                "expected_outcome": "订单状态变为已支付",
            }
        ],
    )
    canvas = canvas_ops.merge_elements(
        canvas,
        "processes",
        [
            {
                "name": "order_fulfillment",
                "display_name": "订单履约",
                "objects": ["order"],
                "steps": [
                    {
                        "seq": 1,
                        "name": "创建订单",
                        "actor": "clerk",
                        "behavior": "create_order",
                        "inputs": ["客户信息"],
                        "outputs": ["订单号"],
                    }
                ],
                "metrics": [
                    {
                        "name": "支付成功率",
                        "formula": "已支付订单数 / 总订单数",
                        "source_objects": ["order"],
                    }
                ],
            }
        ],
    )
    return canvas


async def _session(gateway, workspace_id: int, user_id: int):
    ontology_id, draft_id = await gateway.write(_seed, workspace_id, user_id)
    return await gateway.write(
        exploration_scripts.create_session,
        workspace_id,
        user_id,
        ontology_id,
        draft_id,
        None,
    )


async def test_complete_canvas_generates_document_and_readiness(env):
    gateway, (user_id, workspace_id) = env
    detail = await _session(gateway, workspace_id, user_id)
    assert detail.readiness.ready is False
    canvas = _complete_canvas()

    def _write(db):
        context = exploration_scripts._latest_context(db, detail.session_id)
        assert context is not None
        exploration_scripts.save_canvas(db, context, canvas)
        return exploration_scripts.generate_document(db, context, user_id)

    document = await gateway.write(_write)
    assert document.version == 1
    assert document.status == "current"
    assert document.forced is False
    assert document.stale is False
    assert "# 订单履约" in document.markdown
    assert "## 2. 对象模型" in document.markdown
    assert "## 9. 澄清记录" in document.markdown

    refreshed = await gateway.read(
        exploration_scripts.session_detail,
        workspace_id,
        user_id,
        detail.ontology_id,
        detail.session_id,
    )
    assert refreshed.readiness.ready is True
    assert refreshed.blocking_open == 0

    documents = await gateway.read(
        exploration_scripts.session_documents,
        workspace_id,
        user_id,
        detail.ontology_id,
        detail.session_id,
    )
    assert len(documents) == 1
    assert documents[0].stale is False


async def test_canvas_change_marks_document_stale_and_new_version_supersedes(env):
    gateway, (user_id, workspace_id) = env
    detail = await _session(gateway, workspace_id, user_id)

    def _first(db):
        context = exploration_scripts._latest_context(db, detail.session_id)
        assert context is not None
        exploration_scripts.save_canvas(db, context, _complete_canvas())
        return exploration_scripts.generate_document(db, context, user_id)

    first = await gateway.write(_first)

    def _update(db):
        context = exploration_scripts._latest_context(db, detail.session_id)
        assert context is not None
        state = exploration_scripts._state(context)
        changed = canvas_ops.merge_elements(
            state.canvas,
            "objects",
            [{"name": "order", "description": "更新后的订单描述"}],
        )
        exploration_scripts.save_canvas(db, context, changed)
        return exploration_scripts.list_documents(db, context)

    stale = await gateway.write(_update)
    assert stale[0].id == first.id
    assert stale[0].stale is True

    def _second(db):
        context = exploration_scripts._latest_context(db, detail.session_id)
        assert context is not None
        return exploration_scripts.generate_document(db, context, user_id)

    second = await gateway.write(_second)
    assert second.version == 2
    assert second.stale is False

    documents = await gateway.read(
        exploration_scripts.session_documents,
        workspace_id,
        user_id,
        detail.ontology_id,
        detail.session_id,
    )
    by_version = {item.version: item for item in documents}
    assert by_version[1].status == "superseded"
    assert by_version[2].status == "current"


async def test_blocked_generation_can_be_forced_with_trace(env):
    gateway, (user_id, workspace_id) = env
    detail = await _session(gateway, workspace_id, user_id)

    def _blocked(db):
        context = exploration_scripts._latest_context(db, detail.session_id)
        assert context is not None
        return exploration_scripts.generate_document(db, context, user_id)

    with pytest.raises(AgentException) as exc:
        await gateway.write(_blocked)
    assert exc.value.code == "exploration_gates_blocked"
    assert exc.value.details["blocking_count"] > 0

    def _forced(db):
        context = exploration_scripts._latest_context(db, detail.session_id)
        assert context is not None
        return exploration_scripts.generate_document(db, context, user_id, force=True)

    document = await gateway.write(_forced)
    assert document.forced is True
    assert len(document.failed_gates) > 0
    assert "## 10. 未通过的质量门" in document.markdown


async def test_open_blocking_question_blocks_until_resolved(env):
    gateway, (user_id, workspace_id) = env
    detail = await _session(gateway, workspace_id, user_id)

    def _prepare(db):
        context = exploration_scripts._latest_context(db, detail.session_id)
        assert context is not None
        exploration_scripts.save_canvas(db, context, _complete_canvas())
        return exploration_scripts.raise_questions(
            db,
            context,
            [{"question": "签收时间从哪来？", "kind": "blocking"}],
        )

    records = await gateway.write(_prepare)
    question_id = records[0].id

    def _blocked(db):
        context = exploration_scripts._latest_context(db, detail.session_id)
        assert context is not None
        return exploration_scripts.generate_document(db, context, user_id)

    with pytest.raises(AgentException) as exc:
        await gateway.write(_blocked)
    assert exc.value.code == "exploration_gates_blocked"
    assert exc.value.details["current_gate"] == "questions"

    await gateway.write(
        exploration_scripts.resolve_question,
        workspace_id,
        user_id,
        detail.ontology_id,
        detail.session_id,
        question_id,
        "以物流签收回传时间为准",
    )

    def _generate(db):
        context = exploration_scripts._latest_context(db, detail.session_id)
        assert context is not None
        return exploration_scripts.generate_document(db, context, user_id)

    document = await gateway.write(_generate)
    assert document.forced is False
