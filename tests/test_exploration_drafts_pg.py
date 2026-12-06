"""草稿生成与应用的 PostgreSQL 集成测试（E3）。"""

from __future__ import annotations

import asyncio
import json
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

import database.engine  # noqa: F401
from core.errors import AgentException
from ontology import service as ontology_scripts
from ontology.exploration import canvas as canvas_ops
from ontology.exploration import service as exploration_scripts
from harness.domain.tool import ToolContext
from ontology.exploration.tools import ApplyDraftInput, ApplyDraftTool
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
    except Exception as exc:  # noqa: BLE001
        await engine.dispose()
        pytest.skip(f"PostgreSQL 不可达: {type(exc).__name__}")
    transaction = await conn.begin()
    shared = _Shared(conn)
    suffix = uuid.uuid4().hex[:12]
    async with shared.session() as db:
        user = UserRecord(
            email=f"e3-{suffix}@test.local",
            username=f"e3-{suffix}",
            password="x",
        )
        workspace = WorkspaceRecord(
            name=f"e3-{suffix}",
            slug=f"e3-{suffix}",
            display_name="草稿生成测试",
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
        DraftCreateRequest(version_label="草稿生成测试"),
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
                        "type_hint": "enum",
                        "enum": ["created", "paid"],
                    },
                ],
                "relations": [
                    {
                        "target": "customer",
                        "name": "belongs_to_customer",
                        "cardinality": "many-to-one",
                    }
                ],
            },
            {
                "name": "customer",
                "display_name": "客户",
                "key_attribute": "customer_id",
                "attributes": [
                    {"name": "customer_id", "type_hint": "string", "required": True},
                ],
            },
        ],
    )
    canvas = canvas_ops.merge_elements(
        canvas,
        "actors",
        [{"name": "clerk", "display_name": "销售员", "kind": "role"}],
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
                "trigger": "收到付款确认",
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
                "name": "fulfillment",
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


async def _prepare_with_doc(gateway, workspace_id, user_id):
    """建会话 → 写完整画布 → 生成文档 → 返回 (detail, doc)。"""
    detail = await _session(gateway, workspace_id, user_id)

    def _setup(db):
        context = exploration_scripts._latest_context(db, detail.session_id)
        assert context is not None
        exploration_scripts.save_canvas(db, context, _complete_canvas())
        doc = exploration_scripts.generate_document(db, context, user_id)
        return doc

    doc = await gateway.write(_setup)
    return detail, doc


async def test_generate_draft_produces_pending_record(env):
    gateway, (user_id, workspace_id) = env
    detail, doc = await _prepare_with_doc(gateway, workspace_id, user_id)

    def _gen(db):
        context = exploration_scripts._latest_context(db, detail.session_id)
        assert context is not None
        return exploration_scripts.generate_draft(db, context, user_id, doc.id)

    draft = await gateway.write(_gen)
    assert draft.status == "pending"
    assert draft.version == 1
    assert draft.created_count > 0
    assert draft.stale is False
    assert len(draft.created_items) > 0


async def test_generate_draft_blocked_without_document(env):
    gateway, (user_id, workspace_id) = env
    detail = await _session(gateway, workspace_id, user_id)

    def _gen(db):
        context = exploration_scripts._latest_context(db, detail.session_id)
        assert context is not None
        exploration_scripts.save_canvas(db, context, _complete_canvas())
        return exploration_scripts.generate_draft(db, context, user_id)

    with pytest.raises(AgentException) as exc:
        await gateway.write(_gen)
    assert exc.value.code == "exploration_document_not_found"


async def test_generate_draft_blocked_by_gates(env):
    gateway, (user_id, workspace_id) = env
    detail = await _session(gateway, workspace_id, user_id)

    def _gen(db):
        context = exploration_scripts._latest_context(db, detail.session_id)
        assert context is not None
        return exploration_scripts.generate_draft(db, context, user_id)

    with pytest.raises(AgentException) as exc:
        await gateway.write(_gen)
    assert exc.value.code in {
        "exploration_document_not_found",
        "exploration_gates_blocked",
    }


async def test_second_draft_supersedes_previous_pending(env):
    gateway, (user_id, workspace_id) = env
    detail, doc = await _prepare_with_doc(gateway, workspace_id, user_id)

    def _gen(db):
        context = exploration_scripts._latest_context(db, detail.session_id)
        assert context is not None
        exploration_scripts.generate_draft(db, context, user_id, doc.id)
        return exploration_scripts.generate_draft(db, context, user_id, doc.id)

    second = await gateway.write(_gen)
    assert second.version == 2

    drafts = await gateway.read(
        exploration_scripts.session_drafts,
        workspace_id,
        user_id,
        detail.ontology_id,
        detail.session_id,
    )
    by_version = {d.version: d for d in drafts}
    assert by_version[1].status == "discarded"
    assert by_version[2].status == "pending"


async def test_apply_draft_writes_to_version_and_marks_applied(env):
    gateway, (user_id, workspace_id) = env
    detail, doc = await _prepare_with_doc(gateway, workspace_id, user_id)

    def _gen(db):
        context = exploration_scripts._latest_context(db, detail.session_id)
        assert context is not None
        return exploration_scripts.generate_draft(db, context, user_id, doc.id)

    draft = await gateway.write(_gen)

    applied = await gateway.write(
        exploration_scripts.apply_session_draft,
        workspace_id,
        user_id,
        detail.ontology_id,
        detail.session_id,
        draft.id,
    )
    assert applied.status == "applied"
    assert applied.target_version_id is not None

    version_id = applied.target_version_id
    from ontology.models import OntologyVersionRecord
    from sqlalchemy import select as _select

    def _check(db):
        from sqlalchemy.orm import Session as SyncSession
        version = db.get(OntologyVersionRecord, version_id)
        assert version is not None
        snapshot = dict(version.snapshot or {})
        names = {item["name"] for item in snapshot.get("object_types", [])}
        assert "order" in names
        assert "customer" in names
        return names

    names = await gateway.read(_check)
    assert "order" in names


async def test_apply_draft_tool_requires_confirmation_and_applies(env):
    gateway, (user_id, workspace_id) = env
    detail, doc = await _prepare_with_doc(gateway, workspace_id, user_id)

    def _gen(db):
        context = exploration_scripts._latest_context(db, detail.session_id)
        assert context is not None
        return exploration_scripts.generate_draft(db, context, user_id, doc.id).id

    draft_id = await gateway.write(_gen)
    tool_ctx = ToolContext(
        session_id=detail.session_id,
        user_id=user_id,
        workspace_id=workspace_id,
    )

    def _without_confirmation(db):
        outcome = ApplyDraftTool().apply(
            db,
            ApplyDraftInput(draft_id=draft_id),
            tool_ctx,
        )
        assert outcome.value.is_error
        return outcome.value

    rejected = await gateway.write(_without_confirmation)
    assert "confirm=true" in rejected.text

    def _still_pending(db):
        context = exploration_scripts._latest_context(db, detail.session_id)
        assert context is not None
        return exploration_scripts.draft_detail(db, context, draft_id).status

    assert await gateway.read(_still_pending) == "pending"

    def _apply(db):
        outcome = ApplyDraftTool().apply(
            db,
            ApplyDraftInput(draft_id=draft_id, confirm=True),
            tool_ctx,
        )
        assert not outcome.value.is_error, outcome.value.text
        return json.loads(outcome.value.text)

    applied = await gateway.write(_apply)
    assert applied["status"] == "applied"
    assert applied["draft_id"] == draft_id
    assert applied["target_version_id"] is not None


@pytest.mark.parametrize("legacy_rules", ["missing", "null"])
async def test_workspace_supplies_legacy_action_rules_without_changing_snapshot(env, legacy_rules):
    from ontology import workspace as workspace_scripts
    from ontology.models import OntologyVersionRecord

    gateway, (user_id, workspace_id) = env
    detail, _ = await _prepare_with_doc(gateway, workspace_id, user_id)

    def _legacy_snapshot(db):
        version = db.get(OntologyVersionRecord, detail.context.target_id)
        action = {
            "id": str(uuid.uuid4()),
            "name": "legacy_action",
            "parameters": [],
        }
        if legacy_rules == "null":
            action["rules"] = None
        configured = {
            "id": str(uuid.uuid4()),
            "name": "configured_action",
            "rules": [{"id": "rule-1", "enabled": False}],
        }
        version.snapshot = {"actions": [action, configured]}
        db.flush()
        return dict(version.snapshot), version.revision, version.snapshot_hash

    before = await gateway.write(_legacy_snapshot)
    workspace = await gateway.read(
        workspace_scripts.read_version_workspace,
        workspace_id,
        detail.ontology_id,
        detail.context.target_id,
    )
    assert workspace.actions[0]["rules"] == []
    assert workspace.actions[1]["rules"] == [{"id": "rule-1", "enabled": False}]

    def _stored_snapshot(db):
        version = db.get(OntologyVersionRecord, detail.context.target_id)
        return dict(version.snapshot), version.revision, version.snapshot_hash

    assert await gateway.read(_stored_snapshot) == before


async def test_apply_twice_is_blocked(env):
    gateway, (user_id, workspace_id) = env
    detail, doc = await _prepare_with_doc(gateway, workspace_id, user_id)

    def _gen_and_apply(db):
        context = exploration_scripts._latest_context(db, detail.session_id)
        assert context is not None
        draft = exploration_scripts.generate_draft(db, context, user_id, doc.id)
        return exploration_scripts.apply_draft(
            db, context, user_id, workspace_id, draft.id
        )

    first = await gateway.write(_gen_and_apply)
    assert first.status == "applied"

    with pytest.raises(AgentException) as exc:
        await gateway.write(
            exploration_scripts.apply_session_draft,
            workspace_id,
            user_id,
            detail.ontology_id,
            detail.session_id,
            first.id,
        )
    assert exc.value.code == "exploration_draft_not_pending"


async def test_stale_draft_is_rejected_on_apply(env):
    gateway, (user_id, workspace_id) = env
    detail, doc = await _prepare_with_doc(gateway, workspace_id, user_id)

    def _gen(db):
        context = exploration_scripts._latest_context(db, detail.session_id)
        assert context is not None
        return exploration_scripts.generate_draft(db, context, user_id, doc.id)

    draft = await gateway.write(_gen)

    def _change_canvas(db):
        context = exploration_scripts._latest_context(db, detail.session_id)
        assert context is not None
        state = exploration_scripts._state(context)
        changed = canvas_ops.merge_elements(
            state.canvas,
            "objects",
            [{"name": "order", "description": "更新后的描述"}],
        )
        exploration_scripts.save_canvas(db, context, changed)

    await gateway.write(_change_canvas)

    with pytest.raises(AgentException) as exc:
        await gateway.write(
            exploration_scripts.apply_session_draft,
            workspace_id,
            user_id,
            detail.ontology_id,
            detail.session_id,
            draft.id,
        )
    assert exc.value.code == "exploration_draft_stale"
