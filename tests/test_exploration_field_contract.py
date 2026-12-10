"""验证新建业务模型的字段契约及应用草稿的事务边界。"""

import json
from collections.abc import AsyncIterator
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from starlette.requests import Request

from core.config import settings
from core.errors import AgentException
from database.engine import connect_args
from harness.domain.tool import ToolContext
from ontology import snapshot
from ontology.api import business_model
from ontology.exploration import canvas, converter, gates, service
from ontology.exploration.api import get_exploration_canvas
from ontology.exploration.tools import (
    GetCanvasElementsTool,
    GetCanvasInput,
    UpsertElementsInput,
    UpsertElementsTool,
)
from ontology.schemas import DraftCreateRequest, OntologyCreateRequest, WorkspaceSaveRequest
from ontology.service import OntologyService, revision_of
from ontology.workspace import WorkspaceService
from user.models import UserRecord
from workspace.service import WorkspaceService as MembershipService


@pytest.fixture
def customer_model() -> dict[str, Any]:
    return {
        "objects": [{
            "name": "customer",
            "display_name": "客户",
            "key_attribute": "customer_id",
            "attributes": [
                {
                    "name": "customer_id",
                    "display_name": "客户编号",
                    "type_hint": "string",
                    "required": True,
                    "notes": "由系统生成并保持唯一",
                },
                {
                    "name": "status",
                    "display_name": "客户状态",
                    "type_hint": "enum",
                    "required": True,
                    "enum": ["active", "inactive"],
                },
                {"name": "created_on", "display_name": "创建日期", "type_hint": "date"},
            ],
        }],
        "actors": [{
            "name": "customer_admin",
            "display_name": "客户管理员",
            "kind": "person",
            "key_attribute": "employee_id",
            "attributes": [
                {"name": "employee_id", "display_name": "员工编号", "type_hint": "string"},
            ],
        }],
        "behaviors": [{
            "name": "create_customer",
            "display_name": "创建客户档案",
            "actor": "customer_admin",
            "object": "customer",
            "trigger": "管理员提交档案",
            "outcome": "创建有效客户",
            "to_state": "active",
            "inputs": [
                {
                    "name": "name",
                    "display_name": "客户名称",
                    "type_hint": "string",
                    "required": True,
                    "notes": "最多 200 个字符",
                },
            ],
        }],
        "events": [{
            "name": "customer_created",
            "display_name": "客户已创建",
            "source": "create_customer",
            "payload": ["customer_id"],
        }],
        "rules": [{
            "name": "validate_customer_name",
            "display_name": "客户名称校验",
            "kind": "validation",
            "applies_to": "create_customer",
            "statement": "客户名称长度为 1 至 200 个字符",
            "error_message": "客户名称长度超出范围",
        }],
        "processes": [{
            "name": "customer_onboarding",
            "display_name": "客户建档流程",
            "objects": ["customer"],
            "steps": [{
                "seq": 1,
                "name": "创建档案",
                "actor": "customer_admin",
                "behavior": "create_customer",
                "inputs": ["name"],
                "outputs": ["customer_id"],
            }],
        }],
        "scenarios": [{
            "name": "onboard_customer",
            "display_name": "新客户建档",
            "goal": "登记新客户档案",
            "actors": ["customer_admin"],
            "objects": ["customer"],
            "behaviors": ["create_customer"],
            "process_ref": "customer_onboarding",
            "expected_outcome": "能根据客户编号查询档案",
        }],
    }


@pytest.mark.parametrize("bad_name", ["客户编号", "customer-id", "9customer"])
def test_rejects_invalid_field_names(customer_model: dict[str, Any], bad_name: str) -> None:
    customer_model["objects"][0]["attributes"][0]["name"] = bad_name
    with pytest.raises(AgentException) as failure:
        canvas.normalize_canvas(customer_model)
    assert failure.value.error_code == "exploration_canvas_invalid"
    assert failure.value.details["field"] == "attributes.0.name"


def test_rejects_duplicate_fields(customer_model: dict[str, Any]) -> None:
    fields = customer_model["objects"][0]["attributes"]
    fields.append(dict(fields[0], display_name="重复编号"))
    with pytest.raises(AgentException) as failure:
        canvas.normalize_canvas(customer_model)
    assert failure.value.details["field_name"] == "customer_id"


def test_quality_gate_blocks_missing_primary_key_and_invalid_enum(
    customer_model: dict[str, Any],
) -> None:
    customer_model["objects"][0]["key_attribute"] = "missing"
    customer_model["objects"][0]["attributes"][1]["enum"] = ["active", "active"]
    readiness = gates.evaluate_gates(customer_model, [])
    issues = {issue["code"] for gate in readiness["gates"] for issue in gate["blocking"]}
    assert not readiness["ready"]
    assert "exploration_object_key_not_attribute" in issues
    assert "exploration_field_invalid_enum" in issues


def test_fields_round_trip_between_canvas_and_snapshot(customer_model: dict[str, Any]) -> None:
    converted = converter.convert(customer_model)["snapshot"]
    projected = canvas.canvas_from_snapshot(converted)
    assert projected["objects"][0]["attributes"] == (
        canvas.normalize_canvas(customer_model)["objects"][0]["attributes"]
    )
    assert projected["behaviors"][0]["inputs"][0]["display_name"] == "客户名称"
    assert projected["behaviors"][0]["inputs"][0]["notes"] == "最多 200 个字符"


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
async def postgres(anyio_backend: str) -> AsyncIterator[AsyncSession]:
    if not settings.test_database_url:
        pytest.skip("未配置 AGENTOS_TEST_DATABASE_URL")
    test_url = make_url(settings.test_database_url)
    dev_url = make_url(settings.database_url)
    if test_url.get_backend_name() != "postgresql" or not test_url.database:
        pytest.fail("需要配置专用的 PostgreSQL 测试库")
    if test_url.database == dev_url.database:
        pytest.fail("测试库必须与开发库使用不同的数据库名")
    engine = create_async_engine(test_url, connect_args=connect_args(settings))
    try:
        async with engine.connect() as conn, conn.begin() as transaction:
            async with AsyncSession(bind=conn, expire_on_commit=False, autoflush=False) as db:
                yield db
            await transaction.rollback()
    finally:
        await engine.dispose()


async def build_customer_exploration(
    db: AsyncSession, model: dict[str, Any]
) -> tuple[ToolContext, int, int]:
    suffix = uuid4().hex
    user = UserRecord(email=f"{suffix}@example.test", username=suffix, password="unused")
    db.add(user)
    await db.flush()
    workspace = await MembershipService(db).create_personal_workspace(user.id, suffix, None)
    ontologies = OntologyService(db)
    payload = OntologyCreateRequest(name="客户档案", domain="客户管理", build_mode="assistant")
    ontology = await ontologies.create(workspace.id, user.id, payload)
    version = await ontologies.create_draft(
        workspace.id, ontology.id, ontology.current_release_id, user.id, DraftCreateRequest()
    )
    session = await service.create_session(db, workspace.id, user.id, ontology.id, version.id)
    ctx = ToolContext(session_id=session.session_id, db=db, user_id=user.id, workspace_id=workspace.id)
    revision = session.canvas["revision"]
    for kind, elements in model.items():
        args = UpsertElementsInput(kind=kind, elements=elements, expected_canvas_version=revision)
        written = json.loads(await UpsertElementsTool().run(args, ctx))
        revision = written["canvas_version"]
    return ctx, ontology.id, version.id


@pytest.mark.anyio
async def test_customer_fields_survive_application(
    postgres: AsyncSession, customer_model: dict[str, Any]
) -> None:
    db = postgres
    ctx, ontology_id, version_id = await build_customer_exploration(db, customer_model)
    coordinates = (db, ctx.workspace_id, ctx.user_id, ontology_id, ctx.session_id)
    args = GetCanvasInput(kind="objects", nested_field="attributes")
    fields = json.loads(await GetCanvasElementsTool().run(args, ctx))["items"]
    assert fields[0]["display_name"] == "客户编号"
    assert fields[1]["enum"] == ["active", "inactive"]
    request = Request({"type": "http", "headers": []})
    user = await db.get(UserRecord, ctx.user_id)
    live = await get_exploration_canvas(
        ontology_id, ctx.session_id, request, user, ctx.workspace_id, db=db
    )
    assert live["data"].readiness.ready
    assert set(live["data"].counts) == set(customer_model)
    assert live["data"].canvas["objects"][0]["attributes"][0]["display_name"] == "客户编号"

    document = await service.generate_session_document(*coordinates)
    assert "| 客户编号 | customer_id | string | 是 |" in document.markdown
    assert "| 客户状态 | status | enum | 是 | active、inactive |" in document.markdown
    assert "| 客户名称 | name | string | 是 | — | 最多 200 个字符 |" in document.markdown
    draft = await service.generate_session_draft(*coordinates)
    preview = await service.session_draft(*coordinates, draft.id)
    customer, admin = preview.snapshot["object_types"]
    assert customer["primary_key"] == "customer_id"
    status = customer["properties"][1]
    assert status["name"] == "status"
    assert status["display_name"] == "客户状态"
    assert status["allowed_values"] == ["active", "inactive"]
    assert status["required"] is True
    assert customer["properties"][2]["type"] == "date"
    assert admin["properties"][0]["display_name"] == "员工编号"
    action = preview.snapshot["actions"][0]
    assert action["parameters"][0]["display_name"] == "客户名称"
    assert preview.snapshot["functions"][0]["target_action_id"] == action["id"]
    assert preview.snapshot["sentinels"][0]["trigger_source"] == "create_customer"

    with pytest.raises(AgentException) as failure:
        await service.apply_session_draft(*coordinates, draft.id, [action["id"]])
    assert failure.value.error_code == "validation_failed"
    assert failure.value.details["errors"][0]["field"] == "object_type_id"
    assert (await service.session_draft(*coordinates, draft.id)).status == "pending"

    applied = await service.apply_session_draft(*coordinates, draft.id)
    assert applied.status == "applied"
    assert applied.target_version_id == version_id
    db.expire_all()
    ontologies = OntologyService(db)
    ontology = await ontologies.get_ontology(ctx.workspace_id, ontology_id)
    saved = await ontologies.get_version(ontology, version_id)
    assert saved.snapshot["object_types"][0]["properties"] == customer["properties"]
    assert saved.semantic["structure_hash"] == saved.snapshot_hash
    response = await business_model(ontology_id, request, ctx.workspace_id, db=db)
    business_model_data = response["data"]
    assert business_model_data.session_id == ctx.session_id
    business_canvas = business_model_data.canvas
    assert set(business_canvas) - {"revision"} == set(customer_model)
    assert all(business_canvas[kind] for kind in customer_model)
    assert business_canvas["objects"][0]["attributes"][0]["display_name"] == "客户编号"


@pytest.mark.anyio
async def test_stale_and_conflicting_drafts_cannot_be_applied(
    postgres: AsyncSession, customer_model: dict[str, Any]
) -> None:
    db = postgres
    ctx, ontology_id, version_id = await build_customer_exploration(db, customer_model)
    coordinates = (db, ctx.workspace_id, ctx.user_id, ontology_id, ctx.session_id)
    await service.generate_session_document(*coordinates)
    draft = await service.generate_session_draft(*coordinates)
    patch = {"name": "customer", "attributes": [{"name": "status", "display_name": "档案状态"}]}
    await UpsertElementsTool().run(UpsertElementsInput(kind="objects", elements=[patch]), ctx)
    with pytest.raises(AgentException) as stale:
        await service.apply_session_draft(*coordinates, draft.id)
    assert stale.value.error_code == "exploration_draft_stale"

    ontologies = OntologyService(db)
    ontology = await ontologies.get_ontology(ctx.workspace_id, ontology_id)
    version = await ontologies.get_version(ontology, version_id)
    existing = dict(draft.snapshot["object_types"][0], id=str(uuid4()))
    existing_snapshot = snapshot.empty_snapshot()
    existing_snapshot["object_types"] = [existing]
    payload = WorkspaceSaveRequest(**existing_snapshot, base_revision=revision_of(version))
    await WorkspaceService(db).save(ctx.workspace_id, ontology_id, version_id, payload)
    assert "档案状态" in (await service.generate_session_document(*coordinates)).markdown
    replacement = await service.generate_session_draft(*coordinates)
    assert replacement.conflicts[0]["name"] == "customer"
    with pytest.raises(AgentException) as conflict:
        await service.apply_session_draft(*coordinates, replacement.id)
    assert conflict.value.error_code == "conflict"
    assert (await service.session_draft(*coordinates, replacement.id)).status == "pending"
    await db.refresh(version)
    assert version.semantic is None
    assert version.snapshot["object_types"][0]["properties"][1]["display_name"] == "客户状态"
