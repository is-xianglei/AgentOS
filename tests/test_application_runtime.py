"""应用运行定义、正式投影和动作审批的回归测试。"""

import json
from copy import deepcopy
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from api.deps import get_current_active_user, get_current_workspace_id, get_db
from application.api import router
from application.context import create_development_session
from application.definition import (
    ApplicationDefinition,
    ObjectDefinition,
    OntologyDefinition,
    UICommandDefinition,
    compatible_definition,
    validate_definition,
)
from application.models import (
    ApplicationArtifactRecord,
    ApplicationBuildRecord,
    ApplicationRecord,
    ApplicationRuntimeRecord,
    ApplicationTemplateReleaseRecord,
    ApplicationVersionRecord,
)
from application.repository import ApplicationRepository
from application.runtime_context import create_runtime_session
from application.runtime_service import ApplicationRuntimeService
from authorization.service import AuthorizationService
from core.error_handlers import agent_error_handler
from core.errors import AgentException
from core.storage_names import application_preview_key
from harness.adapters.tools.builtin_provider import builtin_tool_set
from harness.domain.tool import ToolContext
from ontology.models import OntologyDomainRecord, OntologyRecord, OntologyVersionRecord
from ontology.service import OntologyService
from ontology_runtime.governance import GovernanceService
from ontology_runtime.models import OntologyLinkInstanceRecord, OntologyObjectInstanceRecord
from ontology_runtime.queries import AggregateQuery, ObjectQuery, RelatedQuery
from ontology_runtime.service import OntologyRuntimeService
from session.service import SessionService
from user.models import UserRecord
from workspace.models import WorkspaceMemberRecord, WorkspaceRecord


def test_definition_rejects_undeclared_fields_and_duplicate_commands() -> None:
    with pytest.raises(ValidationError):
        ObjectDefinition(object_type_id=uuid4(), fields=["amount"], sort_fields=["secret"])
    with pytest.raises(ValidationError):
        UICommandDefinition(name="order", description="查看", input_schema={"type": "array"})
    command = UICommandDefinition(name="order", description="查看", input_schema={"type": "object"})
    with pytest.raises(ValidationError):
        ApplicationDefinition(ui_commands=[command, command])


def _snapshot() -> dict[str, Any]:
    orders = {
        "id": str(uuid4()),
        "name": "订单",
        "properties": [
            {"name": "amount", "type": "decimal"},
            {"name": "status", "type": "string"},
            {"name": "risk", "type": "string", "source": "computed"},
        ],
    }
    items = {"id": str(uuid4()), "name": "明细", "properties": [{"name": "sku", "type": "string"}]}
    link = {
        "id": str(uuid4()),
        "source_object_type_id": orders["id"],
        "target_object_type_id": items["id"],
    }
    action = {
        "id": str(uuid4()),
        "object_type_id": orders["id"],
        "name": "标记跟进",
        "parameters": [{"name": "status", "type": "string", "required": True}],
        "requires_approval": True,
        "rules": [
            {
                "config": {
                    "type": "update_property",
                    "value_source": "parameter",
                    "value": "status",
                    "target_property": "status",
                }
            }
        ],
    }
    return {"object_types": [orders, items], "link_types": [link], "actions": [action]}


def _declaration(identity: UUID, snapshot: dict[str, Any]) -> OntologyDefinition:
    first, second = snapshot["object_types"]
    scope = {
        "ontology_id": identity,
        "objects": [
            {
                "object_type_id": first["id"],
                "fields": ["status", "amount", "risk"],
                "filter_fields": ["risk"],
                "sort_fields": ["amount"],
                "max_page_size": 2,
            },
            {"object_type_id": second["id"], "fields": ["sku"]},
        ],
        "links": [{"link_type_id": snapshot["link_types"][0]["id"], "directions": ["outgoing"]}],
        "actions": [{"action_id": snapshot["actions"][0]["id"]}],
    }
    return OntologyDefinition.model_validate(scope)


def test_only_changed_dependencies_are_disabled() -> None:
    fixed = _snapshot()
    scope = _declaration(uuid4(), fixed)
    active = deepcopy(fixed)
    active["object_types"][0]["properties"].append({"name": "other", "type": "string"})
    assert compatible_definition(scope, fixed, active) == (scope, [])
    active["object_types"][0]["properties"][0]["type"] = "string"
    active["actions"][0]["rules"][0]["config"]["value_source"] = "constant"
    active["link_types"][0]["target_object_type_id"] = str(uuid4())
    result, issues = compatible_definition(scope, fixed, active)
    assert len(issues) == 3
    assert result.objects[0].fields == ["status", "risk"]
    assert result.objects[0].sort_fields == []
    assert not result.actions and not result.links
    changed_target = deepcopy(fixed)
    changed_target["object_types"][0]["properties"][1]["type"] = "number"
    affected, _ = compatible_definition(scope, fixed, changed_target)
    assert not affected.actions


@pytest.fixture
async def orders(
    postgres: AsyncSession,
) -> tuple[UserRecord, OntologyRecord, OntologyVersionRecord, ApplicationDefinition]:
    db = postgres
    suffix = uuid4().hex
    user = UserRecord(username=suffix, email=f"{suffix}@example.test", password="fixture")
    workspace = WorkspaceRecord(name=suffix, slug=suffix, display_name="运行时测试")
    db.add_all([workspace, user])
    await db.flush()
    domain = OntologyDomainRecord(workspace_id=workspace.id, name="零售")
    member = WorkspaceMemberRecord(
        workspace_id=workspace.id, user_id=user.id, joined_at=datetime.now(UTC)
    )
    db.add_all([domain, member])
    await db.flush()
    await AuthorizationService(db).initialize_admin(workspace.id, member.id, user.id)
    ontology = OntologyRecord(workspace_id=workspace.id, domain_id=domain.id, name="订单")
    db.add(ontology)
    await db.flush()
    snapshot = _snapshot()
    release = OntologyVersionRecord(
        ontology_id=ontology.id,
        version_number="v1",
        node_kind="release",
        lifecycle_status="released",
        snapshot=snapshot,
        snapshot_hash="0" * 64,
    )
    db.add(release)
    await db.flush()
    ontology.status = "published"
    ontology.current_release_id = release.id
    types = snapshot["object_types"]
    records = []
    for index, value in enumerate([2, 110, 33]):
        item = OntologyObjectInstanceRecord(
            ontology_id=ontology.id,
            release_id=release.id,
            object_type_id=types[0]["id"],
            instance_key=f"order{index}",
            primary_key_value=str(index),
            properties={"amount": value, "status": "new", "private": "隐藏"},
            computed={"risk": "high" if index < 2 else "low"},
            source="manual",
        )
        records.append(item)
    detail = OntologyObjectInstanceRecord(
        ontology_id=ontology.id,
        release_id=release.id,
        object_type_id=types[1]["id"],
        instance_key="item0",
        primary_key_value="0",
        properties={"sku": "SKU-1", "private": "隐藏"},
        source="manual",
    )
    db.add_all([*records, detail])
    await db.flush()
    link = OntologyLinkInstanceRecord(
        ontology_id=ontology.id,
        release_id=release.id,
        link_type_id=snapshot["link_types"][0]["id"],
        source_instance_id=records[0].id,
        target_instance_id=detail.id,
        link_key="link0",
        source="manual",
    )
    db.add(link)
    await db.flush()
    definition = ApplicationDefinition(ontologies=[_declaration(ontology.id, snapshot)])
    return user, ontology, release, definition


@pytest.mark.anyio
async def test_projection_scope_and_aggregate(
    postgres: AsyncSession,
    orders: tuple[UserRecord, OntologyRecord, OntologyVersionRecord, ApplicationDefinition],
) -> None:
    _, ontology, release, definition = orders
    workspace_id = ontology.workspace_id
    await validate_definition(
        postgres, workspace_id, [release.id], definition, require_compatible=True
    )
    with pytest.raises(AgentException):
        await validate_definition(postgres, workspace_id, [release.id, release.id], definition)
    with pytest.raises(AgentException):
        await validate_definition(postgres, uuid4(), [release.id], definition)

    contracts = await OntologyService(postgres).release_contracts(workspace_id, [release.id])
    contract = contracts[release.id]
    service = OntologyRuntimeService(postgres)
    owner = definition.ontologies[0]
    first, second = owner.objects
    order_id = str(first.object_type_id)
    sort = [{"field": "amount", "direction": "desc"}]
    query = ObjectQuery(sort=sort, page_size=2)
    result = await service.query_objects(contract, order_id, ["amount"], query)
    assert result["total"] == 3
    assert result["items"] == [
        {"id": "order1", "fields": {"amount": 110}},
        {"id": "order2", "fields": {"amount": 33}},
    ]
    metrics = [{"operation": "count"}, {"operation": "sum", "field": "amount"}]
    aggregate = AggregateQuery(filters={"risk": ["high"]}, metrics=metrics)
    summary = await service.query_objects(contract, order_id, ["amount"], aggregate)
    assert [item["value"] for item in summary["metrics"]] == [2, 112]
    related = RelatedQuery(instance_id="order0", direction="outgoing")
    linked = await service.query_objects(
        contract,
        str(second.object_type_id),
        ["sku"],
        related,
        link_type_id=str(owner.links[0].link_type_id),
    )
    assert linked["items"] == [{"id": "item0", "fields": {"sku": "SKU-1"}}]
    with pytest.raises(AgentException):
        await service.query_objects(contract, order_id, first.fields, query, instance_id="item0")


@pytest.mark.anyio
async def test_preview_runtime_and_approval(
    postgres: AsyncSession,
    orders: tuple[UserRecord, OntologyRecord, OntologyVersionRecord, ApplicationDefinition],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = postgres
    user, ontology, release, definition = orders
    workspace_id = ontology.workspace_id
    now = datetime.now(UTC)
    application = ApplicationRecord(
        workspace_id=workspace_id, developer_user_id=user.id, name="风险监测"
    )
    source = ApplicationArtifactRecord(
        kind="source", content_hash=uuid4().hex * 2, size_bytes=1, storage_key="source"
    )
    frontend_hash = uuid4().hex * 2
    output = ApplicationArtifactRecord(
        kind="frontend",
        content_hash=frontend_hash,
        size_bytes=1,
        storage_key=application_preview_key(frontend_hash),
        entrypoint="index.html",
    )
    db.add_all([application, source, output])
    await db.flush()
    template = ApplicationTemplateReleaseRecord(
        template_name=uuid4().hex,
        version_number="1.0.0",
        sandbox_template_id="template",
        image_digest="test",
        source_artifact_id=source.id,
        runtime_sdk_version="1.0.0",
        toolchain={},
        protected_files=["src/main.tsx"],
        published_at=now,
    )
    db.add(template)
    await db.flush()
    version = ApplicationVersionRecord(
        application_id=application.id,
        template_release_id=template.id,
        source_artifact_id=source.id,
        definition=ApplicationDefinition().model_dump(),
        edit_sequence=2,
    )
    await ApplicationRepository(db).save_version(version, [release.id])
    build = ApplicationBuildRecord(
        application_id=application.id,
        application_version_id=version.id,
        edit_sequence=1,
        template_release_id=template.id,
        definition_snapshot=definition.model_dump(mode="json"),
        ontology_release_ids=[str(release.id)],
        input_hash=uuid4().hex * 2,
        toolchain={},
        status="succeeded",
        source_artifact_id=source.id,
        output_artifact_id=output.id,
        started_at=now,
        finished_at=now,
    )
    db.add(build)
    await db.flush()
    state = ApplicationRuntimeRecord(
        application_version_id=version.id,
        latest_build_id=build.id,
        active_build_id=build.id,
        status="ready",
    )
    db.add(state)
    await db.flush()
    service = ApplicationRuntimeService(db)
    development = await create_development_session(
        db, user.id, workspace_id, application.id, version.id
    )
    preview = await service.resolve(workspace_id, user.id, development.id, build_id=build.id)
    assert preview.edit_sequence == 1 and preview.definition == definition
    assert preview.capabilities.ontologies[0].actions == []
    with pytest.raises(AgentException):
        await service.resolve(workspace_id, user.id, development.id, build_id=uuid4())
    with pytest.raises(AgentException):
        await service.resolve(
            workspace_id, user.id, development.id, build_id=build.id, for_write=True
        )

    version.version_type = "release"
    version.definition = build.definition_snapshot
    version.edit_sequence = build.edit_sequence
    version.build_id = build.id
    version.published_at = now
    version.published_by_user_id = user.id
    version.version_number = "1.0.0"
    application.current_version_id = version.id
    await db.flush()
    api = FastAPI()
    api.add_exception_handler(AgentException, agent_error_handler)
    api.include_router(router, prefix="/api/applications")
    api.dependency_overrides[get_db] = lambda: db
    api.dependency_overrides[get_current_active_user] = lambda: user
    api.dependency_overrides[get_current_workspace_id] = lambda: workspace_id
    route = f"/api/applications/{application.id}"
    async with AsyncClient(transport=ASGITransport(app=api), base_url="http://test") as client:
        session = await client.post(f"{route}/runtime-sessions")
        assert session.status_code == 201
        session_id = UUID(session.json()["data"]["id"])
        start = f"{route}/runtime/{session_id}"
        page_id = uuid4()
        bootstrap = await client.get(f"{start}/bootstrap?page_instance_id={page_id}")
        assert bootstrap.status_code == 200
        identity = bootstrap.json()["data"]["identity"]
        assert identity["page_instance_id"] == str(page_id)
        assert identity["build_id"] == str(build.id)
        scope = definition.ontologies[0]
        first_type = scope.objects[0].object_type_id
        prefix = f"{start}/ontologies/{ontology.id}/objects/{first_type}"
        page = await client.post(f"{prefix}/list", json={"filters": {"risk": ["high"]}})
        assert page.status_code == 200
        assert page.json()["data"]["total"] == 2
        unauthorized = await client.post(f"{prefix}/list", json={"fields": ["private"]})
        assert unauthorized.status_code == 403

    selected = {
        "ontology_id": str(ontology.id), "object_type_id": str(first_type), "instance_id": "order0",
    }
    snapshot = {
        "application_version_id": str(version.id),
        "build_id": str(build.id),
        "page_instance_id": str(page_id),
        "state_version": 1,
        "route": "/orders",
        "selected": [selected],
    }
    sessions = SessionService(db)
    message = (session_id, "打开选中的订单并标记跟进", user.id, workspace_id)
    wrong = {**snapshot, "selected": [{**selected, "object_type_id": str(uuid4())}]}
    with pytest.raises(AgentException) as denied:
        await sessions.admit_message(*message, application_context=wrong)
    assert denied.value.status_code == 403
    admitted = await sessions.admit_message(*message, application_context=snapshot)
    ctx = ToolContext(
        profile="lead", db=db, user_id=user.id, workspace_id=workspace_id,
        session_id=session_id, turn_id=admitted.turn_id,
    )
    tools = builtin_tool_set()
    context = await tools.get("application_runtime_get_page_context").execute({}, ctx)
    current = json.loads(context.text)
    assert current["application_context"]["selected"] == [selected]
    assert current["capabilities"]["ontologies"][0]["actions"][0]["name"] == "标记跟进"
    query = {
        "source_input_id": current["source_input_id"],
        "ontology_id": str(ontology.id),
        "method": "objects.detail",
        "element_id": str(first_type),
        "instance_id": "order0",
    }
    queried = await tools.get("application_runtime_read").execute(query, ctx)
    assert json.loads(queried.text)["fields"]["status"] == "new"

    access = await service.resolve(workspace_id, user.id, session_id, for_write=True)
    scope = access.capabilities.ontologies[0]
    assert access.build_id == build.id and access.mode == "production"
    type_id = str(scope.objects[0].object_type_id)
    records = await service.read(access, ontology.id, "objects.list", type_id, {})
    assert records["page_size"] == 2
    assert "private" not in records["items"][0]["fields"]
    for invalid in (
        {"fields": ["private"]},
        {"page_size": 3},
        {"filters": {"amount": [2]}},
        {"sort": [{"field": "risk"}]},
    ):
        with pytest.raises(AgentException):
            await service.read(access, ontology.id, "objects.list", type_id, invalid)
    with pytest.raises(AgentException):
        await service.read(access, uuid4(), "objects.list", type_id, {})
    action_id = str(scope.actions[0].action_id)
    payload = {
        "target_instance_id": "order0",
        "parameters": {"status": "follow"},
        "client_request_id": uuid4(),
    }
    outcome = await service.run_action(access, ontology.id, action_id, payload)
    log_id = outcome.log["id"]
    assert outcome.log["status"] == "pending"
    replay = await service.run_action(access, ontology.id, action_id, payload)
    assert replay.log["id"] == log_id
    monkeypatch.setattr("application.runtime_actions.invalidate", AsyncMock())
    request = {**payload, "ontology_id": str(ontology.id), "action_id": action_id}
    repeated = await tools.get("application_runtime_run_action").execute(request, ctx)
    pending_result = json.loads(repeated.text)
    assert pending_result["log_id"] == str(log_id)
    assert pending_result["status"] == "pending"
    with pytest.raises(AgentException) as conflict:
        await service.run_action(
            access, ontology.id, action_id, {**payload, "target_instance_id": "order1"}
        )
    assert conflict.value.status_code == 409
    another = await create_runtime_session(db, user.id, workspace_id, application.id)
    other = await service.resolve(workspace_id, user.id, another.id)
    with pytest.raises(AgentException):
        await service.action_status(other, ontology.id, action_id, log_id)

    governance = GovernanceService(db)
    await governance.decide(
        workspace_id, ontology.id, log_id, "approved", None, release.id, user.id
    )
    status = await service.action_status(access, ontology.id, action_id, log_id)
    assert status == {"log_id": log_id, "status": "success"}
    detail = await service.read(access, ontology.id, "objects.detail", type_id, {}, "order0")
    assert detail["fields"]["status"] == "follow"
    malformed = {**payload, "client_request_id": uuid4(), "parameters": {"status": False}}
    failed = await service.run_action(access, ontology.id, action_id, malformed)
    assert failed.log["status"] == "failed"
    replay = await service.run_action(access, ontology.id, action_id, malformed)
    assert replay.log["id"] == failed.log["id"]
    retry = {**payload, "client_request_id": uuid4()}
    approval = await service.run_action(access, ontology.id, action_id, retry)
    await governance.decide(
        workspace_id, ontology.id, approval.log["id"], "rejected", None, release.id, user.id
    )
    replay = await service.run_action(access, ontology.id, action_id, retry)
    assert replay.log["status"] == "rejected" and replay.log["id"] == approval.log["id"]

    # 原会话继续读，写入和审批均检查最新线上指针。
    pending = await service.run_action(
        access, ontology.id, action_id, {**payload, "client_request_id": uuid4()}
    )
    application.current_version_id = None
    await db.flush()
    historic = await service.resolve(workspace_id, user.id, session_id)
    assert not historic.capabilities.ontologies[0].actions
    with pytest.raises(AgentException) as stale:
        await service.resolve(workspace_id, user.id, session_id, for_write=True)
    assert stale.value.error_code == "application_version_conflict"
    with pytest.raises(AgentException):
        await governance.decide(
            workspace_id, ontology.id, pending.log["id"], "approved", None, release.id, user.id
        )
