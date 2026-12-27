"""动作规则在试跑、发布、应用授权和审批执行时必须产生有效计划。"""

import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from application.definition import ActionDefinition, OntologyDefinition, compatible_definition
from harness.adapters.tools.builtin.ontology import ontology_contract
from ontology.gates import action_rule_issues
from ontology.impact import diff_snapshots, impact_hash
from ontology.sentinels import action_rule_error
from ontology.snapshot import normalize_snapshot
from ontology.trial import TrialOutcome, TrialService, TrialTicket, compute_trial, impact_report
from ontology_runtime import action_engine, governance
from ontology_runtime.action_engine import ActionEngine, ActionRequest
from ontology_runtime.models import (
    OntologyActionLogRecord,
    OntologyActionRuntimeRecord,
    OntologyFactRecord,
    OntologyObjectInstanceRecord,
    OntologySentinelCdcRecord,
    OntologySentinelEventRecord,
)
from tests.test_ontology_runtime_queries import temporary_runtime_tables


def department_snapshot() -> dict[str, Any]:
    type_id = str(uuid4())
    config = {
        "type": "create_object",
        "target_object_type_id": type_id,
        "property_mappings": [
            {"target_property": "code", "source_type": "parameter", "source_value": "dept_code"},
            {"target_property": "name", "source_type": "parameter", "source_value": "dept_name"},
        ],
    }
    action = {
        "id": str(uuid4()),
        "name": "创建部门",
        "object_type_id": type_id,
        "requires_approval": True,
        "parameters": [
            {"name": "dept_code", "required": True},
            {"name": "dept_name", "required": True},
        ],
        "rules": [{"config": config}],
    }
    department = {
        "id": type_id,
        "name": "部门",
        "primary_key": "code",
        "properties": [{"name": "code"}, {"name": "name"}],
    }
    return {"actions": [action], "object_types": [department]}


@pytest.mark.parametrize(
    "rules",
    [
        None,
        [],
        [None],
        [{"type": "create_object"}],
        [{"config": {"type": "validation"}}],
        [{"enabled": False, "config": {"type": "notification"}}],
        [{"config": {"type": "unknown"}}],
        [{"config": {"type": "create_object", "target_object_type_id": "dept"}}],
    ],
)
def test_invalid_action_is_blocked_by_trial_and_capabilities(rules: list[Any] | None) -> None:
    snapshot = department_snapshot()
    action = snapshot["actions"][0]
    action["rules"] = rules
    issue, = action_rule_issues(snapshot)
    assert issue["field"] == "rules" and issue["id"] == action["id"]
    contract = ontology_contract(normalize_snapshot(snapshot))
    assert contract["actions"][0]["execution_rule_error"] == issue["message"]
    ticket = TrialTicket(uuid4(), "test", uuid4(), uuid4(), snapshot, (), (), ())
    outcome = compute_trial(ticket, {}, datetime.now(UTC))
    assert issue in outcome.errors and not outcome.objects
    declaration = OntologyDefinition(
        ontology_id=ticket.ontology_id,
        actions=[ActionDefinition(action_id=action["id"])],
    )
    allowed, issues = compatible_definition(declaration, snapshot, snapshot)
    assert not allowed.actions and issues[0].message == issue["message"]


def test_validation_can_accompany_a_notification() -> None:
    rules = [
        {"config": {"type": "validation"}},
        {"config": {"type": "create_object"}, "enabled": False},
        {"config": {"type": "notification", "recipient": "owner", "message_template": "完成"}},
    ]
    assert action_rule_error({"rules": rules}) is None


def test_preflight_reports_empty_action_before_freezing() -> None:
    snapshot = department_snapshot()
    snapshot["actions"][0].pop("rules")
    ontology = SimpleNamespace(id=uuid4(), current_release_id=None)
    version = SimpleNamespace(
        id=uuid4(),
        snapshot=snapshot,
        snapshot_hash="snapshot",
        version_number="v0.1",
        revision=1,
        base_release_id=None,
        node_kind="draft",
        lifecycle_status="editing",
        semantic=None,
    )
    service = TrialService(AsyncMock(spec=AsyncSession))
    service.ontologies.get_ontology = AsyncMock(return_value=ontology)
    service.ontologies.get_version = AsyncMock(return_value=version)
    service.ontologies.repo.latest_trials = AsyncMock(return_value={})
    service.datasets.by_ids = AsyncMock(return_value={})
    report = asyncio.run(service.preflight(uuid4(), ontology.id, version.id))
    assert not report["ok"]
    check = next(item for item in report["checks"] if item["id"] == "action_rules")
    assert check["errors"] == action_rule_issues(snapshot)


def test_existing_frozen_trial_cannot_publish_an_empty_action() -> None:
    snapshot = department_snapshot()
    snapshot["actions"][0]["rules"] = []
    ontology = SimpleNamespace(id=uuid4(), current_release_id=None, projection_status="ready")
    version = SimpleNamespace(
        id=uuid4(), snapshot=snapshot, snapshot_hash="same", version_number="v0.1",
        base_release_id=None, lifecycle_status="trial_ready", semantic=None,
    )
    trial = SimpleNamespace(
        id=uuid4(), status="passed", snapshot_hash="same",
        impact_hash=impact_hash(diff_snapshots(None, snapshot)),
        result={"counts": {"objects": 0, "links": 0}},
    )
    service = TrialService(AsyncMock(spec=AsyncSession))
    service.ontologies.current_release = AsyncMock(return_value=None)
    service.ontologies.repo.latest_trials = AsyncMock(return_value={version.id: trial})
    service.ontologies.repo.trial_counts = AsyncMock(return_value=(0, 0))
    report = asyncio.run(impact_report(service, ontology, version))
    readiness = report["release_readiness"]
    assert not readiness["ready"]
    assert readiness["errors"] == action_rule_issues(snapshot)


@pytest.mark.parametrize("source", ["pipeline", "action"])
def test_trial_keeps_only_explicitly_retained_action_keys(source: str) -> None:
    service = TrialService(AsyncMock(spec=AsyncSession))
    trial = SimpleNamespace(
        id=uuid4(), revision=1, snapshot_hash="same", base_release_id=None, dataset_versions=[],
    )
    version = SimpleNamespace(
        revision=1, snapshot_hash="same", lifecycle_status="editing", snapshot={},
    )
    ontology = SimpleNamespace(id=uuid4(), current_release_id=None)
    service._trial = AsyncMock(return_value=(trial, version, ontology))
    service.ontologies.current_release = AsyncMock(return_value=None)
    service.ontologies.repo = AsyncMock()
    item = {
        "object_type_id": str(uuid4()), "instance_key": "key",
        "primary_key_value": "code", "source": source,
    }
    outcome = TrialOutcome((), (), (), objects=(item,))
    result = asyncio.run(service.finish(trial.id, "test", outcome))
    assert result.result.get("retained_action_keys", []) == (["key"] if source == "action" else [])


@pytest.mark.parametrize("mode", ["manual", "approval", "dry_run", "application"])
@pytest.mark.parametrize("failure", ["empty", "empty_plan", "empty_values", "blank_required"])
def test_empty_plan_never_succeeds_or_enters_approval(
    monkeypatch: pytest.MonkeyPatch, mode: str, failure: str,
) -> None:
    db = AsyncMock(spec=AsyncSession)
    snapshot = department_snapshot()
    action = snapshot["actions"][0]
    params = {"dept_code": "D001", "dept_name": "人力资源部"}
    if failure == "empty":
        action["rules"] = []
    elif failure == "empty_plan":
        monkeypatch.setattr(action_engine, "plan_effects", lambda *_: [])
    elif failure == "empty_values":
        for item in action["rules"][0]["config"]["property_mappings"]:
            item["source_type"] = "source_property"
    else:
        params["dept_name"] = "   "
    engine = ActionEngine(db, uuid4(), uuid4(), snapshot, datetime.now(UTC))
    engine.repo.log_by_idempotency = AsyncMock(return_value=None)
    engine.repo.action_runtimes = AsyncMock()
    request = ActionRequest(
        action["id"], None, params, dry_run=mode == "dry_run", force_execute=mode == "approval",
        trigger_source="application:test" if mode == "application" else mode,
        idempotency_key="key",
    )
    run = asyncio.run(engine.run(request))
    assert run.log.status == "failed" and run.log.validation_errors
    assert not run.external and not run.triggers
    engine.repo.action_runtimes.assert_not_awaited()
    db.add.assert_called_once_with(run.log)
    db.begin_nested.assert_not_called()
    if mode == "application":
        assert run.log.idempotency_key == "key"
        engine.repo.log_by_idempotency.return_value = run.log
        assert asyncio.run(engine.run(request)).log is run.log
        db.add.assert_called_once()


def test_department_approval_writes_instance_facts_and_event(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def exercise() -> None:
        tables = (
            OntologyObjectInstanceRecord,
            OntologyActionRuntimeRecord,
            OntologyActionLogRecord,
            OntologyFactRecord,
            OntologySentinelCdcRecord,
            OntologySentinelEventRecord,
        )
        async with temporary_runtime_tables(*tables) as db:
            workspace, actor = uuid4(), uuid4()
            snapshot = department_snapshot()
            release = SimpleNamespace(id=uuid4(), snapshot=snapshot)
            ontology = SimpleNamespace(
                id=uuid4(), current_release_id=release.id, status="published",
            )
            service = governance.GovernanceService(db)
            service.ontologies.get_ontology = AsyncMock(return_value=ontology)
            service.ontologies.require_release = AsyncMock(return_value=release)
            service.ontologies.user_names = AsyncMock(return_value={})
            service.ontologies.version_numbers = AsyncMock(return_value={})
            monkeypatch.setattr(governance, "require_manager", AsyncMock())
            params = {"dept_code": "D001", "dept_name": "人力资源部"}
            action_id = snapshot["actions"][0]["id"]
            pending = await service.run_action(
                workspace, ontology.id, action_id, None, params, False, actor,
            )
            assert pending.log["status"] == "pending"
            assert await db.scalar(select(OntologyObjectInstanceRecord)) is None
            approval = await service.decide(
                workspace, ontology.id, pending.log["id"], "approved", None, release.id, actor,
            )
            assert approval.execution_log["status"] == "success"
            assert approval.execution_log["effects"][0]["status"] == "applied"
            record, = (await db.scalars(select(OntologyObjectInstanceRecord))).all()
            assert record.source == "action"
            assert record.properties == {"code": "D001", "name": "人力资源部"}
            facts = await db.scalars(select(OntologyFactRecord))
            assert {"name", "code", "decision"} <= {fact.property_name for fact in facts}
            assert await db.scalar(select(OntologySentinelCdcRecord)) is not None

    asyncio.run(exercise())
