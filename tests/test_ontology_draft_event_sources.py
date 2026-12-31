"""事件来源绑定已编译的动作，和响应动作分开校验、保存及重映射。"""

import asyncio
import json
from copy import deepcopy
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import uuid7

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from harness.app.ports import ModelClient, ResolvedModel
from ontology.exploration.canvas import normalize_canvas
from ontology.exploration.draft_dependencies import dependency_ids, missing_dependencies
from ontology.exploration.draft_generation import generate_candidate
from ontology.exploration.draft_logic import DraftPlan, compile_draft
from ontology.gates import structure_issues
from ontology.models import OntologyRecord, OntologyVersionRecord
from ontology.portable_structure import validate_structure
from ontology.projection import ProjectionResult
from ontology.schemas import WorkspaceSaveRequest
from ontology.snapshot import regenerate_ids
from ontology.trial import preview_sentinels
from ontology.workspace import WorkspaceService


@pytest.fixture
def board() -> dict[str, Any]:
    key = {"name": "code", "display_name": "编号", "type_hint": "string"}
    status = {
        "name": "status", "display_name": "状态", "type_hint": "enum", "enum": ["new", "done"],
    }
    objects = [
        {"name": name, "key_attribute": "code", "attributes": [key, status]}
        for name in ("customer", "ticket", "unrelated")
    ]
    behavior = {"name": "create_ticket", "object": "customer", "outcome": "创建工单"}
    event = {"name": "opened", "source": "create_ticket", "response_actions": []}
    data = {"objects": objects, "behaviors": [behavior], "events": [event]}
    return normalize_canvas(data)


@pytest.fixture
def plan() -> DraftPlan:
    assignment = {"property": "status", "source": "constant", "value": "new"}
    create = {"type": "create_object", "object_name": "ticket", "mappings": [assignment]}
    action = {"behavior": "create_ticket", "checks": [], "effects": [create], "unresolved": None}
    monitor = {
        "source_kind": "events", "source_name": "opened",
        "bindings": [{"alias": "t", "object_name": "ticket"}], "links": [],
        "condition": "t.status == 'new'", "trigger": "change", "interval_seconds": None,
        "responses": [],
    }
    data = {"actions": [action], "functions": [], "sentinels": [monitor], "warnings": []}
    return DraftPlan.model_validate(data)


@pytest.mark.parametrize("target", ["ticket", "customer"])
def test_event_observes_source_target_or_created_object(
    board: dict[str, Any], plan: DraftPlan, target: str,
) -> None:
    monitor = plan.sentinels[0]
    monitor.bindings[0].object_name = target
    if target == "customer":
        monitor.trigger = "both"
        monitor.interval_seconds = 60
    result = compile_draft(board, plan)
    assert result["coverage"]["compile_ready"]
    snapshot = result["snapshot"]
    sentinel, = snapshot["sentinels"]
    assert sentinel["source_action_id"] == snapshot["actions"][0]["id"]
    assert sentinel["on_change"] and sentinel["muted"]
    assert sentinel["action_ids"] == [] and sentinel["action_parameters"] == {}
    assert result["coverage"]["responses"] == {"total": 0, "passed": 0}


@pytest.mark.parametrize(
    ("source", "valid"),
    [("behavior", True), ("external", True), ("time", True), ("create_ticket", False)],
)
def test_schedule_only_is_rejected_for_named_behavior(
    board: dict[str, Any], plan: DraftPlan, source: str, valid: bool,
) -> None:
    board["events"][0]["source"] = source
    monitor = plan.sentinels[0]
    monitor.trigger, monitor.interval_seconds = "schedule", 60
    result = compile_draft(board, plan)
    assert result["coverage"]["compile_ready"] is valid
    if valid:
        assert "source_action_id" not in result["snapshot"]["sentinels"][0]
    else:
        assert "change 或 both" in result["diagnostics"][0]["message"]
        assert result["snapshot"]["sentinels"] == []


def test_time_event_still_needs_a_schedule(board: dict[str, Any], plan: DraftPlan) -> None:
    board["events"][0]["source"] = "time"
    result = compile_draft(board, plan)
    assert "时间事件" in result["diagnostics"][0]["message"]


def test_unknown_behavior_is_not_a_valid_monitor_source(
    board: dict[str, Any], plan: DraftPlan,
) -> None:
    board["events"][0]["source"] = "unknown"
    result = compile_draft(board, plan)
    problem, = result["diagnostics"]
    assert problem["code"] == "dependency_failed" and problem["depends_on"] == ["unknown"]
    assert not result["snapshot"]["sentinels"]


@pytest.mark.parametrize("failure", ["source", "binding"])
def test_repair_only_replaces_failed_source_and_recompiles_dependents(
    board: dict[str, Any], plan: DraftPlan, failure: str,
) -> None:
    first = deepcopy(plan)
    if failure == "source":
        first.actions[0].unresolved = "工单属性待确认"
        plan.sentinels.clear()
    else:
        first.sentinels[0].bindings[0].object_name = "unrelated"
        plan.actions.clear()
    client = Mock(spec=ModelClient)
    client.complete_structured.side_effect = [first, plan]
    resolved = ResolvedModel.from_client(client, "test")
    result = asyncio.run(generate_candidate(resolved, board, "创建工单", uuid7(), uuid7(), {}))
    assert client.complete_structured.await_count == 2
    patch = json.loads(client.complete_structured.await_args_list[1].args[0].messages[0].text)
    problem = patch["diagnostics"][-1]
    assert (problem["source_kind"], problem["name"]) == ("events", "opened")
    if failure == "source":
        assert problem["code"] == "dependency_failed"
        assert problem["depends_on"] == ["create_ticket"]
    else:
        assert "customer、ticket" in problem["message"]
        assert patch["previous_plan"]["actions"] == []
    report = result["compilation"]
    assert report["attempts"][0]["coverage"]["monitors"] == {"total": 1, "passed": 0}
    assert report["selected"] == 1 and result["coverage"]["compile_ready"]
    sentinel, = result["snapshot"]["sentinels"]
    assert sentinel["source_action_id"] == result["snapshot"]["actions"][0]["id"]


def test_partial_apply_and_import_preserve_source_dependency(
    board: dict[str, Any], plan: DraftPlan,
) -> None:
    snapshot = compile_draft(board, plan)["snapshot"]
    sentinel, = snapshot["sentinels"]
    action_id = snapshot["actions"][0]["id"]
    assert action_id in dependency_ids(sentinel)
    remapped, _, ids = regenerate_ids(snapshot, None)
    assert remapped["sentinels"][0]["source_action_id"] == ids[action_id] != action_id
    assert not validate_structure(remapped)
    assert not missing_dependencies(snapshot, {sentinel["id"]})
    snapshot["actions"].clear()
    missing, = missing_dependencies(snapshot, {sentinel["id"]})
    assert (missing["field"], missing["target_id"]) == ("source_action_id", action_id)
    assert validate_structure(snapshot)[0]["path"] == "sentinels[0].source_action_id"
    assert structure_issues(snapshot)[0]["code"] == "sentinel_reference_missing"


def test_workspace_roundtrip_and_trial_only_plan_explicit_response(
    board: dict[str, Any], plan: DraftPlan,
) -> None:
    board["behaviors"].append({"name": "resolve", "object": "ticket", "to_state": "done"})
    board["events"][0]["response_actions"] = ["resolve"]
    raw = plan.model_dump()
    response = {"behavior": "resolve", "checks": [], "effects": [], "unresolved": None}
    raw["actions"].append(response)
    raw["sentinels"][0]["responses"] = [{"behavior": "resolve", "parameters": []}]
    snapshot = compile_draft(board, DraftPlan.model_validate(raw))["snapshot"]
    origin, resolution = snapshot["actions"]
    workspace = WorkspaceService(AsyncMock(spec=AsyncSession))
    ontology = OntologyRecord(id=uuid7())
    version = OntologyVersionRecord(
        id=uuid7(), ontology_id=ontology.id, node_kind="draft", snapshot={}, revision=0,
    )
    views = workspace.runtime.sentinel_views(ontology, version, snapshot["sentinels"])
    view, = asyncio.run(views)
    edited = {**snapshot, "sentinels": [{**view, "muted": False}]}
    request = WorkspaceSaveRequest(base_revision="1", **edited)
    asyncio.run(workspace._commit_snapshot(version, request.model_dump(mode="json")))
    saved, = version.snapshot["sentinels"]
    assert saved["source_action_id"] == origin["id"]
    assert saved["action_ids"] == [resolution["id"]]
    ticket = {
        "instance_key": "T1", "object_type_id": resolution["object_type_id"],
        "properties": {"code": "T1", "status": "new"},
    }
    projection = ProjectionResult(objects=[ticket])
    trial, = preview_sentinels(version.snapshot, projection, datetime.now(UTC))
    assert trial["matched"] == trial["planned_actions"] == 1
    assert trial["planned_action_samples"][0]["action_id"] == resolution["id"]
