"""通过无行业约定的技术名、同名字段和不同执行作用域验证生成与局部修复。"""

import asyncio
import json
from copy import deepcopy
from datetime import UTC, datetime
from typing import Any
from unittest.mock import Mock
from uuid import uuid7

import pytest

from core.errors import AgentException
from harness.app.ports import ModelCallError, ModelClient, ResolvedModel
from ontology.exploration import service
from ontology.exploration.canvas import normalize_canvas
from ontology.exploration.draft_generation import generate_candidate
from ontology.exploration.draft_logic import DraftPlan, compile_draft
from ontology.exploration.gates import evaluate_gates
from ontology.exploration.models import OntologyExplorationDraftRecord
from ontology.projection import compute_derived
from ontology.sentinels import InstanceView, plan_effects, validate_action
from ontology.snapshot import validate_snapshot


@pytest.fixture
def board() -> dict[str, Any]:
    key = {"name": "sku", "display_name": "编号", "type_hint": "string"}
    origin = {"name": "zone", "target": "shelf", "cardinality": "many-to-one"}
    inverse = {
        "name": "inventory", "target": "batch", "cardinality": "one-to-many", "inverse_of": "zone",
    }
    first = {"name": "status", "display_name": "等级", "type_hint": "enum", "enum": ["A", "B"]}
    phase = {"name": "q_17", "display_name": "流转", "type_hint": "enum", "enum": ["X", "Y"]}
    amount = {"name": "units", "display_name": "数量", "type_hint": "integer"}
    limit = {"name": "capacity", "display_name": "容量", "type_hint": "integer"}
    unused = {"name": "available", "display_name": "空位", "type_hint": "integer"}
    batch = {
        "name": "batch", "key_attribute": "sku", "relations": [origin],
        "attributes": [key, first, amount, limit, phase, unused],
    }
    shelf = {
        "name": "shelf", "key_attribute": "sku", "relations": [inverse], "attributes": [key],
    }
    move = {
        "name": "move", "actor": "operator", "object": "batch", "inputs": [amount],
        "from_state": "X", "to_state": "Y", "outcome": "变更流转阶段",
    }
    event = {"name": "low", "source": "behavior", "response_actions": []}
    threshold = {
        "kind": "alert", "name": "threshold", "event_ref": "low",
        "statement": "数量小于 1", "applies_to": "batch",
    }
    formula = {
        "kind": "derivation", "name": "room", "applies_to": "batch",
        "expression": "batch.capacity - units", "computed_property": "available",
    }
    allowed = {
        "kind": "validation", "name": "positive", "applies_to": "move",
        "statement": "本次操作数量须为正数", "error_message": "数量必须大于零",
    }
    data = {
        "objects": [batch, shelf], "behaviors": [move], "events": [event],
        "rules": [threshold, formula, allowed],
        "actors": [{"name": "operator", "kind": "role", "object_ref": "shelf"}],
        "scenarios": [{"name": "stock", "goal": "完成上架", "behaviors": ["move"]}],
    }
    return normalize_canvas(data)


@pytest.fixture
def proposal() -> DraftPlan:
    move = {"behavior": "move", "checks": [], "effects": [], "unresolved": None}
    body = {"left": {"source": "params", "property": "units"}, "operator": ">", "right": {"literal": 0}}
    check = {
        "rule": "positive", "body": body, "return_type": "boolean", "computed_property": None,
    }
    monitor = {
        "source_kind": "events", "source_name": "low",
        "bindings": [{"alias": "b", "object_name": "batch"}], "links": [],
        "condition": "batch.units < 1", "trigger": "change", "interval_seconds": None,
        "responses": [],
    }
    raw = {"actions": [move], "functions": [check], "sentinels": [monitor], "warnings": []}
    return DraftPlan.model_validate(raw)


def test_confirmed_semantics_drive_all_artifacts(board: dict[str, Any], proposal: DraftPlan) -> None:
    assert evaluate_gates(board)["ready"]
    misleading = proposal.functions[0].model_copy(update={"rule": "room", "body": "0"})
    proposal.functions.append(misleading)
    result = compile_draft(board, proposal)
    stats = result["coverage"]
    assert stats["compile_ready"] and not stats["trial_verified"]
    for key in ("validations", "calculations", "monitors", "actions"):
        assert stats[key] == {"total": 1, "passed": 1}
    assert stats["responses"] == {"total": 0, "passed": 0}
    assert len(result["reused"]) == 3
    snapshot = result["snapshot"]
    assert not validate_snapshot(snapshot)
    assert len(snapshot["object_types"]) == 2
    assert len(snapshot["link_types"]) == 1
    assert snapshot["sentinels"][0]["condition"] == "b.units < 1"
    action = snapshot["actions"][0]
    assert action["rules"][1]["config"]["target_property"] == "q_17"
    values = {"units": 3, "capacity": 8, "q_17": "X", "status": "A", "sku": "S"}
    obj = snapshot["object_types"][0]
    target = InstanceView("S", obj["id"], values)
    now = datetime(2026, 1, 1, tzinfo=UTC)
    functions = {item["id"]: item for item in snapshot["functions"]}
    assert compute_derived(obj, values, functions, now) == {"available": 5}
    assert not validate_action(action, target, {"units": 1}, functions, now)
    assert validate_action(action, target, {"units": 0}, functions, now) == ["数量必须大于零"]
    effect, = plan_effects(action, target, {"units": 1}, snapshot, now)
    assert effect["property"] == "q_17" and effect["new_value"] == "Y"


def test_shared_event_preserves_distinct_monitors(board: dict[str, Any], proposal: DraftPlan) -> None:
    board["rules"][0].pop("event_ref")
    copy = proposal.sentinels[0].model_copy(update={"source_kind": "rules", "source_name": "threshold"})
    proposal.sentinels.append(copy)
    result = compile_draft(board, proposal)
    assert result["coverage"]["monitors"] == {"total": 1, "passed": 1}
    copy.condition = "b.units < 5"
    result = compile_draft(board, proposal)
    assert result["coverage"]["monitors"] == {"total": 2, "passed": 2}


def test_missing_derivation_blocks_its_dependents_and_explicit_full_selection(
    board: dict[str, Any], proposal: DraftPlan,
) -> None:
    rule = board["rules"][1]
    rule.pop("expression")
    rule["statement"] = "计算剩余空位"
    proposal.functions[0].body = "object.available > 0"
    assert evaluate_gates(board)["ready"]
    result = compile_draft(board, proposal)
    assert result["coverage"]["calculations"] == {"total": 1, "passed": 0}
    snapshot = result["snapshot"]
    compilation = {"coverage": result["coverage"]}
    record = Mock(spec=OntologyExplorationDraftRecord, snapshot=snapshot, compilation=compilation)
    all_ids = [item["id"] for group in snapshot.values() for item in group]
    for selection in (None, [], all_ids, all_ids + all_ids):
        with pytest.raises(AgentException, match="未落实的执行配置"):
            service._draft_selection(record, board, selection)
    for group in ("object_types", "link_types", "actions", "sentinels", "functions"):
        with pytest.raises(AgentException, match="未完成的计算属性"):
            service._draft_selection(record, board, [snapshot[group][0]["id"]])
    independent = snapshot["object_types"][1]
    selected = service._draft_selection(record, board, [independent["id"]])
    assert selected["object_types"] == [independent]
    assert len(record.snapshot["object_types"]) == 2


def test_inactive_object_check_is_diagnosed_before_document_and_in_compiler(
    board: dict[str, Any], proposal: DraftPlan,
) -> None:
    board["rules"][2].update(applies_to="batch", expression="object.units > 0")
    assert not evaluate_gates(board)["ready"]
    result = compile_draft(board, proposal)
    assert not result["coverage"]["compile_ready"]
    assert any("请指定执行校验的行为" in issue["message"] for issue in result["diagnostics"])


def test_only_explicit_inverse_can_collapse_an_edge(board: dict[str, Any], proposal: DraftPlan) -> None:
    reverse = board["objects"][1]["relations"][0]
    reverse["cardinality"] = "many-to-one"
    assert not evaluate_gates(board)["ready"]
    reverse.pop("inverse_of")
    assert len(compile_draft(board, proposal)["snapshot"]["link_types"]) == 2


def test_ambiguous_references_and_missing_responses_are_not_accepted(
    board: dict[str, Any], proposal: DraftPlan,
) -> None:
    proposal.functions[0].body = "units > 0"
    board["events"][0]["response_actions"] = ["move"]
    proposal.warnings = ["模型称已经完成监控"]
    result = compile_draft(board, proposal)
    problem, downstream, monitor = result["diagnostics"]
    assert (problem["code"], problem["path"], problem["position"]) == ("ambiguous_field", "units", 1)
    assert problem["candidates"] == ["object.units", "params.units"]
    assert downstream["depends_on"] == ["positive"]
    assert "响应动作" in monitor["message"]
    assert result["coverage"]["responses"] == {"total": 1, "passed": 0}
    assert not result["coverage"]["compile_ready"]
    assert result["snapshot"]["actions"][0]["rules"] == []
    assert proposal.warnings[0] in result["model_notes"] and proposal.warnings[0] not in result["warnings"]


def test_patch_cannot_modify_unrelated_successful_config(
    board: dict[str, Any], proposal: DraftPlan,
) -> None:
    invalid = deepcopy(proposal)
    invalid.functions[0].body = "units > 0"
    proposal.sentinels[0].condition = "b.units >= 1000"
    client = Mock(spec=ModelClient)
    client.complete_structured.side_effect = [invalid, proposal]
    resolved = ResolvedModel.from_client(client, "test")
    result = asyncio.run(generate_candidate(resolved, board, "已确认", uuid7(), uuid7(), {}))
    correction = json.loads(client.complete_structured.await_args_list[1].args[0].messages[0].text)
    assert correction["previous_plan"]["sentinels"] == []
    assert result["snapshot"]["sentinels"][0]["condition"] == "b.units < 1"
    report = result["compilation"]
    assert report["selected"] == 1 and report["coverage"]["compile_ready"]
    assert report["attempts"][0]["diagnostics"][0]["expression"] == "units > 0"


@pytest.mark.parametrize("failure", ["no_change", "model_error"])
def test_previous_failed_plan_can_resume_without_full_regeneration(
    board: dict[str, Any], proposal: DraftPlan, failure: str,
) -> None:
    proposal.functions[0].body = "other.units > 0"
    client = Mock(spec=ModelClient)
    if failure == "model_error":
        client.complete_structured.side_effect = ModelCallError("private", sdk_error_type="Timeout")
    else:
        client.complete_structured.return_value = proposal
    resolved = ResolvedModel.from_client(client, "test")
    previous = proposal.model_dump()
    result = asyncio.run(
        generate_candidate(resolved, board, "已确认", uuid7(), uuid7(), {}, previous_plan=previous)
    )
    client.complete_structured.assert_awaited_once()
    assert result["compilation"]["selected"] == 0
    assert result["coverage"]["monitors"]["passed"] == 1
    assert not result["coverage"]["compile_ready"]
    assert "private" not in str(result)
