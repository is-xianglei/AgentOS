"""画布引用在质量门、图示与草稿编译间遵守同一约束。"""

from typing import Any

import pytest

from core.errors import AgentException
from ontology.exploration import canvas, diagrams, gates
from ontology.exploration.converter import convert
from ontology.exploration.draft_logic import DraftPlan, compile_draft


@pytest.fixture
def parcel() -> dict[str, Any]:
    return {
        "objects": [
            {
                "name": "parcel",
                "key_attribute": "barcode",
                "attributes": [
                    {"name": "barcode", "display_name": "条码", "type_hint": "string"},
                    {"name": "weight", "display_name": "毛重", "type_hint": "decimal"},
                    {"name": "net", "display_name": "净重", "type_hint": "decimal"},
                    {
                        "name": "status",
                        "display_name": "包装种类",
                        "type_hint": "enum",
                        "enum": ["木箱", "纸箱"],
                    },
                    {
                        "name": "x7",
                        "display_name": "出库进度",
                        "type_hint": "enum",
                        "enum": ["完成", "待发"],
                    },
                ],
            }
        ],
        "actors": [{"name": "dispatcher", "kind": "role"}],
        "behaviors": [
            {
                "name": "dispatch",
                "object": "parcel",
                "actor": "dispatcher",
                "from_state": "待发",
                "to_state": "完成",
            }
        ],
        "scenarios": [{"name": "warehouse", "behaviors": ["dispatch"]}],
    }


def _compile_action(data: dict[str, Any]) -> dict[str, Any]:
    action = {"behavior": "dispatch", "checks": [], "effects": [], "unresolved": None}
    raw = {"actions": [action], "functions": [], "sentinels": [], "warnings": []}
    result = compile_draft(data, DraftPlan.model_validate(raw))
    return result["snapshot"]["actions"][0]


@pytest.mark.parametrize("reverse", [True, False])
@pytest.mark.parametrize("field", ["x7", "transit_lane", "a_long_vendor_defined_code"])
def test_lifecycle_uses_value_constraints_across_consumers(
    parcel: dict[str, Any], reverse: bool, field: str
) -> None:
    attributes = parcel["objects"][0]["attributes"]
    attributes[-1]["name"] = field
    if reverse:
        attributes.reverse()
    assert gates.evaluate_gates(parcel)["ready"]
    graph = diagrams.render(parcel, "state")
    assert field in graph and "木箱" not in graph
    assert "[*]" not in graph
    action = _compile_action(parcel)
    check, update = action["rules"]
    assert check["config"]["condition"] == f"object.{field} == '待发'"
    assert update["config"]["target_property"] == field


def test_ambiguous_lifecycle_does_not_default_to_named_field(parcel: dict[str, Any]) -> None:
    parcel["objects"][0]["attributes"][-2]["enum"] = ["待发", "完成"]
    result = gates.evaluate_gates(parcel)
    assert result["current_gate"] == "lifecycles"
    diagnostic = gates.prompt_summary(result)
    assert "behaviors[1].state_property" in diagnostic
    assert "status" in diagnostic and "x7" in diagnostic
    with pytest.raises(AgentException, match="state_property"):
        diagrams.render(parcel, "state")
    assert not _compile_action(parcel)["rules"]
    parcel["behaviors"][0]["state_property"] = "x7"
    assert gates.evaluate_gates(parcel)["ready"]
    assert "包装种类" not in diagrams.render(parcel, "state")
    assert _compile_action(parcel)["rules"][1]["config"]["target_property"] == "x7"


@pytest.mark.parametrize("value", ["missing", "weight", "status"])
def test_explicit_state_binding_never_falls_back(parcel: dict[str, Any], value: str) -> None:
    parcel["behaviors"][0]["state_property"] = value
    result = gates.evaluate_gates(parcel)
    assert result["current_gate"] == "lifecycles"
    assert value in gates.prompt_summary(result)
    with pytest.raises(AgentException):
        diagrams.render(parcel, "state")
    assert not _compile_action(parcel)["rules"]


def test_independent_transitions_share_an_object(parcel: dict[str, Any]) -> None:
    change = {
        "name": "repack",
        "object": "parcel",
        "actor": "dispatcher",
        "from_state": "纸箱",
        "to_state": "木箱",
    }
    parcel["behaviors"].append(change)
    assert gates.evaluate_gates(parcel)["ready"]
    graph = diagrams.render(parcel, "state")
    assert "s1_2 --> s1_1 : repack" in graph
    assert "s2_2 --> s2_1 : dispatch" in graph
    parcel["behaviors"].clear()
    with pytest.raises(AgentException):
        diagrams.render(parcel, "state")


def test_identity_binding_requires_compatible_attributes(parcel: dict[str, Any]) -> None:
    actor = {"name": "parcel", "key_attribute": "barcode", "kind": "org"}
    parcel["actors"].append(actor)
    assert gates.evaluate_gates(parcel)["ready"]
    assert len(convert(parcel)["snapshot"]["object_types"]) == 1
    actor["attributes"] = [{"name": "weight", "display_name": "毛重", "type_hint": "string"}]
    assert gates.evaluate_gates(parcel)["current_gate"] == "objects"
    actor.clear()
    actor.update(name="carrier", object_ref="parcel")
    assert gates.evaluate_gates(parcel)["ready"]
    actor["object_ref"] = "unknown"
    assert gates.evaluate_gates(parcel)["current_gate"] == "objects"


def test_bound_rule_uses_declared_scope_and_type(parcel: dict[str, Any]) -> None:
    parcel["rules"] = [
        {
            "name": "cost",
            "kind": "derivation",
            "applies_to": "parcel",
            "expression": "parcel.weight - 5",
            "computed_property": "net",
        },
        {
            "name": "check",
            "kind": "constraint",
            "applies_to": "dispatch",
            "statement": "未装箱的包裹禁止出库",
        },
    ]
    assert gates.evaluate_gates(parcel)["ready"]
    parcel["rules"][1]["expression"] = "object.barcode > 3"
    parcel["rules"][0]["expression"] = "parcel.net - 5"
    result = gates.evaluate_gates(parcel)
    assert result["blocking_count"] == 2
    summary = gates.prompt_summary(result)
    assert "rules[1].expression" in summary and "rules[2].expression" in summary


@pytest.mark.parametrize(
    ("kind", "target", "attribute"),
    [
        ("derivation", "dispatch", "applies_to"),
        ("approval", "parcel", "applies_to"),
        ("validation", "parcel", "applies_to"),
        ("constraint", "parcel", "applies_to"),
        ("validation", "", "applies_to"),
        ("alert", "parcel", "event_ref"),
        ("validation", "dispatch", "event_ref"),
    ],
)
def test_rule_reference_gates(
    parcel: dict[str, Any], kind: str, target: str, attribute: str
) -> None:
    rule = {"name": "bound", "kind": kind, "applies_to": target, "statement": "总数≤10"}
    if attribute == "event_ref":
        rule["event_ref"] = "missing"
    parcel["rules"] = [rule]
    assert f"rules[1].{attribute}" in gates.prompt_summary(gates.evaluate_gates(parcel))


def test_event_references_and_explicit_no_response(parcel: dict[str, Any]) -> None:
    event = {"name": "alert", "source": "time", "response_actions": ["unknown"]}
    parcel["events"] = [event]
    assert "events[1].response_actions" in gates.prompt_summary(gates.evaluate_gates(parcel))
    event["response_actions"] = []
    assert gates.evaluate_gates(parcel)["ready"]
    assert canvas.normalize_canvas(parcel)["events"][0]["response_actions"] == []


def test_noop_merge_and_optimistic_lock(parcel: dict[str, Any]) -> None:
    normalized = canvas.normalize_canvas(parcel, revision=7)
    patch = [{"id": 1, "state_property": None}]
    unchanged = canvas.merge_elements(normalized, "behaviors", patch, expected_revision=7)
    assert unchanged == normalized
    patch = [{"id": 1, "state_property": "x7"}]
    changed = canvas.merge_elements(unchanged, "behaviors", patch, expected_revision=7)
    assert changed["revision"] == 8
    with pytest.raises(AgentException):
        canvas.merge_elements(changed, "behaviors", patch, expected_revision=7)
    assert canvas.merge_elements(changed, "behaviors", patch) == changed


def test_optional_references_preserve_existing_document_fingerprints() -> None:
    raw = {
        "objects": [{"name": "order", "relations": [{"target": "warehouse"}]}],
        "actors": [{"name": "operator"}],
        "behaviors": [{"name": "pack"}],
        "events": [{"name": "done"}],
        "rules": [{"name": "must_pack"}],
    }
    # 首次增加显式引用之前保存的画布内容指纹。
    assert canvas.canvas_fingerprint(raw) == (
        "2904c2b73b1f7b2ff7f0c072f710158abc8f7eab1b144ff96599fd222c5d777f"
    )


def test_read_filter_precedes_paging_and_projection(parcel: dict[str, Any]) -> None:
    parcel["objects"].insert(0, {"name": "first"})
    result = canvas.project_elements(
        parcel, "objects", nested_field="attributes", element_name="parcel", limit=1
    )
    assert result["total"] == 5
    assert result["items"][0]["element_id"] == 2
    result = canvas.project_elements(parcel, "objects", element_name="parcel", element_id=1)
    assert result["items"] == []
    with pytest.raises(AgentException):
        canvas.project_elements(parcel, element_id=1)
