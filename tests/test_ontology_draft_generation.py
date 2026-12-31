"""需求结构化输出的边界、一次修正与执行规则的失败保护。"""

import asyncio
import json
from typing import Any
from unittest.mock import Mock
from uuid import uuid7

import pytest
from pydantic import ValidationError

from core.errors import AgentException
from harness.app.ports import ModelCallError, ModelClient, ResolvedModel
from ontology.exploration.canvas import normalize_canvas
from ontology.exploration.draft_generation import generate_candidate
from ontology.exploration.draft_logic import DraftPlan, compile_draft
from ontology.portable_structure import validate_structure


@pytest.fixture
def canvas() -> dict[str, Any]:
    raw = {
        "objects": [
            {
                "name": "invoice",
                "key_attribute": "id",
                "attributes": [
                    {"name": "id", "display_name": "单号", "type_hint": "string"},
                    {"name": "amount", "display_name": "总额", "type_hint": "decimal"},
                    {"name": "tax", "display_name": "税费", "type_hint": "decimal"},
                    {
                        "name": "state",
                        "display_name": "状态",
                        "type_hint": "enum",
                        "enum": ["new", "sent"],
                    },
                ],
                "relations": [
                    {"name": "owner", "target": "owner", "cardinality": "many-to-one"},
                ],
            },
            {
                "name": "owner",
                "key_attribute": "id",
                "attributes": [{"name": "id", "display_name": "工号", "type_hint": "string"}],
            },
        ],
        "behaviors": [
            {
                "name": "submit",
                "object": "invoice",
                "constraints": ["总额大于零"],
                "from_state": "new",
                "to_state": "sent",
                "outcome": "更新为已提交",
            },
        ],
    }
    return normalize_canvas(raw)


@pytest.fixture
def plan() -> dict[str, Any]:
    check = {
        "constraint": "总额大于零",
        "condition": "object.amount > 0",
        "error_message": "请填写正数金额",
    }
    action = {"behavior": "submit", "checks": [check], "effects": [], "unresolved": None}
    return {"actions": [action], "functions": [], "sentinels": [], "warnings": []}


def test_model_repairs_only_once_with_document_and_technical_names(
    canvas: dict[str, Any],
    plan: dict[str, Any],
) -> None:
    document_id, session_id = uuid7(), uuid7()
    client = Mock(spec=ModelClient)
    valid = DraftPlan.model_validate(plan)
    invalid = valid.model_copy(deep=True)
    invalid.actions[0].checks[0].condition = "object.price > 0"
    client.complete_structured.side_effect = [invalid, valid]
    resolved = ResolvedModel.from_client(client, "test")
    result = asyncio.run(
        generate_candidate(resolved, canvas, "确认稿", document_id, session_id, {})
    )
    first, second = client.complete_structured.await_args_list
    assert first.args[0].output_type is DraftPlan
    initial = json.loads(first.args[0].messages[0].text)
    assert initial["document"] == "确认稿"
    assert initial["canvas"] == canvas
    assert initial["relations"][0]["name"] == "owner_2"
    assert str(session_id) not in first.args[0].messages[0].text
    correction = json.loads(second.args[0].messages[0].text)
    assert "object.price" in correction["issues"][0]
    assert correction["previous_plan"] == invalid.model_dump()
    assert not result["warnings"]
    assert not validate_structure(result["snapshot"])
    (action,) = result["snapshot"]["actions"]
    assert action["source"]["document_id"] == str(document_id)
    assert [r["type"] for r in action["rules"]] == ["validation", "validation", "update_property"]


def test_missing_constraint_cannot_leave_state_update_enabled(
    canvas: dict[str, Any],
    plan: dict[str, Any],
) -> None:
    plan["actions"][0]["checks"] = []
    client = Mock(spec=ModelClient)
    client.complete_structured.return_value = DraftPlan.model_validate(plan)
    resolved = ResolvedModel.from_client(client, "test")
    result = asyncio.run(generate_candidate(resolved, canvas, "确认稿", uuid7(), uuid7(), {}))
    assert client.complete_structured.await_count == 2
    assert "约束" in result["warnings"][0]
    assert result["snapshot"]["actions"][0]["rules"] == []


def test_only_unknown_sources_are_removed_without_another_call(
    canvas: dict[str, Any],
    plan: dict[str, Any],
) -> None:
    valid = DraftPlan.model_validate(plan)
    plan["actions"].append({**plan["actions"][0], "behavior": "other"})
    plan["functions"] = [
        {"rule": "other", "body": "amount > 0", "return_type": "boolean", "computed_property": None},
    ]
    plan["sentinels"] = [
        {
            "source_kind": "events", "source_name": "other",
            "bindings": [{"alias": "i", "object_name": "invoice"}], "links": [],
            "condition": "i.amount > 10", "trigger": "change", "interval_seconds": None,
            "responses": [],
        },
    ]
    client = Mock(spec=ModelClient)
    client.complete_structured.return_value = DraftPlan.model_validate(plan)
    resolved = ResolvedModel.from_client(client, "test")
    result = asyncio.run(generate_candidate(resolved, canvas, "确认稿", uuid7(), uuid7(), {}))
    client.complete_structured.assert_awaited_once()
    report = result["compilation"]
    first, cleaned = report["attempts"]
    assert len(first["diagnostics"]) == 3
    assert all(d["code"] == "unknown_plan_source" for d in first["diagnostics"])
    assert cleaned["plan"] == valid.model_dump()
    assert report["selected"] == 1 and report["coverage"]["compile_ready"]


def test_resume_wrong_source_preserves_dependents_and_protects_successful_sources(
    canvas: dict[str, Any],
    plan: dict[str, Any],
) -> None:
    canvas["rules"] = [
        {"kind": "validation", "name": "cap", "applies_to": "submit", "statement": "总额小于百元"},
    ]
    canvas["events"] = [{"name": "watch", "source": "behavior", "response_actions": []}]
    function = {
        "rule": "cap", "body": "object.amount < 100", "return_type": "boolean",
        "computed_property": None,
    }
    monitor = {
        "source_kind": "events", "source_name": "watch",
        "bindings": [{"alias": "i", "object_name": "invoice"}], "links": [],
        "condition": "i.amount > 50", "trigger": "change", "interval_seconds": None,
        "responses": [],
    }
    typo = {**function, "rule": "capp"}
    previous = {**plan, "functions": [typo], "sentinels": [monitor]}
    patch = {
        "actions": [], "functions": [function, typo],
        "sentinels": [{**monitor, "condition": "i.amount > 80"}], "warnings": [],
    }
    client = Mock(spec=ModelClient)
    client.complete_structured.return_value = DraftPlan.model_validate(patch)
    resolved = ResolvedModel.from_client(client, "test")
    result = asyncio.run(
        generate_candidate(resolved, canvas, "确认稿", uuid7(), uuid7(), {}, previous_plan=previous)
    )
    client.complete_structured.assert_awaited_once()
    report = result["compilation"]
    assert report["selected"] == 2 and report["coverage"]["compile_ready"]
    assert report["attempts"][1]["diagnostics"][-1]["depends_on"] == ["cap"]
    selected = report["attempts"][report["selected"]]["plan"]
    assert selected["actions"] == plan["actions"]
    assert selected["functions"] == [function]
    assert selected["sentinels"] == [monitor]
    assert report["coverage"]["validations"] == {"passed": 1, "total": 1}


def test_model_failure_is_safe_and_does_not_generate_placeholder(
    canvas: dict[str, Any],
    caplog: pytest.LogCaptureFixture,
) -> None:
    client = Mock(spec=ModelClient)
    failure = ModelCallError("private-provider-body", sdk_error_type="Timeout")
    client.complete_structured.side_effect = failure
    resolved = ResolvedModel.from_client(client, "test")
    with pytest.raises(AgentException, match="工作区模型") as caught:
        asyncio.run(generate_candidate(resolved, canvas, "确认稿", uuid7(), uuid7(), {}))
    assert caught.value.status_code == 503
    assert "private-provider-body" not in str(caught.value) + caplog.text
    assert caught.value.__cause__ is failure


@pytest.mark.parametrize("invalid", ["missing", "unknown", "duplicate", "ambiguous", "conflict"])
def test_invalid_action_never_leaves_a_partial_effect(
    canvas: dict[str, Any],
    plan: dict[str, Any],
    invalid: str,
) -> None:
    action = plan["actions"][0]
    if invalid == "missing":
        plan["actions"] = []
    elif invalid == "unknown":
        action["behavior"] = "revoke"
    elif invalid == "duplicate":
        plan["actions"].append(action)
    elif invalid == "ambiguous":
        action["unresolved"] = "收件人待确认"
    elif invalid == "conflict":
        update = {
            "type": "update_property",
            "property": "state",
            "source": "constant",
            "value": "new",
        }
        action["effects"].append(update)
    result = compile_draft(canvas, DraftPlan.model_validate(plan))
    assert result["warnings"]
    assert result["snapshot"]["actions"][0]["rules"] == []


def test_named_checks_require_complete_coverage(
    canvas: dict[str, Any],
    plan: dict[str, Any],
) -> None:
    canvas["rules"] = [
        {"name": "limit", "kind": "validation", "applies_to": "submit", "statement": "总额 < 200"},
        {
            "name": "tax_limit",
            "kind": "constraint",
            "applies_to": "submit",
            "statement": "税费 > 0",
        },
    ]
    plan["functions"] = [
        {
            "rule": "limit",
            "body": "object.amount < 200",
            "return_type": "boolean",
            "computed_property": None,
        },
    ]
    first = compile_draft(canvas, DraftPlan.model_validate(plan))
    assert "tax_limit" in first["warnings"][0]
    assert first["snapshot"]["actions"][0]["rules"] == []
    other = {**plan["functions"][0], "rule": "tax_limit", "body": "object.tax > 0"}
    plan["functions"].append(other)
    repaired = compile_draft(canvas, DraftPlan.model_validate(plan), used_ids=first["id_map"])
    assert not repaired["warnings"]
    snapshot = repaired["snapshot"]
    assert not validate_structure(snapshot)
    action = snapshot["actions"][0]
    assert action["validation_function_id"] == snapshot["functions"][0]["id"]
    assert action["rules"][2]["config"]["condition"] == "object.tax > 0"


def test_computed_field_does_not_reference_itself(
    canvas: dict[str, Any],
    plan: dict[str, Any],
) -> None:
    rule = {"name": "tax_due", "kind": "derivation", "applies_to": "invoice", "statement": "6%"}
    canvas["rules"] = [rule]
    function = {
        "rule": "tax_due",
        "body": "object.tax * 0.06",
        "return_type": "number",
        "computed_property": "tax",
    }
    plan["functions"] = [function]
    result = compile_draft(canvas, DraftPlan.model_validate(plan))
    assert result["warnings"] and not result["snapshot"]["functions"]
    assert not any(
        p.get("function_id") for p in result["snapshot"]["object_types"][0]["properties"]
    )


def test_plan_has_no_arbitrary_configuration_or_ids(plan: dict[str, Any]) -> None:
    schema = DraftPlan.model_json_schema()
    for model in [schema, *schema["$defs"].values()]:
        assert model["additionalProperties"] is False
        assert set(model["required"]) == set(model["properties"])
    plan["actions"][0]["id"] = str(uuid7())
    with pytest.raises(ValidationError):
        DraftPlan.model_validate(plan)


def test_approval_uses_an_explicit_action_and_blocks_ambiguous_targets(
    canvas: dict[str, Any],
    plan: dict[str, Any],
) -> None:
    rule = {
        "name": "review",
        "kind": "approval",
        "statement": "金额大于 100 元须复核",
        "applies_to": "submit",
    }
    canvas["rules"] = [rule]
    proposal = DraftPlan.model_validate(plan)
    draft = compile_draft(canvas, proposal)
    assert draft["snapshot"]["actions"][0]["requires_approval"]
    assert "全量审批" in draft["warnings"][0]
    canvas["objects"][1]["name"] = "submit"
    canvas["objects"][0]["relations"][0]["target"] = "submit"
    ambiguous = compile_draft(canvas, proposal)
    assert ambiguous["snapshot"]["actions"][0]["rules"] == []
    assert "审批规则" in ambiguous["warnings"][0]
