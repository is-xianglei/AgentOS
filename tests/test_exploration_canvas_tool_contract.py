import asyncio
from typing import Any
from uuid import uuid4

import pytest
from jsonschema import Draft202012Validator

from core.errors import AgentException
from harness.adapters.models.anthropic_client import AnthropicClient
from harness.adapters.models.openai_client import OpenAIClient
from harness.domain.tool import ToolContext
from ontology.exploration import canvas
from ontology.exploration.tools import UpsertElementsTool


@pytest.mark.parametrize(
    ("kind", "element", "invalid_fields"),
    [
        (
            "objects",
            {
                "name": "supplier",
                "relations": [{"target": "material", "cardinality": "many_to_many"}],
            },
            {"elements[0].relations[0].cardinality"},
        ),
        (
            "objects",
            {
                "name": "material",
                "relations": [{"target": "supplier", "description": "采购关系"}],
            },
            {"elements[0].relations[0].description"},
        ),
        (
            "processes",
            {
                "name": "purchase_to_pay",
                "steps": [{"name": "发起采购", "display_name": "采购", "description": "发起"}],
            },
            {"elements[0].steps[0].display_name", "elements[0].steps[0].description"},
        ),
        (
            "processes",
            {"name": "purchase_to_pay", "steps": [{"name": "发起采购", "description": "发起"}]},
            {"elements[0].steps[0].description"},
        ),
    ],
)
def test_model_schema_and_reviewer_reject_historical_canvas_failures(
    kind: str,
    element: dict[str, Any],
    invalid_fields: set[str],
) -> None:
    tool = UpsertElementsTool()
    spec = tool.to_spec()
    openai_tool = OpenAIClient._encode_response_tools([spec])[0]
    anthropic_tool = AnthropicClient._encode_tools([spec])[0]
    arguments = {"kind": kind, "elements": [element]}
    schema = openai_tool["parameters"]

    assert schema == anthropic_tool["input_schema"]
    assert schema["type"] == "object"
    Draft202012Validator.check_schema(schema)
    assert not Draft202012Validator(schema).is_valid(arguments)
    with pytest.raises(AgentException) as raised:
        tool.normalize_arguments(arguments)
    errors = raised.value.details["errors"]
    assert raised.value.error_code == "exploration_canvas_invalid"
    assert raised.value.details["error_count"] == len(invalid_fields)
    assert {error["path"] for error in errors} == invalid_fields
    for error in errors:
        if error["code"] == "extra_forbidden":
            assert "name" in error["allowed_fields"]
        else:
            assert error["code"] == "literal_error"
            assert "many-to-many" in error["message"]


@pytest.mark.parametrize("kind", canvas.CANVAS_KINDS)
def test_model_schema_accepts_partial_updates_for_each_canvas_kind(kind: str) -> None:
    tool = UpsertElementsTool()
    payload = {"kind": kind, "elements": [{"id": 1}]}
    assert Draft202012Validator(tool.parameters).is_valid(payload)
    assert tool.normalize_arguments(payload) == payload


def test_canvas_patch_preserves_merge_semantics() -> None:
    tool = UpsertElementsTool()
    object_data = {
        "name": "supplier",
        "description": "供应商",
        "relations": [
            {"name": "supplies", "target": "material", "cardinality": "many-to-many"},
            {"name": "ships", "target": "shipment", "cardinality": "one-to-many"},
        ],
    }
    args = {"kind": "objects", "elements": [object_data]}
    validator = Draft202012Validator(tool.parameters)
    assert validator.is_valid(args)
    initial = canvas.merge_elements(canvas.empty_canvas(), "objects", [object_data])

    patch = {
        "kind": "objects",
        "elements": [
            {
                "id": 1,
                "relations": [{"id": 1, "cardinality": None}, {"id": 2, "_delete": True}],
            },
        ],
        "expected_canvas_version": 1,
    }
    assert validator.is_valid(patch)
    normalized = tool.normalize_arguments(patch)
    assert normalized == patch
    updated = canvas.merge_elements(
        initial, "objects", normalized["elements"], expected_revision=1,
    )
    supplier = updated["objects"][0]
    assert updated["revision"] == 2
    assert supplier["description"] == "供应商"
    assert len(supplier["relations"]) == 1
    assert supplier["relations"][0]["target"] == "material"
    assert supplier["relations"][0]["cardinality"] is None

    clear = {"kind": "objects", "elements": [{"name": "supplier", "relations": []}]}
    assert validator.is_valid(clear)
    assert tool.normalize_arguments(clear) == clear
    assert canvas.merge_elements(updated, "objects", clear["elements"])["objects"][0][
        "relations"
    ] == []
    with pytest.raises(AgentException) as raised:
        canvas.merge_elements(initial, "objects", normalized["elements"], expected_revision=0)
    assert raised.value.error_code == "exploration_canvas_conflict"


def test_patches_are_revalidated_before_accessing_the_canvas() -> None:
    tool = UpsertElementsTool()
    context_without_db = ToolContext(session_id=uuid4())
    arguments = {
        "kind": "processes",
        "elements": [
            {"name": "purchase_to_pay", "steps": [{"name": "发起采购", "description": "发起"}]},
            {"name": "shipping", "steps": [{"name": "发货", "display_name": "发货"}]},
        ],
    }
    with pytest.raises(AgentException) as raised:
        asyncio.run(tool.execute(arguments, context_without_db))
    errors = raised.value.details["errors"]
    assert [error["path"] for error in errors] == [
        "elements[0].steps[0].description",
        "elements[1].steps[0].display_name",
    ]


def test_canvas_patch_rejects_string_delete_flag() -> None:
    tool = UpsertElementsTool()
    arguments = {
        "kind": "processes",
        "elements": [{"id": 1, "steps": [{"id": 1, "_delete": "false"}]}],
    }
    assert not Draft202012Validator(tool.parameters).is_valid(arguments)
    with pytest.raises(AgentException) as raised:
        tool.normalize_arguments(arguments)
    assert raised.value.details["errors"][0]["path"] == "elements[0].steps[0]._delete"


def test_read_projection_keeps_actor_and_rule_kind_fields_writable() -> None:
    data = canvas.normalize_canvas(
        {
            "actors": [{"name": "buyer", "kind": "role"}],
            "rules": [{"name": "approve_purchase", "kind": "approval"}],
            "processes": [{"name": "purchase_to_pay", "steps": [{"name": "发起采购"}]}],
        }
    )
    mixed = canvas.project_elements(data)
    actor, rule, process = mixed["items"]
    assert (actor["canvas_kind"], actor["kind"]) == ("actors", "role")
    assert (rule["canvas_kind"], rule["kind"]) == ("rules", "approval")
    assert process["canvas_kind"] == "processes"

    tool = UpsertElementsTool()
    for kind in ("actors", "rules", "processes"):
        selected = canvas.project_elements(data, kind=kind)["items"]
        payload = {"kind": kind, "elements": selected}
        assert tool.normalize_arguments(payload) == payload

    steps = canvas.project_elements(data, kind="processes", nested_field="steps")["items"]
    assert steps[0]["element_name"] == "purchase_to_pay"
    assert "kind" not in steps[0]
