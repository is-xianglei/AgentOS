"""本体导入定义和布局的纯逻辑回归。"""

from copy import deepcopy
from typing import Any
from uuid import uuid4

import pytest

from ontology import snapshot as snap
from ontology.portable_structure import validate_structure


@pytest.fixture
def structure() -> dict[str, list[dict[str, Any]]]:
    ids = {name: str(uuid4()) for name in snap.COLLECTIONS}
    obj = ids["object_types"]
    link = ids["link_types"]
    action = ids["actions"]
    function = ids["functions"]
    dataset = str(uuid4())
    properties = [
        {"id": "p-code", "name": "code"},
        {"id": "p-parent", "name": "parent", "type": "reference", "reference_type": obj},
        {"id": "p-total", "name": "total", "source": "computed", "function_id": function},
    ]
    mappings = [
        {"target_property": "code", "source_type": "constant", "source_value": obj},
        {"target_property": "parent", "source_type": "function", "source_value": function},
    ]
    rules = [
        {
            "id": "create",
            "config": {
                "type": "create_object",
                "target_object_type_id": obj,
                "property_mappings": mappings,
            },
        },
        {"id": "connect", "config": {"type": "create_link", "link_type_id": link}},
    ]
    return {
        "object_types": [
            {"id": obj, "name": "Order", "primary_key": "code", "properties": properties}
        ],
        "link_types": [
            {
                "id": link,
                "name": "parent",
                "source_object_type_id": obj,
                "target_object_type_id": obj,
            }
        ],
        "actions": [
            {
                "id": action,
                "name": "copy",
                "object_type_id": obj,
                "validation_function_id": function,
                "rules": rules,
                "parameters": [{"id": "param", "name": "code"}],
            }
        ],
        "functions": [{"id": function, "name": "total", "body": obj, "target_action_id": action}],
        "sentinels": [
            {
                "id": ids["sentinels"],
                "name": "overdue",
                "bindings": [{"alias": "a", "object_type_id": obj}],
                "pattern": {"stages": [{"alias": "a", "object_type_id": obj}]},
                "action_ids": [action],
                "action_parameters": {action: {"code": {"source_type": "constant", "value": obj}}},
            }
        ],
        "mappings": [
            {
                "id": ids["mappings"],
                "curated_dataset_id": dataset,
                "target_object_type_id": obj,
                "field_mapping": {"code": obj, "__auto_apply_on_review__": True},
            }
        ],
        "link_mappings": [
            {
                "id": ids["link_mappings"],
                "link_type_id": link,
                "edge_dataset_id": dataset,
                "src_key": "code",
                "tgt_key": "parent",
            }
        ],
    }


def test_rewrite_details_and_layout_without_touching_values(
    structure: dict[str, list[dict[str, Any]]],
) -> None:
    before = deepcopy(structure)
    obj = structure["object_types"][0]["id"]
    action = structure["actions"][0]["id"]
    dataset = structure["mappings"][0]["curated_dataset_id"]
    point = {"x": 0.5, "y": -2}
    layout = {
        f"l1:{obj}": point,
        f"l2:property:{obj}:p-code": point,
        f"l2:property:{obj}:p-parent": {"x": True, "y": 2},
        f"l2:property:{obj}:p-total": {"x": 0, "y": float("inf")},
        f"l2:property:{obj}:removed": point,
        f"l2:{obj}": {"x": 10**2000, "y": 0},
        f"l2:action:{action}": point,
        f"dataset:{dataset}": point,
        "l1:removed": point,
    }
    assert validate_structure(structure) == []
    imported, positions, ids = snap.regenerate_ids(structure, layout)
    assert structure == before
    assert validate_structure(imported) == []
    assert all(snap.is_uuid(new) and old != new for old, new in ids.items())
    assert imported["actions"][0]["parameters"][0]["id"] == ids["param"]
    rule = imported["actions"][0]["rules"][0]
    assert rule["id"] == ids["create"]
    assert rule["config"]["property_mappings"][0]["source_value"] == obj
    assert rule["config"]["property_mappings"][1]["source_value"] == imported["functions"][0]["id"]
    assert imported["functions"][0]["body"] == obj
    sentinel = imported["sentinels"][0]
    assert sentinel["action_parameters"][ids[action]]["code"]["value"] == obj
    assert sentinel["pattern"]["stages"][0]["object_type_id"] == ids[obj]
    assert imported["mappings"][0]["field_mapping"]["code"] == obj
    assert imported["mappings"][0]["curated_dataset_id"] == dataset
    assert imported["link_mappings"][0]["edge_dataset_id"] == dataset
    assert positions == {
        f"l1:{ids[obj]}": point,
        f"l2:property:{ids[obj]}:{ids['p-code']}": point,
        f"l2:action:{ids[action]}": point,
        f"dataset:{dataset}": point,
    }


@pytest.mark.parametrize(
    ("collection", "field", "bad_value"),
    (
        ("object_types", "id", "invalid"),
        ("object_types", "properties", [False]),
        ("object_types", "primary_key", "unknown"),
        ("link_types", "source_object_type_id", str(uuid4())),
        ("functions", "target_action_id", str(uuid4())),
        ("sentinels", "action_ids", "invalid"),
        ("sentinels", "pattern", {"stages": [{"object_type_id": str(uuid4())}]}),
        ("sentinels", "action_parameters", {"missing": {}}),
        ("sentinels", "bindings", [1]),
        ("sentinels", "condition_rows", [{"left_alias": "a", "left_prop": "missing"}]),
        ("actions", "rules", [{"config": {"type": "create_link", "link_type_id": str(uuid4())}}]),
        ("actions", "rules", [{"config": {"type": "function"}}]),
        ("actions", "parameters", [{"name": []}]),
        ("actions", "validation_function_id", str(uuid4())),
        ("mappings", "field_mapping", {"code": []}),
        ("mappings", "field_mapping", {"missing": "code"}),
        ("mappings", "edge_dataset_id", str(uuid4())),
        ("mappings", "target_object_type_id", str(uuid4())),
        ("link_mappings", "link_type_id", str(uuid4())),
        ("link_mappings", "edge_dataset_id", None),
        ("link_mappings", "field_mapping", {"column": {}}),
        ("link_mappings", "curated_dataset_id", str(uuid4())),
        ("link_mappings", "src_key", []),
        ("link_mappings", "tgt_key", " "),
    ),
)
def test_reject_invalid_definitions(
    structure: dict[str, list[dict[str, Any]]], collection: str, field: str, bad_value: Any
) -> None:
    structure[collection][0][field] = bad_value
    errors = validate_structure(structure)
    assert errors and all(issue["message"] and issue["code"] for issue in errors)


def test_reject_cross_collection_duplicate_and_wrong_reference_kind(
    structure: dict[str, list[dict[str, Any]]],
) -> None:
    obj = structure["object_types"][0]
    action = structure["actions"][0]
    obj["properties"][1]["reference_type"] = action["id"]
    assert validate_structure(structure)[0]["code"] == "dangling_reference"
    action["id"] = obj["id"]
    assert validate_structure(structure)[0]["code"] == "duplicate_id"


def test_original_four_collections_and_unconfigured_behavior(
    structure: dict[str, list[dict[str, Any]]],
) -> None:
    original = {key: structure[key] for key in snap.COLLECTIONS[:4]}
    original["actions"][0]["rules"] = []
    assert not validate_structure(original)
    imported, positions, _ = snap.regenerate_ids(original, None)
    assert not positions
    assert not imported["mappings"] and not imported["sentinels"] and not imported["link_mappings"]


def test_join_mapping_requires_both_datasets_and_keeps_field_names(
    structure: dict[str, list[dict[str, Any]]],
) -> None:
    mapping = structure["link_mappings"][0]
    mapping["src_dataset_id"] = mapping.pop("edge_dataset_id")
    assert validate_structure(structure)
    mapping["tgt_dataset_id"] = str(uuid4())
    structure["link_types"][0]["properties"] = [{"id": "prop", "name": "object_type_id"}]
    mapping["field_mapping"] = {"object_type_id": "prop"}
    assert not validate_structure(structure)
    imported, _, _ = snap.regenerate_ids(structure, {})
    assert imported["link_mappings"][0]["field_mapping"] == {"object_type_id": "prop"}
    mapping["src_dataset_id"] = structure["object_types"][0]["id"]
    assert validate_structure(structure)


def test_attribute_binding_and_sentinel_links_are_resolved_in_the_destination(
    structure: dict[str, list[dict[str, Any]]],
) -> None:
    obj = structure["object_types"][0]
    link = structure["link_types"][0]
    mapping = structure["mappings"][0]
    prop = obj["properties"][0]
    prop["data_binding"] = {"mapping_id": mapping["id"], "source_column": "code"}
    sentinel = structure["sentinels"][0]
    sentinel["bindings"].append({"alias": "b", "object_type_id": obj["id"]})
    sentinel["links"] = [{"from": "a", "to": "b", "link_type_id": link["id"]}]
    sentinel["condition_rows"] = [{"left_alias": "a", "left_prop": "code"}]
    assert not validate_structure(structure)
    imported, _, ids = snap.regenerate_ids(structure, {})
    assert not validate_structure(imported)
    binding = imported["object_types"][0]["properties"][0]["data_binding"]
    assert binding["mapping_id"] == ids[mapping["id"]]
    assert imported["sentinels"][0]["links"][0]["link_type_id"] == ids[link["id"]]
    sentinel["links"][0]["from"] = "unknown"
    assert validate_structure(structure)
