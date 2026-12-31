"""单表边、双表关联与对象索引应使用一致的键表示。"""

from typing import Any
from uuid import uuid7

import pytest

from ontology.projection import ProjectionDataset, project

SOURCE, TARGET, EDGE = uuid7(), uuid7(), uuid7()
LEFT, RIGHT, RELATION = str(uuid7()), str(uuid7()), str(uuid7())


@pytest.fixture
def snapshot() -> dict[str, Any]:
    return {
        "object_types": [
            {"id": LEFT, "name": "left", "primary_key": "key"},
            {"id": RIGHT, "name": "right", "primary_key": "key"},
        ],
        "link_types": [
            {
                "id": RELATION,
                "name": "connects",
                "source_object_type_id": LEFT,
                "target_object_type_id": RIGHT,
            },
        ],
        "mappings": [
            {
                "target_object_type_id": LEFT,
                "curated_dataset_id": str(SOURCE),
                "field_mapping": {"key": "id"},
            },
            {
                "target_object_type_id": RIGHT,
                "curated_dataset_id": str(TARGET),
                "field_mapping": {"key": "id"},
            },
        ],
    }


def test_edge_keys_match_object_index(snapshot: dict[str, Any]) -> None:
    edge = {
        "link_type_id": RELATION,
        "edge_dataset_id": str(EDGE),
        "src_key": "start",
        "tgt_key": "end",
    }
    snapshot["link_mappings"] = [edge]
    edges = (
        {"start": False, "end": 1.0},
        {"start": True, "end": 0.0},
        {"start": None, "end": 1.0},
        {"start": True, "end": None},
    )
    tables = {
        SOURCE: ProjectionDataset(SOURCE, "raw", None, ({"id": False}, {"id": True})),
        TARGET: ProjectionDataset(TARGET, "raw", None, ({"id": 0}, {"id": 1})),
        EDGE: ProjectionDataset(EDGE, "raw", None, edges),
    }
    result = project(uuid7(), snapshot, tables)
    values = {obj["instance_key"]: obj["primary_key_value"] for obj in result.objects}
    endpoints = [
        (values[link["source_instance_key"]], values[link["target_instance_key"]])
        for link in result.links
    ]
    assert endpoints == [("false", "1"), ("true", "0")]


@pytest.mark.parametrize(
    ("source", "target", "matches"),
    [
        (1, 1.0, True),
        (0.0, 0, True),
        (2.5, 2, False),
        ("001", "1", False),
        ("001", "001", True),
        (None, None, False),
    ],
)
def test_join_keeps_text_identifiers_and_normalizes_numeric_keys(
    snapshot: dict[str, Any], source: object, target: object, matches: bool,
) -> None:
    join = {
        "link_type_id": RELATION,
        "src_dataset_id": str(SOURCE),
        "tgt_dataset_id": str(TARGET),
        "src_key": "ref",
        "tgt_key": "slot",
    }
    snapshot["link_mappings"] = [join]
    tables = {
        SOURCE: ProjectionDataset(SOURCE, "raw", None, ({"id": "a", "ref": source},)),
        TARGET: ProjectionDataset(TARGET, "raw", None, ({"id": "b", "slot": target},)),
    }
    result = project(uuid7(), snapshot, tables)
    assert len(result.objects) == 2
    assert len(result.links) == int(matches)
