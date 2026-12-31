"""探索生成的主体实体在保存、语义检查与试跑中使用同一身份。"""

import asyncio
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from ontology.exploration.canvas import normalize_canvas
from ontology.exploration.converter import convert, merge_into
from ontology.models import OntologyRecord, OntologyVersionRecord
from ontology.semantic import semantic_issues
from ontology.trial import TrialService
from ontology.workspace import WorkspaceService


@pytest.fixture
def board() -> dict[str, Any]:
    attribute = {"name": "code", "display_name": "编号", "type_hint": "string"}
    entity = {"key_attribute": "code", "attributes": [attribute]}
    canvas = {
        "objects": [{**entity, "name": "employee", "display_name": "员工"}],
        "actors": [
            {**entity, "kind": "person", "name": "manager", "display_name": "经理"},
            {**entity, "kind": "org", "name": "branch", "display_name": "分公司"},
            {"kind": "role", "name": "reviewer", "display_name": "经理"},
            {"kind": "system", "name": "portal"},
            {"kind": "person", "name": "worker", "object_ref": "employee"},
            {"kind": "person", "name": "employee", "key_attribute": "code"},
        ],
    }
    return normalize_canvas(canvas)


def test_standalone_actors_survive_snapshot_save_and_trial(board: dict[str, Any]) -> None:
    session_id = uuid7()
    draft = convert(board, session_id=session_id, document_id=uuid7())
    assert [row["canvas_id"] for row in draft["reused"]] == [5, 6]
    merged, conflicts = merge_into({}, draft["snapshot"])
    assert not conflicts
    assert [row["name"] for row in merged["object_types"]] == ["employee", "manager", "branch"]
    db = AsyncMock(spec=AsyncSession)
    ontology = OntologyRecord(id=uuid7())
    version = OntologyVersionRecord(
        id=uuid7(), ontology_id=ontology.id, snapshot={}, revision=0, snapshot_hash="",
    )
    save = WorkspaceService(db).commit_exploration_snapshot(
        version, merged, document_title="人事", document_md="人员和组织", canvas=board,
        session_id=session_id,
    )
    asyncio.run(save)
    saved = version.snapshot["object_types"]
    for item, original in zip(saved, merged["object_types"], strict=True):
        assert item["source"] == original["source"]
    trial = TrialService(db)
    assert asyncio.run(trial._semantic_errors(ontology, version)) == []
    assert version.semantic is not None
    version.semantic["canvas"]["actors"].pop(1)
    errors = asyncio.run(trial._semantic_errors(ontology, version))
    assert [error["target_name"] for error in errors] == ["分公司"]


@pytest.mark.parametrize("actor_id", [2, 3, 4, 5, 6, 99])
def test_other_or_reused_actor_cannot_claim_an_object(
    board: dict[str, Any], actor_id: int
) -> None:
    snapshot = convert(board)["snapshot"]
    item = snapshot["object_types"][1]
    item["source"]["canvas_id"] = actor_id
    if actor_id in (3, 4, 5, 6):
        actor = board["actors"][actor_id - 1]
        item["name"] = actor["name"]
        item["display_name"] = actor["display_name"]
    issues = semantic_issues({"canvas": board}, snapshot, "", None)
    assert [(issue["code"], issue["id"]) for issue in issues] == [
        ("semantic_business_missing", item["id"]),
    ]


def test_actor_technical_name_and_source_disambiguate_shared_labels(board: dict[str, Any]) -> None:
    board["actors"][0]["display_name"] = "员工"
    snapshot = convert(board)["snapshot"]
    item = snapshot["object_types"][1]
    semantic = {"canvas": board}
    item["name"] = "other"
    assert [issue["id"] for issue in semantic_issues(semantic, snapshot, "", None)] == [item["id"]]
    item.update(name="manager", display_name="新显示名")
    assert semantic_issues(semantic, snapshot, "", None) == []
    item.pop("source")
    assert [issue["id"] for issue in semantic_issues(semantic, snapshot, "", None)] == [item["id"]]
    assert semantic_issues(semantic, snapshot, "", snapshot) == []


def test_actor_name_uses_same_collision_suffix_as_conversion(board: dict[str, Any]) -> None:
    board["actors"].pop()
    board["actors"][0]["name"] = "Employee"
    snapshot = convert(board)["snapshot"]
    assert snapshot["object_types"][1]["name"] == "Employee_2"
    assert semantic_issues({"canvas": board}, snapshot, "", None) == []
