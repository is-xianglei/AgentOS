"""以实际对象和边投影检验探索对话的增量连线契约。"""

from copy import deepcopy
from typing import Any
from uuid import UUID, uuid7

import pytest
from pydantic import ValidationError

from core.errors import AgentException
from dataset.schemas import MappingColumn, MappingDataset
from ontology.exploration.mapping_plan import compile_mappings, plan_dataset_ids
from ontology.exploration.mapping_schemas import MappingPlan
from ontology.projection import ProjectionDataset, project
from ontology.snapshot import normalize_snapshot

SOURCE, TARGET, EDGE = uuid7(), uuid7(), uuid7()
LEFT, RIGHT, VIA, DIRECT = (str(uuid7()) for _ in range(4))

type Snapshot = dict[str, list[dict[str, Any]]]
type Datasets = dict[UUID, MappingDataset]


@pytest.fixture
def datasets() -> Datasets:
    definitions = {
        SOURCE: {"key_x": "string", "ref": "integer", "label": "string", "alternative": "string"},
        TARGET: {"key_y": "string", "slot": "integer", "label": "string", "q7": "boolean"},
        EDGE: {"start": "string", "end": "string", "distance": "integer"},
    }
    result: Datasets = {}
    for dataset_id, fields in definitions.items():
        primary = next(iter(fields))
        columns = [
            MappingColumn(
                name=name, display_name=name, type=kind, nullable=False,
                is_primary_key=name == primary,
            )
            for name, kind in fields.items()
        ]
        version = uuid7()
        result[dataset_id] = MappingDataset(
            id=dataset_id, name=f"台账{len(result)}", kind="curated", source="pipeline",
            primary_key=[primary], columns=columns, version_id=version, version_no=1,
            review_status="approved", has_approved_version=True, approved_version_id=version,
            approved_version_no=1,
        )
    return result


@pytest.fixture
def snapshot() -> Snapshot:
    identity = {"id": "key", "name": "token", "type": "string", "required": True}
    title = {"id": "title", "name": "caption", "type": "string", "required": True}
    left = {"id": LEFT, "name": "n_8", "primary_key": "token", "properties": [title, identity]}
    right = {"id": RIGHT, "name": "n_3", "primary_key": "token", "properties": [identity]}
    active = {"id": "flag", "name": "active", "type": "boolean", "required": True}
    via = {
        "id": VIA, "name": "refers", "source_object_type_id": LEFT, "target_object_type_id": RIGHT,
        "properties": [active, title],
    }
    count = {"id": "d", "name": "span", "type": "integer", "required": True}
    direct = {
        "id": DIRECT, "name": "returns", "source_object_type_id": RIGHT,
        "target_object_type_id": LEFT, "properties": [count],
    }
    data = {"object_types": [right, left], "link_types": [direct, via]}
    return normalize_snapshot(data)


@pytest.fixture
def plan() -> MappingPlan:
    left = {
        "object_type_id": LEFT, "dataset_id": SOURCE,
        "bindings": [
            {"property": "token", "column": "key_x"},
            {"property": "caption", "column": "label"},
        ],
    }
    right = {
        "object_type_id": RIGHT, "dataset_id": TARGET,
        "bindings": [{"property": "token", "column": "key_y"}],
    }
    via = {
        "link_type_id": VIA, "src_dataset_id": SOURCE, "tgt_dataset_id": TARGET,
        "src_key": "ref", "tgt_key": "slot",
        "bindings": [
            {"property": "active", "column": "q7"},
            {"property": "caption", "column": "label", "dataset_id": SOURCE},
        ],
    }
    direct = {
        "link_type_id": DIRECT, "edge_dataset_id": EDGE, "src_key": "start", "tgt_key": "end",
        "bindings": [{"property": "span", "column": "distance"}],
    }
    candidate = {"base_revision": "r1", "objects": [left, right], "links": [via, direct]}
    return MappingPlan.model_validate(candidate)


def test_project_objects_two_table_join_and_reverse_edge_with_properties(
    snapshot: Snapshot, plan: MappingPlan, datasets: Datasets,
) -> None:
    original = deepcopy(snapshot)
    result = compile_mappings(snapshot, plan, datasets)
    assert snapshot == original and not result.warnings
    assert [item["operation"] for item in result.changes] == ["create"] * 4
    snapshot.update(mappings=result.mappings, link_mappings=result.link_mappings)
    rows = {
        SOURCE: ({"key_x": "x", "ref": 12, "label": "来源"},),
        TARGET: (
            {"key_y": "y0", "slot": 13, "label": "无关联", "q7": False},
            {"key_y": "y1", "slot": 12, "label": "目标", "q7": True},
        ),
        EDGE: ({"start": "y0", "end": "x", "distance": 5},),
    }
    tables = {
        key: ProjectionDataset(key, ds.kind, ds.version_id, rows[key], tuple(ds.primary_key))
        for key, ds in datasets.items()
    }
    projection = project(uuid7(), snapshot, tables)
    assert not projection.warnings and len(projection.objects) == 3
    keys = {obj["properties"]["token"]: obj["instance_key"] for obj in projection.objects}
    assert len(projection.links) == 2
    links = {link["link_type_id"]: link for link in projection.links}
    assert links[VIA]["source_instance_key"] == keys["x"]
    assert links[VIA]["target_instance_key"] == keys["y1"]
    assert links[VIA]["properties"] == {"active": True, "caption": "来源"}
    assert links[DIRECT]["source_instance_key"] == keys["y0"]
    assert links[DIRECT]["target_instance_key"] == keys["x"]
    assert links[DIRECT]["properties"] == {"span": 5}
    again = compile_mappings(snapshot, plan, datasets)
    assert again.changes == []
    assert again.mappings == result.mappings and again.link_mappings == result.link_mappings


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("ambiguous", "两表均有列"),
        ("wrong_dataset", "来源不符"),
        ("object_type", "类型"),
        ("link_type", "类型"),
        ("missing_attribute", "必填属性"),
        ("missing_edge", "必填属性"),
        ("join_type", "关联键类型"),
        ("edge_key", "主键列类型"),
        ("missing_target", "端对象"),
        ("composite", "复合主键"),
        ("computed", "计算属性"),
        ("reserved", "保留字段"),
    ],
)
def test_invalid_connection_rejects_entire_batch(
    snapshot: Snapshot, plan: MappingPlan, datasets: Datasets, case: str, reason: str,
) -> None:
    left, right = plan.objects
    via, direct = plan.links
    if case == "ambiguous":
        via.bindings[1].dataset_id = None
    elif case == "wrong_dataset":
        via.bindings[1].dataset_id = EDGE
    elif case == "object_type":
        left.bindings[1].column = "ref"
    elif case == "link_type":
        via.bindings[0].column = "slot"
    elif case == "missing_attribute":
        left.bindings.pop()
    elif case == "missing_edge":
        direct.bindings.clear()
    elif case == "join_type":
        via.tgt_key = "key_y"
    elif case == "edge_key":
        direct.src_key = "distance"
    elif case == "missing_target":
        plan.objects.remove(right)
    elif case == "composite":
        left.primary_key_columns = ["key_x", "ref"]
    elif case == "computed":
        snapshot["object_types"][1]["properties"][0]["source"] = "computed"
    elif case == "reserved":
        direct.bindings[0].property = "__auto_apply_on_version__"
    with pytest.raises(AgentException, match=reason):
        compile_mappings(snapshot, plan, datasets)
    assert not snapshot["mappings"] and not snapshot["link_mappings"]


def test_incremental_bindings_keep_ids_unselected_fields_options_and_other_mappings(
    snapshot: Snapshot, plan: MappingPlan, datasets: Datasets,
) -> None:
    original = compile_mappings(snapshot, plan, datasets)
    original.mappings[0]["field_mapping"]["__auto_apply_on_review__"] = True
    snapshot.update(mappings=original.mappings, link_mappings=original.link_mappings)
    left = plan.objects[0]
    left.bindings = left.bindings[1:]
    left.bindings[0].column = "alternative"
    update = MappingPlan(base_revision="r2", objects=[left])
    with pytest.raises(AgentException) as conflict:
        compile_mappings(snapshot, update, datasets)
    assert conflict.value.error_code == "conflict"
    update.overwrite = True
    edited = compile_mappings(snapshot, update, datasets)
    assert len(edited.changes) == 1 and edited.changes[0]["operation"] == "update"
    assert edited.link_mappings == original.link_mappings
    assert edited.mappings[1] == original.mappings[1]
    assert edited.mappings[0]["id"] == original.mappings[0]["id"]
    expected = {**original.mappings[0]["field_mapping"], "caption": "alternative"}
    assert edited.mappings[0]["field_mapping"] == expected
    assert original.mappings[0]["field_mapping"]["caption"] == "label"


def test_rewire_existing_edge_to_foreign_key_on_endpoint_dataset(
    snapshot: Snapshot, plan: MappingPlan, datasets: Datasets,
) -> None:
    original = compile_mappings(snapshot, plan, datasets)
    snapshot.update(mappings=original.mappings, link_mappings=original.link_mappings)
    direct = plan.links[1]
    direct.edge_dataset_id = SOURCE
    direct.src_key = "alternative"
    direct.tgt_key = "key_x"
    direct.bindings[0].column = "ref"
    proposal = MappingPlan(base_revision="r2", links=[direct])
    with pytest.raises(AgentException) as conflict:
        compile_mappings(snapshot, proposal, datasets)
    assert conflict.value.error_code == "conflict"
    proposal.overwrite = True
    edited = compile_mappings(snapshot, proposal, datasets)
    assert edited.mappings == original.mappings
    assert edited.link_mappings[0] == original.link_mappings[0]
    assert edited.link_mappings[1]["id"] == original.link_mappings[1]["id"]
    snapshot["link_mappings"] = edited.link_mappings
    source = {"key_x": "s", "alternative": "t", "ref": 42, "label": "X"}
    target = {"key_y": "t", "slot": 7, "q7": True}
    rows = {
        SOURCE: ProjectionDataset(SOURCE, "curated", uuid7(), (source,), ("key_x",)),
        TARGET: ProjectionDataset(TARGET, "curated", uuid7(), (target,), ("key_y",)),
    }
    projection = project(uuid7(), snapshot, rows)
    (edge,) = projection.links
    keys = {obj["object_type_id"]: obj["instance_key"] for obj in projection.objects}
    assert edge["source_instance_key"] == keys[RIGHT]
    assert edge["target_instance_key"] == keys[LEFT]
    assert edge["properties"] == {"span": 42}


def test_pending_schema_cannot_bind_new_or_retyped_columns_from_unapproved_version(
    snapshot: Snapshot, plan: MappingPlan, datasets: Datasets,
) -> None:
    source = datasets[SOURCE]
    source.review_status = "pending_review"
    source.approved_columns = deepcopy(source.columns)
    source.approved_columns[1].type = "string"
    with pytest.raises(AgentException, match="ref"):
        compile_mappings(snapshot, plan, datasets)
    source.approved_columns = None
    source.has_approved_version = False
    result = compile_mappings(snapshot, plan, datasets)
    assert result.warnings and source.name in result.warnings[0]


def test_plan_schema_refuses_duplicate_or_mixed_sources(plan: MappingPlan) -> None:
    original = plan.model_dump()
    for collection in ("objects", "links"):
        data = deepcopy(original)
        data[collection].append(data[collection][0])
        with pytest.raises(ValidationError):
            MappingPlan.model_validate(data)
    data = deepcopy(original)
    data["links"][0]["edge_dataset_id"] = EDGE
    with pytest.raises(ValidationError):
        MappingPlan.model_validate(data)
    data = deepcopy(original)
    data["objects"][0]["bindings"] *= 2
    with pytest.raises(ValidationError):
        MappingPlan.model_validate(data)


def test_object_key_change_cannot_invalidate_existing_edge(
    snapshot: Snapshot, plan: MappingPlan, datasets: Datasets,
) -> None:
    result = compile_mappings(snapshot, plan, datasets)
    snapshot.update(mappings=result.mappings, link_mappings=result.link_mappings)
    plan.objects[0].primary_key_columns = ["key_x", "ref"]
    update = MappingPlan(base_revision="r2", objects=[plan.objects[0]], overwrite=True)
    with pytest.raises(AgentException, match="复合主键"):
        compile_mappings(snapshot, update, datasets)


def test_two_sides_with_the_same_column_use_declared_origins_and_types(
    snapshot: Snapshot, plan: MappingPlan, datasets: Datasets,
) -> None:
    via = plan.links[0]
    other = via.bindings[1].model_copy(update={"property": "other", "dataset_id": TARGET})
    via.bindings.append(other)
    snapshot["link_types"][1]["properties"].append(
        {"id": "other", "name": "other", "type": "integer"}
    )
    datasets[TARGET].columns[2].type = "integer"
    result = compile_mappings(snapshot, plan, datasets)
    snapshot.update(mappings=result.mappings, link_mappings=result.link_mappings)
    source = {"key_x": "x", "ref": 7, "label": "导航"}
    target = {"key_y": "y", "slot": 7, "label": 101, "q7": False}
    tables = {
        SOURCE: ProjectionDataset(SOURCE, "curated", uuid7(), (source,)),
        TARGET: ProjectionDataset(TARGET, "curated", uuid7(), (target,)),
    }
    (link,) = project(uuid7(), snapshot, tables).links
    assert link["properties"] == {"caption": "导航", "other": 101, "active": False}
    again = compile_mappings(snapshot, plan, datasets)
    assert not again.changes
    del result.link_mappings[0]["field_mapping"]["__property_dataset_ids__"]
    (legacy,) = project(uuid7(), snapshot, tables).links
    assert legacy["properties"]["other"] == "导航"


def test_dependencies_follow_affected_links_and_reuse_old_relation_by_name(
    snapshot: Snapshot, plan: MappingPlan, datasets: Datasets,
) -> None:
    result = compile_mappings(snapshot, plan, datasets)
    snapshot.update(mappings=result.mappings, link_mappings=result.link_mappings)
    via, direct = plan.links
    joined = MappingPlan(base_revision="r2", links=[via])
    assert plan_dataset_ids(snapshot, joined) == {SOURCE, TARGET}
    edge = MappingPlan(base_revision="r2", links=[direct])
    assert plan_dataset_ids(snapshot, edge) == {SOURCE, TARGET, EDGE}
    obj = MappingPlan(base_revision="r2", objects=[plan.objects[0]])
    assert plan_dataset_ids(snapshot, obj) == {SOURCE, TARGET, EDGE}
    result.link_mappings[0]["link_type_id"] = str(uuid7())
    selected = {key: datasets[key] for key in plan_dataset_ids(snapshot, joined)}
    updated = compile_mappings(snapshot, joined, selected)
    assert len(updated.link_mappings) == 2
    assert updated.link_mappings[0]["link_type_id"] == VIA
    assert updated.link_mappings[0]["id"] == result.link_mappings[0]["id"]
    assert updated.link_mappings[1] == result.link_mappings[1]


def test_adding_another_source_keeps_existing_mapping_and_warns_of_duplicates(
    snapshot: Snapshot, plan: MappingPlan, datasets: Datasets,
) -> None:
    result = compile_mappings(snapshot, plan, datasets)
    snapshot.update(mappings=result.mappings, link_mappings=result.link_mappings)
    other = plan.objects[0]
    other.dataset_id = TARGET
    other.bindings[0].column = "key_y"
    batch = MappingPlan(base_revision="r2", objects=[other])
    updated = compile_mappings(snapshot, batch, datasets)
    assert updated.mappings[:2] == result.mappings
    assert len(updated.mappings) == 3
    assert any("追加数据源" in warning for warning in updated.warnings)
