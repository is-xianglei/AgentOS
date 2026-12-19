import asyncio
from types import SimpleNamespace
from uuid import uuid4

import pytest

from dataset.schemas import DatasetSchema, DatasetSchemaColumn
from ontology import snapshot as snap
from ontology.mapping_suggestions.schemas import MappingPatchRequest
from ontology.mapping_suggestions.service import MappingSuggestionService


def test_apply_patch_does_not_create_empty_mapping(monkeypatch: pytest.MonkeyPatch) -> None:
    workspace_id = uuid4()
    ontology_id = uuid4()
    version_id = uuid4()
    dataset_id = uuid4()
    object_type_id = uuid4()
    snapshot = {
        "object_types": [
            {
                "id": str(object_type_id),
                "name": "Customer",
                "properties": [{"id": str(uuid4()), "name": "customer_name", "type": "string"}],
            }
        ],
        "mappings": [],
        "link_mappings": [{"id": str(uuid4()), "link_type_id": str(uuid4())}],
    }
    version = SimpleNamespace(
        id=version_id,
        node_kind="draft",
        lifecycle_status="editing",
        revision=1,
        snapshot=snapshot,
        snapshot_hash=snap.snapshot_hash(snapshot),
    )
    ontology = SimpleNamespace(id=ontology_id, repo=SimpleNamespace())
    dataset = SimpleNamespace(id=dataset_id, name="customers", primary_key="id")
    schema = DatasetSchema(
        dataset_id=dataset_id,
        columns=[
            DatasetSchemaColumn(
                name="id",
                display_name="ID",
                display_name_configured=False,
                type="integer",
                nullable=False,
                is_primary_key=True,
                sample_values=[1],
            )
        ],
    )
    service = MappingSuggestionService(object(), model_resolver=object())
    service.ontologies.get_ontology = lambda *args, **kwargs: _resolved(ontology)
    service.ontologies.get_version = lambda *args, **kwargs: _resolved(version)
    service.ontologies.repo.touch = lambda *args, **kwargs: _resolved(None)
    service.datasets.by_ids = lambda *args, **kwargs: _resolved({dataset_id: dataset})
    monkeypatch.setattr(
        "ontology.mapping_suggestions.service.dataset_actions.dataset_schema",
        lambda *args, **kwargs: _resolved(schema),
    )
    committed = False

    async def commit_snapshot(*args, **kwargs):
        nonlocal committed
        committed = True

    monkeypatch.setattr(
        "ontology.mapping_suggestions.service.WorkspaceService._commit_snapshot",
        commit_snapshot,
    )
    payload = MappingPatchRequest(
        ontology_id=ontology_id,
        version_id=version_id,
        base_revision=snap.revision_token(version.revision, version.snapshot_hash),
        changes=[
            {
                "dataset_id": dataset_id,
                "object_type_id": object_type_id,
                "bindings": [{"property": "missing", "column": "id"}],
            }
        ],
    )

    result = asyncio.run(service.apply_patch(workspace_id, uuid4(), payload))

    assert result.applied == []
    assert result.skipped[0]["reason"] == "对象属性不存在或为计算属性"
    assert version.snapshot["mappings"] == []
    assert version.snapshot["link_mappings"]
    assert committed is False


def test_apply_patch_writes_only_valid_object_mapping(monkeypatch: pytest.MonkeyPatch) -> None:
    workspace_id = uuid4()
    ontology_id = uuid4()
    version_id = uuid4()
    dataset_id = uuid4()
    object_type_id = uuid4()
    property_id = uuid4()
    snapshot = {
        "object_types": [
            {
                "id": str(object_type_id),
                "name": "Customer",
                "properties": [{"id": str(property_id), "name": "customer_name", "type": "string"}],
            }
        ],
        "mappings": [],
        "link_mappings": [{"id": str(uuid4()), "link_type_id": str(uuid4())}],
    }
    version = SimpleNamespace(
        id=version_id,
        node_kind="draft",
        lifecycle_status="editing",
        revision=1,
        snapshot=snapshot,
        snapshot_hash=snap.snapshot_hash(snapshot),
    )
    ontology = SimpleNamespace(id=ontology_id, repo=SimpleNamespace())
    dataset = SimpleNamespace(id=dataset_id, name="customers", primary_key="id")
    schema = DatasetSchema(
        dataset_id=dataset_id,
        columns=[
            DatasetSchemaColumn(
                name="name",
                display_name="Name",
                display_name_configured=False,
                type="string",
                nullable=True,
                is_primary_key=False,
                sample_values=["Ada"],
            )
        ],
    )
    service = MappingSuggestionService(object(), model_resolver=object())
    service.ontologies.get_ontology = lambda *args, **kwargs: _resolved(ontology)
    service.ontologies.get_version = lambda *args, **kwargs: _resolved(version)
    service.ontologies.repo.touch = lambda *args, **kwargs: _resolved(None)
    service.datasets.by_ids = lambda *args, **kwargs: _resolved({dataset_id: dataset})
    monkeypatch.setattr(
        "ontology.mapping_suggestions.service.dataset_actions.dataset_schema",
        lambda *args, **kwargs: _resolved(schema),
    )

    committed_snapshot: dict[str, list[dict[str, object]]] = {}

    async def commit_snapshot(_workspace_service, _version, candidate):
        committed_snapshot.update(candidate)

    monkeypatch.setattr(
        "ontology.mapping_suggestions.service.WorkspaceService._commit_snapshot",
        commit_snapshot,
    )
    payload = MappingPatchRequest(
        ontology_id=ontology_id,
        version_id=version_id,
        base_revision=snap.revision_token(version.revision, version.snapshot_hash),
        changes=[
            {
                "dataset_id": dataset_id,
                "object_type_id": object_type_id,
                "bindings": [{"property": "customer_name", "column": "name"}],
            }
        ],
    )

    result = asyncio.run(service.apply_patch(workspace_id, uuid4(), payload))

    assert result.applied == [
        {"dataset_id": str(dataset_id), "property": "customer_name", "column": "name"}
    ]
    assert committed_snapshot["mappings"] == [
        {
            "id": committed_snapshot["mappings"][0]["id"],
            "entity_class": "Customer",
            "target_object_type_id": str(object_type_id),
            "curated_dataset_id": str(dataset_id),
            "field_mapping": {"customer_name": "name"},
        }
    ]
    assert version.snapshot["link_mappings"]


async def _resolved(value):
    return value
