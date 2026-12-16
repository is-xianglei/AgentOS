"""验证数据集与本体的 UUID 引用、物理表及有序回放。"""

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid7

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from core.errors import AgentException
from dataset import lake
from dataset.assets.actions import collect_ref_ids, issue_upload_token, verify_upload_token
from dataset.assets.service import UploadScope
from dataset.models import DatasetRecord, DatasetVersionRecord
from dataset.pipeline import actions as pipeline_actions
from dataset.repository import DatasetRepository
from dataset.rows import Row
from ontology.gates import mapping_dataset_ids
from ontology.models import OntologyDomainRecord, OntologyRecord, OntologyVersionRecord
from ontology.projection import (
    ProjectionDataset,
    datasets_for_mappings,
    link_ids_for_dataset,
    project,
)
from ontology.snapshot import validate_snapshot
from ontology_runtime.facts import FactDraft, FactWriter, lock_ontology_runtime
from ontology_runtime.models import OntologyFactRecord, OntologySentinelEventRecord
from ontology_runtime.repository import OntologyRuntimeRepository
from workspace.models import WorkspaceRecord


def test_lake_table_name_uses_all_uuid_digits() -> None:
    dataset_id = uuid7()
    assert lake.lake_table_name(dataset_id) == f"ds_{dataset_id.hex}"


@pytest.mark.anyio
async def test_pipeline_execution_passes_uuid_scope(monkeypatch: pytest.MonkeyPatch) -> None:
    workspace_id, user_id, pipeline_id = uuid7(), uuid7(), uuid7()
    context = AsyncMock(return_value=SimpleNamespace(engine="python"))
    run = AsyncMock(return_value=pipeline_actions.ScriptRun([], "", None, "", 1))
    monkeypatch.setattr(pipeline_actions.pipeline_scripts, "read_pipeline_context", context)
    monkeypatch.setattr(pipeline_actions, "_run_script", run)
    async with AsyncSession() as db:
        result = await pipeline_actions.execute_script(db, workspace_id, user_id, pipeline_id, "[]")
        context.assert_awaited_once_with(db, workspace_id, user_id, pipeline_id)
        assert result.ok


@pytest.fixture
async def workspace_id(postgres: AsyncSession) -> UUID:
    suffix = uuid7().hex
    workspace = WorkspaceRecord(name=suffix, slug=suffix, display_name="数据集测试")
    postgres.add(workspace)
    await postgres.flush()
    return workspace.id


@pytest.mark.anyio
async def test_review_edits_follow_insertion_order(
    postgres: AsyncSession, workspace_id: UUID
) -> None:
    dataset = DatasetRecord(workspace_id=workspace_id, name="商品", kind="curated", source="pipeline")
    postgres.add(dataset)
    await postgres.flush()
    version = DatasetVersionRecord(dataset_id=dataset.id, version_no=1, checksum="0" * 64)
    postgres.add(version)
    await postgres.flush()
    assert dataset.id.version == version.id.version == 7

    repository = DatasetRepository(postgres)
    ids = sorted([uuid7(), uuid7()], reverse=True)
    for edit_id, value in zip(ids, ("初稿", "定稿"), strict=True):
        edit = {
            "id": edit_id,
            "dataset_id": dataset.id,
            "dataset_version_id": version.id,
            "row_pk": "A",
            "field_name": "name",
            "new_value": value,
        }
        await repository.add_review_edits([edit])
    edits = await repository.review_edits(version.id)
    assert [edit.id for edit in edits] == ids
    assert edits[0].sequence < edits[1].sequence
    assert edits[-1].new_value == "定稿"


@pytest.mark.anyio
async def test_lake_table_round_trip(postgres: AsyncSession) -> None:
    dataset_id = uuid7()
    columns = lake.physical_columns(["sku", "name"])
    primary_key = ["sku"]
    table = await lake.create_table(postgres, dataset_id, columns, primary_key)
    assert table == f"lake.ds_{dataset_id.hex}"
    rows: list[Row] = [{"sku": "A", "name": "商品"}]
    await lake.insert_rows(postgres, dataset_id, columns, primary_key, rows)
    assert await lake.read_rows(postgres, dataset_id, columns, primary_key) == rows
    await lake.drop_table(postgres, dataset_id)


@pytest.fixture
async def release(postgres: AsyncSession, workspace_id: UUID) -> OntologyVersionRecord:
    domain = OntologyDomainRecord(workspace_id=workspace_id, name="测试")
    postgres.add(domain)
    await postgres.flush()
    ontology = OntologyRecord(workspace_id=workspace_id, domain_id=domain.id, name="商品")
    postgres.add(ontology)
    await postgres.flush()
    version = OntologyVersionRecord(
        ontology_id=ontology.id,
        version_number="v1",
        node_kind="release",
        lifecycle_status="released",
        snapshot_hash="0" * 64,
    )
    postgres.add(version)
    await postgres.flush()
    return version


@pytest.mark.anyio
async def test_sentinel_cursor_follows_event_sequence(
    postgres: AsyncSession, release: OntologyVersionRecord
) -> None:
    ontology_id = release.ontology_id
    type_id = str(uuid7())
    ids = sorted([uuid7(), uuid7()], reverse=True)
    for event_id, value in zip(ids, (1, 2), strict=True):
        event = OntologySentinelEventRecord(
            id=event_id,
            ontology_id=ontology_id,
            release_id=release.id,
            object_type_id=type_id,
            instance_key="A",
            change_kind="updated",
            property_key="price",
            new_value=value,
            chain_id=str(uuid7()),
        )
        postgres.add(event)
        await postgres.flush()

    repository = OntologyRuntimeRepository(postgres)
    cursor = await repository.cursor(ontology_id, release.id, str(uuid7()))
    assert cursor.event_sequence == 0
    (first,) = await repository.events_after(ontology_id, release.id, [type_id], 0, 1)
    cursor.event_sequence = first.sequence
    await postgres.flush()
    (second,) = await repository.events_after(
        ontology_id, release.id, [type_id], cursor.event_sequence, 1
    )
    assert [first.id, second.id] == ids
    assert first.sequence < second.sequence
    samples = await repository.event_values(
        ontology_id, release.id, "A", "price", first.occurred_at, first.sequence
    )
    assert samples == [1]


@pytest.mark.anyio
async def test_fact_chain_links_previous_uuid_within_and_across_batches(
    postgres: AsyncSession, release: OntologyVersionRecord
) -> None:
    await lock_ontology_runtime(postgres, release.ontology_id)
    writer = FactWriter(postgres, release.ontology_id, release.id)
    for values in ((1, 2), (3,)):
        for value in values:
            writer.add(FactDraft("object", "A", "property", "price", value, "pipeline"))
        assert await writer.flush() == len(values)
    statement = (
        select(OntologyFactRecord)
        .where(OntologyFactRecord.ontology_id == release.ontology_id)
        .order_by(OntologyFactRecord.seq)
    )
    facts = list(await postgres.scalars(statement))
    assert [fact.seq for fact in facts] == [1, 2, 3]
    assert all(fact.id.version == 7 for fact in facts)
    assert [fact.supersedes_id for fact in facts] == [None, facts[0].id, facts[1].id]


def test_upload_scope_and_nested_file_refs_preserve_ids(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "jwt_secret_key", "dataset-file-upload-test-key-for-uuid7")
    scope = UploadScope(uuid7(), uuid7(), "workflow", "invocation", "run", uuid7())
    assert verify_upload_token(issue_upload_token(scope)) == scope

    asset_id = uuid7()
    ref = {"$type": "file_ref", "id": str(asset_id)}
    rows = [{"attachments": [ref]}, {"preview": ref}]
    found: set[UUID] = set()
    collect_ref_ids(rows, found)
    assert found == {asset_id}
    with pytest.raises(AgentException, match="UUID"):
        collect_ref_ids({"$type": "file_ref", "id": "42"}, found)


def test_snapshot_dataset_references_round_trip_to_projection() -> None:
    dataset_id = uuid7()
    version_id = uuid7()
    other_id = uuid7()
    mapping_id = str(uuid7())
    link_id = str(uuid7())
    type_id = str(uuid7())
    mapping = {
        "id": mapping_id,
        "target_object_type_id": type_id,
        "curated_dataset_id": str(dataset_id),
        "field_mapping": {"code": "sku"},
    }
    link_mapping = {
        "id": link_id,
        "src_dataset_id": str(dataset_id),
        "tgt_dataset_id": str(other_id),
    }
    snapshot = {
        "object_types": [{"id": type_id, "name": "product", "primary_key": "code"}],
        "mappings": [mapping],
        "link_mappings": [link_mapping],
    }
    restored = json.loads(json.dumps(snapshot))
    assert validate_snapshot(restored) == []
    assert mapping_dataset_ids(restored) == {dataset_id, other_id}
    assert datasets_for_mappings(restored, [mapping_id]) == {dataset_id}
    assert link_ids_for_dataset(restored, other_id) == {link_id}

    data = ProjectionDataset(dataset_id, "curated", version_id, ({"sku": "A"},))
    result = project(uuid7(), restored, {dataset_id: data})
    assert result.objects[0]["source_dataset_id"] == dataset_id
    assert result.objects[0]["source_dataset_version_id"] == version_id

    mapping["curated_dataset_id"] = 42
    link_mapping["tgt_dataset_id"] = "invalid"
    assert [error["path"] for error in validate_snapshot(snapshot)] == [
        "mappings[0].curated_dataset_id",
        "link_mappings[0].tgt_dataset_id",
    ]
