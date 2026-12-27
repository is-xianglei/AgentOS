import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from dataset import lake
from dataset.curated import CuratedService
from dataset.repository import DatasetRepository
from dataset.rows import RowChange, diff_rows, row_pk, version_primary_key
from dataset.service import DatasetService


def test_overwrite_counts_keyless_duplicate_occurrences() -> None:
    a, b = {"name": "甲"}, {"name": "乙"}
    changes = diff_rows([a, a, b], [a, b, b], (), "overwrite")
    assert changes == [
        RowChange(row_pk(b, ()), "added", None, b),
        RowChange(row_pk(a, ()), "deleted", a, None),
    ]
    assert diff_rows([a, b, a], [a, a, b], (), "overwrite") == []


def test_overwrite_distinguishes_key_change_from_column_change() -> None:
    before = {"id": "1", "dept": "人事部"}
    after = {"id": "1", "company": "1"}
    changes = diff_rows([before], [after], ["id"], "overwrite", previous_primary_key=("id",))
    assert changes == [RowChange("1", "updated", before, after)]

    changes = diff_rows([before], [after], ["company"], "overwrite", previous_primary_key=["id"])
    assert changes == [
        RowChange("1", "deleted", before, None),
        RowChange("1", "added", None, after),
    ]
    assert diff_rows([before], [], ["id"], "upsert", previous_primary_key=[]) == []


def test_primary_key_order_and_legacy_column_metadata() -> None:
    columns = [
        {"name": "tenant", "is_primary_key": True},
        {"name": "name", "is_primary_key": False},
        {"name": "id", "is_primary_key": True},
    ]
    assert version_primary_key(columns, ["id", "tenant"]) == ("tenant", "id")
    assert version_primary_key([{"name": "id", "is_primary_key": False}], ["id"]) == ()
    assert version_primary_key([{"name": "id"}], ["id"]) == ("id",)
    assert version_primary_key([{"name": "id"}], ["id", "tenant"]) == ()


def test_history_keeps_duplicate_rows_after_append_column_add_and_key_change(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    a, b = {"name": "甲"}, {"name": "乙"}
    overwritten = diff_rows([a, a, b], [a, b, b], (), "overwrite")
    added = {"name": "甲", "dept": None}
    appended = [RowChange(row_pk(added, ()), "added", None, added)]
    intermediate = [added, {**b, "dept": None}, {**b, "dept": None}, added]
    latest_rows = [{"id": "1", "name": "丙"}]
    rekeyed = diff_rows(intermediate, latest_rows, ["id"], "overwrite", previous_primary_key=())
    latest = SimpleNamespace(id=uuid4(), version_no=4)
    columns = [{"name": "name", "is_primary_key": False}]
    target = SimpleNamespace(
        id=uuid4(),
        version_no=1,
        review_status="approved",
        columns=columns,
        rowcount=3,
        checksum="",
    )
    dataset = SimpleNamespace(
        id=uuid4(),
        kind="curated",
        name="员工",
        source="pipeline",
        latest_version_id=latest.id,
        lake_columns={"id": "c0", "name": "c1"},
        primary_key="id",
    )
    db = MagicMock(spec=AsyncSession)
    service = DatasetService(db)
    repo = AsyncMock(spec=DatasetRepository)
    repo.version.side_effect = [latest, target]
    repo.changesets_after.return_value = [SimpleNamespace(id=uuid4()) for _ in range(3)]
    repo.changeset_rows.side_effect = [rekeyed, appended, overwritten]
    service.repo = repo
    read_rows = AsyncMock(return_value=latest_rows)
    monkeypatch.setattr(lake, "read_rows", read_rows)

    content = asyncio.run(service.read_content(dataset, version_id=target.id))

    assert content.primary_key == ()
    assert content.rows == (b, a, a)
    assert content.total_rows == 3
    read_rows.assert_awaited_once_with(db, dataset.id, dataset.lake_columns, ("id",))
    repo.versions.assert_not_awaited()


def test_historical_review_uses_original_key_and_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    old = {"legacy_id": "1", "dept": None}
    current = {"staff_id": "1", "department": "人事部"}
    changes = diff_rows(
        [old],
        [current],
        ["staff_id"],
        "overwrite",
        previous_primary_key=["legacy_id"],
    )
    latest = SimpleNamespace(id=uuid4(), version_no=2)
    columns = [{"name": "legacy_id", "is_primary_key": True}, {"name": "dept"}]
    target = SimpleNamespace(id=uuid4(), version_no=1, review_status="approved", columns=columns)
    dataset = SimpleNamespace(
        id=uuid4(),
        latest_version_id=latest.id,
        primary_key="staff_id",
        lake_columns={"staff_id": "c0", "department": "c1"},
    )
    service = CuratedService(MagicMock(spec=AsyncSession))
    monkeypatch.setattr(service, "require", AsyncMock(return_value=dataset))
    monkeypatch.setattr(lake, "read_rows", AsyncMock(return_value=[current]))
    repo = AsyncMock(spec=DatasetRepository)
    repo.version.side_effect = [latest, target]
    repo.approved_before.return_value = None
    repo.changesets_after.return_value = [SimpleNamespace(id=uuid4())]
    repo.changeset_rows.return_value = changes
    service.repo = repo
    service.datasets.repo = repo

    review = asyncio.run(service.review_diff(uuid4(), dataset.id, target.id, 0, 10))

    assert review.pk == ["legacy_id"]
    assert review.current_row_pks == ["1"]
    assert review.current.rows == [old]
    assert review.delta is not None
    assert review.delta.keyed_by == ["legacy_id"]
