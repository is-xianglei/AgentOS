from datetime import UTC, date, datetime

from dataset.tasks.ingest import slim_row


def test_slim_row_converts_date_values_to_iso_text() -> None:
    row = {
        "birth_date": date(1990, 5, 17),
        "created_at": datetime(2026, 12, 24, 12, 31, tzinfo=UTC),
    }

    assert slim_row(row) == {
        "birth_date": "1990-05-17",
        "created_at": "2026-12-24T12:31:00+00:00",
    }
