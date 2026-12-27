import asyncio
from collections.abc import AsyncIterator, Sequence
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from httpx import Response
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

from api import deps
from core.config import settings
from core.error_handlers import agent_error_handler
from core.errors import AgentException
from database.engine import connect_args
from datasource import actions, api, service

INVALID_METADATA_ROWS = [
    {"COLUMN_NAME": "OrderID"},
    {"name": "Orders"},
    {"name": None, "COLUMN_NAME": "OrderID"},
    {"name": "Orders", "COLUMN_NAME": None},
    {"name": "Orders", "COLUMN_NAME": " "},
]


def _post_metadata(
    monkeypatch: pytest.MonkeyPatch,
    source_type: str,
    rows: list[dict[str, object]],
) -> Response:
    record = SimpleNamespace(id=uuid4(), source_type=source_type, database_name="Warehouse")
    workspace_id = uuid4()
    user = SimpleNamespace(id=uuid4())
    db = object()
    require_use = AsyncMock(return_value=record)
    monkeypatch.setattr(service, "require_use", require_use)

    async def query(
        statement: str,
        parameters: Sequence[object],
    ) -> AsyncIterator[dict[str, object]]:
        scope = "table_catalog" if source_type == "postgresql" else "table_schema"
        assert "c.column_name AS column_name" in statement
        if source_type == "postgresql":
            assert "pg_catalog.obj_description" in statement
            assert "pg_catalog.col_description" in statement
        else:
            assert "t.table_comment AS table_comment" in statement
            assert "c.column_comment AS column_comment" in statement
        assert f"WHERE c.{scope} = %s" in statement
        assert "ORDER BY c.table_schema, c.table_name, c.ordinal_position" in statement
        assert record.database_name not in statement
        assert parameters == (record.database_name,)
        for row in rows:
            yield row

    monkeypatch.setattr(actions.SourceConnection, "from_record", Mock())
    monkeypatch.setattr(actions, "adapter_for", Mock(return_value=SimpleNamespace(query=query)))
    app = FastAPI()
    app.include_router(api.router, prefix="/api/data-sources")
    app.add_exception_handler(AgentException, agent_error_handler)
    app.dependency_overrides[deps.get_db] = lambda: db
    app.dependency_overrides[deps.get_current_active_user] = lambda: user
    app.dependency_overrides[deps.get_current_workspace_id] = lambda: workspace_id
    with TestClient(app) as client:
        response = client.post(f"/api/data-sources/{record.id}/metadata")
    require_use.assert_awaited_once_with(db, workspace_id, user.id, record.id)
    return response


@pytest.mark.parametrize(
    ("source_type", "column_key"),
    [("mysql", "COLUMN_NAME"), ("starrocks", "COLUMN_NAME"), ("postgresql", "column_name")],
)
def test_metadata_preserves_column_names_and_order(
    monkeypatch: pytest.MonkeyPatch,
    source_type: str,
    column_key: str,
) -> None:
    table = {"schema_name": "Warehouse", "name": "Orders", "kind": "BASE TABLE"}
    table_comment = "table_comment" if source_type == "postgresql" else "TABLE_COMMENT"
    column_comment = "column_comment" if source_type == "postgresql" else "COLUMN_COMMENT"
    source = {**table, table_comment: "销售订单"}
    rows: list[dict[str, object]] = [
        {
            **source,
            column_key: "OrderID",
            "source_type": "bigint",
            "nullable": 0,
            column_comment: "订单编号\n全局唯一",
        },
        {
            **source,
            column_key: "BuyerName",
            "source_type": "varchar",
            "nullable": 1,
            column_comment: "  ",
        },
    ]

    response = _post_metadata(monkeypatch, source_type, rows)

    assert response.status_code == 200
    columns = [
        {
            "name": "OrderID",
            "source_type": "bigint",
            "nullable": False,
            "comment": "订单编号\n全局唯一",
        },
        {"name": "BuyerName", "source_type": "varchar", "nullable": True, "comment": None},
    ]
    data = {"items": [{**table, "comment": "销售订单", "columns": columns}]}
    payload = response.json()
    assert payload == {"data": data, "error": None, "request_id": None}
    for column in payload["data"]["items"][0]["columns"]:
        assert isinstance(column["nullable"], bool)


def test_metadata_hides_mysql_view_marker_only_for_views(monkeypatch: pytest.MonkeyPatch) -> None:
    rows: list[dict[str, object]] = [
        {"name": "Orders", "kind": "BASE TABLE", "table_comment": "VIEW", "column_name": "id"},
        {"name": "OrderView", "kind": "VIEW", "table_comment": "VIEW", "column_name": "id"},
        {"name": "Buyers", "kind": "BASE TABLE", "table_comment": "", "column_name": "id"},
    ]
    response = _post_metadata(monkeypatch, "mysql", rows)

    assert response.status_code == 200
    items = response.json()["data"]["items"]
    assert [table["comment"] for table in items] == ["VIEW", None, None]
    assert all(table["columns"][0]["comment"] is None for table in items)


def test_postgresql_metadata_reads_comments_after_dropped_column() -> None:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")

    async def verify() -> None:
        engine = create_async_engine(url, connect_args=connect_args(settings))
        try:
            async with engine.connect() as connection:
                statements = (
                    'CREATE TEMP TABLE "Order.Events" (obsolete int, "OrderID" bigint, note text)',
                    'ALTER TABLE pg_temp."Order.Events" DROP COLUMN obsolete',
                    """COMMENT ON TABLE pg_temp."Order.Events" IS '订单事件'""",
                    """COMMENT ON COLUMN pg_temp."Order.Events"."OrderID" IS '订单编号'""",
                )
                for statement in statements:
                    await connection.exec_driver_sql(statement)
                query = actions._metadata_query("postgresql")
                result = await connection.exec_driver_sql(query, (url.database,))
                columns = [
                    row for row in result.mappings()
                    if row["schema_name"].startswith("pg_temp_") and row["name"] == "Order.Events"
                ]
                assert [row["column_name"] for row in columns] == ["OrderID", "note"]
                assert [row["column_comment"] for row in columns] == ["订单编号", None]
                assert all(row["table_comment"] == "订单事件" for row in columns)
        finally:
            await engine.dispose()

    asyncio.run(verify())


@pytest.mark.parametrize("row", INVALID_METADATA_ROWS)
def test_metadata_rejects_missing_name(
    monkeypatch: pytest.MonkeyPatch,
    row: dict[str, object],
) -> None:
    response = _post_metadata(monkeypatch, "mysql", [row])

    assert response.status_code == 502
    payload = response.json()
    assert payload["data"] is None
    assert payload["error"]["error_code"]
    assert "元数据" in payload["error"]["message"]
    assert payload["request_id"] is None
