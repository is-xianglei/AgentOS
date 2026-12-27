"""SQL 字段校验与发布复用试运行样本，正式任务负责校验其余数据。"""

import asyncio
import json
from dataclasses import dataclass, replace
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import psycopg
import pytest
from sqlalchemy import update
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from core.errors import AgentException, DatabaseTimeoutError
from core.object_storage import ObjectStorageUnavailable
from database.engine import connect_args
from dataset.models import PipelineRecord
from dataset.pipeline import actions, contract, service
from dataset.pipeline.schemas import DryRunResult, PipelineCreate, PipelineUpdate
from datasource import actions as source_actions
from datasource.models import DataSourceRecord
from tests.test_sql_pipeline_publish import _pipeline_db

QUERY = "SELECT raw_id, region FROM employees ORDER BY raw_id"
COLUMNS = [
    {
        "source_key": "raw_id",
        "field_key": "id",
        "field_name": "员工编号",
        "field_type": "float",
        "is_primary_key": True,
    },
    {
        "source_key": "region",
        "field_key": "region",
        "field_name": "地区",
        "field_type": "string",
        "is_primary_key": True,
    },
]

type Rows = list[dict[str, Any]]


@dataclass(frozen=True)
class Preview:
    args: tuple[AsyncSession, UUID, UUID, UUID]
    source: DataSourceRecord
    require_use: AsyncMock
    storage: AsyncMock
    result: DryRunResult
    context: AsyncMock
    record: AsyncMock
    publish: AsyncMock
    invalidate: AsyncMock


def _preview(
    monkeypatch: pytest.MonkeyPatch, count: int = 101, *, rows: Rows | None = None
) -> Preview:
    source = DataSourceRecord(id=uuid4(), source_type="postgresql", connection_version=2)
    sql = {"data_source_id": str(source.id), "connection_version": 2, "query": QUERY}
    context = service.PipelineContext(
        pipeline_id=uuid4(),
        name="员工",
        engine="sql",
        status="draft",
        script="",
        definition={"engine": "sql", "sql": sql},
        source_dataset_id=None,
        definitions=tuple(contract.normalize_definitions(COLUMNS)),
        attestation=None,
        target_name="员工 curated",
        target_exists=False,
        target_primary_key=(),
        target_columns=(),
    )
    read_context = AsyncMock(return_value=context)
    monkeypatch.setattr(service, "read_pipeline_context", read_context)
    record = AsyncMock()
    publish = AsyncMock()
    invalidate = AsyncMock()
    monkeypatch.setattr(service, "record_pipeline_attestation", record)
    monkeypatch.setattr(service, "publish_pipeline", publish)
    monkeypatch.setattr(service, "invalidate_pipeline_attestation", invalidate)
    require_use = AsyncMock(return_value=source)
    monkeypatch.setattr(actions.datasource_service, "require_use", require_use)
    storage = AsyncMock()
    monkeypatch.setattr(actions, "object_storage", storage)
    if rows is None:
        rows = [{"raw_id": i, "region": "华北"} for i in range(1, count + 1)]

    def read_preview(
        record: DataSourceRecord, query: str, *, preview_rows: int, column_types: dict[str, str]
    ) -> Rows:
        assert record is source
        assert query == QUERY
        assert preview_rows == 101
        assert column_types == {}
        column_types.update(raw_id="integer", region="string")
        return rows[:preview_rows]

    read = AsyncMock(side_effect=read_preview)
    monkeypatch.setattr(actions, "read_rows", read)
    args = (MagicMock(spec=AsyncSession), uuid4(), uuid4(), context.pipeline_id)
    result = asyncio.run(actions.dry_run(*args, max_rows=100))
    read.assert_awaited_once()
    # 校验和发布只能复核平台上的授权、草稿及暂存结果，禁止再次取数。
    read.side_effect = AssertionError("字段校验和发布不能重新预览")
    connect = MagicMock(side_effect=AssertionError("字段校验和发布不能连接数据源"))
    monkeypatch.setattr(source_actions.SourceConnection, "from_record", connect)
    storage.get_object.return_value = storage.put_object.await_args.args[1]
    return Preview(
        args=args,
        source=source,
        require_use=require_use,
        storage=storage,
        result=result,
        context=read_context,
        record=record,
        publish=publish,
        invalidate=invalidate,
    )


def test_probe_row_is_excluded_and_preview_authorizes_publish(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [{"raw_id": i, "region": "华北"} for i in range(1, 101)]
    rows.append({"raw_id": "探测行格式错误", "region": None})
    run = _preview(monkeypatch, rows=rows)
    preview = run.result
    output = preview.outputs[0]
    assert preview.rows_in == preview.rows_out == output.rows_out == len(output.sample) == 100
    assert output.sample[-1] == {"id": 100, "region": "华北"}
    assert any("仅预览前 100 行" in warning for warning in output.warnings)
    assert all("重新执行原查询" not in warning for warning in output.warnings)
    payload = json.loads(run.storage.get_object.return_value)
    assert payload["truncated"] is True
    assert payload["outputs"][0]["rows"] == rows[:100]

    db, workspace_id, _, pipeline_id = run.args
    page = asyncio.run(
        actions.dry_run_rows(
            db, workspace_id, pipeline_id, preview.dry_run_id, 0, 3, 50, view="raw"
        )
    )
    assert page.total == 100
    assert page.rows == []
    checked = asyncio.run(actions.validate_definitions(*run.args, preview.dry_run_id, COLUMNS))
    assert checked.valid
    evidence = run.record.await_args.args[-1]
    assert "sql_full_scan" not in evidence
    assert evidence["output_checksum"] == payload["output_checksum"]
    run.context.return_value = replace(run.context.return_value, attestation=evidence)
    asyncio.run(actions.publish(*run.args, enable=True))
    run.publish.assert_awaited_once_with(*run.args, True, evidence)
    run.storage.put_object.assert_awaited_once()


def test_exact_preview_size_is_complete(monkeypatch: pytest.MonkeyPatch) -> None:
    run = _preview(monkeypatch, count=100)
    assert not run.result.outputs[0].warnings
    checked = asyncio.run(actions.validate_definitions(*run.args, run.result.dry_run_id, COLUMNS))
    assert checked.valid
    evidence = run.record.await_args.args[-1]
    payload = json.loads(run.storage.get_object.return_value)
    assert payload["truncated"] is False
    assert evidence["output_checksum"] == payload["output_checksum"]


@pytest.mark.parametrize(
    ("last_sample", "message"),
    [
        ({"raw_id": 1.0, "region": " 华北 "}, "重复"),
        ({"raw_id": "非数字", "region": "华北"}, "无法按该类型解析"),
        ({"raw_id": None, "region": "华北"}, "为空"),
        ({"raw_id": 100, "region": "华北", "new_key": True}, "缺少查询输出列"),
    ],
)
def test_invalid_last_sample_blocks_publish(
    monkeypatch: pytest.MonkeyPatch, last_sample: dict[str, Any], message: str
) -> None:
    rows = [{"raw_id": i, "region": "华北"} for i in range(1, 102)]
    rows[99] = last_sample
    run = _preview(monkeypatch, rows=rows)
    checked = asyncio.run(actions.validate_definitions(*run.args, run.result.dry_run_id, COLUMNS))
    assert not checked.valid
    assert any(message in error.message for error in checked.errors)
    assert all("全量" not in error.message for error in checked.errors)
    run.record.assert_awaited_once_with(*run.args, None)


def test_revalidating_checks_structure_and_nullability_on_same_sample(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [{"raw_id": 1, "region": None}] * 101
    run = _preview(monkeypatch, rows=rows)
    definitions = [dict(column, is_primary_key=False) for column in COLUMNS]
    run_id = run.result.dry_run_id
    checked = asyncio.run(actions.validate_definitions(*run.args, run_id, definitions))
    assert checked.valid
    assert run.record.await_args.args[-1] is not None
    definitions[1]["nullable"] = False
    checked = asyncio.run(actions.validate_definitions(*run.args, run_id, definitions))
    assert not checked.valid
    assert any("不允许为空" in error.message for error in checked.errors)
    assert all("全量" not in error.message for error in checked.errors)
    run.record.assert_awaited_with(*run.args, None)
    definitions[1]["source_key"] = "unknown_column"
    checked = asyncio.run(actions.validate_definitions(*run.args, run_id, definitions))
    assert not checked.valid
    assert any("unknown_column" in error.message for error in checked.errors)


def test_empty_sql_preview_cannot_authorize_publish(monkeypatch: pytest.MonkeyPatch) -> None:
    run = _preview(monkeypatch, rows=[])
    checked = asyncio.run(actions.validate_definitions(*run.args, run.result.dry_run_id, COLUMNS))
    assert not checked.valid
    assert any("试运行结果为空" in issue.message for issue in checked.errors)
    run.record.assert_awaited_once_with(*run.args, None)


@pytest.mark.parametrize("count", [100, 101])
def test_legacy_preview_without_column_types_remains_valid(
    monkeypatch: pytest.MonkeyPatch, count: int
) -> None:
    run = _preview(monkeypatch, count=count)
    payload = json.loads(run.storage.get_object.return_value)
    payload["outputs"][0]["meta"] = {"sql_sample": True} if payload["truncated"] else {}
    payload["output_checksum"] = contract.canonical_json_hash(payload["outputs"])
    run.storage.get_object.return_value = json.dumps(payload).encode()
    checked = asyncio.run(actions.validate_definitions(*run.args, run.result.dry_run_id, COLUMNS))
    assert checked.valid
    evidence = run.record.await_args.args[-1]
    assert evidence["output_checksum"] == payload["output_checksum"]
    run.context.return_value = replace(run.context.return_value, attestation=evidence)
    asyncio.run(actions.publish(*run.args, enable=True))
    run.publish.assert_awaited_once_with(*run.args, True, evidence)


@pytest.mark.parametrize(
    "change",
    [
        "query",
        "connection",
        "dry_run_id",
        "checksum",
        "column_types",
        "truncated",
        "expired",
        "denied",
        "timeout",
    ],
)
def test_stale_or_inaccessible_preview_prevents_attestation(
    monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    run = _preview(monkeypatch)
    payload = json.loads(run.storage.get_object.return_value)
    if change == "query":
        context = run.context.return_value
        sql = dict(context.definition["sql"], query="SELECT 1")
        definition = {"engine": "sql", "sql": sql}
        run.context.return_value = replace(context, definition=definition)
    elif change == "connection":
        run.source.connection_version += 1
    elif change == "dry_run_id":
        payload["dry_run_id"] = str(uuid4())
    elif change == "checksum":
        payload["outputs"][0]["rows"][0]["raw_id"] = 999
    elif change == "column_types":
        payload["outputs"][0]["meta"]["raw_column_types"]["raw_id"] = "timestamp"
    elif change == "truncated":
        payload["truncated"] = False
    elif change == "expired":
        run.storage.get_object.side_effect = ObjectStorageUnavailable("已过期")
    elif change == "denied":
        run.require_use.side_effect = AgentException.message("数据源授权已撤销", status_code=403)
    elif change == "timeout":
        run.require_use.side_effect = DatabaseTimeoutError("事务超时")
    run.storage.get_object.return_value = json.dumps(payload).encode()
    expected = DatabaseTimeoutError if change == "timeout" else AgentException
    with pytest.raises(expected) as exc:
        asyncio.run(actions.validate_definitions(*run.args, run.result.dry_run_id, COLUMNS))
    if change == "denied":
        assert exc.value.status_code == 403
    run.record.assert_not_awaited()


@pytest.mark.parametrize(
    "change",
    [
        "checksum",
        "sample",
        "column_types",
        "truncated",
        "expired",
        "denied",
        "execution",
        "columns",
    ],
)
def test_publish_requires_bound_preview_and_current_access(
    monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    run = _preview(monkeypatch)
    checked = asyncio.run(actions.validate_definitions(*run.args, run.result.dry_run_id, COLUMNS))
    assert checked.valid
    evidence = run.record.await_args.args[-1]
    payload = json.loads(run.storage.get_object.return_value)
    if change == "checksum":
        evidence["output_checksum"] = "0" * 64
    elif change in {"sample", "column_types"}:
        if change == "sample":
            payload["outputs"][0]["rows"][0]["raw_id"] = 999
        else:
            payload["outputs"][0]["meta"]["raw_column_types"]["raw_id"] = "timestamp"
        # 即使替换后重算了对象中的校验和，也不能沿用旧发布凭证。
        payload["output_checksum"] = contract.canonical_json_hash(payload["outputs"])
    elif change == "truncated":
        payload["truncated"] = False
    elif change == "expired":
        run.storage.get_object.side_effect = ObjectStorageUnavailable("已过期")
    elif change == "denied":
        run.require_use.side_effect = AgentException.message("数据源授权已撤销", status_code=403)
    elif change == "execution":
        payload["engine_meta"]["execution_hash"] = "0" * 64
    elif change == "columns":
        run.context.return_value = replace(run.context.return_value, definitions=tuple(COLUMNS[:1]))
    run.storage.get_object.return_value = json.dumps(payload).encode()
    run.context.return_value = replace(run.context.return_value, attestation=evidence)
    with pytest.raises(AgentException) as exc:
        asyncio.run(actions.publish(*run.args, enable=True))
    if change == "denied":
        assert exc.value.status_code == 403
    else:
        run.invalidate.assert_awaited_once()
    run.publish.assert_not_awaited()


@pytest.mark.parametrize("engine", ["python", "n8n"])
def test_non_sql_engines_still_reject_truncated_outputs(
    monkeypatch: pytest.MonkeyPatch, engine: str
) -> None:
    run = _preview(monkeypatch)
    context = run.context.return_value
    run.context.return_value = replace(context, engine=engine, definition={"engine": engine})
    payload = json.loads(run.storage.get_object.return_value)
    payload["engine_meta"] = {"workflow_evidence": {"revision": "1"}}
    payload["outputs"][0]["source"]["kind"] = engine
    payload["outputs"][0]["meta"] = {}
    payload["output_checksum"] = contract.canonical_json_hash(payload["outputs"])
    run.storage.get_object.return_value = json.dumps(payload).encode()
    checked = asyncio.run(actions.validate_definitions(*run.args, run.result.dry_run_id, COLUMNS))
    assert not checked.valid
    assert any("暂存上限" in issue.message for issue in checked.errors)
    run.record.assert_awaited_once_with(*run.args, None)


def test_record_attestation_rechecks_locked_draft() -> None:
    async def verify() -> None:
        workspace_id, user_id = uuid4(), uuid4()
        async with _pipeline_db() as db:
            original = {"engine": "sql", "sql": {"query": QUERY}}
            draft = PipelineRecord(
                workspace_id=workspace_id,
                created_by_user_id=user_id,
                name="员工",
                engine="sql",
                definition=original,
            )
            db.add(draft)
            await db.flush()
            evidence = {"engine": "sql", "execution_hash": contract.execution_hash(original, None)}
            # 模拟已更新的草稿与会话中仍被持有的旧 ORM 实例。
            changed = {"engine": "sql", "sql": {"query": "SELECT 1"}}
            stmt = update(PipelineRecord).where(PipelineRecord.id == draft.id)
            stmt = stmt.values(definition=changed).execution_options(synchronize_session=False)
            await db.execute(stmt)
            assert draft.definition == original
            with pytest.raises(AgentException, match="校验期间 SQL 或数据源已变更"):
                await service.record_pipeline_attestation(
                    db, workspace_id, user_id, draft.id, evidence
                )
            assert draft.definition == changed
            assert draft.validation_attestation is None

    asyncio.run(verify())


def test_one_postgresql_preview_survives_validation_save_and_publish(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def verify() -> None:
        workspace_id, user_id = uuid4(), uuid4()
        source = DataSourceRecord(id=uuid4(), source_type="postgresql", connection_version=2)
        use = AsyncMock(return_value=source)
        monkeypatch.setattr(actions.datasource_service, "require_use", use)
        storage = AsyncMock()
        monkeypatch.setattr(actions, "object_storage", storage)
        query = "SELECT n AS raw_id, '华北' AS region FROM generate_series(1, 456000) n"
        sql = {"data_source_id": str(source.id), "query": query}
        definition = {"engine": "sql", "sql": sql}
        async with _pipeline_db() as db:
            # _pipeline_db 已确认使用独立测试库。源查询也只允许在该库上开启一次连接。
            url = make_url(settings.test_database_url)
            options = url.translate_connect_args(username="user", database="dbname")
            options.update(url.query)
            options.update(connect_args(settings))

            async def connect() -> psycopg.AsyncConnection:
                return await psycopg.AsyncConnection.connect(autocommit=True, **options)

            open_source = AsyncMock(side_effect=connect)
            monkeypatch.setattr(source_actions.SourceConnection, "from_record", lambda row: row)
            monkeypatch.setattr(source_actions.PostgreSQLAdapter, "_connect", open_source)
            create = PipelineCreate(name="员工", definition=definition)
            draft = await service.create_pipeline(db, workspace_id, user_id, create)
            args = (db, workspace_id, user_id, draft.id)
            await db.commit()
            preview = await actions.dry_run(*args, max_rows=100)
            assert preview.rows_out == 100
            assert preview.outputs[0].raw_column_types == {"raw_id": "integer", "region": "string"}
            open_source.assert_awaited_once()
            open_source.side_effect = AssertionError("校验及发布期间禁止再次取数")
            storage.get_object.return_value = storage.put_object.await_args.args[1]
            checked = await actions.validate_definitions(*args, preview.dry_run_id, COLUMNS)
            assert checked.valid
            await db.commit()
            update_body = PipelineUpdate(definition=definition, column_definitions=COLUMNS)
            await service.update_pipeline(*args, update_body)
            await db.commit()
            current = await service.read_pipeline_context(*args)
            assert current.attestation is not None
            payload = json.loads(storage.get_object.return_value)
            assert payload["truncated"] is True
            metadata = payload["outputs"][0]["meta"]
            assert metadata["raw_column_types"] == preview.outputs[0].raw_column_types
            assert current.attestation["output_checksum"] == payload["output_checksum"]
            published = await actions.publish(*args, enable=True)
            assert published.status == "published"
            assert published.enabled
            open_source.assert_awaited_once()
            storage.put_object.assert_awaited_once()

    asyncio.run(verify())
