"""任务池增量水位和入库策略的配置、运行及审计。"""

import asyncio
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

import database.registry  # noqa: F401
from core.errors import AgentException
from dataset.models import PipelineRecord, PipelineRunRecord, PipelineTaskRecord
from dataset.tasks.ingest import IngestBaseline, IngestOutcome, LakeIngest, StagedIngest
from dataset.tasks.repository import TaskRepository
from dataset.tasks.schemas import PipelineTaskCreate, PipelineTaskUpdate, TaskTrigger
from dataset.tasks.service import RunPrecheck, RunTicket, TaskService

type TaskContext = tuple[TaskService, PipelineTaskRecord, PipelineRecord]


@pytest.fixture
def context(monkeypatch: pytest.MonkeyPatch) -> TaskContext:
    column = {
        "field_key": "id",
        "source_key": "raw_id",
        "field_type": "integer",
        "is_primary_key": True,
    }
    pipeline = PipelineRecord(
        id=uuid4(),
        name="员工",
        status="published",
        enabled=True,
        engine="python",
        definition={},
        column_definitions=[column],
    )
    task = PipelineTaskRecord(
        id=uuid4(),
        workspace_id=uuid4(),
        pipeline_id=pipeline.id,
        name="同步员工",
        status="idle",
        enabled=True,
        schedule_version=1,
        created_by_user_id=uuid4(),
        write_mode="upsert",
        schedule_type="INTERVAL",
        interval_seconds=60,
        cursor_column="id",
        last_cursor_value="99",
    )
    service = TaskService(MagicMock(spec=AsyncSession))
    service.repo = AsyncMock(spec=TaskRepository)
    service.repo.get.return_value = task
    service.repo.claimable.return_value = task
    service.repo.run_for_trigger.return_value = None
    service.repo.pipeline.return_value = pipeline
    service.repo.pipelines.return_value = {pipeline.id: pipeline}
    service.repo.latest_runs.return_value = {}
    service.repo.snapshot.return_value = pipeline
    baseline = IngestBaseline(None, None, "员工 curated")
    monkeypatch.setattr(LakeIngest, "baseline", AsyncMock(return_value=baseline))
    run = PipelineRunRecord(
        id=uuid4(), task_id=task.id, pipeline_id=pipeline.id, status="running", stats={}
    )
    service.repo.run.return_value = run
    service.repo.add.return_value = run
    return service, task, pipeline


def _trigger(task: PipelineTaskRecord, *, full_refresh: bool = False) -> TaskTrigger:
    return TaskTrigger(
        workspace_id=task.workspace_id,
        task_id=task.id,
        trigger_id=str(uuid4()),
        trigger_type="scheduled",
        schedule_version=task.schedule_version,
        full_refresh=full_refresh,
        dispatched_at=datetime.now(UTC),
    )


@pytest.mark.parametrize("invalid", [0, -5, 1.5, True, "1000", 2_147_483_648])
def test_run_limit_requires_positive_integer(invalid: object) -> None:
    with pytest.raises(ValidationError, match="max_rows_per_run"):
        PipelineTaskUpdate.model_validate({"max_rows_per_run": invalid})
    values = {
        "name": "上限校验",
        "description": "增量同步",
        "pipeline_id": uuid4(),
        "max_rows_per_run": invalid,
    }
    with pytest.raises(ValidationError, match="max_rows_per_run"):
        PipelineTaskCreate.model_validate(values)


@pytest.mark.parametrize(
    ("engine", "cursor", "has_key", "parameters", "expected"),
    [
        ("sql", "id", True, {}, 10_000),
        ("sql", "id", True, {"max_rows_per_run": None}, None),
        ("sql", "id", True, {"max_rows_per_run": 250}, 250),
        ("sql", "", True, {}, None),
        ("sql", "id", False, {}, None),
        ("python", "id", True, {}, None),
        ("n8n", "id", True, {}, None),
    ],
)
def test_new_task_run_limit_default_and_opt_out(
    context: TaskContext,
    engine: str,
    cursor: str,
    has_key: bool,
    parameters: dict[str, int | None],
    expected: int | None,
) -> None:
    service, task, pipeline = context
    pipeline.engine = engine
    pipeline.column_definitions[0]["is_primary_key"] = has_key

    async def persist(record: PipelineTaskRecord) -> PipelineTaskRecord:
        record.id = uuid4()
        return record

    service.repo.add.side_effect = persist
    create = PipelineTaskCreate(
        name="分次同步",
        description="按水位同步",
        pipeline_id=pipeline.id,
        cursor_column=cursor,
        write_mode="append",
        **parameters,
    )
    item = asyncio.run(service.create(task.workspace_id, uuid4(), create))
    assert item.max_rows_per_run == expected
    assert item.pipeline_engine == engine


@pytest.mark.parametrize(
    ("engine", "cursor", "key", "mode", "error"),
    [
        ("sql", "", True, "append", "增量字段"),
        ("sql", "id", False, "append", "主键"),
        ("sql", "id", True, "overwrite", "全量覆盖"),
        ("python", "id", True, "append", "SQL"),
        ("n8n", "id", True, "append", "SQL"),
    ],
)
def test_cannot_limit_a_task_without_safe_resume(
    context: TaskContext, engine: str, cursor: str, key: bool, mode: str, error: str
) -> None:
    service, task, pipeline = context
    pipeline.engine = engine
    pipeline.column_definitions[0]["is_primary_key"] = key
    task.cursor_column = cursor
    task.write_mode = mode
    update = PipelineTaskUpdate(max_rows_per_run=50)
    with pytest.raises(AgentException, match=error):
        asyncio.run(service.update(task.workspace_id, task.id, update))
    assert task.max_rows_per_run is None
    task.max_rows_per_run = 50
    result = asyncio.run(service.begin_run(_trigger(task)))
    assert isinstance(result, RunPrecheck)
    assert result.status == "failed" and error in result.error
    assert task.last_cursor_value == "99"
    service.repo.add.assert_not_awaited()


def test_editing_limit_invalidates_old_trigger_but_preserves_watermark(
    context: TaskContext,
) -> None:
    service, task, pipeline = context
    pipeline.engine = "sql"
    task.max_rows_per_run = 500
    task.cursor_key = ["55"]
    queued = _trigger(task)
    for update in (PipelineTaskUpdate(name="更名"), PipelineTaskUpdate(max_rows_per_run=500)):
        result = asyncio.run(service.update(task.workspace_id, task.id, update))
        assert result.max_rows_per_run == 500
        assert task.schedule_version == 1
    limit = PipelineTaskUpdate(max_rows_per_run=1000)
    result = asyncio.run(service.update(task.workspace_id, task.id, limit))
    assert result.max_rows_per_run == 1000
    assert task.schedule_version == 2
    assert task.cursor_key == ["55"] and task.last_cursor_value == "99"
    skipped = asyncio.run(service.begin_run(queued))
    assert isinstance(skipped, RunPrecheck) and skipped.status == "skipped"
    clear = PipelineTaskUpdate(max_rows_per_run=None)
    result = asyncio.run(service.update(task.workspace_id, task.id, clear))
    assert result.max_rows_per_run is None and task.cursor_key is None
    assert task.schedule_version == 3 and task.last_cursor_value == "99"


def test_incremental_overwrite_rejected_on_create_and_update(context: TaskContext) -> None:
    service, task, pipeline = context
    service.repo.add.return_value = task
    create = PipelineTaskCreate(
        name="增量任务",
        description="同步员工",
        pipeline_id=pipeline.id,
        cursor_column="id",
        write_mode="overwrite",
    )
    with pytest.raises(AgentException, match="全量覆盖"):
        asyncio.run(service.create(task.workspace_id, uuid4(), create))
    update = PipelineTaskUpdate(write_mode="overwrite")
    with pytest.raises(AgentException, match="全量覆盖"):
        asyncio.run(service.update(task.workspace_id, task.id, update))
    service.repo.add.assert_not_awaited()
    assert task.write_mode == "upsert"
    assert task.last_cursor_value == "99"


def test_changing_to_overwrite_with_cleared_cursor_is_allowed(context: TaskContext) -> None:
    service, task, _ = context
    update = PipelineTaskUpdate(write_mode="overwrite", cursor_column="")
    result = asyncio.run(service.update(task.workspace_id, task.id, update))
    assert result.write_mode == "overwrite"
    assert result.cursor_column == ""
    assert result.last_cursor_value == ""


@pytest.mark.parametrize("full_refresh", [False, True])
def test_legacy_overwrite_with_cursor_requires_explicit_full_refresh(
    context: TaskContext, full_refresh: bool
) -> None:
    service, task, _ = context
    task.write_mode = "overwrite"
    result = asyncio.run(service.begin_run(_trigger(task, full_refresh=full_refresh)))
    if full_refresh:
        assert isinstance(result, RunTicket)
        assert result.run_params["cursor_since"] == ""
        return
    assert isinstance(result, RunPrecheck)
    assert result.status == "failed"
    assert "全量覆盖" in result.error
    assert task.execution_token is None
    assert task.last_cursor_value == "99"
    service.repo.add.assert_not_awaited()


def test_missing_cursor_column_stops_scheduled_run_before_reading_source(
    context: TaskContext,
) -> None:
    service, task, _ = context
    task.cursor_column = "unknown"
    result = asyncio.run(service.begin_run(_trigger(task)))
    assert isinstance(result, RunPrecheck)
    assert result.status == "failed"
    assert "不在流水线发布契约中" in result.error
    assert task.last_cursor_value == "99"
    service.repo.add.assert_not_awaited()


@pytest.mark.parametrize("rebind", [False, True])
def test_rebinding_resets_cursor_even_if_new_column_has_the_same_name(
    context: TaskContext, rebind: bool
) -> None:
    service, task, pipeline = context
    if rebind:
        task.pipeline_id = uuid4()
    update = PipelineTaskUpdate(pipeline_id=pipeline.id, cursor_column="id")
    result = asyncio.run(service.update(task.workspace_id, task.id, update))
    assert result.pipeline_id == pipeline.id
    assert result.last_cursor_value == ("" if rebind else "99")


@pytest.mark.parametrize(
    ("candidate", "full_refresh", "skipped", "rebound", "expected", "audited"),
    [
        ("100", False, False, False, "100", "100"),
        ("9", False, False, False, "99", "99"),
        ("9", True, False, False, "9", "9"),
        (None, True, True, False, "99", None),
        (None, False, False, False, "99", None),
        ("101", False, False, True, "", None),
    ],
)
def test_run_records_only_the_watermark_applied_to_the_bound_task(
    context: TaskContext,
    monkeypatch: pytest.MonkeyPatch,
    candidate: str | None,
    full_refresh: bool,
    skipped: bool,
    rebound: bool,
    expected: str,
    audited: str | None,
) -> None:
    service, task, _ = context
    ticket = asyncio.run(service.begin_run(_trigger(task, full_refresh=full_refresh)))
    assert isinstance(ticket, RunTicket)
    if rebound:
        task.pipeline_id = uuid4()
        task.last_cursor_value = ""
    outcome = IngestOutcome(
        output={"watermark_after": candidate, "rows_in": 0 if skipped else 2},
        curated_dataset_id=uuid4(),
        dataset_version_id=None if skipped else uuid4(),
        rows_out=0 if skipped else 1,
        lake_rows=100,
        watermark=candidate,
        skipped=skipped,
    )
    ingest = AsyncMock(return_value=outcome)
    monkeypatch.setattr(LakeIngest, "ingest", ingest)
    staged = MagicMock(spec=StagedIngest)
    if rebound:
        with pytest.raises(AgentException, match="任务配置已变更"):
            asyncio.run(service.complete_run(ticket, staged, {}, [], None))
        ingest.assert_not_awaited()
        assert task.last_cursor_value == expected
        return
    asyncio.run(service.complete_run(ticket, staged, {}, [], None))
    assert task.last_cursor_value == expected
    stats = service.repo.run.return_value.stats
    assert stats["rows_in"] == outcome.output["rows_in"]
    assert stats["rows_out"] == outcome.rows_out
    assert stats.get("watermark_after") == audited
    assert stats["meta"]["outputs"][0].get("watermark_after") == audited


@pytest.mark.parametrize(
    ("field_type", "message"),
    [("json", "必须是数值"), ("boolean", "必须是数值"), ("timestamp", "相同时间戳")],
)
def test_reject_unsafe_sql_cursor_on_save_and_run(
    context: TaskContext, field_type: str, message: str
) -> None:
    service, task, pipeline = context
    task.write_mode = "append"
    pipeline.engine = "sql"
    pipeline.column_definitions[0].update(is_primary_key=False, field_type=field_type)
    with pytest.raises(AgentException, match=message):
        update = PipelineTaskUpdate(cursor_column="id")
        asyncio.run(service.update(task.workspace_id, task.id, update))
    result = asyncio.run(service.begin_run(_trigger(task)))
    assert isinstance(result, RunPrecheck)
    assert result.status == "failed" and message in result.error
    assert task.last_cursor_value == "99"
    service.repo.add.assert_not_awaited()


@pytest.mark.parametrize("mode", ["append", "append_dedup"])
def test_recovering_old_keyless_watermark_requires_deduplication(
    context: TaskContext, mode: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("datasource.service.task_source", AsyncMock(return_value=(MagicMock(), 1)))
    service, task, pipeline = context
    task.write_mode = mode
    pipeline.engine = "sql"
    pipeline.column_definitions[0]["is_primary_key"] = False
    service.repo.last_watermark_stats.return_value = {
        "run_params": {"cursor_column": "id"},
        "watermark_after": "9",
    }
    result = asyncio.run(service.begin_run(_trigger(task)))
    assert task.last_cursor_value == "99"
    if mode == "append":
        assert isinstance(result, RunPrecheck)
        assert result.status == "failed" and "追加去重" in result.error
        service.repo.add.assert_not_awaited()
    else:
        assert isinstance(result, RunTicket)
        assert result.run_params["recover_legacy_cursor"]
        assert result.run_params["cursor_since"] == ""
