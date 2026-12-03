"""数据任务池 D4 的测试（docs/data-integration-design.html「D4 数据任务池」）。

Cron、主键仲裁等纯逻辑直接测；任务流程用真实 PostgreSQL，沙箱执行器、对象存储、NATS 发布用替身，
n8n 用 test_pipeline_n8n_pg 的假服务。执行进程的消息处理函数直接调用，覆盖领取租约、前置检查、
四种入库方式、软删除、空输出保护、水位、执行记录与审计、对账、流水线关联约束与接口。
"""

from datetime import UTC, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from core import object_storage, task_queue
from core.errors import AgentException
from core.task_queue import TaskQueueUnavailable
from dataset import lake
from dataset.curated import list_curated_page
from dataset.models import (
    DatasetRecord,
    DatasetVersionRecord,
    PipelineFileAssetRecord,
    PipelineRecord,
    PipelineRunRecord,
    PipelineTaskRecord,
)
from dataset.pipeline import actions as pipeline_actions
from dataset.pipeline import service as pipeline_scripts
from dataset.pipeline.actions import PipelineEngineError, ScriptRun
from dataset.pipeline.schemas import PipelineCreate, PipelineUpdate
from dataset.rows import parse_primary_key
from dataset.tasks import actions as task_actions
from dataset.tasks import ingest
from dataset.tasks import service as task_scripts
from dataset.tasks.schemas import PipelineTaskCreate, PipelineTaskUpdate
from tests.test_ontology_flow_pg import env  # noqa: F401
from tests.test_pipeline_n8n_pg import DEFS as N8N_DEFS
from tests.test_pipeline_n8n_pg import n8n  # noqa: F401
from tests.test_pipeline_pg import _Store

pytestmark = pytest.mark.anyio

_SHANGHAI = ZoneInfo("Asia/Shanghai")
ROWS = [{"id": 1, "name": "A", "amount": 100.5}, {"id": 2, "name": "B", "amount": 200.0}]


def _field(source: str, key: str, name: str, type_: str, *, pk: bool = False) -> dict:
    return {
        "source_key": source,
        "field_key": key,
        "field_name": name,
        "field_type": type_,
        "is_primary_key": pk,
        "nullable": not pk,
    }


DEFS = [
    _field("id", "id", "编号", "integer", pk=True),
    _field("name", "title", "名称", "string"),
    _field("amount", "amount", "金额", "float"),
]
SOFT_DEFS = [
    _field("id", "id", "编号", "integer", pk=True),
    _field("name", "title", "名称", "string"),
    _field("flag", "flag", "删除标记", "string"),
]
KEYLESS_DEFS = [_field("a", "a", "A", "integer"), _field("b", "b", "B", "string")]


# ------------------------------------------------------------------ 纯逻辑


def test_cron_follows_standard_crontab() -> None:
    assert task_actions._day_of_week("1-5") == "mon,tue,wed,thu,fri"
    assert task_actions._day_of_week("0,7") == "sun"
    assert task_actions._day_of_week("*/2") == "sun,tue,thu,sat"
    assert task_actions._day_of_week("MON-FRI") == "mon-fri"
    start = datetime(2026, 12, 2, tzinfo=_SHANGHAI)  # 周三
    sunday = task_actions.cron_trigger("0 9 * * 0").get_next_fire_time(None, start)
    assert sunday.weekday() == 6 and sunday.hour == 9
    assert sunday.utcoffset() == timedelta(hours=8)
    with pytest.raises(AgentException) as bad:
        task_actions.validate_cron("CRON", "0 25 * * *")
    assert bad.value.message.startswith("cron 表达式无效：")
    task_actions.validate_cron("CRON", "0 2 * *")  # 段数不对由数据层按参考顺序报错
    task_actions.validate_cron("MANUAL", "garbage")


def test_ingest_helpers() -> None:
    assert ingest.resolve_primary_key("d", "overwrite", ["id"], ["code"]) == (
        ["id"],
        "pipeline",
        "本次全量覆盖将重写湖中主键声明：code → id（原声明派生的实例身份将随重建作废）",
    )
    assert ingest.resolve_primary_key("d", "append", [], ["code"]) == (["code"], "lake", None)
    assert ingest.resolve_primary_key("d", "upsert", ["id"], []) == (["id"], "pipeline", None)
    assert ingest.resolve_primary_key("d", "overwrite", [], []) == ([], "", None)
    with pytest.raises(AgentException) as mismatch:
        ingest.resolve_primary_key("订单", "upsert", ["id"], ["code"])
    assert mismatch.value.message.startswith(
        "数据集「订单」湖中已声明主键 ['code']，与流水线契约的 ['id'] 不一致。"
    )
    assert ingest.soft_deleted(" 是 ") and ingest.soft_deleted("TRUE")
    assert not ingest.soft_deleted(None) and not ingest.soft_deleted("0")
    assert ingest.slim_row({"content": "x", "a": "y" * 250, "b": {"k": 1}}) == {
        "a": "y" * 200 + "…",
        "b": '{"k": 1}',
    }
    with pytest.raises(AgentException) as mode:
        ingest.normalize_write_mode("merge")
    assert mode.value.message.startswith("不支持的入库方式「merge」。")


# ------------------------------------------------------------------ 夹具


@pytest.fixture
def runner(monkeypatch: pytest.MonkeyPatch):
    store = _Store()
    state: dict[str, Any] = {"rows": list(ROWS), "error": None, "engine_error": None, "params": []}

    async def run_python(script: str, *, timeout: int, params=None, cancel=None) -> ScriptRun:
        state["params"].append(params)
        if state["engine_error"]:
            raise PipelineEngineError(state["engine_error"])
        return ScriptRun(
            rows=[dict(row) for row in state["rows"]],
            stdout="ok\n",
            error=state["error"],
            traceback="",
            duration_ms=7,
        )

    async def remove(key: str) -> None:
        store.objects.pop(key, None)

    monkeypatch.setattr(pipeline_actions, "run_python", run_python)
    monkeypatch.setattr(object_storage, "put_object", store.put)
    monkeypatch.setattr(object_storage, "get_object", store.get)
    monkeypatch.setattr(object_storage, "remove_object", remove)
    monkeypatch.setattr(object_storage, "remove_prefix", store.remove_prefix)
    return state


@pytest.fixture
def queue(monkeypatch: pytest.MonkeyPatch):
    sent: list[tuple[str, dict, str]] = []
    state = {"down": False}

    async def publish(name: str, payload: dict, msg_id: str) -> None:
        if state["down"]:
            raise TaskQueueUnavailable("down")
        sent.append((name, dict(payload), msg_id))

    monkeypatch.setattr(task_queue, "publish", publish)
    return sent, state


async def _published_python(uow, ws: int, user_id: int, state, name: str, defs, rows) -> int:
    state["rows"] = rows
    created = await uow.write(
        pipeline_scripts.create_pipeline,
        ws,
        user_id,
        PipelineCreate(name=name, description="d", definition={"engine": "python", "python": {}}),
    )
    await pipeline_actions.save_script(uow, ws, user_id, created.id, "result = []")
    dry = await pipeline_actions.dry_run(uow, ws, user_id, created.id, 100)
    checked = await pipeline_actions.validate_definitions(
        uow, ws, user_id, created.id, dry.dry_run_id, defs
    )
    assert checked.valid, checked.errors
    await uow.write(
        pipeline_scripts.update_pipeline,
        ws,
        user_id,
        created.id,
        PipelineUpdate(column_definitions=defs),
    )
    await pipeline_actions.publish(uow, ws, user_id, created.id, True)
    return created.id


def _body(pipeline_id: int, **overrides: Any) -> PipelineTaskCreate:
    return PipelineTaskCreate(
        **{
            "name": "订单入湖",
            "description": "每天同步订单",
            "pipeline_id": pipeline_id,
            **overrides,
        }
    )


async def _run(uow, ws: int, task_id: int, trigger_type: str = "manual", full: bool = False):
    await task_actions.handle_task_message(
        uow,
        {
            "workspace_id": ws,
            "task_id": task_id,
            "trigger_type": trigger_type,
            "full_refresh": full,
        },
    )
    return await task_actions.read_task(uow, ws, task_id)


def _snapshot(db: Session, pipeline_id: int) -> dict[str, Any]:
    """产物数据集的声明、最新版本与湖内全部行。"""
    dataset = db.scalars(
        select(DatasetRecord).where(DatasetRecord.producer_pipeline_id == pipeline_id)
    ).first()
    if dataset is None:
        return {}
    versions = list(
        db.scalars(
            select(DatasetVersionRecord)
            .where(DatasetVersionRecord.dataset_id == dataset.id)
            .order_by(DatasetVersionRecord.version_no)
        )
    )
    primary_key = parse_primary_key(dataset.primary_key)
    rows = lake.read_rows(db, dataset.id, dict(dataset.lake_columns or {}), primary_key)
    return {
        "id": dataset.id,
        "name": dataset.name,
        "source": dataset.source,
        "primary_key": dataset.primary_key,
        "write_mode": dataset.write_mode,
        "quality": float(dataset.quality_score) if dataset.quality_score is not None else None,
        "columns": [item["name"] for item in dataset.columns],
        "versions": [(item.version_no, item.review_status, item.rowcount) for item in versions],
        "rows": rows,
    }


def _histories(db: Session, ws: int, task_id: int | None, **kw: Any):
    return task_scripts.list_task_histories(
        db,
        ws,
        task_id,
        kw.get("page", 1),
        kw.get("page_size", 10),
        kw.get("status"),
        kw.get("trigger_type"),
        kw.get("created_from"),
        kw.get("created_to"),
        kw.get("search", ""),
        kw.get("pipeline_id"),
    )


def _force(db: Session, pipeline_id: int, **values: Any) -> None:
    pipeline = db.get(PipelineRecord, pipeline_id)
    for key, value in values.items():
        setattr(pipeline, key, value)
    db.flush()


def _expire_lease(db: Session, task_id: int) -> None:
    task = db.get(PipelineTaskRecord, task_id)
    task.lease_expires_at = datetime.now(UTC) - timedelta(minutes=1)
    db.flush()


def _run_status(db: Session, task_id: int) -> list[tuple[str, str | None]]:
    runs = db.scalars(
        select(PipelineRunRecord)
        .where(PipelineRunRecord.task_id == task_id)
        .order_by(PipelineRunRecord.id)
    )
    return [(run.status, run.error_log) for run in runs]


# ------------------------------------------------------------------ 任务管理


async def test_task_crud_validation_and_pipeline_locks(env, runner, queue) -> None:  # noqa: F811
    uow, (user_id, ws) = env
    pid = await _published_python(uow, ws, user_id, runner, "订单取数", DEFS, ROWS)
    draft = await uow.write(
        pipeline_scripts.create_pipeline,
        ws,
        user_id,
        PipelineCreate(name="草稿流水线", definition={"engine": "python", "python": {}}),
    )

    async def rejected(body: PipelineTaskCreate) -> str:
        with pytest.raises(AgentException) as exc:
            await task_actions.create_task(uow, ws, user_id, body)
        return exc.value.message

    assert await rejected(_body(0)) == "必须选择要调度的流水线"
    assert await rejected(_body(987654321)) == "所选流水线不存在"
    assert await rejected(_body(draft.id)) == (
        "流水线「草稿流水线」尚未发布，任务只能调度已发布的流水线。请先在流水线编辑向导中完成发布。"
    )
    assert await rejected(_body(pid, primary_key="title")) == (
        "数据任务不再定义主键；主键必须来自已发布流水线的数据契约（当前契约：id）"
    )
    assert await rejected(_body(pid, soft_delete_column="name")) == (
        "软删除列「name」不在流水线发布契约中"
    )
    assert await rejected(_body(pid, cursor_column="x")) == "增量游标列「x」不在流水线发布契约中"
    assert await rejected(_body(pid, schedule_type="CRON")) == "CRON 调度必须填写 cron 表达式"
    assert await rejected(_body(pid, schedule_type="CRON", cron_expression="0 2 * *")) == (
        "cron 表达式须为 5 段格式：分 时 日 月 周"
    )
    assert (
        await rejected(_body(pid, schedule_type="CRON", cron_expression="0 25 * * *"))
    ).startswith("cron 表达式无效：")
    assert await rejected(_body(pid, schedule_type="INTERVAL", interval_seconds=5)) == (
        "固定间隔调度的间隔必须 ≥ 10 秒"
    )

    created = await task_actions.create_task(
        uow,
        ws,
        user_id,
        _body(pid, cursor_column="id", schedule_type="CRON", cron_expression="0 2 * * *"),
    )
    assert created.primary_key == "id" and created.status == "idle" and created.enabled
    assert created.pipeline_name == "订单取数" and created.pipeline_status == "published"
    assert created.pipeline_version == 1 and created.last_impact is None
    assert created.next_run_at is not None and created.next_run_at.hour == 2
    page = await task_actions.list_tasks(
        uow, ws, search="订单取", status="", enabled=None, pipeline_id=None, page=1, page_size=10
    )
    assert [item.id for item in page.items] == [created.id]
    assert (
        await task_actions.list_tasks(
            uow, ws, search="", status="", enabled=False, pipeline_id=None, page=1, page_size=10
        )
    ).total == 0

    # 流水线：任务数、启停与归档锁定。
    pipeline = await uow.read(pipeline_scripts.read_pipeline, ws, pid)
    assert pipeline.task_count == 1
    with pytest.raises(AgentException) as locked:
        await pipeline_actions.set_enabled(uow, ws, user_id, pid, False)
    assert locked.value.status_code == 409
    assert locked.value.message == (
        "流水线「订单取数」已被 1 个数据任务关联（订单入湖），为避免影响任务调度，不允许更改启用状态。"
        "请先在数据任务池删除或改绑这些任务，解除关联后再操作。"
    )
    with pytest.raises(AgentException) as archived:
        await pipeline_actions.archive(uow, ws, user_id, pid)
    assert archived.value.message == (
        "流水线已被 1 个调度任务引用（订单入湖），请先在数据任务池删除或改绑这些任务。"
    )

    off = await task_actions.toggle_task(uow, ws, created.id, False)
    assert not off.enabled and off.next_run_at is None
    options = await uow.read(task_scripts.read_pipeline_options, ws)
    assert [(item.id, item.name, item.task_count) for item in options.items] == [
        (pid, "订单取数", 1)
    ]
    selectable = await uow.read(task_scripts.read_selectable_pipelines, ws)
    assert [item.id for item in selectable.items] == [pid]
    assert selectable.items[0].contract.primary_key == "id"
    assert [column.name for column in selectable.items[0].contract.columns] == [
        "id",
        "title",
        "amount",
    ]
    assert selectable.items[0].curated_datasets == []

    edited = await task_actions.update_task(
        uow,
        ws,
        created.id,
        PipelineTaskUpdate(name="订单每日入湖", schedule_type="INTERVAL", interval_seconds=60),
    )
    assert edited.name == "订单每日入湖" and edited.interval_seconds == 60
    with pytest.raises(AgentException) as stale:
        await task_actions.update_task(
            uow, ws, created.id, PipelineTaskUpdate(write_mode="upsert", soft_delete_column="x")
        )
    assert stale.value.message == "软删除列「x」不在流水线发布契约中"

    assert (await task_actions.delete_task(uow, ws, created.id)).status == "ok"
    with pytest.raises(AgentException) as gone:
        await task_actions.read_task(uow, ws, created.id)
    assert gone.value.status_code == 404
    assert (await uow.read(pipeline_scripts.read_pipeline, ws, pid)).task_count == 0
    assert (await pipeline_actions.archive(uow, ws, user_id, pid)).status == "archived"


# ------------------------------------------------------------------ 执行与入湖


async def test_overwrite_runs_histories_and_watermark(env, runner, queue) -> None:  # noqa: F811
    uow, (user_id, ws) = env
    sent, _ = queue
    pid = await _published_python(uow, ws, user_id, runner, "订单取数", DEFS, ROWS)
    task = await task_actions.create_task(uow, ws, user_id, _body(pid, cursor_column="id"))

    triggered = await task_actions.trigger(uow, ws, task.id, False)
    assert triggered.status == "triggered" and triggered.task_id == task.id
    name, message, msg_id = sent[-1]
    assert name == "pipeline.task.execute" and msg_id.startswith(f"pipeline.task:{task.id}:manual:")
    assert message["trigger_type"] == "manual" and message["workspace_id"] == ws
    first = await _run(uow, ws, task.id)
    assert first.status == "success" and first.last_rows == 2 and first.last_error == ""
    assert first.last_cursor_value == "2"
    assert first.last_impact is not None and first.last_impact.model_dump() == {
        "added": 2,
        "updated": 0,
        "deleted": 0,
    }
    assert runner["params"][-1] == {
        "cursor_column": "id",
        "cursor_since": "",
        "full_refresh": False,
    }
    snapshot = await uow.read(_snapshot, pid)
    assert snapshot["name"] == "订单取数 curated" and snapshot["source"] == "pipeline"
    assert snapshot["primary_key"] == "id" and snapshot["write_mode"] == "overwrite"
    assert snapshot["columns"] == ["id", "title", "amount"] and snapshot["quality"] == 100.0
    assert snapshot["versions"] == [(1, "pending_review", 2)]
    assert snapshot["rows"] == [
        {"id": "1", "title": "A", "amount": "100.5"},
        {"id": "2", "title": "B", "amount": "200"},
    ]

    runner["rows"] = [{"id": 1, "name": "A2", "amount": 100.5}, {"id": 3, "name": "C", "amount": 1}]
    second = await _run(uow, ws, task.id, "scheduled")
    assert second.last_impact.model_dump() == {"added": 1, "updated": 1, "deleted": 1}
    assert second.last_cursor_value == "3"
    assert runner["params"][-1]["cursor_since"] == "2"
    snapshot = await uow.read(_snapshot, pid)
    assert [row["id"] for row in snapshot["rows"]] == ["1", "3"]
    assert snapshot["versions"][-1] == (2, "pending_review", 2)

    histories = await uow.read(_histories, ws, task.id)
    assert [item.trigger_type for item in histories.items] == ["scheduled", "manual"]
    assert histories.items[0].lake_impact.model_dump() == {"added": 1, "updated": 1, "deleted": 1}
    assert histories.items[0].rows_out == 2 and histories.items[0].lake_rows == 2
    assert histories.items[0].config_snapshot["write_mode"] == "overwrite"
    manual = await uow.read(_histories, ws, task.id, trigger_type="manual")
    assert manual.total == 1
    with pytest.raises(AgentException) as window:
        await uow.read(
            _histories,
            ws,
            task.id,
            created_from=datetime.now(UTC),
            created_to=datetime.now(UTC) - timedelta(days=1),
        )
    assert window.value.message == "开始时间不能晚于结束时间"
    everything = await uow.read(_histories, ws, None, search="订单取数")
    assert everything.total == 2 and everything.items[0].task_name == "订单入湖"
    assert everything.items[0].pipeline_name == "订单取数"

    audit = await uow.read(task_scripts.read_run_audit, ws, task.id, histories.items[0].id)
    assert audit.run_params == {"cursor_column": "id", "cursor_since": "2", "full_refresh": False}
    assert audit.watermark_after == "3" and audit.pipeline.name == "订单取数"
    output = audit.outputs[0]
    assert output.version_no == 2 and output.curated_dataset_name == "订单取数 curated"
    assert output.lake_impact["keyed_by"] == ["id"] and output.lake_impact["total_before"] == 2
    assert output.lake_impact["updated_sample"] == [
        {
            "before": {"id": "1", "title": "A", "amount": "100.5"},
            "after": {"id": "1", "title": "A2", "amount": "100.5"},
        }
    ]
    assert output.output_sample[0] == {"id": 1, "title": "A2", "amount": 100.5}
    with pytest.raises(AgentException) as missing:
        await uow.read(task_scripts.read_run_audit, ws, task.id, 987654321)
    assert missing.value.message == "执行记录不存在"

    stats = await uow.read(task_scripts.read_task_stats, ws)
    assert (stats.total, stats.success, stats.enabled) == (1, 1, 1)
    assert (stats.today_runs, stats.today_errors, stats.total_runs) == (2, 0, 2)
    assert stats.trend_7d[-1].runs == 2 and len(stats.trend_7d) == 7
    assert stats.recent_runs[0].task_name == "订单入湖" and stats.recent_runs[0].rows_out == 2
    pipeline = await uow.read(pipeline_scripts.read_pipeline, ws, pid)
    assert pipeline.last_run_status == "success" and pipeline.target_curated_ids == [snapshot["id"]]
    selectable = await uow.read(task_scripts.read_selectable_pipelines, ws)
    assert selectable.items[0].curated_datasets[0].review_status == "pending_review"
    assert selectable.items[0].total_rows == 2

    # 全量回填：忽略水位，成功后水位取本次最大值（即使比旧水位小）。
    runner["rows"] = [{"id": 1, "name": "A2", "amount": 100.5}]
    third = await _run(uow, ws, task.id, full=True)
    assert runner["params"][-1] == {"cursor_column": "id", "cursor_since": "", "full_refresh": True}
    assert third.last_cursor_value == "1"
    # 改游标列清空水位；成品列表按任务筛选。
    edited = await task_actions.update_task(
        uow, ws, task.id, PipelineTaskUpdate(cursor_column="amount")
    )
    assert edited.last_cursor_value == "" and edited.cursor_column == "amount"
    curated = await uow.read(list_curated_page, ws, "", "", 1, 20, False, task.id)
    assert [item.id for item in curated] == [snapshot["id"]]
    assert await uow.read(list_curated_page, ws, "", "", 1, 20, False, -1) == []


async def test_upsert_soft_delete_append_and_skip_empty(env, runner, queue) -> None:  # noqa: F811
    uow, (user_id, ws) = env
    rows = [{"id": 1, "name": "A", "flag": ""}, {"id": 2, "name": "B", "flag": "是"}]
    pid = await _published_python(uow, ws, user_id, runner, "客户取数", SOFT_DEFS, rows)
    task = await task_actions.create_task(
        uow,
        ws,
        user_id,
        _body(pid, name="客户合并", write_mode="upsert", soft_delete_column="flag"),
    )
    first = await _run(uow, ws, task.id)
    assert first.status == "success", first.last_error
    snapshot = await uow.read(_snapshot, pid)
    assert snapshot["columns"] == ["id", "title", "flag", "__deleted__", "__deleted_at__"]
    deleted_at = snapshot["rows"][1]["__deleted_at__"]
    assert snapshot["rows"][1]["__deleted__"] == "True" and deleted_at
    assert snapshot["rows"][0]["__deleted__"] is None

    # 同样的输出再来一次：已删除行保留原删除时间，不算更新。
    again = await _run(uow, ws, task.id)
    assert again.last_impact.model_dump() == {"added": 0, "updated": 0, "deleted": 0}
    assert (await uow.read(_snapshot, pid))["rows"][1]["__deleted_at__"] == deleted_at

    # 复活第 2 行；第 1 行本次没出现，upsert 不删。
    runner["rows"] = [{"id": 2, "name": "B", "flag": ""}]
    revived = await _run(uow, ws, task.id)
    assert revived.last_impact.model_dump() == {"added": 0, "updated": 1, "deleted": 0}
    snapshot = await uow.read(_snapshot, pid)
    assert [row["id"] for row in snapshot["rows"]] == ["1", "2"]
    assert snapshot["rows"][1]["__deleted__"] is None

    # 追加：与湖内主键冲突即失败，资产不变。
    await task_actions.update_task(uow, ws, task.id, PipelineTaskUpdate(write_mode="append"))
    runner["rows"] = [{"id": 1, "name": "A", "flag": ""}, {"id": 9, "name": "Z", "flag": ""}]
    conflict = await _run(uow, ws, task.id)
    assert conflict.status == "failed"
    assert conflict.last_error.startswith(
        "数据集「客户取数 curated」合并后的全量数据存在主键重复（[{'id': '1'}]）。"
    )
    assert len((await uow.read(_snapshot, pid))["versions"]) == 3
    assert (await uow.read(_run_status, task.id))[-1][0] == "failed"
    pipeline = await uow.read(pipeline_scripts.read_pipeline, ws, pid)
    assert pipeline.last_run_status == "failed" and pipeline.last_run_error == conflict.last_error

    # 去重追加：与湖内整行相同的行先剔除，剩下的按追加处理；同主键不同内容仍算冲突。
    await task_actions.update_task(uow, ws, task.id, PipelineTaskUpdate(write_mode="append_dedup"))
    dedup = await _run(uow, ws, task.id)
    assert dedup.status == "success", dedup.last_error
    assert dedup.last_impact.model_dump() == {"added": 1, "updated": 0, "deleted": 0}
    runner["rows"] = [{"id": 2, "name": "B2", "flag": ""}]
    clash = await _run(uow, ws, task.id)
    assert clash.status == "failed" and "主键重复（[{'id': '2'}]）" in clash.last_error

    # 空输出保护：0 行时跳过，不出版本、运行仍算成功。
    runner["rows"] = []
    versions = len((await uow.read(_snapshot, pid))["versions"])
    skipped = await _run(uow, ws, task.id)
    assert skipped.status == "success" and skipped.last_rows == 0 and skipped.last_impact is None
    assert len((await uow.read(_snapshot, pid))["versions"]) == versions
    history = (await uow.read(_histories, ws, task.id)).items[0]
    assert history.skipped_outputs[0]["skipped"] == "empty_output"


async def test_keyless_pipeline_and_first_empty_run(env, runner, queue) -> None:  # noqa: F811
    uow, (user_id, ws) = env
    rows = [{"a": 1, "b": "x"}, {"a": 1, "b": "x"}, {"a": 2, "b": "y"}]
    pid = await _published_python(uow, ws, user_id, runner, "日志取数", KEYLESS_DEFS, rows)
    task = await task_actions.create_task(uow, ws, user_id, _body(pid, name="日志入湖"))
    with pytest.raises(AgentException) as upsert:
        await task_actions.update_task(uow, ws, task.id, PipelineTaskUpdate(write_mode="upsert"))
    assert upsert.value.message == (
        "「主键合并」要求流水线在发布契约中声明主键；请返回流水线补齐契约后重新发布"
    )

    # 首次运行就为空：不建数据集。
    runner["rows"] = []
    empty = await _run(uow, ws, task.id)
    assert empty.status == "success" and await uow.read(_snapshot, pid) == {}

    runner["rows"] = rows
    first = await _run(uow, ws, task.id)
    assert first.last_impact.model_dump() == {"added": 2, "updated": 0, "deleted": 0}
    snapshot = await uow.read(_snapshot, pid)
    assert snapshot["primary_key"] == "" and len(snapshot["rows"]) == 3

    await task_actions.update_task(uow, ws, task.id, PipelineTaskUpdate(write_mode="append"))
    runner["rows"] = [{"a": 1, "b": "x"}]
    await _run(uow, ws, task.id)
    assert len((await uow.read(_snapshot, pid))["rows"]) == 4

    await task_actions.update_task(uow, ws, task.id, PipelineTaskUpdate(write_mode="append_dedup"))
    runner["rows"] = [{"a": 1, "b": "x"}, {"a": 3, "b": "z"}, {"a": 3, "b": "z"}]
    dedup = await _run(uow, ws, task.id)
    assert dedup.last_impact.model_dump() == {"added": 1, "updated": 0, "deleted": 0}
    assert len((await uow.read(_snapshot, pid))["rows"]) == 5

    await task_actions.update_task(
        uow, ws, task.id, PipelineTaskUpdate(write_mode="overwrite", skip_empty=False)
    )
    runner["rows"] = [{"a": 3, "b": "z"}]
    overwrite = await _run(uow, ws, task.id)
    assert overwrite.last_impact.model_dump() == {"added": 0, "updated": 0, "deleted": 2}
    assert (await uow.read(_snapshot, pid))["rows"] == [{"a": "3", "b": "z"}]


async def test_prechecks_lease_reconcile_and_trigger(env, runner, queue) -> None:  # noqa: F811
    uow, (user_id, ws) = env
    _, queue_state = queue
    pid = await _published_python(uow, ws, user_id, runner, "设备取数", DEFS, ROWS)
    task = await task_actions.create_task(uow, ws, user_id, _body(pid, name="设备入湖"))

    # 租约：同一任务只能有一个执行；执行中手动触发 409，消息通道不可用 503。
    claim = await uow.write(task_scripts.claim_task, ws, task.id)
    assert claim is not None
    assert await uow.write(task_scripts.claim_task, ws, task.id) is None
    with pytest.raises(AgentException) as busy:
        await task_actions.trigger(uow, ws, task.id, False)
    assert busy.value.status_code == 409 and busy.value.message == "任务正在执行中，请稍后再试"
    ticket = await uow.write(task_scripts.begin_task_run, ws, task.id, claim.token, "manual", False)
    assert isinstance(ticket, task_scripts.RunTicket)
    await uow.write(_expire_lease, task.id)
    assert await uow.write(task_scripts.reconcile_tasks) == (1, 1)
    stale = await task_actions.read_task(uow, ws, task.id)
    assert stale.status == "failed" and stale.last_error == task_scripts.STALE_TASK_ERROR
    assert (await uow.read(_run_status, task.id)) == [("failed", task_scripts.STALE_RUN_ERROR)]
    # 租约被接管后，旧执行的结果丢弃。
    late = await task_actions.execute_ticket(uow, ticket)
    assert late == "superseded"
    assert await uow.read(_snapshot, pid) == {}
    queue_state["down"] = True
    with pytest.raises(AgentException) as down:
        await task_actions.trigger(uow, ws, task.id, False)
    assert down.value.status_code == 503
    assert down.value.message == "任务派发失败：消息通道不可用，请稍后重试"

    # 引擎报错与脚本报错。
    runner["engine_error"] = "Python 执行环境不可用：沙箱未配置"
    failed = await _run(uow, ws, task.id)
    assert failed.status == "failed" and failed.last_error == "Python 执行环境不可用：沙箱未配置"
    runner["engine_error"] = None
    runner["error"] = "脚本执行失败（ValueError）：坏了"
    failed = await _run(uow, ws, task.id)
    assert failed.last_error == "脚本执行失败（ValueError）：坏了"
    runner["error"] = None

    # 定时触发而流水线已停用：回到 idle 并写跳过文案，不建运行；手动触发则失败。
    runs = len(await uow.read(_run_status, task.id))
    await uow.write(_force, pid, enabled=False)
    skipped = await _run(uow, ws, task.id, "scheduled")
    assert skipped.status == "idle"
    assert skipped.last_error == "流水线「设备取数」已停用，本次调度已跳过（启用后自动恢复）"
    manual = await _run(uow, ws, task.id)
    assert manual.status == "failed"
    assert manual.last_error == "流水线「设备取数」已停用，请在流水线列表打开启用开关后再调度"
    assert len(await uow.read(_run_status, task.id)) == runs
    with pytest.raises(AgentException) as toggle:
        await task_actions.toggle_task(uow, ws, task.id, True)
    assert toggle.value.message == "关联流水线未发布或已停用，不能启用该调度任务"

    # 发布快照漂移：建运行记录后失败。
    await uow.write(_force, pid, enabled=True, definition={"engine": "python", "python": {}})
    drift = await _run(uow, ws, task.id)
    assert drift.last_error == "Pipeline live 配置与发布快照不一致，拒绝执行漂移版本"
    assert (await uow.read(_run_status, task.id))[-1] == ("failed", drift.last_error)


# ------------------------------------------------------------------ n8n


def _asset_states(db: Session, pipeline_id: int) -> list[tuple[str, str, int | None]]:
    records = db.scalars(
        select(PipelineFileAssetRecord)
        .where(PipelineFileAssetRecord.pipeline_id == pipeline_id)
        .where(PipelineFileAssetRecord.purpose == "run")
        .order_by(PipelineFileAssetRecord.original_name)
    )
    return [(item.original_name, item.status, item.dataset_version_id) for item in records]


async def test_n8n_task_run_commits_file_refs(env, n8n, queue) -> None:  # noqa: F811
    uow, (user_id, ws) = env
    fake, _ = n8n
    fake.upload = True
    record = await pipeline_actions.bootstrap(uow, ws, user_id, "报表取数", "说明")
    pid = record["pipelineId"]
    dry = await pipeline_actions.dry_run(uow, ws, user_id, pid, 100)
    checked = await pipeline_actions.validate_definitions(
        uow, ws, user_id, pid, dry.dry_run_id, N8N_DEFS
    )
    assert checked.valid, checked.errors
    await uow.write(
        pipeline_scripts.update_pipeline,
        ws,
        user_id,
        pid,
        PipelineUpdate(column_definitions=N8N_DEFS),
    )
    await pipeline_actions.publish(uow, ws, user_id, pid, True)
    task = await task_actions.create_task(
        uow, ws, user_id, _body(pid, name="报表入湖", cursor_column="id")
    )
    done = await _run(uow, ws, task.id)
    assert done.status == "success", done.last_error
    bodies = [
        item["data"]["resultData"]["runData"]["Webhook"][0]["data"]["main"][0][0]["json"]["body"]
        for item in fake.executions.values()
    ]
    body = bodies[-1]
    assert body["source"] == "agentos-task" and body["run_id"].startswith("task-run-")
    assert body["incremental"] == {"cursor_column": "id", "cursor_since": "", "full_refresh": False}
    assert body["file_gateway"]["purpose"] == "run"
    snapshot = await uow.read(_snapshot, pid)
    history = (await uow.read(_histories, ws, task.id)).items[0]
    report = snapshot["rows"][0]["report"]
    assert '"$type":"file_ref"' in report and "/api/file-assets/" in report
    states = await uow.read(_asset_states, pid)
    assert [(name, status) for name, status, _ in states] == [
        ("drop.csv", "deleted"),
        ("keep.csv", "committed"),
    ]
    assert states[1][2] is not None and history.status == "success"
    assert history.rows_out == 2 and done.last_cursor_value == "2"


# ------------------------------------------------------------------ 接口


@pytest.fixture
async def client(env, runner, queue):  # noqa: F811
    from api.deps import get_current_active_user, get_current_workspace_id, get_uow
    from main import create_app

    uow, (user_id, ws) = env
    app = create_app()

    class _User:
        id = user_id

    async def _uow():
        return uow

    app.dependency_overrides[get_uow] = _uow
    app.dependency_overrides[get_current_active_user] = lambda: _User()
    app.dependency_overrides[get_current_workspace_id] = lambda: ws
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
        yield http, uow, user_id, ws


def _data(response: httpx.Response):
    body = response.json()
    assert response.status_code == 200, body
    return body["data"]


async def test_pipeline_task_http(client, runner) -> None:
    http, uow, user_id, ws = client
    pid = await _published_python(uow, ws, user_id, runner, "接口取数", DEFS, ROWS)
    created = _data(
        await http.post(
            "/api/pipeline-tasks",
            json={"name": "接口任务", "description": "说明", "pipeline_id": pid},
        )
    )
    assert created["pipeline_name"] == "接口取数" and created["write_mode"] == "overwrite"
    blank = await http.post(
        "/api/pipeline-tasks", json={"name": "  ", "description": "说明", "pipeline_id": pid}
    )
    assert blank.status_code == 422
    listed = _data(await http.get("/api/pipeline-tasks", params={"pipeline_id": pid}))
    assert listed["total"] == 1 and listed["page_size"] == 50
    assert _data(await http.get(f"/api/pipeline-tasks/{created['id']}"))["id"] == created["id"]
    toggled = _data(await http.post(f"/api/pipeline-tasks/{created['id']}/toggle?enabled=false"))
    assert toggled["enabled"] is False
    edited = _data(
        await http.put(f"/api/pipeline-tasks/{created['id']}", json={"skip_empty": False})
    )
    assert edited["skip_empty"] is False
    triggered = _data(await http.post(f"/api/pipeline-tasks/{created['id']}/trigger"))
    assert triggered == {"status": "triggered", "task_id": created["id"]}
    await task_actions.handle_task_message(
        uow, {"workspace_id": ws, "task_id": created["id"], "trigger_type": "manual"}
    )
    stats = _data(await http.get("/api/pipeline-tasks/stats"))
    assert stats["total"] == 1 and stats["today_runs"] == 1
    assert stats["recent_runs"][0]["lake_impact"] == {"added": 2, "updated": 0, "deleted": 0}
    options = _data(await http.get("/api/pipeline-tasks/pipeline-options"))
    assert options["items"][0]["task_count"] == 1
    selectable = _data(await http.get("/api/pipeline-tasks/selectable-pipelines"))
    assert selectable["total"] == 1
    histories = _data(
        await http.get(
            f"/api/pipeline-tasks/{created['id']}/histories",
            params={"status": "success", "created_from": "2026-01-01T00:00:00+08:00"},
        )
    )
    assert histories["total"] == 1
    run_id = histories["items"][0]["id"]
    audit = _data(await http.get(f"/api/pipeline-tasks/{created['id']}/runs/{run_id}/audit"))
    assert audit["outputs"][0]["lake_impact"]["added_count"] == 2
    everything = _data(await http.get("/api/pipeline-tasks/histories", params={"pipeline_id": pid}))
    assert everything["items"][0]["task_name"] == "接口任务"
    bad_status = await http.get("/api/pipeline-tasks/histories", params={"status": "weird"})
    assert bad_status.status_code == 422
    curated = _data(await http.get("/api/curated", params={"task_id": str(created["id"])}))
    assert len(curated) == 1
    assert _data(await http.get("/api/curated", params={"task_id": "x"})) == []
    assert _data(await http.delete(f"/api/pipeline-tasks/{created['id']}")) == {"status": "ok"}
    assert (await http.get(f"/api/pipeline-tasks/{created['id']}")).status_code == 404


async def test_scheduler_jobs_and_scheduled_dispatch(env, runner, queue) -> None:  # noqa: F811
    uow, (user_id, ws) = env
    sent, _ = queue
    pid = await _published_python(uow, ws, user_id, runner, "调度取数", DEFS, ROWS)
    task = await task_actions.create_task(
        uow,
        ws,
        user_id,
        _body(pid, name="定时入湖", schedule_type="CRON", cron_expression="30 6 * * 1-5"),
    )
    await task_actions.start_task_scheduler(uow)
    try:
        scheduler = task_actions._scheduler
        job = scheduler.get_job(f"pipe_task:{task.id}")
        assert job is not None and scheduler.get_job("pipeline_executions:reconcile") is not None
        listed = await task_actions.read_task(uow, ws, task.id)
        assert listed.next_run_at == job.next_run_time
        assert listed.next_run_at.weekday() < 5 and listed.next_run_at.hour == 6
        await task_actions.update_task(
            uow, ws, task.id, PipelineTaskUpdate(schedule_type="INTERVAL", interval_seconds=30)
        )
        assert scheduler.get_job(f"pipe_task:{task.id}").trigger.interval == timedelta(seconds=30)
        await task_actions.toggle_task(uow, ws, task.id, False)
        assert scheduler.get_job(f"pipe_task:{task.id}") is None
        spec = task_scripts.ScheduleSpec(task.id, ws, "INTERVAL", "", 30)
        await task_actions._fire(spec)
        await task_actions._fire(spec)
        keys = [msg_id for _, _, msg_id in sent[-2:]]
        assert keys[0].startswith(f"pipeline.task:{task.id}:scheduled:i")
        assert sent[-1][1]["trigger_type"] == "scheduled" and sent[-1][1]["full_refresh"] is False
    finally:
        task_actions.stop_task_scheduler()
    assert task_actions._scheduler is None
