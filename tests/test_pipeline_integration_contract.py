import asyncio
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.schema import CreateTable

from core.config import settings
from core.errors import AgentException
from database.engine import connect_args
from dataset.models import PipelineRecord, PipelineRunRecord
from dataset.pipeline import actions, service
from harness import bootstrap
from harness.domain.sandbox import EgressPolicy, SandboxSpec


@pytest.fixture
def pipeline_context() -> service.PipelineContext:
    definition = {
        "source_key": "raw_id",
        "field_key": "id",
        "field_name": "编号",
        "field_type": "integer",
        "is_primary_key": True,
        "nullable": False,
    }
    return service.PipelineContext(
        pipeline_id=uuid4(),
        name="测试流水线",
        engine="python",
        status="draft",
        script="result = []",
        definition={"engine": "python"},
        source_dataset_id=None,
        definitions=(definition,),
        attestation=None,
        target_name="成品数据集",
        target_exists=False,
        target_primary_key=(),
        target_columns=(),
    )


def test_dry_run_exposes_raw_columns_without_changing_mapped_preview(
    pipeline_context: service.PipelineContext,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [{"raw_id": 1}, {"raw_id": 2}]
    result = actions._gate(pipeline_context, rows, 1)
    assert result.columns == ["id"]
    assert result.raw_columns == ["raw_id"]
    assert result.sample == [{"id": 1}]

    monkeypatch.setattr(
        service, "read_pipeline_context", AsyncMock(return_value=pipeline_context)
    )
    monkeypatch.setattr(
        actions, "_load_dry_run", AsyncMock(return_value={"outputs": [{"rows": rows}]})
    )
    db = MagicMock(spec=AsyncSession)
    workspace_id = uuid4()

    async def verify() -> None:
        mapped = await actions.dry_run_rows(
            db, workspace_id, pipeline_context.pipeline_id, "run", 0, 2, 1
        )
        raw = await actions.dry_run_rows(
            db, workspace_id, pipeline_context.pipeline_id, "run", 0, 2, 1, view="raw"
        )
        assert mapped.columns == ["id"]
        assert mapped.rows == [{"id": 2}]
        assert raw.columns == ["raw_id"]
        assert raw.rows == [{"raw_id": 2}]
        assert raw.total == mapped.total == 2

    asyncio.run(verify())


@pytest.mark.parametrize(
    ("script", "ok", "format_valid", "expected_error"),
    [
        ("result = [{'id': 1}]", True, True, None),
        ("result = [{'blob': b'bytes'}]", True, False, "二进制"),
        ("raise RuntimeError('oops')", False, False, "RuntimeError"),
        ("result = [{'id': i} for i in range(51)]", True, False, "超过平台安全上限"),
    ],
)
def test_python_execution_reports_script_errors_and_formats_separately(
    script: str,
    ok: bool,
    format_valid: bool,
    expected_error: str | None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    (tmp_path / "script.py").write_text(script, encoding="utf-8")
    subprocess.run(
        [sys.executable, "-c", actions.RUNNER], cwd=tmp_path, check=True, capture_output=True
    )
    payload = (tmp_path / "result.json").read_bytes()
    cfg = SimpleNamespace(
        spec=SandboxSpec(template_ref="test", idle_pause_seconds=60, egress=EgressPolicy(False))
    )
    driver = SimpleNamespace(
        create=AsyncMock(),
        layout=MagicMock(return_value=SimpleNamespace(workspace="/workspace")),
        write_files=AsyncMock(),
        start_command=AsyncMock(),
        poll_command=AsyncMock(return_value=SimpleNamespace(state=SimpleNamespace(terminal=True))),
        read_file=AsyncMock(return_value=payload),
        destroy=AsyncMock(),
    )
    monkeypatch.setattr(bootstrap, "sandbox_config", lambda: cfg)
    monkeypatch.setattr(bootstrap, "sandbox_driver", lambda: driver)
    monkeypatch.setattr(actions, "ROW_LIMIT", 50)
    run = asyncio.run(actions.run_python(script, timeout=5))
    result = actions.execution_view(run)

    assert result.ok is ok
    assert result.format_valid is format_valid
    if ok:
        assert result.error is None
        assert result.row_count >= 1
        assert result.sample
        if not format_valid:
            assert expected_error in result.format_error
    else:
        assert result.format_error is None
        assert result.row_count == 0
        assert expected_error in result.error
        assert "<string>" in result.traceback
    if "range" in script:
        assert result.row_count == 51
        assert len(result.sample) == 50
    driver.destroy.assert_awaited_once()


def test_invalid_format_cannot_be_saved_or_staged(
    pipeline_context: service.PipelineContext,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bad_run = actions.ScriptRun(
        rows=[{"blob": "b'bytes'"}],
        stdout="",
        error=None,
        traceback="",
        duration_ms=1,
        format_error="二进制值无法入湖",
    )
    monkeypatch.setattr(
        service, "read_pipeline_context", AsyncMock(return_value=pipeline_context)
    )
    monkeypatch.setattr(actions, "run_python", AsyncMock(return_value=bad_run))
    persist_script = AsyncMock()
    stage_rows = AsyncMock()
    monkeypatch.setattr(service, "save_pipeline_script", persist_script)
    monkeypatch.setattr(actions.object_storage, "put_object", stage_rows)
    db = MagicMock(spec=AsyncSession)
    workspace_id, user_id = uuid4(), uuid4()

    async def verify() -> None:
        with pytest.raises(AgentException, match="保存前格式校验未通过"):
            await actions.save_script(
                db, workspace_id, user_id, pipeline_context.pipeline_id, pipeline_context.script
            )
        with pytest.raises(AgentException, match="试运行输出格式不合格"):
            await actions.dry_run(db, workspace_id, user_id, pipeline_context.pipeline_id, 1)

    asyncio.run(verify())
    persist_script.assert_not_awaited()
    stage_rows.assert_not_awaited()


def test_latest_running_status_and_success_trend_read_actual_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")
    now = datetime(2026, 12, 22, 4, tzinfo=UTC)
    monkeypatch.setattr(service, "utc_now", lambda: now)

    async def verify(db: AsyncSession) -> None:
        workspace_id = uuid4()
        flow = PipelineRecord(
            id=uuid4(), workspace_id=workspace_id, name="正在执行", engine="python",
            last_run_status="failed", last_run_error="上一轮错误",
        )
        failed = PipelineRecord(
            id=uuid4(), workspace_id=workspace_id, name="最近失败", engine="python",
            last_run_status="success",
        )
        archived = PipelineRecord(
            id=uuid4(), workspace_id=workspace_id, name="已归档", engine="python", status="archived",
        )
        another = PipelineRecord(
            id=uuid4(), workspace_id=uuid4(), name="其他工作区", engine="python",
        )
        running = PipelineRunRecord(
            id=uuid4(), pipeline_id=flow.id, status="running", started_at=now,
            created_at=now,
        )
        runs = [
            running,
            PipelineRunRecord(
                pipeline_id=flow.id, status="success", created_at=now - timedelta(hours=1)
            ),
            PipelineRunRecord(
                pipeline_id=flow.id, status="failed", created_at=now + timedelta(hours=1), is_deleted=True
            ),
            PipelineRunRecord(pipeline_id=failed.id, status="failed", created_at=now),
            PipelineRunRecord(pipeline_id=archived.id, status="success", created_at=now),
            PipelineRunRecord(pipeline_id=another.id, status="success", created_at=now),
        ]
        db.add_all([flow, failed, archived, another, *runs])
        await db.flush()
        adapter = service.PipelineService(db)
        view = await adapter.view(flow, targets=[], task_count=0)
        overview = await adapter.overview(workspace_id)

        assert view.last_run_id == running.id
        assert view.last_run_status == "running"
        assert view.last_run_error is None
        assert view.last_run_at == now
        assert overview.total == 2
        assert overview.latest_failed == 1
        assert len(overview.trend_7d) == 7
        assert overview.trend_7d[-1].model_dump() == {
            "date": "2026-12-22", "runs": 3, "errors": 1, "success": 1,
        }

    async def run() -> None:
        engine = create_async_engine(url, connect_args=connect_args(settings))
        try:
            async with engine.connect() as connection:
                await connection.execution_options(schema_translate_map={"pipeline": "pg_temp"})
                for model in (PipelineRecord, PipelineRunRecord):
                    table = CreateTable(model.__table__, include_foreign_key_constraints=[])
                    await connection.execute(table)
                async with AsyncSession(bind=connection) as db:
                    await verify(db)
        finally:
            await engine.dispose()

    asyncio.run(run())
