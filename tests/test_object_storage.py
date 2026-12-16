"""验证同一部署的对象寻址、试运行替换和发布校验。"""

import json
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4, uuid7

import pytest
from minio import Minio
from minio.error import S3Error
from sqlalchemy.ext.asyncio import AsyncSession

from core import object_storage as storage
from core.config import settings
from core.errors import AgentException
from dataset import actions as datasets
from dataset.assets import actions as assets
from dataset.assets.service import UploadScope
from dataset.pipeline import actions as pipelines
from dataset.pipeline import contract
from dataset.pipeline.service import PipelineContext

BUCKET = "agentos-qa-objects"
WORKSPACE_ID = uuid7()
USER_ID = uuid7()
PIPELINE_ID = uuid7()
PREVIEW = f"dataset/pipeline/{PIPELINE_ID}/dry-run/"


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> Mock:
    monkeypatch.setattr(settings, "minio_bucket", BUCKET)
    monkeypatch.setattr(storage, "object_storage_configured", Mock(return_value=True))
    fake = Mock(spec=Minio)
    fake.bucket_exists.return_value = False
    fake.list_objects.return_value = []
    monkeypatch.setattr(storage, "_client", fake)
    monkeypatch.setattr(storage, "_bucket_ready", False)
    return fake


@pytest.fixture
def pipeline(monkeypatch: pytest.MonkeyPatch) -> PipelineContext:
    context = PipelineContext(
        pipeline_id=PIPELINE_ID,
        name="示例流水线",
        engine="python",
        status="draft",
        script="result = []",
        definition={},
        source_dataset_id=None,
        definitions=(),
        attestation=None,
        target_name="示例",
        target_exists=False,
        target_primary_key=(),
        target_columns=(),
    )
    reader = AsyncMock(return_value=context)
    monkeypatch.setattr(pipelines.pipeline_scripts, "read_pipeline_context", reader)
    return context


@pytest.mark.anyio
async def test_import_upload_persists_exact_object_key(
    monkeypatch: pytest.MonkeyPatch,
    client: Mock,
) -> None:
    create = AsyncMock()
    dispatch = AsyncMock()
    monkeypatch.setattr(datasets.import_scripts, "create_import_job", create)
    monkeypatch.setattr(datasets, "_dispatch_import", dispatch)
    async with AsyncSession() as db:
        await datasets.start_import(db, WORKSPACE_ID, USER_ID, filename="示例.CSV", data=b"a,b")
    job_id = create.await_args.args[3]
    key = f"dataset/import/job/{job_id}/source.csv"
    client.make_bucket.assert_called_once_with(BUCKET)
    assert client.put_object.call_args.args[:2] == (BUCKET, key)
    assert client.put_object.call_args.args[2].read() == b"a,b"
    assert create.await_args.args[-1] == key
    dispatch.assert_awaited_once_with(db, job_id, "inspect")
    client.put_object.assert_called_once()


@pytest.mark.anyio
async def test_asset_record_failure_removes_only_the_new_upload(
    monkeypatch: pytest.MonkeyPatch,
    client: Mock,
) -> None:
    scope = UploadScope(WORKSPACE_ID, PIPELINE_ID, "workflow", "task-run-8", "run", USER_ID)
    create = AsyncMock(side_effect=AgentException.message("记录写入失败"))
    monkeypatch.setattr(assets, "verify_upload_token", Mock(return_value=scope))
    monkeypatch.setattr(assets.asset_scripts, "check_upload_scope", AsyncMock())
    monkeypatch.setattr(assets.asset_scripts, "find_existing_upload", AsyncMock(return_value=None))
    monkeypatch.setattr(assets.asset_scripts, "create_file_asset", create)
    async with AsyncSession() as db:
        with pytest.raises(AgentException, match="记录写入失败"):
            await assets.upload(
                db,
                "Bearer test",
                filename="示例.PDF",
                content_type="application/pdf",
                data=b"test",
                idempotency_key="unique",
            )
    asset_id = create.await_args.args[2]
    key = create.await_args.args[5]
    assert key.startswith(f"dataset/pipeline/{PIPELINE_ID}/file-asset/run/")
    assert key.endswith(f"/task-run-8/{asset_id}.pdf")
    assert client.put_object.call_args.args[:2] == (BUCKET, key)
    client.remove_object.assert_called_once_with(BUCKET, key)


@pytest.mark.anyio
@pytest.mark.parametrize(
    "key",
    (
        f"artifact/workspace/{WORKSPACE_ID}/id",
        "dataset/import/job/job-id/source.csv",
        f"dataset/pipeline/{PIPELINE_ID}/file-asset/run/2026/03/07/task-run-2/id.pdf",
    ),
)
async def test_read_and_remove_use_the_configured_bucket(client: Mock, key: str) -> None:
    response = client.get_object.return_value
    response.read.return_value = b"stored"
    assert await storage.get_object(key) == b"stored"
    await storage.remove_object(key)
    client.get_object.assert_called_once_with(BUCKET, key)
    client.remove_object.assert_called_once_with(BUCKET, key)
    response.close.assert_called_once()
    response.release_conn.assert_called_once()
    client.make_bucket.assert_not_called()


@pytest.mark.anyio
@pytest.mark.parametrize("code", ["NoSuchKey", "NoSuchBucket", "AccessDenied"])
async def test_preview_read_error_is_reported_after_one_lookup(client: Mock, code: str) -> None:
    dry_run_id = str(uuid4())
    error = S3Error(Mock(), code, "测试异常", None, None, None)
    client.get_object.side_effect = error
    with pytest.raises(storage.ObjectStorageUnavailable) as failure:
        await pipelines._read_dry_run(PIPELINE_ID, dry_run_id)
    assert failure.value.__cause__ is error
    client.get_object.assert_called_once_with(BUCKET, f"{PREVIEW}{dry_run_id}.json")
    client.make_bucket.assert_not_called()


@pytest.mark.anyio
async def test_dry_run_replaces_only_its_own_directory(
    monkeypatch: pytest.MonkeyPatch,
    client: Mock,
    pipeline: PipelineContext,
) -> None:
    run = pipelines.ScriptRun(rows=[], stdout="", error=None, traceback="", duration_ms=1)
    monkeypatch.setattr(pipelines, "run_python", AsyncMock(return_value=run))
    client.list_objects.return_value = [SimpleNamespace(object_name=f"{PREVIEW}recent.json")]
    async with AsyncSession() as db:
        result = await pipelines.dry_run(db, WORKSPACE_ID, USER_ID, pipeline.pipeline_id, 10)
    client.list_objects.assert_called_once_with(BUCKET, prefix=PREVIEW, recursive=True)
    client.remove_object.assert_called_once_with(BUCKET, f"{PREVIEW}recent.json")
    client.make_bucket.assert_called_once_with(BUCKET)
    key = f"{PREVIEW}{result.dry_run_id}.json"
    assert client.put_object.call_args.args[:2] == (BUCKET, key)
    assert client.put_object.call_args.kwargs["content_type"] == "application/json"
    client.get_object.return_value.read.return_value = client.put_object.call_args.args[2].read()
    payload = await pipelines._load_dry_run(PIPELINE_ID, result.dry_run_id, "无预览")
    assert payload["dry_run_id"] == result.dry_run_id
    client.get_object.assert_called_once_with(BUCKET, key)


@pytest.mark.anyio
async def test_cleanup_requires_a_directory_and_propagates_errors(client: Mock) -> None:
    for unsafe in ("", "/", PREVIEW.rstrip("/")):
        with pytest.raises(storage.ObjectStorageUnavailable):
            await storage.remove_prefix(unsafe)
    client.list_objects.assert_not_called()
    denied = S3Error(Mock(), "AccessDenied", "不能列举目录", None, None, None)
    client.list_objects.side_effect = denied
    with pytest.raises(storage.ObjectStorageUnavailable) as failure:
        await storage.remove_prefix(PREVIEW)
    assert failure.value.__cause__ is denied
    client.remove_object.assert_not_called()


@pytest.mark.anyio
@pytest.mark.parametrize("missing", [False, True])
async def test_publish_checks_result_or_invalidates_missing_attestation(
    monkeypatch: pytest.MonkeyPatch,
    client: Mock,
    pipeline: PipelineContext,
    missing: bool,
) -> None:
    dry_run_id = str(uuid4())
    checksum = contract.canonical_json_hash([])
    attestation = {
        "dry_run_id": dry_run_id,
        "output_checksum": checksum,
        "column_definitions_hash": contract.definitions_hash(pipeline.definitions),
        "execution_hash": contract.execution_hash(pipeline.definition, pipeline.source_dataset_id),
    }
    context = replace(pipeline, attestation=attestation)
    pipelines.pipeline_scripts.read_pipeline_context.return_value = context
    publish = AsyncMock()
    invalidate = AsyncMock()
    monkeypatch.setattr(pipelines.pipeline_scripts, "publish_pipeline", publish)
    monkeypatch.setattr(pipelines.pipeline_scripts, "invalidate_pipeline_attestation", invalidate)
    not_found = S3Error(Mock(), "NoSuchKey", "不存在", None, None, None)
    response = Mock()
    payload = {
        "pipeline_id": str(pipeline.pipeline_id),
        "dry_run_id": dry_run_id,
        "output_checksum": checksum,
        "outputs": [],
    }
    response.read.return_value = json.dumps(payload).encode()
    if missing:
        client.get_object.side_effect = not_found
    else:
        client.get_object.return_value = response
    async with AsyncSession() as db:
        if missing:
            with pytest.raises(AgentException, match="最近一次试运行结果不存在"):
                await pipelines.publish(db, WORKSPACE_ID, USER_ID, PIPELINE_ID, True)
            invalidate.assert_awaited_once_with(db, WORKSPACE_ID, PIPELINE_ID)
            publish.assert_not_awaited()
        else:
            await pipelines.publish(db, WORKSPACE_ID, USER_ID, PIPELINE_ID, True)
            publish.assert_awaited_once_with(db, WORKSPACE_ID, USER_ID, PIPELINE_ID, True, attestation)
            invalidate.assert_not_awaited()
    client.get_object.assert_called_once_with(BUCKET, f"{PREVIEW}{dry_run_id}.json")
