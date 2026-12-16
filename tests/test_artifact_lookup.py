"""验证附件查重接口、上传动作与 PostgreSQL 事务锁。"""

import asyncio
import hashlib
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid7

import pytest
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from api.deps import get_current_active_user, get_current_workspace_id, get_db
from artifact import actions
from artifact.constants import MAX_ARTIFACT_BYTES
from artifact.models import ArtifactRecord
from artifact.repository import ArtifactRepository
from artifact.schemas import ArtifactLookupRequest
from artifact.service import ArtifactService
from core.config import settings
from database.engine import connect_args
from main import app

LOOKUP_PATH = "/api/artifacts/lookup"
WORKSPACE_ID = uuid7()
USER_ID = uuid7()


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
async def api_client(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[AsyncClient]:
    async def current_user() -> SimpleNamespace:
        return SimpleNamespace(id=USER_ID)

    async def workspace_id() -> UUID:
        return WORKSPACE_ID

    async def database() -> AsyncIterator[AsyncSession]:
        async with AsyncSession() as db:
            yield db

    monkeypatch.setitem(app.dependency_overrides, get_current_active_user, current_user)
    monkeypatch.setitem(app.dependency_overrides, get_current_workspace_id, workspace_id)
    monkeypatch.setitem(app.dependency_overrides, get_db, database)
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://testserver") as client:
        yield client


def test_lookup_request_rejects_invalid_digest_or_size() -> None:
    invalid_payloads = (
        {"sha256": "short", "size": 3},
        {"sha256": "g" * 64, "size": 3},
        {"sha256": "a" * 64, "size": 0},
        {"sha256": "a" * 64, "size": MAX_ARTIFACT_BYTES + 1},
        {"sha256": "a" * 64, "size": True},
    )

    for payload in invalid_payloads:
        with pytest.raises(ValidationError):
            ArtifactLookupRequest.model_validate(payload)


@pytest.mark.anyio
async def test_lookup_returns_existing_attachment_or_null(
    api_client: AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    artifact_id = uuid7()
    existing = ArtifactRecord(
        id=artifact_id,
        workspace_id=WORKSPACE_ID,
        owner_user_id=USER_ID,
        original_name="report.pdf",
        content_type="application/pdf",
        size=3,
        sha256=hashlib.sha256(b"abc").hexdigest(),
        object_key=f"artifact/workspace/{WORKSPACE_ID}/{artifact_id}",
        created_at=datetime.now(UTC),
    )
    find_by_content = AsyncMock(side_effect=[existing, None])
    lock_upload = AsyncMock()
    monkeypatch.setattr(ArtifactRepository, "find_by_content", find_by_content)
    monkeypatch.setattr(ArtifactRepository, "lock_upload", lock_upload)
    request = {"sha256": existing.sha256.upper(), "size": 3}

    hit = await api_client.post(LOOKUP_PATH, json=request)
    miss = await api_client.post(LOOKUP_PATH, json=request)

    assert hit.status_code == miss.status_code == 200
    assert hit.json()["data"]["id"] == str(existing.id)
    assert "object_key" not in hit.json()["data"]
    assert hit.json()["error"] is None
    assert miss.json()["data"] is None
    assert miss.json()["error"] is None
    assert find_by_content.await_count == 2
    find_by_content.assert_awaited_with(
        workspace_id=WORKSPACE_ID, owner_user_id=USER_ID, sha256=existing.sha256, size=3
    )
    lock_upload.assert_not_awaited()


@pytest.mark.anyio
async def test_duplicate_upload_skips_object_storage(monkeypatch: pytest.MonkeyPatch) -> None:
    data = b"%PDF-1.7 report"
    existing = SimpleNamespace(id=uuid7())
    find_by_content = AsyncMock(return_value=existing)
    put_object = AsyncMock()
    monkeypatch.setattr(ArtifactService, "find_by_content", find_by_content)
    monkeypatch.setattr(actions.object_storage, "put_object", put_object)

    async with AsyncSession() as db:
        result = await actions.upload_artifact(
            db, workspace_id=WORKSPACE_ID, user_id=USER_ID, filename="report.pdf", data=data
        )

    assert result is existing
    find_by_content.assert_awaited_once_with(
        workspace_id=WORKSPACE_ID,
        owner_user_id=USER_ID,
        sha256=hashlib.sha256(data).hexdigest(),
        size=len(data),
        lock_for_upload=True,
    )
    put_object.assert_not_awaited()


@pytest.mark.anyio
async def test_upload_miss_stores_bytes_then_persists_server_digest(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    data = b"%PDF-1.7 report"
    created = SimpleNamespace(id=uuid7())
    find_by_content = AsyncMock(return_value=None)
    put_object = AsyncMock()
    create = AsyncMock(return_value=created)
    monkeypatch.setattr(ArtifactService, "find_by_content", find_by_content)
    monkeypatch.setattr(ArtifactService, "create", create)
    monkeypatch.setattr(actions.object_storage, "put_object", put_object)

    async with AsyncSession() as db:
        result = await actions.upload_artifact(
            db, workspace_id=WORKSPACE_ID, user_id=USER_ID, filename="report.pdf", data=data
        )

    assert result is created
    put_object.assert_awaited_once()
    create.assert_awaited_once()
    assert put_object.await_args.args[1] == data
    artifact_id = create.await_args.kwargs["artifact_id"]
    assert artifact_id.version == 7
    object_key = f"artifact/workspace/{WORKSPACE_ID}/{artifact_id}"
    assert put_object.await_args.args[0] == create.await_args.kwargs["object_key"] == object_key
    assert create.await_args.kwargs["sha256"] == hashlib.sha256(data).hexdigest()


@pytest.mark.anyio
async def test_upload_lock_waits_for_matching_transaction() -> None:
    if not settings.test_database_url:
        pytest.skip("未配置 AGENTOS_TEST_DATABASE_URL")
    test_url = make_url(settings.test_database_url)
    if test_url.get_backend_name() != "postgresql" or not test_url.database:
        pytest.fail("需要配置专用的 PostgreSQL 测试库")
    if test_url.database == make_url(settings.database_url).database:
        pytest.fail("测试库必须与开发库使用不同的数据库名")

    engine = create_async_engine(test_url, connect_args=connect_args(settings))
    session_factory = async_sessionmaker(engine)
    lock_values = {
        "workspace_id": WORKSPACE_ID,
        "owner_user_id": USER_ID,
        "sha256": uuid7().hex * 2,
        "size": 12,
    }
    try:
        async with session_factory() as first, session_factory() as second:
            await ArtifactRepository(first).lock_upload(**lock_values)
            await second.connection()
            async with asyncio.TaskGroup() as tasks:
                attempt = tasks.create_task(ArtifactRepository(second).lock_upload(**lock_values))
                with pytest.raises(TimeoutError):
                    await asyncio.wait_for(asyncio.shield(attempt), timeout=0.1)
                await first.commit()
                await asyncio.wait_for(attempt, timeout=2)
    finally:
        await engine.dispose()
