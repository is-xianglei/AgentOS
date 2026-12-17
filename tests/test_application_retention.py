"""验证应用历史构建、预览票据和共享制品的保留边界。"""

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from minio.datatypes import Object
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from application import retention
from application.models import (
    ApplicationArtifactRecord,
    ApplicationBuildRecord,
    ApplicationRecord,
    ApplicationRuntimeRecord,
    ApplicationTemplateReleaseRecord,
    ApplicationVersionRecord,
)
from application.preview import authorize_preview_access
from application.repository import ApplicationRepository
from application.retention import ApplicationRetentionService
from core import object_storage
from core.storage_names import APPLICATION_SOURCE, application_preview_key
from user.models import UserRecord
from workspace.models import WorkspaceRecord

pytestmark = pytest.mark.anyio
OLD = datetime.now(UTC) - timedelta(days=14)


def _artifact(kind: str = "source") -> ApplicationArtifactRecord:
    digest = uuid4().hex * 2
    key = APPLICATION_SOURCE.pattern.format(shard=digest[:2], digest=digest)
    if kind == "frontend":
        key = application_preview_key(digest)
    return ApplicationArtifactRecord(
        kind=kind,
        content_hash=digest,
        storage_key=key,
        entrypoint="index.html" if kind == "frontend" else None,
        size_bytes=1,
        created_at=OLD,
        updated_at=OLD,
    )


async def test_retention_preserves_live_references(
    postgres: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = postgres
    suffix = uuid4().hex
    user = UserRecord(username=suffix, email=f"{suffix}@example.test", password="fixture")
    workspace = WorkspaceRecord(name=suffix, slug=suffix, display_name="应用回收测试")
    baseline, draft_source, old_source, queued_source = [_artifact() for _ in range(4)]
    shared, expired, active, candidate, viewed = [_artifact("frontend") for _ in range(5)]
    outputs = [shared, expired, active, candidate, viewed]
    db.add_all([user, workspace, baseline, draft_source, old_source, queued_source, *outputs])
    await db.flush()
    application = ApplicationRecord(
        name="应用", workspace_id=workspace.id, developer_user_id=user.id
    )
    template = ApplicationTemplateReleaseRecord(
        template_name=suffix,
        version_number="1.0.0",
        sandbox_template_id="sandbox",
        image_digest="digest",
        runtime_sdk_version="1.0.0",
        source_artifact_id=baseline.id,
        protected_files=["src/main.tsx"],
        published_at=OLD,
    )
    db.add_all([application, template])
    await db.flush()
    draft, release = [
        ApplicationVersionRecord(
            application_id=application.id,
            template_release_id=template.id,
            source_artifact_id=source.id,
        )
        for source in (draft_source, baseline)
    ]
    db.add_all([draft, release])
    await db.flush()

    def build(
        version: ApplicationVersionRecord,
        source: ApplicationArtifactRecord,
        output: ApplicationArtifactRecord | None,
    ) -> ApplicationBuildRecord:
        return ApplicationBuildRecord(
            application_id=application.id,
            application_version_id=version.id,
            edit_sequence=version.edit_sequence,
            template_release_id=template.id,
            input_hash=uuid4().hex * 2,
            source_artifact_id=source.id,
            output_artifact_id=output.id if output else None,
            status="succeeded" if output else "queued",
            created_at=OLD,
            updated_at=OLD,
            started_at=OLD if output else None,
            finished_at=OLD if output else None,
        )

    pinned = build(release, baseline, shared)
    obsolete = build(draft, old_source, expired)
    duplicate = build(draft, old_source, shared)
    previous = build(draft, baseline, active)
    latest = build(draft, draft_source, candidate)
    in_use = build(draft, baseline, viewed)
    queued = build(draft, queued_source, None)
    builds = [pinned, obsolete, duplicate, previous, latest, in_use, queued]
    db.add_all(builds)
    await db.flush()
    release.version_type = "release"
    release.version_number = "1.0.0"
    release.published_at = OLD
    release.published_by_user_id = user.id
    release.build_id = pinned.id
    state = ApplicationRuntimeRecord(
        application_version_id=draft.id,
        latest_build_id=latest.id,
        active_build_id=previous.id,
        candidate_build_id=latest.id,
        status="candidate_ready",
    )
    db.add(state)
    await db.flush()
    await authorize_preview_access(
        db, workspace.id, user.id, application.id, in_use.id, reserve=True
    )
    service = ApplicationRetentionService(db)
    _, candidates = await service.expire_builds()
    for record in builds:
        retained = await service.repo.get_build(application.id, record.id)
        assert (retained is None) == (record in (obsolete, duplicate))
    fixture_ids = {
        item.id for item in [baseline, draft_source, old_source, queued_source, *outputs]
    }
    assert fixture_ids.intersection(candidates) == {old_source.id, expired.id}
    remove = AsyncMock()
    monkeypatch.setattr(object_storage, "remove_object", remove)
    assert not await service.remove_artifact(shared.id)
    remove.assert_not_awaited()
    assert await service.remove_artifact(expired.id)
    await db.flush()
    remove.assert_awaited_once_with(expired.storage_key)
    assert not await service.remove_artifact(expired.id)


async def test_retention_rechecks_uploads_and_retries_storage_errors(
    postgres: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = postgres
    grant, unused = _artifact(), _artifact()
    db.add_all([grant, unused])
    await db.flush()
    service = ApplicationRetentionService(db)
    _, candidates = await service.expire_builds()
    assert {grant.id, unused.id}.issubset(candidates)
    remove = AsyncMock(side_effect=object_storage.ObjectStorageUnavailable("暂不可用"))
    monkeypatch.setattr(object_storage, "remove_object", remove)
    repo = ApplicationRepository(db)
    await repo.register_artifact("source", grant.content_hash, grant.storage_key, 1)
    assert not await service.remove_artifact(grant.id)
    remove.assert_not_awaited()
    with pytest.raises(object_storage.ObjectStorageUnavailable):
        await service.remove_artifact(unused.id)
    assert not unused.is_deleted
    remove.side_effect = None
    assert await service.remove_artifact(unused.id)
    await db.flush()
    assert await repo.get_artifact(unused.id, kind="source") is None
    restored = await repo.register_artifact("source", unused.content_hash, unused.storage_key, 1)
    assert restored.id == unused.id and not restored.is_deleted and restored.deleted_at is None
    assert not await service.remove_artifact(restored.id)


async def test_concurrent_upload_holds_artifact_until_commit(
    postgres: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    engine = (await postgres.connection()).engine
    row = _artifact()
    remove = AsyncMock()
    monkeypatch.setattr(object_storage, "remove_object", remove)
    # 独立连接提交自己的测试记录，让上传和回收事务都能看到它。
    async with AsyncSession(engine, expire_on_commit=False) as setup, setup.begin():
        setup.add(row)
    try:
        async with AsyncSession(engine) as gc:
            service = ApplicationRetentionService(gc)
            async with AsyncSession(engine) as upload, upload.begin():
                await ApplicationRepository(upload).register_artifact(
                    row.kind, row.content_hash, row.storage_key, row.size_bytes
                )
                assert not await service.remove_artifact(row.id)
            assert not await service.remove_artifact(row.id)
        remove.assert_not_awaited()
    finally:
        async with engine.begin() as conn:
            await conn.execute(
                delete(ApplicationArtifactRecord).where(ApplicationArtifactRecord.id == row.id)
            )


@pytest.mark.parametrize("kind", ["source", "frontend"])
async def test_recover_orphan_after_rollback(
    postgres: AsyncSession, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    db = postgres
    service = ApplicationRetentionService(db)
    digest = "ab" + uuid4().hex + uuid4().hex[:30]
    prefix = f"applications/{kind}/ab/"
    key = f"{prefix}{digest}.zip"
    # 模拟源码已上传，但草稿请求在提交前回滚。
    async with db.begin_nested() as transaction:
        await service.repo.register_artifact(kind, digest, key, 10)
        await transaction.rollback()
    page = [object_storage.StoredObject(key, 10, OLD)]
    listing = AsyncMock(return_value=page)
    remove = AsyncMock()
    monkeypatch.setattr(object_storage, "list_object_page", listing)
    monkeypatch.setattr(object_storage, "remove_object", remove)
    assert await service.recover_page(kind, 0xAB, None) == (1, None)
    listing.assert_awaited_once_with(prefix, start_after=None, limit=1000)
    assert await service.recover_page(kind, 0xAB, None) == (0, None)
    stmt = select(ApplicationArtifactRecord).where(ApplicationArtifactRecord.storage_key == key)
    recovered = (await db.execute(stmt)).scalar_one()
    assert recovered.size_bytes == 10
    assert recovered.entrypoint == ("index.html" if kind == "frontend" else None)
    assert not await service.remove_artifact(recovered.id)
    remove.assert_not_awaited()
    recovered.updated_at = OLD
    await db.flush()
    assert await service.remove_artifact(recovered.id)
    await db.flush()
    remove.assert_awaited_once_with(key)
    # 列表可能滞后于对象删除，不能复活软删除行。
    assert await service.recover_page(kind, 0xAB, None) == (0, None)
    assert await service.repo.get_artifact(recovered.id, kind=kind) is None


async def test_object_scan_pages_past_ignored_keys(
    postgres: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    service = ApplicationRetentionService(postgres)
    prefix = "applications/source/0a/"
    valid = f"{prefix}0a{uuid4().hex}{uuid4().hex[:30]}.zip"
    invalid = [
        prefix + "00" * 32 + ".zip",
        prefix + "0a" * 32 + ".zip.bak",
        prefix + "0A" * 32 + ".zip",
        prefix + "0a" * 31 + ".zip",
        prefix + "nested/" + "0a" * 32 + ".zip",
    ]
    items = [Object("bucket", key, last_modified=OLD, size=5) for key in invalid]
    items += [
        Object("bucket", valid, last_modified=OLD, size=5),
        Object("bucket", prefix + "0a" * 32 + ".zip", last_modified=datetime.now(UTC), size=5),
        Object("bucket", prefix + "0a" + "0" * 62 + ".zip", last_modified=OLD, size=0),
    ]
    items.sort(key=lambda item: item.object_name)
    client = Mock()

    def objects(bucket: str, *, prefix: str, recursive: bool, start_after: str | None):
        assert recursive and prefix == "applications/source/0a/"
        return (item for item in items if not start_after or item.object_name > start_after)

    client.list_objects.side_effect = objects
    monkeypatch.setattr(object_storage, "_ready_client", lambda: client)
    monkeypatch.setattr(retention, "_BATCH_SIZE", 3)
    cursor = None
    total = 0
    for expected in [items[2].object_name, items[5].object_name, None]:
        count, cursor = await service.recover_page("source", 10, cursor)
        assert cursor == expected
        total += count
    assert total == 1
    stmt = select(ApplicationArtifactRecord).where(ApplicationArtifactRecord.storage_key == valid)
    assert await postgres.scalar(stmt) is not None
    client.list_objects.side_effect = OSError("暂不可用")
    with pytest.raises(object_storage.ObjectStorageUnavailable):
        await service.recover_page("source", 10, None)
    with pytest.raises(ValueError):
        await object_storage.list_object_page("/")
