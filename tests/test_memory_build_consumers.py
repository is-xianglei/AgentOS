"""记忆与应用构建按消息 ID 执行，提交后派发，只有未完成的任务重投。"""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid7

import pytest
from sqlalchemy import func
from sqlalchemy.ext.asyncio import AsyncSession

from application import worker as builds
from application.build_types import BUILD_TOPIC
from application.models import ApplicationRecord
from application.service import ApplicationService
from core import task_queue
from core.config import settings
from harness.adapters.memory import builtin_provider
from harness.domain.memory import MemoryWriteTicket, TurnRef
from memory.jobs import actions as memory
from memory.jobs.service import DREAM_TOPIC, EXTRACT_TOPIC, MemoryJobService
from memory.rollout_service import MemoryRolloutService
from model_service.service import ModelService
from ontology.models import OntologyDomainRecord, OntologyRecord, OntologyVersionRecord
from user.models import UserRecord
from workspace.models import WorkspaceRecord

pytestmark = pytest.mark.anyio


async def test_build_dispatches_only_after_commit(monkeypatch: pytest.MonkeyPatch) -> None:
    publish = AsyncMock()
    monkeypatch.setattr(task_queue, "publish", publish)
    build_id = uuid7()
    async with AsyncSession() as db:
        service = ApplicationService(db)
        service.repo.enqueue_build = AsyncMock(return_value=SimpleNamespace(id=build_id))
        async with db.begin():
            await service._enqueue_build(uuid7(), None, "hash", {})
            publish.assert_not_awaited()
        publish.assert_awaited_once_with(
            BUILD_TOPIC, {"build_id": str(build_id)}, f"{BUILD_TOPIC}:{build_id}"
        )
        await db.begin()
        await service._enqueue_build(uuid7(), None, "hash", {})
        await db.rollback()
        assert publish.await_count == 1


async def test_build_only_claims_requested_id_and_retries_contention(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(builds, "AsyncSessionLocal", AsyncSession)
    claim_build = AsyncMock()
    monkeypatch.setattr(ApplicationService, "claim_build", claim_build)
    worker = builds.ApplicationBuildWorker(driver=Mock(), config=Mock(), owner="test")
    worker._execute = AsyncMock()
    [consumer] = worker.consumers()
    build_id = uuid7()
    payload = {"build_id": str(build_id)}
    claim = Mock()
    claim_build.side_effect = [(None, 5.0), (claim, None), (None, None)]
    await consumer.handler({"build_id": "invalid"})
    claim_build.assert_not_awaited()
    with pytest.raises(task_queue.RetryTask) as retry:
        await consumer.handler(payload)
    assert retry.value.delay == 5.0
    claim_build.assert_awaited_once_with("test", builds._LEASE_SECONDS, build_id)
    worker._execute.assert_not_awaited()
    await consumer.handler(payload)
    await consumer.handler(payload)
    worker._execute.assert_awaited_once_with(claim)


async def test_build_claim_is_idempotent_and_scoped_to_message(postgres: AsyncSession) -> None:
    """同一事务中有两个待构建应用，重投和失效消息都不能认领另一应用。"""
    suffix = uuid7().hex
    workspace = WorkspaceRecord(name=suffix, slug=suffix, display_name="构建消息测试")
    user = UserRecord(username=suffix, email=f"{suffix}@example.test", password="fixture")
    postgres.add_all([workspace, user])
    await postgres.flush()
    domain = OntologyDomainRecord(workspace_id=workspace.id, name="测试")
    postgres.add(domain)
    await postgres.flush()
    ontology = OntologyRecord(workspace_id=workspace.id, domain_id=domain.id, name="订单")
    postgres.add(ontology)
    await postgres.flush()
    release = OntologyVersionRecord(
        ontology_id=ontology.id,
        version_number="v0",
        node_kind="release",
        lifecycle_status="released",
        snapshot_hash="0" * 64,
    )
    postgres.add(release)
    await postgres.flush()
    service = ApplicationService(postgres)
    queued = []
    for name in ("甲", "乙"):
        app = ApplicationRecord(
            workspace_id=workspace.id,
            developer_user_id=user.id,
            initial_ontology_release_id=release.id,
            name=name,
        )
        await service.repo.add_application(app)
        queued.append(await service.repo.enqueue_build(app.id, None, "0" * 64, {}))
    first, second = queued
    age = timedelta(minutes=5)
    first.created_at = func.now() - age
    await postgres.flush()
    due = await service.repo.due_build_ids(age, 20)
    assert first.id in due and second.id not in due
    assert await service.claim_build("worker", 90, uuid7()) == (None, None)
    claim, delay = await service.claim_build("worker", 90, second.id)
    assert claim is not None and claim.build_id == second.id and delay is None
    repeated, delay = await service.claim_build("other", 90, second.id)
    assert repeated is None and delay is not None and delay > 0
    assert first.status == "queued"
    assert await service.repo.fail_build(claim, "test", "测试失败")
    assert await service.claim_build("other", 90, second.id) == (None, None)
    assert first.status == "queued"


async def test_memory_consumers_route_by_topic_and_retry_later(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runner = Mock(spec=memory.MemoryJobRunner)
    runner.run_job.side_effect = [None, 30.0]
    worker = memory.MemoryWorker(runner=runner, retention_runner=Mock(), coordinator=Mock())
    monkeypatch.setattr(memory, "_worker", worker)
    monkeypatch.setattr(settings, "memory_extraction_enabled", True)
    monkeypatch.setattr(settings, "memory_dream_enabled", True)
    consumers = {spec.name: spec.handler for spec in memory.memory_consumers()}
    job_id = uuid7()
    payload = {"job_id": str(job_id)}
    await consumers[EXTRACT_TOPIC]({})
    runner.run_job.assert_not_awaited()
    await consumers[EXTRACT_TOPIC](payload)
    runner.run_job.assert_awaited_once_with(job_id, "extract")
    with pytest.raises(task_queue.RetryTask) as retry:
        await consumers[DREAM_TOPIC](payload)
    assert retry.value.delay == 30.0
    runner.run_job.assert_awaited_with(job_id, "dream")
    monkeypatch.setattr(settings, "memory_extraction_enabled", False)
    assert [spec.name for spec in memory.memory_consumers()] == [DREAM_TOPIC]


@pytest.mark.parametrize("job_type", ["extract", "dream"])
async def test_memory_message_cannot_claim_another_job(
    monkeypatch: pytest.MonkeyPatch, job_type: str
) -> None:
    job_id = uuid7()
    claim = AsyncMock(return_value=True)
    monkeypatch.setattr(memory, "AsyncSessionLocal", AsyncSession)
    monkeypatch.setattr(MemoryJobService, "claim", claim)
    runner = memory.MemoryJobRunner(models=Mock())
    runner._execute_claimed = AsyncMock(return_value=True)
    assert await runner.run_job(job_id, job_type) is None
    claim.assert_awaited_once_with(job_id, job_type, runner.worker_id, None)
    runner._execute_claimed.assert_awaited_once_with(job_id, job_type)

    claim.return_value = False
    retry_delay = AsyncMock(return_value=None)
    monkeypatch.setattr(MemoryJobService, "retry_delay", retry_delay)
    assert await runner.run_job(job_id, job_type) is None
    retry_delay.assert_awaited_once_with(job_id, job_type, None)
    runner._execute_claimed.assert_awaited_once()


@pytest.mark.parametrize(("inline", "retry_delay"), [(True, None), (True, 5.0), (False, None)])
async def test_extraction_dispatches_on_retry_or_async_mode(
    monkeypatch: pytest.MonkeyPatch, inline: bool, retry_delay: float | None
) -> None:
    monkeypatch.setattr(settings, "memory_extraction_inline", inline)
    publish = AsyncMock()
    monkeypatch.setattr(task_queue, "publish", publish)
    run_job = AsyncMock(return_value=retry_delay)
    monkeypatch.setattr(memory.MemoryJobRunner, "run_job", run_job)
    provider = builtin_provider.BuiltinMemoryProvider(models=Mock())
    job_id = uuid7()
    ticket = MemoryWriteTicket(turn=TurnRef(uuid7(), uuid7(), uuid7(), uuid7()), ref=str(job_id))
    await provider.after_commit(ticket)
    if inline:
        run_job.assert_awaited_once_with(job_id, "extract")
    else:
        run_job.assert_not_awaited()
    if inline and retry_delay is None:
        publish.assert_not_awaited()
    else:
        publish.assert_awaited_once_with(
            EXTRACT_TOPIC, {"job_id": str(job_id)}, f"{EXTRACT_TOPIC}:{job_id}"
        )


async def test_recovery_only_republishes_overdue_jobs_after_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "memory_extraction_enabled", True)
    monkeypatch.setattr(settings, "memory_dream_enabled", True)
    publish = AsyncMock()
    monkeypatch.setattr(task_queue, "publish", publish)
    build_id, extract_id, dream_id = uuid7(), uuid7(), uuid7()
    async with AsyncSession() as db:
        application = ApplicationService(db)
        jobs = MemoryJobService(db)
        application.repo.due_build_ids = AsyncMock(return_value=[build_id])
        jobs.job_repo.due_job_ids = AsyncMock(side_effect=[[extract_id], [dream_id]])
        async with db.begin():
            await application.recover_builds(300)
            await jobs.recover_jobs(300)
            publish.assert_not_awaited()
    expected = [
        (BUILD_TOPIC, {"build_id": str(build_id)}, f"{BUILD_TOPIC}:{build_id}:recover:"),
        (EXTRACT_TOPIC, {"job_id": str(extract_id)}, f"{EXTRACT_TOPIC}:{extract_id}:recover:"),
        (DREAM_TOPIC, {"job_id": str(dream_id)}, f"{DREAM_TOPIC}:{dream_id}:recover:"),
    ]
    for call, (topic, payload, prefix) in zip(publish.await_args_list, expected, strict=True):
        assert call.args[:2] == (topic, payload)
        assert call.args[2].startswith(prefix)


async def test_memory_claim_checks_scope_expiry_and_attempts(postgres: AsyncSession) -> None:
    suffix = uuid7().hex
    workspace = WorkspaceRecord(name=suffix, slug=suffix, display_name="记忆消息测试")
    user = UserRecord(username=suffix, email=f"{suffix}@example.test", password="fixture")
    postgres.add_all([workspace, user])
    await postgres.flush()
    jobs = MemoryJobService(postgres)
    scope = workspace.id, user.id
    space = await jobs.memory_repo.get_or_create_space_for_update(*scope)
    job = await jobs.job_repo.enqueue_dream(
        space_id=space.id,
        idempotency_key=suffix,
        max_attempts=1,
        model="test",
        prompt_version="v1",
        base_catalog_version=0,
    )
    age = timedelta(minutes=5)
    assert job.id not in await jobs.job_repo.due_job_ids("dream", age, 10)
    assert not await jobs.claim(job.id, "extract", "worker", scope)
    assert not await jobs.claim(job.id, "dream", "worker", (workspace.id, uuid7()))
    assert await jobs.claim(job.id, "dream", "worker", scope)
    assert not await jobs.claim(job.id, "dream", "other", None)
    await postgres.refresh(job)
    delay = await jobs.retry_delay(job.id, "dream", scope)
    assert delay is not None and delay > 0
    job.lease_until = func.now() - age
    await postgres.flush()
    assert job.id in await jobs.job_repo.due_job_ids("dream", age, 10)
    assert not await jobs.claim(job.id, "dream", "other", None)
    assert job.status == "dead"
    assert await jobs.retry_delay(job.id, "dream", scope) is None


async def test_dream_dispatch_waits_for_extraction_commit(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "memory_dream_enabled", True)
    monkeypatch.setattr(MemoryRolloutService, "dream_enabled", Mock(return_value=True))
    monkeypatch.setattr(ModelService, "select_provider", AsyncMock(return_value=None))
    publish = AsyncMock()
    monkeypatch.setattr(task_queue, "publish", publish)
    space = SimpleNamespace(
        id=uuid7(),
        workspace_id=uuid7(),
        user_id=uuid7(),
        last_dream_at=None,
        last_scan_at=None,
        sessions_since_dream=settings.memory_dream_min_sessions,
        catalog_version=3,
    )
    extract = SimpleNamespace(job_type="extract", session_id=uuid7(), space_id=space.id)
    dream = SimpleNamespace(id=uuid7())
    async with AsyncSession() as db:
        jobs = MemoryJobService(db)
        jobs.memory_repo.get_space_for_worker = AsyncMock(return_value=space)
        jobs.memory_repo.count_active_items = AsyncMock(
            return_value=settings.memory_dream_min_items
        )
        jobs.memory_repo.mark_dream_scan = AsyncMock()
        jobs.job_repo.has_succeeded_extract_for_session_since = AsyncMock(return_value=True)
        jobs.job_repo.has_live_dream = AsyncMock(return_value=False)
        jobs.job_repo.enqueue_dream = AsyncMock(return_value=dream)
        async with db.begin():
            await jobs.record_extract_success_and_maybe_enqueue_dream(
                extract, completed_at=datetime.now(UTC), env_model=lambda _: "test"
            )
            publish.assert_not_awaited()
    publish.assert_awaited_once_with(
        DREAM_TOPIC, {"job_id": str(dream.id)}, f"{DREAM_TOPIC}:{dream.id}"
    )


async def test_failed_extraction_dispatch_keeps_completed_turn(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(settings, "memory_extraction_inline", False)
    publish = AsyncMock(side_effect=task_queue.TaskQueueUnavailable("测试中断"))
    monkeypatch.setattr(task_queue, "publish", publish)
    ticket = MemoryWriteTicket(turn=TurnRef(uuid7(), uuid7(), uuid7(), uuid7()), ref=str(uuid7()))
    await builtin_provider.BuiltinMemoryProvider(models=Mock()).after_commit(ticket)
    publish.assert_awaited_once()
    assert ticket.ref in caplog.text
