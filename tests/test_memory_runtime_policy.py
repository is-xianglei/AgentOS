"""工作区策略在召回、提取、整理的各事务边界生效。"""

import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid7

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from harness.adapters.memory.builtin_provider import BuiltinMemoryProvider
from harness.app.ports import ModelResolver
from harness.domain.memory import TurnRef
from harness.domain.prompts.memory_jobs import DREAM_PROMPT_VERSION, EXTRACTION_PROMPT_VERSION
from memory import policy
from memory.jobs import actions as jobs
from memory.jobs.dream import (
    MemoryDreamFailure,
    MemoryDreamResult,
    MemoryDreamService,
    PreparedDream,
)
from memory.jobs.extraction import (
    ExtractionSource,
    MemoryExtractionFailure,
    MemoryExtractionResult,
    MemoryExtractionService,
)
from memory.jobs.repository import MemoryJobRepository
from memory.jobs.service import DREAM_TOPIC, EXTRACT_TOPIC, MemoryJobService
from memory.models import MemoryJobRecord
from memory.recall import actions as recall
from memory.recall.service import FrozenMemory
from memory.repository import MemoryRepository
from model_service.service import ModelService
from session.service import SessionService
from workspace.schemas import DEFAULT_MEMORY_SETTINGS, WorkspaceMemorySettings
from workspace.service import WorkspaceService


def test_recall_rechecks_policy_for_frozen_context_and_during_selection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    turn = TurnRef(uuid7(), uuid7(), uuid7(), uuid7())
    provider = BuiltinMemoryProvider(Mock(spec=ModelResolver))
    disabled = DEFAULT_MEMORY_SETTINGS.model_copy(update={"recall_enabled": False})
    policies = {turn.workspace_id: disabled}
    lookup = AsyncMock(return_value=policies)
    monkeypatch.setattr(WorkspaceService, "get_memory_settings_by_ids", lookup)
    monkeypatch.setattr(recall, "AsyncSessionLocal", AsyncSession)
    frozen = AsyncMock(return_value=FrozenMemory("历史偏好"))
    monkeypatch.setattr(recall, "read_frozen_memory", frozen)
    freeze = AsyncMock()
    monkeypatch.setattr(recall, "freeze_recall", freeze)
    catalog = SimpleNamespace(snapshot=SimpleNamespace(entries=()))
    source = SimpleNamespace(catalog=catalog, recent_texts=())
    monkeypatch.setattr(recall, "read_recall_input", AsyncMock(return_value=source))

    async def run() -> None:
        async with AsyncSession() as db:
            assert await provider.recall(turn) is None
            assert await provider.inherited(db, turn) is None
            frozen.assert_not_awaited()
            policies[turn.workspace_id] = DEFAULT_MEMORY_SETTINGS
            inherited = await provider.inherited(db, turn)
            assert inherited is not None and inherited.message_prefix == "历史偏好"
            assert await provider.recall(turn) == inherited

        frozen.return_value = None
        lookup.side_effect = [policies, {turn.workspace_id: disabled}]
        assert await provider.recall(turn) is None
        freeze.assert_not_awaited()
        assert lookup.await_args.kwargs["lock"] is True

    asyncio.run(run())


def test_extraction_creates_a_ticket_only_when_enabled(monkeypatch: pytest.MonkeyPatch) -> None:
    turn = TurnRef(uuid7(), uuid7(), uuid7(), uuid7())
    session = SimpleNamespace(
        id=turn.session_id, user_id=turn.user_id, workspace_id=turn.workspace_id,
    )
    completed = SimpleNamespace(
        id=turn.turn_id, workspace_id=turn.workspace_id, user_id=turn.user_id,
        session_id=turn.session_id, status="completed", completed_message_id=uuid7(),
    )
    monkeypatch.setattr(SessionService, "get_required", AsyncMock(return_value=session))
    monkeypatch.setattr(SessionService, "get_turn_required", AsyncMock(return_value=completed))
    disabled = DEFAULT_MEMORY_SETTINGS.model_copy(
        update={"extraction_enabled": False, "dream_enabled": False},
    )
    policies = {turn.workspace_id: disabled}
    lookup = AsyncMock(return_value=policies)
    monkeypatch.setattr(WorkspaceService, "get_memory_settings_by_ids", lookup)
    space = SimpleNamespace(id=uuid7(), catalog_version=7)
    create_space = AsyncMock(return_value=space)
    monkeypatch.setattr(MemoryRepository, "get_or_create_space_for_update", create_space)
    monkeypatch.setattr(ModelService, "select_provider", AsyncMock(return_value=None))
    job = SimpleNamespace(id=uuid7())
    enqueue = AsyncMock(return_value=job)
    monkeypatch.setattr(MemoryJobRepository, "enqueue_extract", enqueue)
    provider = BuiltinMemoryProvider(Mock(spec=ModelResolver))

    async def run() -> None:
        async with AsyncSession() as db:
            assert await provider.on_turn_completed(db, turn) is None
            create_space.assert_not_awaited()
            enqueue.assert_not_awaited()
            policies[turn.workspace_id] = DEFAULT_MEMORY_SETTINGS
            ticket = await provider.on_turn_completed(db, turn)
            assert ticket is not None and ticket.ref == str(job.id)
            create_space.assert_awaited_once_with(turn.workspace_id, turn.user_id)
            enqueue.assert_awaited_once()
            assert enqueue.await_args.kwargs["prompt_version"] == EXTRACTION_PROMPT_VERSION
            assert enqueue.await_args.kwargs["max_attempts"] == policy.JOB_MAX_ATTEMPTS

    asyncio.run(run())


def test_disabled_jobs_skip_inputs_and_discard_in_flight_results(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace_id = uuid7()
    settings = DEFAULT_MEMORY_SETTINGS.model_dump()
    settings["extraction_enabled"] = False
    disabled = WorkspaceMemorySettings.model_validate(settings)
    lookup = AsyncMock(return_value={workspace_id: disabled})
    monkeypatch.setattr(WorkspaceService, "get_memory_settings_by_ids", lookup)
    turn = SimpleNamespace(workspace_id=workspace_id)
    job = SimpleNamespace(job_type="extract", session_id=uuid7(), turn_id=uuid7(), space_id=uuid7())
    monkeypatch.setattr(SessionService, "get", AsyncMock(return_value=Mock()))
    monkeypatch.setattr(SessionService, "get_turn", AsyncMock(return_value=turn))
    monkeypatch.setattr(MemoryJobRepository, "get_owned_lease", AsyncMock(return_value=job))
    monkeypatch.setattr(MemoryRepository, "get_space_for_worker", AsyncMock(return_value=turn))
    extract = AsyncMock()
    dream = AsyncMock()
    monkeypatch.setattr(MemoryExtractionService, "apply", extract)
    monkeypatch.setattr(MemoryDreamService, "apply", dream)

    async def run() -> None:
        async with AsyncSession() as db:
            service = MemoryJobService(db)
            with pytest.raises(MemoryExtractionFailure) as before:
                await MemoryExtractionService(db).load_source(uuid7(), "worker")
            assert before.value.code == "extraction_disabled" and not before.value.retryable
            job.job_type = "dream"
            with pytest.raises(MemoryDreamFailure) as preview:
                await MemoryDreamService(db).model_ref(uuid7(), "worker")
            assert preview.value.code == "dream_disabled" and not preview.value.retryable

            source = Mock(spec=ExtractionSource, workspace_id=workspace_id)
            with pytest.raises(MemoryExtractionFailure) as after:
                await service.finish_extraction(source, "worker", MemoryExtractionResult())
            assert not after.value.retryable
            prepared = Mock(spec=PreparedDream, workspace_id=workspace_id)
            with pytest.raises(MemoryDreamFailure) as completed:
                await service.finish_dream(uuid7(), "worker", prepared, MemoryDreamResult())
            assert not completed.value.retryable
            extract.assert_not_awaited()
            dream.assert_not_awaited()
            assert [call.kwargs["lock"] for call in lookup.await_args_list] == [
                False, False, True, True,
            ]

    asyncio.run(run())


@pytest.mark.parametrize("enabled", [True, False])
def test_dream_uses_workspace_switch_after_extraction(
    enabled: bool, monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = Mock(spec=AsyncSession)
    service = MemoryJobService(db)
    space = SimpleNamespace(
        id=uuid7(), workspace_id=uuid7(), user_id=uuid7(), last_dream_at=None,
        last_scan_at=None, sessions_since_dream=policy.DREAM_MIN_SESSIONS, catalog_version=2,
    )
    job = Mock(spec=MemoryJobRecord, job_type="extract", session_id=uuid7(), space_id=space.id)
    service.memory_repo = Mock(spec=MemoryRepository)
    service.memory_repo.get_space_for_worker.return_value = space
    service.memory_repo.count_active_items.return_value = policy.DREAM_MIN_ITEMS
    service.job_repo = Mock(spec=MemoryJobRepository)
    service.job_repo.has_succeeded_extract_for_session_since.return_value = True
    service.job_repo.has_live_dream.return_value = False
    service.job_repo.enqueue_dream.return_value = SimpleNamespace(id=uuid7())
    monkeypatch.setattr(ModelService, "select_provider", AsyncMock(return_value=None))
    dispatch = Mock()
    monkeypatch.setattr("memory.jobs.service.defer_task", dispatch)
    enqueue = service._record_extract_success_and_maybe_enqueue_dream(
        job, completed_at=datetime.now(UTC), dream_enabled=enabled,
    )
    asyncio.run(enqueue)
    if enabled:
        service.job_repo.enqueue_dream.assert_awaited_once()
        values = service.job_repo.enqueue_dream.await_args.kwargs
        assert values["space_id"] == space.id and values["prompt_version"] == DREAM_PROMPT_VERSION
        assert dispatch.call_args.args[1] == DREAM_TOPIC
    else:
        service.job_repo.enqueue_dream.assert_not_awaited()
        dispatch.assert_not_called()


def test_consumers_are_available_for_both_job_types(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(jobs, "_worker", Mock(spec=jobs.MemoryWorker))
    consumers = jobs.memory_consumers()
    assert [spec.name for spec in consumers] == [EXTRACT_TOPIC, DREAM_TOPIC]
