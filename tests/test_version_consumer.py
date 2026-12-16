"""版本消息先筛选再加锁复核，映射独立提交，外部效果在提交后发出。"""

from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid7

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from core.task_queue import RetryTask
from dataset import version_consumer
from ontology_runtime import actions, apply
from ontology_runtime.evaluation import EvaluationOutcome, ExternalEffect, SentinelEvaluator
from ontology_runtime.service import ApplyOutcome
from ontology_runtime.triggers import InstanceChanges

pytestmark = pytest.mark.anyio
TARGET = apply.AutoApplyTarget(uuid7(), uuid7(), str(uuid7()), uuid7(), uuid7(), uuid7())


async def test_auto_apply_only_uses_latest_eligible_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = AsyncMock(spec=AsyncSession)
    dataset = SimpleNamespace(kind="curated", latest_version_id=TARGET.version_id)
    datasets = AsyncMock()
    datasets.find.return_value = dataset
    datasets.review_status.return_value = "pending_review"
    monkeypatch.setattr(apply, "DatasetService", lambda db: datasets)
    source = SimpleNamespace(
        ontology_id=TARGET.ontology_id,
        release_id=TARGET.release_id,
        mapping_kind="object",
        mapping_id=TARGET.mapping_id,
        status="pending",
        auto_apply_on_review=True,
        auto_apply_on_version=True,
    )
    repo = AsyncMock()
    repo.mapping_sources_by_dataset.return_value = [source]
    monkeypatch.setattr(apply, "OntologyRuntimeRepository", lambda db: repo)
    ontology = SimpleNamespace(
        id=TARGET.ontology_id,
        workspace_id=TARGET.workspace_id,
        current_release_id=TARGET.release_id,
    )
    monkeypatch.setattr(
        apply.OntologyService, "find_ontology_by_id", AsyncMock(return_value=ontology)
    )
    args = (db, TARGET.dataset_id, TARGET.version_id)
    assert await apply.auto_apply_targets(db, TARGET.dataset_id, uuid7(), "review_approved") == []
    assert await apply.auto_apply_targets(*args, "version_published") == []
    assert await apply.auto_apply_targets(*args, "review_approved") == []
    repo.mapping_sources_by_dataset.assert_not_awaited()
    datasets.review_status.return_value = "approved"
    assert await apply.auto_apply_targets(*args, "review_approved") == [TARGET]
    dataset.kind = "raw"
    assert await apply.auto_apply_targets(*args, "review_approved") == []
    assert await apply.auto_apply_targets(*args, "version_published") == [TARGET]
    source.status = "applied"
    source.applied_dataset_version_id = TARGET.version_id
    assert await apply.auto_apply_targets(*args, "version_published") == []


@pytest.mark.parametrize("change", ["release", "version", "applied", "disabled"])
async def test_apply_rechecks_after_lock(monkeypatch: pytest.MonkeyPatch, change: str) -> None:
    db = AsyncMock(spec=AsyncSession)
    ontology = SimpleNamespace(
        workspace_id=TARGET.workspace_id,
        current_release_id=uuid7() if change == "release" else TARGET.release_id,
        projection_status="ready",
    )
    mapping = {"id": TARGET.mapping_id, "curated_dataset_id": str(TARGET.dataset_id)}
    release = SimpleNamespace(id=TARGET.release_id, snapshot={"mappings": [mapping]})
    ontologies = AsyncMock()
    ontologies.find_ontology_by_id.return_value = ontology
    ontologies.require_release.return_value = release
    monkeypatch.setattr(apply, "OntologyService", lambda db: ontologies)
    monkeypatch.setattr(apply, "resolve_mapping_target", Mock(return_value={"id": str(uuid7())}))
    source = SimpleNamespace(
        dataset_id=TARGET.dataset_id,
        mapping_kind="object",
        status="applied" if change == "applied" else "pending",
        applied_dataset_version_id=TARGET.version_id,
        auto_apply_on_version=change != "disabled",
    )
    repo = AsyncMock()
    repo.mapping_sources_for.return_value = [source]
    monkeypatch.setattr(apply, "OntologyRuntimeRepository", lambda db: repo)
    datasets = AsyncMock()
    datasets.get.return_value = SimpleNamespace(
        kind="raw", latest_version_id=uuid7() if change == "version" else TARGET.version_id
    )
    monkeypatch.setattr(apply, "DatasetService", lambda db: datasets)
    args = (db, TARGET.workspace_id, TARGET.ontology_id, TARGET.mapping_id, None)
    assert await actions.apply_mapping(*args, expected=TARGET) is None
    ontologies.find_ontology_by_id.assert_awaited_once_with(TARGET.ontology_id, for_update=True)
    if change != "release":
        datasets.get.assert_awaited_once_with(
            TARGET.workspace_id, TARGET.dataset_id, for_update=True
        )
    datasets.require_reviewed.assert_not_awaited()
    assert source.status != "applying"
    db.commit.assert_not_awaited()


async def test_failure_retries_only_outstanding_mappings(monkeypatch: pytest.MonkeyPatch) -> None:
    event = version_consumer.VersionEvent(
        event_id=uuid7(),
        dataset_id=TARGET.dataset_id,
        version_id=TARGET.version_id,
        event_type="version_published",
    )
    payload = event.model_dump(mode="json")
    second = replace(TARGET, mapping_id=str(uuid7()))
    discover = AsyncMock(side_effect=[[TARGET, second], [TARGET]])
    monkeypatch.setattr(apply, "auto_apply_targets", discover)
    execute = AsyncMock(side_effect=[RuntimeError("投影失败"), {}, {}])
    monkeypatch.setattr(actions, "apply_mapping", execute)
    sessions = [AsyncMock(spec=AsyncSession) for _ in range(5)]
    for session in sessions:
        session.__aenter__.return_value = session
    factory = Mock(side_effect=sessions)
    monkeypatch.setattr(version_consumer, "AsyncSessionLocal", factory)
    await version_consumer.handle_version({})
    factory.assert_not_called()
    with pytest.raises(RetryTask) as failure:
        await version_consumer.handle_version(payload)
    assert failure.value.delay == 30
    sessions[1].commit.assert_not_awaited()
    sessions[2].commit.assert_awaited_once()
    await version_consumer.handle_version(payload)
    sessions[4].commit.assert_awaited_once()
    assert [call.kwargs["expected"] for call in execute.await_args_list] == [TARGET, second, TARGET]


@pytest.mark.parametrize("fail", [None, "evaluation", "commit"])
async def test_apply_delivers_after_all_evaluations_commit(
    monkeypatch: pytest.MonkeyPatch, fail: str | None
) -> None:
    db = AsyncMock(spec=AsyncSession)
    ticket = SimpleNamespace(
        ontology_id=TARGET.ontology_id, snapshot={}, mapping_ids=(TARGET.mapping_id,), fenced=False
    )
    changes = InstanceChanges(db, TARGET.ontology_id, TARGET.release_id)
    changes.object_types.update([str(uuid7()), str(uuid7())])
    outcome = ApplyOutcome(1, 0, changes.triggers())
    monkeypatch.setattr(apply, "begin_apply", AsyncMock(return_value=ticket))
    monkeypatch.setattr(apply, "read_apply_datasets", AsyncMock(return_value=[]))
    monkeypatch.setattr(
        actions, "project", Mock(return_value=SimpleNamespace(objects=[], links=[]))
    )
    monkeypatch.setattr(apply, "write_apply", AsyncMock(return_value=outcome))
    monkeypatch.setattr(apply, "finish_apply", AsyncMock())
    monkeypatch.setattr(actions, "invalidate", AsyncMock())
    effects = [
        ExternalEffect(uuid7(), TARGET.ontology_id, ({"type": "webhook"},)) for _ in range(2)
    ]
    results = [EvaluationOutcome(1, 1, (item,)) for item in effects]
    evaluate = AsyncMock(side_effect=results)
    monkeypatch.setattr(SentinelEvaluator, "process", evaluate)
    deliver = AsyncMock()
    monkeypatch.setattr(actions, "deliver_external", deliver)
    args = (db, TARGET.workspace_id, TARGET.ontology_id, TARGET.mapping_id, None)
    if fail:
        if fail == "evaluation":
            evaluate.side_effect = [results[0], RuntimeError("评估失败")]
        else:
            db.commit.side_effect = RuntimeError("提交失败")
        with pytest.raises(RuntimeError, match="失败"):
            await actions.apply_mapping(*args)
        deliver.assert_not_awaited()
        return
    calls = Mock()
    calls.attach_mock(evaluate, "evaluate")
    calls.attach_mock(db.commit, "commit")
    calls.attach_mock(deliver, "deliver")
    await actions.apply_mapping(*args)
    assert [call[0] for call in calls.mock_calls] == ["evaluate", "evaluate", "commit", "deliver"]
    deliver.assert_awaited_once_with(db, effects)


@pytest.mark.parametrize("operation", ["run_action", "decide", "run_sentinels"])
async def test_http_actions_wait_for_commit_before_webhooks(
    monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    db = AsyncMock(spec=AsyncSession)
    effect = ExternalEffect(uuid7(), TARGET.ontology_id, ({"type": "webhook"},))
    outcome = actions.governance_scripts.ActionOutcome({}, (effect,))
    run = AsyncMock(return_value=outcome)
    monkeypatch.setattr(actions.governance_scripts, "run_action", run)
    monkeypatch.setattr(actions.governance_scripts, "decide_action", run)
    summary = actions.evaluation_scripts.ManualRunOutcome({}, (effect,))
    manual = AsyncMock(return_value=summary)
    monkeypatch.setattr(actions.evaluation_scripts, "run_sentinels_manually", manual)
    monkeypatch.setattr(actions, "invalidate", AsyncMock())

    async def deliver(session: AsyncSession, effects: tuple[ExternalEffect, ...]) -> None:
        assert session is db
        assert effects == (effect,)
        db.commit.assert_awaited_once()

    delivery = AsyncMock(side_effect=deliver)
    monkeypatch.setattr(actions, "deliver_external", delivery)
    args = (db, TARGET.workspace_id, TARGET.ontology_id)
    if operation == "run_action":
        await actions.run_action(*args, str(uuid7()), None, {}, False, uuid7())
    elif operation == "decide":
        await actions.decide(*args, uuid7(), "approved", None, TARGET.release_id, uuid7())
    else:
        await actions.run_sentinels(*args)
    delivery.assert_awaited_once()
