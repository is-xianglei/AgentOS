"""哨兵显式变更、消息去重和提交顺序。"""

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid7

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from core import task_queue
from ontology_runtime import actions, evaluation, triggers
from ontology_runtime.action_engine import ActionEngine, ActionRequest, ActionRun
from ontology_runtime.evaluation import EvaluationOutcome, ExternalEffect, SentinelEvaluator
from ontology_runtime.facts import FactWriter
from ontology_runtime.models import (
    OntologyActionLogRecord,
    OntologyObjectInstanceRecord,
    OntologySentinelFiringRecord,
)
from ontology_runtime.service import ApplyOutcome
from ontology_runtime.triggers import EVALUATE_TOPIC, InstanceChanges, SentinelTrigger

ONTOLOGY_ID = uuid7()
RELEASE_ID = uuid7()
TYPE_ID = str(uuid7())
SENTINEL_ID = str(uuid7())


def test_explicit_changes_preserve_pattern_samples_and_merge_scopes() -> None:
    db = Mock(spec=AsyncSession)
    changes = InstanceChanges(db, ONTOLOGY_ID, RELEASE_ID)
    record = OntologyObjectInstanceRecord(
        object_type_id=TYPE_ID,
        instance_key="key",
        properties={"score": 8},
        computed={"high": True},
    )

    changes.record_object(record)
    changes.record_object(record, {"score": 8, "high": True})
    changes.record_object(record, {"score": 7, "high": True})
    changes.record_object(record, deleted=True)
    changes.link_types.add(TYPE_ID)

    samples = [call.args[0] for call in db.add.call_args_list]
    expected = [
        ("created", "high", None, True),
        ("created", "score", None, 8),
        ("updated", "score", 7, 8),
        ("deleted", "__deleted__", {"score": 8, "high": True}, None),
    ]
    assert [(s.change_kind, s.property_key, s.old_value, s.new_value) for s in samples] == expected
    events = changes.triggers()
    assert [event.event_kind for event in events] == ["object_change", "link_change"]
    assert all(event.chain_id == changes.chain_id for event in events)
    assert all(event.type_id == TYPE_ID for event in events)


def test_scheduled_scan_deduplication_uses_last_successful_scan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    defer = Mock()
    monkeypatch.setattr(triggers, "defer_task", defer)
    db = Mock(spec=AsyncSession)
    next_scan = datetime.now(UTC)
    for last in (None, None, next_scan):
        event = SentinelTrigger(
            ontology_id=ONTOLOGY_ID,
            release_id=RELEASE_ID,
            event_kind="scheduled_scan",
            sentinel_id=SENTINEL_ID,
            enable_generation=1,
            last_scanned_at=last,
        )
        event.defer(db)

    first, duplicate, second = [call.args for call in defer.call_args_list]
    assert first[1] == EVALUATE_TOPIC
    assert first[3] == duplicate[3] != second[3]
    assert SentinelTrigger.model_validate(second[2]) == event


@pytest.fixture
def sentinel_context() -> tuple[SentinelEvaluator, AsyncMock, SimpleNamespace, SentinelTrigger]:
    db = AsyncMock(spec=AsyncSession)
    db.get.return_value = None
    evaluator = SentinelEvaluator(db)
    ontology = SimpleNamespace(id=ONTOLOGY_ID, current_release_id=RELEASE_ID)
    binding = {"object_type_id": TYPE_ID, "alias": "source"}
    definition = {"id": SENTINEL_ID, "enabled": True, "bindings": [binding]}
    release = SimpleNamespace(id=RELEASE_ID, snapshot={"sentinels": [definition]})
    evaluator.ontologies.find_ontology_by_id = AsyncMock(return_value=ontology)
    evaluator.ontologies.get_version = AsyncMock(return_value=release)
    evaluator.repo.sentinel_runtimes = AsyncMock(return_value={})
    evaluator.repo.dynamic_sentinels = AsyncMock(return_value=[])
    evaluator.repo.instances = AsyncMock(return_value=[])
    evaluator.repo.matches = AsyncMock(return_value={})
    event = SentinelTrigger(
        ontology_id=ONTOLOGY_ID, release_id=RELEASE_ID, event_kind="object_change", type_id=TYPE_ID
    )
    return evaluator, db, ontology, event


@pytest.mark.anyio
async def test_evaluation_rechecks_release_and_ignores_redelivery(
    sentinel_context: tuple[SentinelEvaluator, AsyncMock, SimpleNamespace, SentinelTrigger],
) -> None:
    evaluator, db, ontology, event = sentinel_context

    assert await evaluator.process(event) == EvaluationOutcome(1, 0)
    firing = db.add.call_args.args[0]
    assert isinstance(firing, OntologySentinelFiringRecord)
    assert firing.id == event.id
    assert firing.status == "no_match", firing.error

    db.get.return_value = firing
    assert await evaluator.process(event) == EvaluationOutcome(0, 0)
    ontology.current_release_id = uuid7()
    assert await evaluator.process(event) == EvaluationOutcome(0, 0)
    db.add.assert_called_once()
    evaluator.ontologies.get_version.assert_awaited_once()


@pytest.mark.anyio
async def test_consumer_commits_before_external_delivery(monkeypatch: pytest.MonkeyPatch) -> None:
    db = AsyncMock(spec=AsyncSession)
    db.__aenter__.return_value = db
    monkeypatch.setattr(actions, "AsyncSessionLocal", lambda: db)
    event = SentinelTrigger(
        ontology_id=ONTOLOGY_ID, release_id=RELEASE_ID, event_kind="release_activation"
    )
    effect = ExternalEffect(uuid7(), ONTOLOGY_ID, ({"type": "webhook"},))
    process = AsyncMock(return_value=EvaluationOutcome(1, 1, (effect,)))
    monkeypatch.setattr(SentinelEvaluator, "process", process)
    monkeypatch.setattr(actions, "invalidate", AsyncMock())

    async def deliver(session: AsyncSession, effects: tuple[ExternalEffect, ...]) -> None:
        assert session is db
        db.commit.assert_awaited_once()
        assert effects == (effect,)

    monkeypatch.setattr(actions, "deliver_external", deliver)
    await actions.handle_evaluation(event.model_dump(mode="json"))
    process.assert_awaited_once_with(event)
    assert db.commit.await_count == 2


@pytest.mark.anyio
async def test_consumer_propagates_failure_for_redelivery(monkeypatch: pytest.MonkeyPatch) -> None:
    db = AsyncMock(spec=AsyncSession)
    db.__aenter__.return_value = db
    monkeypatch.setattr(actions, "AsyncSessionLocal", lambda: db)
    event = SentinelTrigger(
        ontology_id=ONTOLOGY_ID, release_id=RELEASE_ID, event_kind="release_activation"
    )
    process = AsyncMock(side_effect=RuntimeError("评估中断"))
    monkeypatch.setattr(SentinelEvaluator, "process", process)

    with pytest.raises(RuntimeError, match="评估中断"):
        await actions.handle_evaluation(event.model_dump(mode="json"))
    db.commit.assert_not_awaited()


@pytest.mark.anyio
async def test_action_trigger_waits_for_outer_commit(monkeypatch: pytest.MonkeyPatch) -> None:
    publish = AsyncMock()
    monkeypatch.setattr(task_queue, "publish", publish)
    event = SentinelTrigger(
        ontology_id=ONTOLOGY_ID, release_id=RELEASE_ID, event_kind="object_change", type_id=TYPE_ID
    )
    async with AsyncSession() as db:
        async with db.begin():
            async with db.begin_nested():
                event.defer(db)
            publish.assert_not_awaited()
            await db.rollback()
        publish.assert_not_awaited()
        async with db.begin():
            event.defer(db)
    publish.assert_awaited_once_with(
        EVALUATE_TOPIC, event.model_dump(mode="json"), f"{EVALUATE_TOPIC}:{event.id}"
    )


@pytest.mark.anyio
@pytest.mark.parametrize("stale_field", ["enable_generation", "last_scanned_at", "enabled"])
async def test_scans_skip_replaced_or_completed_round(stale_field: str) -> None:
    event = SentinelTrigger(
        ontology_id=ONTOLOGY_ID,
        release_id=RELEASE_ID,
        event_kind="scheduled_scan",
        sentinel_id=SENTINEL_ID,
        enable_generation=1,
    )
    db = AsyncMock(spec=AsyncSession)
    db.get.return_value = None
    evaluator = SentinelEvaluator(db)
    ontology = SimpleNamespace(id=ONTOLOGY_ID, current_release_id=RELEASE_ID)
    evaluator.ontologies.find_ontology_by_id = AsyncMock(return_value=ontology)
    evaluator.ontologies.get_version = AsyncMock(return_value=SimpleNamespace(id=RELEASE_ID))
    runtime = SimpleNamespace(
        enabled=stale_field != "enabled",
        enable_generation=2 if stale_field == "enable_generation" else 1,
        last_scanned_at=datetime.now(UTC) if stale_field == "last_scanned_at" else None,
    )
    evaluator.repo.sentinel_runtime = AsyncMock(return_value=runtime)
    assert await evaluator.process(event) == EvaluationOutcome(0, 0)
    db.add.assert_not_called()


@pytest.mark.anyio
@pytest.mark.parametrize("fail", [False, True])
async def test_only_successful_actions_trigger_evaluation(
    monkeypatch: pytest.MonkeyPatch, fail: bool
) -> None:
    db = AsyncMock(spec=AsyncSession)
    flush = AsyncMock(side_effect=ValueError("写入失败") if fail else None)
    monkeypatch.setattr(FactWriter, "flush", flush)
    chain = uuid7()
    engine = ActionEngine(
        db, ONTOLOGY_ID, RELEASE_ID, {}, datetime.now(UTC), chain_id=chain, cascade_depth=2
    )
    record = OntologyObjectInstanceRecord(
        object_type_id=TYPE_ID, instance_key="key", properties={"score": 7}, computed={}
    )
    request = ActionRequest(str(uuid7()), "key", {})
    run = ActionRun(OntologyActionLogRecord(id=uuid7()))
    plan = [{"type": "update_property", "property": "score", "new_value": 8}]

    await engine.execute({}, record, request, run, plan)

    if fail:
        assert run.log.status == "failed"
        assert not run.triggers
        return
    assert run.log.status == "success"
    (event,) = run.triggers
    assert event.event_kind == "object_change"
    assert event.type_id == TYPE_ID
    assert event.chain_id == chain
    assert event.cascade_depth == 2
    sample = db.add.call_args.args[0]
    assert (sample.property_key, sample.old_value, sample.new_value) == ("score", 7, 8)


@pytest.mark.anyio
async def test_invalid_trigger_never_runs_without_dedupe_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = Mock()
    monkeypatch.setattr(actions, "AsyncSessionLocal", session)
    payload = {
        "ontology_id": str(ONTOLOGY_ID),
        "release_id": str(RELEASE_ID),
        "event_kind": "release_activation",
    }
    await actions.handle_evaluation(payload)
    await actions.handle_evaluation({**payload, "id": str(uuid7()), "event_kind": "scheduled_scan"})
    session.assert_not_called()


@pytest.mark.anyio
async def test_mapping_evaluates_its_own_changes_after_projection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = AsyncMock(spec=AsyncSession)
    workspace_id = uuid7()
    mapping_id = str(uuid7())
    ticket = SimpleNamespace(
        ontology_id=ONTOLOGY_ID, snapshot={}, mapping_ids=(mapping_id,), fenced=False
    )
    changes = InstanceChanges(db, ONTOLOGY_ID, RELEASE_ID)
    changes.object_types.add(TYPE_ID)
    changes.link_types.add(str(uuid7()))
    outcome = ApplyOutcome(5, 2, changes.triggers())
    projection = SimpleNamespace(objects=[], links=[])
    scripts = actions.apply_scripts
    monkeypatch.setattr(scripts, "begin_apply", AsyncMock(return_value=ticket))
    monkeypatch.setattr(scripts, "read_apply_datasets", AsyncMock(return_value=[]))
    monkeypatch.setattr(actions, "project", Mock(return_value=projection))
    monkeypatch.setattr(scripts, "write_apply", AsyncMock(return_value=outcome))
    finish = AsyncMock()
    monkeypatch.setattr(scripts, "finish_apply", finish)
    monkeypatch.setattr(actions, "invalidate", AsyncMock())
    defer = Mock()
    monkeypatch.setattr(triggers, "defer_task", defer)
    processed = []

    async def evaluate(evaluator: SentinelEvaluator, trigger: SentinelTrigger) -> EvaluationOutcome:
        assert evaluator.db is db
        finish.assert_awaited_once_with(db, ticket, None, None)
        processed.append(trigger)
        return EvaluationOutcome(3, 1)

    monkeypatch.setattr(SentinelEvaluator, "process", evaluate)
    result = await actions.apply_mapping(db, workspace_id, ONTOLOGY_ID, mapping_id, None)
    assert result == {
        "total_entities": 5,
        "total_relations": 2,
        "sentinel_dispatch": {"evaluated": 6, "fired": 2},
    }
    assert tuple(processed) == outcome.triggers
    defer.assert_not_called()
    db.commit.assert_not_awaited()


@pytest.mark.anyio
async def test_failed_sentinel_drops_cascades_and_webhooks(
    sentinel_context: tuple[SentinelEvaluator, AsyncMock, SimpleNamespace, SentinelTrigger],
) -> None:
    evaluator, db, _, event = sentinel_context
    effect = ExternalEffect(uuid7(), ONTOLOGY_ID, ({"type": "webhook"},))

    async def fail_after_action(*args: object) -> None:
        run = args[-1]
        assert isinstance(run, evaluation._Run)
        if run.cascade_depth == 0:
            run.followups.append(event.model_copy(update={"cascade_depth": 1}))
            run.external.append(effect)
            run.fired += 1
        raise ValueError("同一哨兵的后续动作失败")

    evaluator._evaluate = AsyncMock(side_effect=fail_after_action)
    assert await evaluator.process(event) == EvaluationOutcome(1, 0)
    evaluator._evaluate.assert_awaited_once()
    firing = db.add.call_args.args[0]
    assert firing.status == "error"
    assert "同一哨兵的后续动作失败" in firing.error
    assert firing.id == event.id
