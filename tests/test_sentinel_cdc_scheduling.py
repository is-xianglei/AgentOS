"""在真实 PostgreSQL 临时表上验证定时扫描、归档和动态哨兵生命周期。"""

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.schema import CreateTable

from core.errors import AgentException
from core.task_queue import DEFAULT_MAX_DELIVER
from ontology.models import OntologyVersionRecord
from ontology.schemas import OntologyUpdateRequest
from ontology.service import OntologyService
from ontology_runtime.cdc import CdcService
from ontology_runtime.evaluation import (
    SentinelEvaluator,
    enqueue_scheduled_scans,
    run_sentinels_manually,
)
from ontology_runtime.governance import GovernanceService
from ontology_runtime.models import (
    OntologyDynamicSentinelRecord,
    OntologyLinkInstanceRecord,
    OntologyObjectInstanceRecord,
    OntologySentinelCdcRecord,
    OntologySentinelEventRecord,
    OntologySentinelFiringRecord,
    OntologySentinelMatchRecord,
    OntologySentinelPatternCursorRecord,
    OntologySentinelPatternStateRecord,
    OntologySentinelRuntimeRecord,
)
from ontology_runtime.triggers import SentinelTrigger
from tests.test_sentinel_cdc_integration import cdc_database, create_release


async def enable_schedule(
    db: AsyncSession, event: SentinelTrigger
) -> OntologySentinelRuntimeRecord:
    release = await db.get(OntologyVersionRecord, event.release_id)
    assert release is not None
    definition = {**release.snapshot["sentinels"][0], "on_schedule": True}
    release.snapshot = {"sentinels": [definition]}
    runtime = OntologySentinelRuntimeRecord(
        ontology_id=event.ontology_id,
        release_id=event.release_id,
        sentinel_id=definition["id"],
        enabled=True,
        muted=True,
    )
    db.add(runtime)
    await db.commit()
    return runtime


async def consume(db: AsyncSession, event_id: UUID) -> int:
    service = CdcService(db)
    claim = await service.claim(event_id)
    assert claim is not None
    await db.commit()
    outcome = await SentinelEvaluator(db).process(claim.event, lease_id=claim.lease_id)
    assert outcome.errors == 0
    assert await service.complete(claim)
    await db.commit()
    return outcome.evaluated


def test_archive_stops_queued_and_manual_work_until_restored() -> None:
    async def verify() -> None:
        async with cdc_database() as db:
            workspace, event = await create_release(db)
            runtime = await enable_schedule(db, event)
            service = CdcService(db)
            ontologies = OntologyService(db)
            governance = GovernanceService(db)
            owner = event.ontology_id
            now = datetime.now(UTC)
            assert await enqueue_scheduled_scans(db, now) == 1
            (task,) = await service.reserve()
            await db.commit()

            archived = OntologyUpdateRequest(status="archived")
            await ontologies.update(workspace, owner, uuid4(), archived)
            await db.commit()
            assert await consume(db, task.event_id) == 0
            assert runtime.last_scanned_at is None
            assert (await SentinelEvaluator(db).process(event)).evaluated == 0
            assert await enqueue_scheduled_scans(db, now) == 0
            with pytest.raises(AgentException) as blocked:
                await run_sentinels_manually(db, workspace, owner)
            assert blocked.value.status_code == 409
            with pytest.raises(AgentException) as blocked:
                await governance.context(workspace, owner, for_update=True)
            assert blocked.value.status_code == 409
            with pytest.raises(AgentException) as blocked:
                await governance.set_sentinel_state(
                    workspace, owner, runtime.sentinel_id, False, None, event.release_id, 1
                )
            assert blocked.value.status_code == 409
            assert await db.scalar(select(OntologySentinelFiringRecord.id)) is None

            restored = OntologyUpdateRequest(status="published")
            await ontologies.update(workspace, owner, uuid4(), restored)
            await db.commit()
            assert await enqueue_scheduled_scans(db, now) == 1
            (new_task,) = await service.reserve()
            assert await consume(db, new_task.event_id) == 1
            assert runtime.last_scanned_at is not None
            result = await run_sentinels_manually(db, workspace, owner)
            assert result.summary["evaluated"] == 1

    asyncio.run(verify())


@pytest.mark.parametrize("replay_first", [True, False])
def test_dead_scan_releases_cycle_and_replay_cannot_double_run(replay_first: bool) -> None:
    async def verify() -> None:
        async with cdc_database() as db:
            workspace, event = await create_release(db)
            runtime = await enable_schedule(db, event)
            service = CdcService(db)
            now = datetime.now(UTC)
            assert await enqueue_scheduled_scans(db, now) == 1
            assert await enqueue_scheduled_scans(db, now) == 0
            (first,) = await service.reserve()
            row = await db.get(OntologySentinelCdcRecord, first.event_id)
            assert row is not None
            row.attempts = DEFAULT_MAX_DELIVER - 1
            await db.commit()
            claim = await service.claim(first.event_id)
            assert claim
            await db.commit()
            assert (await SentinelEvaluator(db).process(claim.event)).evaluated == 1
            await db.rollback()
            await service.fail(claim)
            await db.commit()
            await db.refresh(runtime)
            assert runtime.last_scanned_at is None

            assert await enqueue_scheduled_scans(db, now) == 1
            (next_task,) = await service.reserve()
            await service.replay(workspace, event.ontology_id, first.event_id, event.release_id)
            await db.commit()
            assert first.event_id != next_task.event_id
            order = [first, next_task] if replay_first else [next_task, first]
            assert await consume(db, order[0].event_id) == 1
            assert await consume(db, order[1].event_id) == 0
            firings = await db.scalars(select(OntologySentinelFiringRecord))
            (firing,) = firings
            assert firing.id == order[0].event_id and firing.trigger_source == "schedule"
            last = runtime.last_scanned_at
            assert last is not None
            assert await enqueue_scheduled_scans(db, last + timedelta(seconds=299)) == 0
            assert await enqueue_scheduled_scans(db, last + timedelta(seconds=300)) == 1

    asyncio.run(verify())


def test_dynamic_only_release_can_schedule_and_change_definition() -> None:
    async def verify() -> None:
        async with cdc_database() as db:
            table = CreateTable(
                OntologyLinkInstanceRecord.__table__, include_foreign_key_constraints=[]
            )
            await db.execute(table)
            workspace, event = await create_release(db)
            release = await db.get(OntologyVersionRecord, event.release_id)
            assert release
            definition = {
                **release.snapshot["sentinels"][0],
                "on_schedule": True,
                "scan_interval_seconds": 1,
            }
            release.snapshot = {"object_types": [{"id": event.type_id, "name": "库存"}]}
            item = OntologyObjectInstanceRecord(
                ontology_id=event.ontology_id,
                release_id=event.release_id,
                object_type_id=event.type_id,
                instance_key="item-1",
                primary_key_value="1",
                source="manual",
            )
            db.add(item)
            await db.commit()
            owner, sentinel_id = event.ontology_id, definition["id"]
            service = GovernanceService(db)
            cdc = CdcService(db)
            await service.upsert_dynamic_sentinel(workspace, owner, definition, None, None)
            trial = await service.trial_dynamic_sentinel(workspace, owner, sentinel_id)
            assert trial["passed"] and trial["match_count"] == 1
            await service.set_dynamic_sentinel_state(workspace, owner, sentinel_id, True, True)
            await db.commit()
            (activation,) = await cdc.reserve()
            assert await consume(db, activation.event_id) == 1
            active = await db.get(OntologySentinelCdcRecord, activation.event_id)
            assert active and active.payload["definition_revision"] == 1
            assert await enqueue_scheduled_scans(db, datetime.now(UTC)) == 1
            (scan,) = await cdc.reserve()
            assert await consume(db, scan.event_id) == 1
            record = await db.scalar(select(OntologyDynamicSentinelRecord))
            assert record and record.last_scanned_at
            last = record.last_scanned_at
            assert await enqueue_scheduled_scans(db, last + timedelta(seconds=14)) == 0
            assert await enqueue_scheduled_scans(db, last + timedelta(seconds=15)) == 1
            (stale,) = await cdc.reserve()
            await db.commit()

            assert await db.scalar(select(OntologySentinelMatchRecord.id)) is not None
            other = str(uuid4())
            for key in (sentinel_id, other):
                cursor = OntologySentinelPatternCursorRecord(
                    ontology_id=owner,
                    release_id=event.release_id,
                    sentinel_id=key,
                    event_sequence=2,
                )
                db.add(cursor)
            await db.commit()
            await service.upsert_dynamic_sentinel(workspace, owner, definition, None, None)
            await db.commit()
            assert record.definition_revision == 2
            assert not record.enabled and record.last_scanned_at is None
            assert await db.scalar(select(OntologySentinelMatchRecord.id)) is None
            remaining = await db.scalars(select(OntologySentinelPatternCursorRecord.sentinel_id))
            assert list(remaining) == [other]
            assert await db.get(OntologySentinelFiringRecord, scan.event_id) is not None
            assert await consume(db, stale.event_id) == 0
            assert await enqueue_scheduled_scans(db, datetime.now(UTC)) == 0
            await service.trial_dynamic_sentinel(workspace, owner, sentinel_id)
            await service.set_dynamic_sentinel_state(workspace, owner, sentinel_id, True, True)
            (activation,) = await cdc.reserve()
            assert await consume(db, activation.event_id) == 1
            assert await db.scalar(select(OntologySentinelMatchRecord.id)) is not None
            await service.set_dynamic_sentinel_state(workspace, owner, sentinel_id, False, True)
            assert await db.scalar(select(OntologySentinelMatchRecord.id)) is None
            await service.set_dynamic_sentinel_state(workspace, owner, sentinel_id, True, True)
            assert await enqueue_scheduled_scans(db, datetime.now(UTC)) == 1
            queued = await cdc.reserve()
            assert len(queued) == 2
            await service.retire_dynamic_sentinel(workspace, owner, sentinel_id)
            await db.commit()
            for task in queued:
                assert await consume(db, task.event_id) == 0
            assert await enqueue_scheduled_scans(db, datetime.now(UTC)) == 0

    asyncio.run(verify())


def test_scan_and_activation_scope_separates_dynamic_from_builtin() -> None:
    async def verify() -> None:
        async with cdc_database() as db:
            _, event = await create_release(db)
            runtime = await enable_schedule(db, event)
            # 即使历史记录中存在同 ID 哨兵，控制消息也只能选中指定来源。
            record = OntologyDynamicSentinelRecord(
                ontology_id=event.ontology_id,
                bound_release_id=event.release_id,
                sentinel_id=runtime.sentinel_id,
                definition={"name": "动态", "on_schedule": True},
                definition_revision=2,
                enabled=True,
                muted=True,
                status="shadow",
            )
            db.add(record)
            await db.commit()
            evaluator = SentinelEvaluator(db)
            old_trigger = {
                "ontology_id": event.ontology_id,
                "release_id": event.release_id,
                "sentinel_id": runtime.sentinel_id,
                "enable_generation": 1,
            }
            names = {"dynamic_activation": "动态", "builtin_activation": "库存预警"}
            for kind, name in names.items():
                trigger = SentinelTrigger(event_kind=kind, **old_trigger)
                assert (await evaluator.process(trigger)).evaluated == 1
                firing = await db.get(OntologySentinelFiringRecord, trigger.id)
                assert firing and firing.sentinel_name == name
            scan = SentinelTrigger(event_kind="scheduled_scan", **old_trigger)
            dynamic = scan.model_copy(update={"id": uuid4(), "definition_revision": 2})
            assert dynamic.dedupe_key() != scan.dedupe_key()
            for update in ({"definition_revision": 1}, {"enable_generation": 2}):
                assert (await evaluator.process(dynamic.model_copy(update=update))).evaluated == 0
            record.bound_release_id = None
            await db.flush()
            assert (await evaluator.process(dynamic)).evaluated == 0
            record.bound_release_id = event.release_id
            await db.flush()
            assert record.last_scanned_at is None
            assert (await evaluator.process(scan)).evaluated == 1
            assert runtime.last_scanned_at is not None and record.last_scanned_at is None
            assert (await evaluator.process(dynamic)).evaluated == 1
            assert record.last_scanned_at is not None

    asyncio.run(verify())


def test_dynamic_absence_window_finishes_without_new_events() -> None:
    async def verify() -> None:
        async with cdc_database() as db:
            table = CreateTable(
                OntologySentinelEventRecord.__table__, include_foreign_key_constraints=[]
            )
            await db.execute(table)
            _, event = await create_release(db)
            runtime = await enable_schedule(db, event)
            release = await db.get(OntologyVersionRecord, event.release_id)
            assert release
            # 一条无效配置不能阻断同一本体内其他哨兵的到期检查。
            invalid = {**release.snapshot["sentinels"][0], "scan_interval_seconds": "错误"}
            release.snapshot = {"sentinels": [invalid]}
            sentinel_id = str(uuid4())
            stages = [
                {"alias": "start", "object_type_id": event.type_id},
                {"alias": "end", "object_type_id": event.type_id},
            ]
            definition = {
                "id": sentinel_id,
                "name": "逾期未到货",
                "trigger_mode": "on_pattern",
                "pattern": {"stages": stages, "absence": {"enabled": True}},
            }
            record = OntologyDynamicSentinelRecord(
                ontology_id=event.ontology_id,
                bound_release_id=event.release_id,
                sentinel_id=sentinel_id,
                definition=definition,
                enabled=True,
                muted=True,
                status="shadow",
            )
            state = OntologySentinelPatternStateRecord(
                ontology_id=event.ontology_id,
                release_id=event.release_id,
                sentinel_id=sentinel_id,
                correlation_key="item-1",
                stage_index=1,
                deadline=datetime.now(UTC) - timedelta(seconds=1),
            )
            db.add_all([record, state])
            await db.commit()
            assert await enqueue_scheduled_scans(db, datetime.now(UTC)) == 1
            (task,) = await CdcService(db).reserve()
            assert await consume(db, task.event_id) == 1
            assert state.status == "completed" and record.last_scanned_at is not None
            assert runtime.last_scanned_at is None
            firing = await db.get(OntologySentinelFiringRecord, task.event_id)
            assert firing and firing.status == "muted" and firing.match_count == 1
            assert firing.trigger_source == "schedule"

    asyncio.run(verify())
