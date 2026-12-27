"""在 PostgreSQL 临时表中验证哨兵事件、评估结果和投递租约的事务边界。"""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy import func, select, update
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.schema import CreateIndex, CreateTable

from api.deps import get_current_workspace_id, get_db
from core import task_queue
from core.config import settings
from core.error_handlers import agent_error_handler
from core.errors import AgentException
from core.task_queue import DEFAULT_MAX_DELIVER
from database.engine import connect_args
from ontology.models import OntologyRecord, OntologyVersionRecord
from ontology_runtime import actions
from ontology_runtime.api import router
from ontology_runtime.cdc import CdcService
from ontology_runtime.evaluation import SentinelEvaluator
from ontology_runtime.models import (
    OntologyDynamicSentinelRecord,
    OntologyObjectInstanceRecord,
    OntologySentinelCdcRecord,
    OntologySentinelFiringRecord,
    OntologySentinelMatchRecord,
    OntologySentinelPatternCursorRecord,
    OntologySentinelPatternStateRecord,
    OntologySentinelRuntimeRecord,
)
from ontology_runtime.triggers import SentinelTrigger
from ontology_runtime.views import firing_view


@asynccontextmanager
async def cdc_database() -> AsyncIterator[AsyncSession]:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")

    models = (
        OntologyRecord,
        OntologyVersionRecord,
        OntologySentinelCdcRecord,
        OntologyObjectInstanceRecord,
        OntologySentinelRuntimeRecord,
        OntologyDynamicSentinelRecord,
        OntologySentinelFiringRecord,
        OntologySentinelMatchRecord,
        OntologySentinelPatternCursorRecord,
        OntologySentinelPatternStateRecord,
    )
    engine = create_async_engine(url, connect_args=connect_args(settings))
    try:
        async with engine.connect() as connection, connection.begin() as transaction:
            await connection.execution_options(schema_translate_map={"ontology": "pg_temp"})
            for model in models:
                table = CreateTable(model.__table__, include_foreign_key_constraints=[])
                await connection.execute(table)
            for index in OntologySentinelCdcRecord.__table__.indexes:
                await connection.execute(CreateIndex(index))
            # 每个阶段都按线上方式提交或回滚，外层事务负责统一清除临时表。
            async with AsyncSession(
                bind=connection,
                autoflush=False,
                expire_on_commit=False,
                join_transaction_mode="create_savepoint",
            ) as db:
                yield db
            await transaction.rollback()
    finally:
        await engine.dispose()


async def create_release(db: AsyncSession) -> tuple[UUID, SentinelTrigger]:
    workspace_id, ontology_id, release_id = uuid4(), uuid4(), uuid4()
    event = SentinelTrigger(
        ontology_id=ontology_id,
        release_id=release_id,
        event_kind="object_change",
        type_id=str(uuid4()),
    )
    ontology = OntologyRecord(
        id=ontology_id,
        workspace_id=workspace_id,
        domain_id=uuid4(),
        name="库存",
        status="published",
        current_release_id=release_id,
    )
    sentinel = {
        "id": str(uuid4()),
        "name": "库存预警",
        "enabled": True,
        "muted": True,
        "bindings": [{"alias": "item", "object_type_id": event.type_id}],
    }
    release = OntologyVersionRecord(
        id=release_id,
        ontology_id=ontology_id,
        version_number="v1",
        node_kind="release",
        lifecycle_status="released",
        snapshot={"sentinels": [sentinel]},
        snapshot_hash="0" * 64,
    )
    db.add_all([ontology, release])
    await db.commit()
    return workspace_id, event


async def expire_lease(db: AsyncSession, event_id: UUID) -> None:
    stmt = update(OntologySentinelCdcRecord).where(OntologySentinelCdcRecord.id == event_id)
    await db.execute(stmt.values(available_at=datetime.now(UTC) - timedelta(minutes=1)))
    await db.commit()


def test_cdc_rollback_and_scan_deduplication() -> None:
    async def verify() -> None:
        async with cdc_database() as db:
            service = CdcService(db)
            workspace_id, event = await create_release(db)
            assert await service.enqueue(event)
            await db.rollback()
            assert await db.get(OntologySentinelCdcRecord, event.id) is None

            scan = SentinelTrigger(
                ontology_id=event.ontology_id,
                release_id=event.release_id,
                event_kind="scheduled_scan",
                sentinel_id=str(uuid4()),
                enable_generation=1,
                last_scanned_at=datetime.now(UTC),
            )
            assert await service.enqueue(scan)
            async with db.begin_nested() as nested:
                assert await service.enqueue(event)
                await nested.rollback()
            await db.commit()
            duplicate = scan.model_copy(update={"id": uuid4(), "chain_id": uuid4()})
            assert not await service.enqueue(duplicate)
            assert await service.enqueue(event)
            assert not await service.enqueue(event)
            await db.commit()

            snapshot = await service.snapshot(workspace_id, event.ontology_id, None)
            assert snapshot.durable.pending == 2
            payloads = select(func.jsonb_typeof(OntologySentinelCdcRecord.payload))
            assert list(await db.scalars(payloads)) == ["object", "object"]

    asyncio.run(verify())


def test_cdc_consumer_beats_publish_ack_and_commits_with_firing() -> None:
    async def verify() -> None:
        async with cdc_database() as db:
            service = CdcService(db)
            workspace_id, event = await create_release(db)
            item = OntologyObjectInstanceRecord(
                ontology_id=event.ontology_id,
                release_id=event.release_id,
                object_type_id=event.type_id,
                instance_key="item-1",
                primary_key_value="1",
                source="manual",
            )
            db.add(item)
            assert await service.enqueue(event)
            await db.commit()
            (dispatch,) = await service.reserve()
            await db.commit()
            assert dispatch.event_id == event.id
            assert not await service.reserve()
            claim = await service.claim(event.id)
            assert claim and claim.event == event
            await db.commit()

            # 消费比发布确认更快，迟到的确认不能覆盖已持有的处理租约。
            await service.published(dispatch)
            await db.commit()
            assert await service.claim(event.id) is None
            snapshot = await service.snapshot(workspace_id, event.ontology_id, None)
            assert snapshot.durable.processing == 1
            evaluator = SentinelEvaluator(db)
            assert (await evaluator.process(claim.event)).evaluated == 1
            await service.complete(claim)
            await db.rollback()
            assert await db.get(OntologySentinelFiringRecord, event.id) is None
            snapshot = await service.snapshot(workspace_id, event.ontology_id, None)
            assert snapshot.durable.processing == 1

            assert (await evaluator.process(claim.event)).evaluated == 1
            await service.complete(claim)
            await db.commit()
            assert await service.claim(event.id) is None
            firing = await db.get(OntologySentinelFiringRecord, event.id)
            assert firing and firing.status == "muted" and firing.match_count == 1
            snapshot = await service.snapshot(workspace_id, event.ontology_id, None)
            assert snapshot.durable.completed == 1

    asyncio.run(verify())


def test_cdc_reclaims_expired_leases_and_rejects_late_results() -> None:
    async def verify() -> None:
        async with cdc_database() as db:
            service = CdcService(db)
            workspace_id, event = await create_release(db)
            assert await service.enqueue(event)
            await db.commit()
            (first,) = await service.reserve()
            await db.commit()
            await expire_lease(db, event.id)
            (second,) = await service.reserve()
            assert first.event_id == second.event_id == event.id
            assert first.lease_id != second.lease_id
            await db.commit()
            await service.publish_failed(first)
            snapshot = await service.snapshot(workspace_id, event.ontology_id, None)
            assert snapshot.durable.held == 1
            await service.published(second)
            await db.commit()
            claim = await service.claim(event.id)
            assert claim is not None
            await db.commit()
            await expire_lease(db, event.id)

            (recovered,) = await service.reserve()
            await db.commit()
            await service.published(recovered)
            await db.commit()
            replacement = await service.claim(event.id)
            assert replacement and replacement.lease_id != claim.lease_id
            await db.commit()
            await service.fail(claim)
            await db.commit()
            snapshot = await service.snapshot(workspace_id, event.ontology_id, None)
            assert snapshot.durable.processing == 1
            await service.complete(replacement)
            await db.commit()
            assert not await service.reserve()

    asyncio.run(verify())


def test_cdc_unclaimed_delivery_backs_off_until_replay() -> None:
    async def verify() -> None:
        async with cdc_database() as db:
            service = CdcService(db)
            workspace, event = await create_release(db)
            assert await service.enqueue(event)
            await db.commit()
            leases: set[UUID] = set()
            message_ids: set[UUID] = set()
            for attempt in range(1, DEFAULT_MAX_DELIVER + 1):
                (dispatch,) = await service.reserve()
                leases.add(dispatch.lease_id)
                message_ids.add(dispatch.message_id)
                await db.commit()
                now = datetime.now(UTC)
                await service.published(dispatch)
                await db.commit()
                row = await db.get(OntologySentinelCdcRecord, event.id)
                assert row and row.publish_attempts == attempt and row.attempts == 0
                wait = settings.task_recovery_interval_seconds * min(2 ** (attempt - 1), 16)
                assert row.available_at >= now + timedelta(seconds=wait)
                assert not await service.reserve()
                await expire_lease(db, event.id)
            assert len(leases) == DEFAULT_MAX_DELIVER and len(message_ids) == 1
            assert not await service.reserve()
            await db.commit()
            snapshot = await service.snapshot(workspace, event.ontology_id, event.release_id)
            assert snapshot.durable.dead == 1
            assert snapshot.dead_letters[0].attempts == DEFAULT_MAX_DELIVER
            assert "未被认领" in snapshot.dead_letters[0].error
            await service.replay(workspace, event.ontology_id, event.id, event.release_id)
            await db.commit()
            (replayed,) = await service.reserve()
            assert replayed.message_id not in message_ids
            assert replayed.event_id == event.id

    asyncio.run(verify())


def test_cdc_partial_failure_preserves_other_firings(monkeypatch: pytest.MonkeyPatch) -> None:
    async def verify() -> None:
        async with cdc_database() as db:
            workspace, event = await create_release(db)
            release = await db.get(OntologyVersionRecord, event.release_id)
            assert release
            quiet = release.snapshot["sentinels"][0]
            broken = {**quiet, "id": str(uuid4()), "muted": False, "action_ids": [str(uuid4())]}
            release.snapshot = {"sentinels": [broken, quiet]}
            item = OntologyObjectInstanceRecord(
                ontology_id=event.ontology_id,
                release_id=event.release_id,
                object_type_id=event.type_id,
                instance_key="item-1",
                primary_key_value="1",
                source="manual",
            )
            db.add(item)
            service = CdcService(db)
            assert await service.enqueue(event)
            await db.commit()

            @asynccontextmanager
            async def session() -> AsyncIterator[AsyncSession]:
                yield db

            invalidated = AsyncMock()
            monkeypatch.setattr(actions, "AsyncSessionLocal", session)
            monkeypatch.setattr(actions, "invalidate", invalidated)
            for _ in range(2):
                await actions.handle_evaluation({"event_id": str(event.id)})
            invalidated.assert_awaited_once()
            snapshot = await service.snapshot(workspace, event.ontology_id, event.release_id)
            assert snapshot.durable.completed == 1 and snapshot.completed_with_errors == 1
            assert "1 项" in snapshot.last_errors[0].error
            assert broken["action_ids"][0] not in snapshot.model_dump_json()
            assert not snapshot.durable.retry and not snapshot.durable.dead
            firings = list(await db.scalars(select(OntologySentinelFiringRecord)))
            assert sorted(row.status for row in firings) == ["fired", "muted"]
            failed = next(row for row in firings if row.status == "fired")
            assert failed.action_results[0]["validation_errors"] == ["missing_action"]
            view = firing_view(failed, {})
            assert view["action_results"][0]["validation_errors"] == ["missing_action"]

    asyncio.run(verify())


def test_firing_view_limits_historical_effects_and_errors() -> None:
    effect = {"type": "webhook", "status": "pending", "headers": {"custom": "内部信息"}}
    result = {
        "action_id": str(uuid4()),
        "log_id": str(uuid4()),
        "status": "failed",
        "effects": [effect],
        "error_message": "内部信息",
        "validation_errors": ["内部信息"],
    }
    firing = OntologySentinelFiringRecord(status="error", error="内部信息", action_results=[result])
    view = firing_view(firing, {})
    assert "内部信息" not in str(view)
    summary = view["action_results"][0]
    assert summary["log_id"] == result["log_id"]
    assert summary["effects"] == [{"type": "webhook", "status": "pending"}]
    assert summary["validation_errors"] == ["validation_failed"]
    assert "headers" in firing.action_results[0]["effects"][0]


def test_cdc_retention_keeps_unfinished_work_and_deduplication() -> None:
    async def verify() -> None:
        async with cdc_database() as db:
            service = CdcService(db)
            workspace, event = await create_release(db)
            pending = event.model_copy(update={"id": uuid4()})
            dead = event.model_copy(update={"id": uuid4()})
            assert await service.enqueue(event, completed=True, errors=1)
            assert await service.enqueue(pending)
            assert await service.enqueue(dead)
            model = OntologySentinelCdcRecord
            await db.execute(update(model).where(model.id == dead.id).values(status="dead"))
            old = datetime.now(UTC) - timedelta(days=8)
            await db.execute(update(model).values(updated_at=old, available_at=old))
            await db.commit()
            before = await service.snapshot(workspace, event.ontology_id, None)
            assert before.overdue == 1 and before.completed_with_errors == 1
            await service.repo.prune_completed_cdc(datetime.now(UTC) - timedelta(days=7))
            await db.commit()
            after = await service.snapshot(workspace, event.ontology_id, None)
            assert after.overdue == 1 and after.completed_with_errors == 0
            assert after.durable.completed == 0
            assert after.durable.pending == after.durable.dead == 1
            assert not await service.enqueue(event)
            stmt = select(model).where(model.id == event.id).execution_options(include_deleted=True)
            row = await db.scalar(stmt)
            assert row and row.is_deleted and row.deleted_at
            assert row.payload == {} and row.last_error is None

    asyncio.run(verify())


@pytest.mark.parametrize("failure", ["publish", "evaluate"])
def test_cdc_retries_exhaustion_and_replay(failure: str) -> None:
    async def verify() -> None:
        async with cdc_database() as db:
            service = CdcService(db)
            workspace_id, event = await create_release(db)
            ontology_id, release_id = event.ontology_id, event.release_id
            assert await service.enqueue(event)
            await db.commit()
            for attempt in range(1, DEFAULT_MAX_DELIVER + 1):
                (dispatch,) = await service.reserve()
                await db.commit()
                if failure == "publish":
                    await service.publish_failed(dispatch)
                else:
                    await service.published(dispatch)
                    await db.commit()
                    claim = await service.claim(event.id)
                    assert claim is not None
                    await db.commit()
                    await service.fail(claim)
                await db.commit()
                assert await service.claim(event.id) is None
                assert not await service.reserve()
                if attempt < DEFAULT_MAX_DELIVER:
                    snapshot = await service.snapshot(workspace_id, ontology_id, release_id)
                    assert snapshot.durable.retry == 1
                    await expire_lease(db, event.id)

            snapshot = await service.snapshot(workspace_id, ontology_id, None)
            assert snapshot.durable.dead == 1 and snapshot.durable.retry == 0
            assert [item.event_id for item in snapshot.dead_letters] == [event.id]
            result = await service.replay(workspace_id, ontology_id, event.id, release_id)
            assert result.status == "pending"
            await db.commit()
            with pytest.raises(AgentException) as repeated:
                await service.replay(workspace_id, ontology_id, event.id, release_id)
            assert repeated.value.status_code == 409
            (dispatch,) = await service.reserve()
            assert dispatch.event_id == event.id
            await service.published(dispatch)
            await db.commit()
            replayed = await service.claim(event.id)
            assert replayed and replayed.event == event
            await service.complete(replayed)
            await db.commit()
            snapshot = await service.snapshot(workspace_id, ontology_id, None)
            assert snapshot.durable.completed == 1 and snapshot.durable.dead == 0

    asyncio.run(verify())


def test_cdc_filters_snapshot_and_replay_by_workspace_and_release() -> None:
    async def verify() -> None:
        async with cdc_database() as db:
            service = CdcService(db)
            workspace_id, event = await create_release(db)
            ontology_id, release_id = event.ontology_id, event.release_id
            # 旧版本仍有自己的死信，既不污染当前统计，也不能通过当前发布的接口重放。
            previous_id = uuid4()
            previous = OntologyVersionRecord(
                id=previous_id,
                ontology_id=ontology_id,
                version_number="v0",
                node_kind="release",
                lifecycle_status="superseded",
                snapshot={},
                snapshot_hash="1" * 64,
            )
            db.add(previous)
            await db.flush()
            old = event.model_copy(update={"id": uuid4(), "release_id": previous_id})
            for trigger in (old, event):
                assert await service.enqueue(trigger)
                record = await db.get(OntologySentinelCdcRecord, trigger.id)
                assert record
                record.status = "dead"
                record.attempts = DEFAULT_MAX_DELIVER
                record.last_error = "重试次数已达上限"
            await db.commit()

            snapshot = await service.snapshot(workspace_id, ontology_id, None)
            assert snapshot.durable.dead == 1
            assert snapshot.durable.retry == 0
            assert [item.event_id for item in snapshot.dead_letters] == [event.id]
            assert [item.event_id for item in snapshot.last_errors] == [event.id]
            with pytest.raises(AgentException) as denied:
                await service.snapshot(uuid4(), ontology_id, None)
            assert denied.value.status_code == 404
            with pytest.raises(AgentException) as stale:
                await service.snapshot(workspace_id, ontology_id, previous_id)
            assert stale.value.status_code == 409
            with pytest.raises(AgentException) as denied:
                await service.replay(uuid4(), ontology_id, event.id, release_id)
            assert denied.value.status_code == 404
            with pytest.raises(AgentException) as stale:
                await service.replay(workspace_id, ontology_id, event.id, previous_id)
            assert stale.value.status_code == 409
            with pytest.raises(AgentException):
                await service.replay(workspace_id, ontology_id, old.id, release_id)
            await db.commit()
            assert not await service.reserve()

    asyncio.run(verify())


def test_cdc_status_replay_and_stale_manual_run_api(monkeypatch: pytest.MonkeyPatch) -> None:
    async def verify() -> None:
        async with cdc_database() as db:
            workspace_id, event = await create_release(db)
            probe = AsyncMock(return_value=task_queue.ConsumerStatus(True, True, 120, 8, 2, 1))
            monkeypatch.setattr(task_queue, "consumer_status", probe)
            app = FastAPI()
            app.include_router(router)
            app.add_exception_handler(AgentException, agent_error_handler)
            app.dependency_overrides[get_current_workspace_id] = lambda: workspace_id

            async def request_db() -> AsyncIterator[AsyncSession]:
                async with db.begin():
                    yield db

            app.dependency_overrides[get_db] = request_db
            transport = httpx.ASGITransport(app=app)
            path = f"/{event.ontology_id}/sentinels"
            replay = f"{path}/cdc-dead-letters/{event.id}/replay"
            scope = {"release_id": str(event.release_id)}
            current = {"expected_release_id": str(event.release_id)}
            stale = {"expected_release_id": str(uuid4())}
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                response = await client.get(f"{path}/cdc-status", params=scope)
                assert response.status_code == 200
                status = response.json()["data"]
                assert status["healthy"] and status["quiescent"] and status["worker_alive"]
                assert status["ontology_release_id"] == str(event.release_id)
                assert not any(status["durable"].values())
                assert "num_pending" not in status["queue"]
                probe.return_value = task_queue.ConsumerStatus(False, False, error="探活失败")
                offline = (await client.get(f"{path}/cdc-status")).json()["data"]
                assert not offline["healthy"] and not offline["worker_alive"]
                assert offline["queue"]["error"] == "探活失败"
                probe.return_value = task_queue.ConsumerStatus(True, True)

                run = await client.post(f"{path}/run", json=stale)
                assert run.status_code == 409
                assert run.json()["error"]["error_code"] == "release_context_changed"
                async with db.begin():
                    assert await db.scalar(select(OntologySentinelFiringRecord.id)) is None
                    assert await CdcService(db).enqueue(event)
                    record = await db.get(OntologySentinelCdcRecord, event.id)
                    assert record
                    record.status = "dead"
                    record.attempts = DEFAULT_MAX_DELIVER
                    record.last_error = "哨兵评估失败"

                dead = (await client.get(f"{path}/cdc-status", params=scope)).json()["data"]
                assert not dead["healthy"] and dead["quiescent"]
                assert dead["durable"]["dead"] == 1
                assert dead["dead_letters"][0]["event_id"] == str(event.id)
                assert "payload" not in dead["dead_letters"][0]
                assert (await client.post(replay, json=stale)).status_code == 409
                result = await client.post(replay, json=current)
                assert result.status_code == 200
                assert result.json()["data"] == {"event_id": str(event.id), "status": "pending"}
                pending = (await client.get(f"{path}/cdc-status", params=scope)).json()["data"]
                assert pending["healthy"] and not pending["quiescent"]
                assert pending["durable"]["pending"] == 1
                assert pending["dead_letters"] == []
                assert (await client.post(replay, json=current)).status_code == 409

    asyncio.run(verify())
