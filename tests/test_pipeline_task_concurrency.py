"""用独立 PostgreSQL 会话验证任务认领、取数和入湖之间的事务边界。"""

import asyncio
import json
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.schema import CreateIndex, CreateSchema, CreateTable, DropSchema

from authorization.service import AuthorizationService
from core import task_queue
from core.config import settings
from core.errors import AgentException
from database.engine import connect_args
from dataset import lake
from dataset.models import (
    DatasetChangesetRecord,
    DatasetChangesetRowRecord,
    DatasetRecord,
    DatasetVersionRecord,
    PipelineRecord,
    PipelineRunRecord,
    PipelineTaskRecord,
    PipelineVersionRecord,
)
from dataset.repository import DatasetRepository
from dataset.tasks import actions
from dataset.tasks.repository import TaskRepository
from dataset.tasks.schemas import PipelineTaskUpdate, TaskTrigger
from dataset.tasks.service import RunTicket, TaskService
from datasource import service as datasource_service
from datasource.actions import SourceConnection, SourceCursor
from datasource.models import DataSourceGrantRecord, DataSourceRecord
from workspace.models import WorkspaceMemberRecord
from workspace.service import WorkspaceService


@dataclass
class _Source:
    """首个执行器读完首批后暂停，接管或并发执行器返回不同的增量。"""

    source_id: UUID = field(default_factory=uuid4)
    actor_id: UUID = field(default_factory=uuid4)
    waiting: asyncio.Event = field(default_factory=asyncio.Event)
    resume: asyncio.Event = field(default_factory=asyncio.Event)
    fail_first: bool = False
    calls: int = 0

    async def read_batches(
        self, source: SourceConnection, query: str, *, cursor: SourceCursor | None = None
    ) -> AsyncIterator[list[dict[str, Any]]]:
        self.calls += 1
        if self.calls > 1:
            yield [{"raw_id": 3}]
            return
        yield [{"raw_id": 1}]
        self.waiting.set()
        await self.resume.wait()
        if self.fail_first:
            raise RuntimeError("模拟旧执行器取数中断")
        yield [{"raw_id": 2}]

    @asynccontextmanager
    async def paused(self, message: dict[str, Any]) -> AsyncIterator[None]:
        execution = asyncio.create_task(actions.process_task_message(message))
        try:
            await asyncio.wait_for(self.waiting.wait(), timeout=10)
            yield
        finally:
            self.resume.set()
            await execution


def _task(workspace_id: UUID, pipeline_id: UUID, owner_id: UUID) -> PipelineTaskRecord:
    return PipelineTaskRecord(
        id=uuid4(),
        workspace_id=workspace_id,
        pipeline_id=pipeline_id,
        name="增量同步",
        schedule_type="INTERVAL",
        interval_seconds=60,
        write_mode="append",
        primary_key="id",
        cursor_column="id",
        created_by_user_id=owner_id,
    )


def _scheduled(task: PipelineTaskRecord) -> dict[str, Any]:
    return {
        "workspace_id": str(task.workspace_id),
        "task_id": str(task.id),
        "trigger_id": str(uuid4()),
        "trigger_type": "scheduled",
        "schedule_version": task.schedule_version,
        "full_refresh": False,
        "dispatched_at": datetime.now(UTC).isoformat(),
    }


async def _rebind(db: AsyncSession, task: PipelineTaskRecord) -> UUID:
    """新流水线同样可执行，旧消息必须由计划版本拦截。"""
    original = await db.get(PipelineRecord, task.pipeline_id)
    replacement = PipelineRecord(
        id=uuid4(),
        workspace_id=task.workspace_id,
        name="另一条流水线",
        status="published",
        engine="sql",
        enabled=True,
        version=1,
        definition=original.definition,
        column_definitions=original.column_definitions,
    )
    snapshot = PipelineVersionRecord(
        pipeline_id=replacement.id,
        version=1,
        definition=replacement.definition,
        column_definitions=replacement.column_definitions,
    )
    db.add_all([replacement, snapshot])
    await db.flush()
    update = PipelineTaskUpdate(pipeline_id=replacement.id)
    await TaskService(db).update(task.workspace_id, task.id, update)
    return replacement.id


@asynccontextmanager
async def _database(
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[tuple[async_sessionmaker[AsyncSession], PipelineTaskRecord, _Source]]:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if settings.database_url and url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")

    # pg_temp 不能跨连接共享。每个用例只创建和清理自己独占的 schema。
    schema = f"tasks_{uuid4().hex[:20]}"
    schemas = {"pipeline": schema, "dataset": schema, "organization": schema}
    args = connect_args(settings, application_name=schema)
    engine = create_async_engine(url, connect_args=args)
    sessions = async_sessionmaker(
        engine.execution_options(schema_translate_map=schemas),
        autoflush=False,
        expire_on_commit=False,
    )
    monkeypatch.setattr(actions, "AsyncSessionLocal", sessions)
    monkeypatch.setattr(lake, "LAKE_SCHEMA", schema)
    source = _Source()
    workspace_id = uuid4()
    record = DataSourceRecord(
        id=source.source_id,
        workspace_id=workspace_id,
        name="测试数据源",
        source_type="postgresql",
        host="test.invalid",
        port=5432,
        database_name="test",
        username="reader",
        password="",
        connection_version=1,
        status="active",
    )
    # 全局权限和账号状态不在本组用例范围，成员、连接及具体数据源授权查询走真实数据库。
    monkeypatch.setattr(AuthorizationService, "require", AsyncMock())
    monkeypatch.setattr(
        WorkspaceService, "require_active_membership", WorkspaceService.get_membership
    )
    monkeypatch.setattr(SourceConnection, "from_record", lambda row: row)
    monkeypatch.setattr(actions, "read_batches", source.read_batches)

    sql = {"data_source_id": str(record.id), "connection_version": 1, "query": "SELECT 1 AS raw_id"}
    column = {
        "field_key": "id",
        "field_name": "编号",
        "field_type": "integer",
        "source_key": "raw_id",
        "is_primary_key": True,
    }
    pipeline = PipelineRecord(
        id=uuid4(),
        workspace_id=workspace_id,
        name="并发取数",
        status="published",
        engine="sql",
        enabled=True,
        version=1,
        definition={"engine": "sql", "sql": sql},
        column_definitions=[column],
    )
    snapshot = PipelineVersionRecord(
        pipeline_id=pipeline.id,
        version=1,
        definition=pipeline.definition,
        column_definitions=pipeline.column_definitions,
    )
    task = _task(workspace_id, pipeline.id, uuid4())
    models = (
        WorkspaceMemberRecord,
        DataSourceRecord,
        DataSourceGrantRecord,
        PipelineRecord,
        PipelineVersionRecord,
        PipelineTaskRecord,
        DatasetRecord,
        DatasetVersionRecord,
        DatasetChangesetRecord,
        DatasetChangesetRowRecord,
        PipelineRunRecord,
    )
    try:
        async with sessions.begin() as db:
            await db.execute(CreateSchema(schema))
            for model in models:
                table = model.__table__
                # 保留运行记录的外键，认领事务插入时会在流水线上获取 KEY SHARE 锁。
                constraints = None if model is PipelineRunRecord else []
                await db.execute(CreateTable(table, include_foreign_key_constraints=constraints))
                for index in table.indexes:
                    if index.unique:
                        await db.execute(CreateIndex(index))
            db.add_all([pipeline, snapshot, task, record])
            for user_id in (task.created_by_user_id, source.actor_id):
                member = WorkspaceMemberRecord(
                    id=uuid4(),
                    workspace_id=workspace_id,
                    user_id=user_id,
                    joined_at=datetime.now(UTC),
                )
                grant = DataSourceGrantRecord(
                    data_source_id=record.id,
                    member_id=member.id,
                    granted_by=task.created_by_user_id,
                    can_query=True,
                )
                db.add_all([member, grant])
        try:
            yield sessions, task, source
        finally:
            async with engine.begin() as connection:
                await connection.execute(DropSchema(schema, cascade=True))
    finally:
        await engine.dispose()


def test_read_releases_locks_and_redelivery_does_not_repeat_work(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as (sessions, task, source):
            message = _scheduled(task)
            async with source.paused(message), sessions() as db:
                backlog = _scheduled(task)
                # 首批已取到，另一会话应能立即锁定三行，且读到已提交的租约与运行。
                task_stmt = select(PipelineTaskRecord).with_for_update(nowait=True)
                run_stmt = select(PipelineRunRecord).with_for_update(nowait=True)
                current = (await db.scalars(task_stmt)).one()
                active = (await db.scalars(run_stmt)).one()
                assert await db.scalar(select(PipelineRecord).with_for_update(nowait=True))
                assert current.status == active.status == "running"
                assert current.execution_token is not None
                assert current.lease_expires_at > datetime.now(UTC)
                assert active.trigger_id == message["trigger_id"]
                transactions = text(
                    "SELECT count(*) FROM pg_stat_activity "
                    "WHERE application_name = current_setting('application_name') "
                    "AND pid <> pg_backend_pid() AND xact_start IS NOT NULL"
                )
                assert await db.scalar(transactions) == 0
                # 模拟收尾事务正在持锁，有效租约必须在尝试获取行锁之前生效。
                await actions.process_task_message(_scheduled(task))
                await actions.process_task_message(message)
                assert source.calls == 1

            await actions.process_task_message(message)
            await actions.process_task_message(backlog)
            assert source.calls == 1
            async with sessions() as db:
                current = await db.get(PipelineTaskRecord, task.id)
                finished = (await db.scalars(select(PipelineRunRecord))).one()
                version = (await db.scalars(select(DatasetVersionRecord))).one()
                assert current.status == finished.status == "success", finished.error_log
                assert current.execution_token is None and current.lease_expires_at is None
                assert current.last_cursor_value == "2"
                assert finished.dataset_version_id == version.id and version.rowcount == 2

    asyncio.run(run())


@pytest.mark.parametrize("redelivery", [False, True])
def test_two_consumers_check_the_idle_task_before_either_claims_it(
    monkeypatch: pytest.MonkeyPatch, redelivery: bool
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as (sessions, task, source):
            first = _scheduled(task)
            second = first.copy() if redelivery else _scheduled(task)
            barrier = asyncio.Barrier(2)
            claimable = TaskRepository.claimable

            async def concurrent_claim(
                repo: TaskRepository, workspace_id: UUID, task_id: UUID, now: datetime
            ) -> PipelineTaskRecord | None:
                # 两个会话都已无锁读到空闲，必须由数据库在拿锁时再次判断租约。
                await asyncio.wait_for(barrier.wait(), timeout=5)
                return await claimable(repo, workspace_id, task_id, now)

            monkeypatch.setattr(TaskRepository, "claimable", concurrent_claim)
            source.resume.set()
            await asyncio.gather(
                actions.process_task_message(first), actions.process_task_message(second)
            )
            assert source.calls == 1
            async with sessions() as db:
                finished = (await db.scalars(select(PipelineRunRecord))).one()
                version = (await db.scalars(select(DatasetVersionRecord))).one()
                assert finished.status == "success", finished.error_log
                assert finished.dataset_version_id == version.id and version.rowcount == 2
                assert finished.trigger_id in {first["trigger_id"], second["trigger_id"]}

    asyncio.run(run())


@pytest.mark.parametrize("source_fails", [False, True])
def test_queue_ack_sees_committed_outcome_and_replay_does_not_read_again(
    monkeypatch: pytest.MonkeyPatch, source_fails: bool
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as (sessions, task, source):
            source.fail_first = source_fails
            source.resume.set()
            spec = task_queue.ConsumerSpec(
                name=actions.TOPIC, durable=actions.DURABLE, handler=actions.process_task_message
            )
            message = Mock()
            message.data = json.dumps(_scheduled(task)).encode()
            message.metadata.num_delivered = 1
            message.nak = AsyncMock()

            async def verify_commit() -> None:
                # 模拟消息到达 ACK 边界，从另一连接检查业务事务是否已提交。
                async with sessions() as db:
                    current = await db.get(PipelineTaskRecord, task.id)
                    finished = (await db.scalars(select(PipelineRunRecord))).one()
                    expected = "failed" if source_fails else "success"
                    assert current.status == finished.status == expected
                    assert current.execution_token is None and current.lease_expires_at is None
                    assert finished.finished_at is not None
                    assert (finished.dataset_version_id is None) == source_fails
                    assert current.last_cursor_value == ("" if source_fails else "2")

            message.ack = AsyncMock(side_effect=verify_commit)
            await task_queue._handle(spec, message)
            message.metadata.num_delivered = 2
            await task_queue._handle(spec, message)
            assert message.ack.await_count == 2
            message.nak.assert_not_awaited()
            assert source.calls == 1

    asyncio.run(run())


@pytest.mark.parametrize("lease_state", ["expired", "no_deadline", "no_token"])
def test_reconcile_closes_abandoned_claim_and_allows_next_trigger(
    monkeypatch: pytest.MonkeyPatch, lease_state: str
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as (sessions, task, source):
            message = _scheduled(task)
            async with sessions.begin() as db:
                ticket = await TaskService(db).begin_run(TaskTrigger.model_validate(message))
                assert isinstance(ticket, RunTicket)
            # 模拟执行进程在认领提交后退出，重投不得再次执行引擎。
            await actions.process_task_message(message)
            async with sessions.begin() as db:
                assert await TaskService(db).reconcile() == (0, 0)
                current = await db.get(PipelineTaskRecord, task.id)
                if lease_state == "expired":
                    current.lease_expires_at = datetime.now(UTC) - timedelta(seconds=1)
                elif lease_state == "no_deadline":
                    current.lease_expires_at = None
                else:
                    current.execution_token = None
            backlog = _scheduled(task)
            async with sessions.begin() as db:
                assert await TaskService(db).reconcile() == (1, 1)
            async with sessions.begin() as db:
                assert await TaskService(db).reconcile() == (0, 0)
                current = await db.get(PipelineTaskRecord, task.id)
                failed = await db.get(PipelineRunRecord, ticket.run_id)
                assert current.status == failed.status == "failed"
                assert failed.finished_at and current.last_run_at
                assert current.execution_token is None and current.lease_expires_at is None
            await actions.process_task_message(message)
            await actions.process_task_message(backlog)
            assert source.calls == 0
            source.resume.set()
            await actions.process_task_message(_scheduled(task))
            assert source.calls == 1
            async with sessions() as db:
                current = await db.get(PipelineTaskRecord, task.id)
                assert current.status == "success" and current.last_cursor_value == "2"
                assert (await db.get(PipelineRunRecord, ticket.run_id)).status == "failed"

    asyncio.run(run())


def test_periodic_check_stops_slow_read_after_task_is_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as (sessions, task, source):
            clock = Mock()
            clock.monotonic.return_value = 0
            monkeypatch.setattr(actions, "time", clock)
            complete = AsyncMock(side_effect=AssertionError("失效任务不应进入入湖事务"))
            monkeypatch.setattr(TaskService, "complete_run", complete)
            async with source.paused(_scheduled(task)):
                async with sessions.begin() as db:
                    await TaskService(db).toggle(task.workspace_id, task.id, False)
                clock.monotonic.return_value = 31
            complete.assert_not_awaited()
            async with sessions() as db:
                current = await db.get(PipelineTaskRecord, task.id)
                failed = (await db.scalars(select(PipelineRunRecord))).one()
                assert "任务配置已变更" in failed.error_log
                assert current.status == "failed" and current.execution_token is None
                assert not current.last_cursor_value
                assert await db.scalar(select(DatasetVersionRecord)) is None

    asyncio.run(run())


def test_manual_retry_reuses_run_even_after_task_rebind(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as (sessions, task, source):
            publish = AsyncMock()
            monkeypatch.setattr(actions.task_queue, "publish", publish)
            workspace, actor, key = task.workspace_id, source.actor_id, uuid4()
            async with sessions.begin() as db:
                accepted = await actions.trigger(db, workspace, task.id, True, actor, key)
            message = publish.await_args.args[1]
            assert message["schedule_version"] == task.schedule_version
            assert message["trigger_id"] == accepted.trigger_id
            async with source.paused(message), sessions.begin() as db:
                assert await actions.trigger(db, workspace, task.id, True, actor, key) == accepted
                with pytest.raises(AgentException, match="正在执行") as busy:
                    await actions.trigger(db, workspace, task.id, True, actor, uuid4())
                assert busy.value.error_code == "conflict"

            async with sessions.begin() as db:
                await _rebind(db, task)
            async with sessions.begin() as db:
                assert await actions.trigger(db, workspace, task.id, True, actor, key) == accepted
                with pytest.raises(AgentException, match="全量刷新") as changed:
                    await actions.trigger(db, workspace, task.id, False, actor, key)
                assert changed.value.error_code == "conflict"
            publish.assert_awaited_once()
            assert source.calls == 1
            async with sessions() as db:
                finished = (await db.scalars(select(PipelineRunRecord))).one()
                assert finished.status == "success", finished.error_log
                assert finished.trigger_id == accepted.trigger_id
                assert finished.pipeline_id == task.pipeline_id
                assert finished.stats["triggered_by_user_id"] == str(actor)
                assert finished.stats["config_snapshot"]["full_refresh"] is True

    asyncio.run(run())


def test_legacy_manual_sql_without_actor_never_reads_source(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as (sessions, task, source):
            source.resume.set()
            message = _scheduled(task)
            del message["trigger_id"], message["schedule_version"]
            message["trigger_type"] = "manual"
            await actions.process_task_message(message)
            await actions.process_task_message(message)
            assert source.calls == 0
            async with sessions() as db:
                current = await db.get(PipelineTaskRecord, task.id)
                failed = (await db.scalars(select(PipelineRunRecord))).one()
                assert failed.status == current.status == "failed"
                assert "无法确认手动触发人" in failed.error_log
                assert not current.last_cursor_value and current.execution_token is None
                assert await db.scalar(select(DatasetVersionRecord)) is None

    asyncio.run(run())


def test_queued_manual_trigger_cannot_run_rebound_pipeline(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as (sessions, task, source):
            source.resume.set()
            publish = AsyncMock()
            monkeypatch.setattr(actions.task_queue, "publish", publish)
            workspace, actor = task.workspace_id, source.actor_id
            async with sessions.begin() as db:
                await actions.trigger(db, workspace, task.id, False, actor, uuid4())
            previous = publish.await_args.args[1]
            async with sessions.begin() as db:
                replacement = await _rebind(db, task)
            await actions.process_task_message(previous)
            assert source.calls == 0
            async with sessions.begin() as db:
                assert await db.scalar(select(PipelineRunRecord)) is None
                current = await actions.trigger(db, workspace, task.id, False, actor, uuid4())
            await actions.process_task_message(publish.await_args.args[1])
            assert source.calls == 1
            async with sessions() as db:
                finished = (await db.scalars(select(PipelineRunRecord))).one()
                assert finished.status == "success", finished.error_log
                assert finished.pipeline_id == replacement
                assert finished.trigger_id == current.trigger_id

    asyncio.run(run())


def test_revoking_manual_actor_grant_during_read_prevents_write(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as (sessions, task, source):
            publish = AsyncMock()
            monkeypatch.setattr(actions.task_queue, "publish", publish)
            workspace, owner, actor = task.workspace_id, task.created_by_user_id, source.actor_id
            async with sessions.begin() as db:
                await actions.trigger(db, workspace, task.id, False, actor, uuid4())
            message = publish.await_args.args[1]
            async with source.paused(message), sessions.begin() as db:
                # 只撤销手动触发人，保留任务负责人的授权。
                member = await WorkspaceService(db).get_membership(workspace, owner)
                grants = await datasource_service.replace_grants(
                    db, workspace, source.source_id, owner, [(member.id, True)]
                )
                assert [grant.member_id for grant in grants] == [member.id]

            await actions.process_task_message(message)
            assert source.calls == 1
            async with sessions() as db:
                current = await db.get(PipelineTaskRecord, task.id)
                failed = (await db.scalars(select(PipelineRunRecord))).one()
                assert current.status == failed.status == "failed"
                assert failed.finished_at and "授权" in failed.error_log
                assert current.execution_token is None and current.lease_expires_at is None
                assert not current.last_cursor_value and failed.dataset_version_id is None
                assert await db.scalar(select(DatasetRecord)) is None
                assert await db.scalar(select(DatasetVersionRecord)) is None

    asyncio.run(run())


def test_disabled_then_reenabled_task_discards_previous_schedule(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as (sessions, task, source):
            source.resume.set()
            previous = _scheduled(task)
            async with sessions.begin() as db:
                await TaskService(db).toggle(task.workspace_id, task.id, False)
            async with sessions.begin() as db:
                await TaskService(db).toggle(task.workspace_id, task.id, True)
                current = await db.get(PipelineTaskRecord, task.id)
                assert current.schedule_version > previous["schedule_version"]
            await actions.process_task_message(previous)
            assert source.calls == 0
            await actions.process_task_message(_scheduled(current))
            assert source.calls == 1
            async with sessions() as db:
                finished = (await db.scalars(select(PipelineRunRecord))).one()
                assert finished.status == "success", finished.error_log

    asyncio.run(run())


@pytest.mark.parametrize("change", ["expired", "rebound", "limit"])
def test_stale_execution_cannot_publish_without_a_replacement_run(
    monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as (sessions, task, source):
            expected_pipeline = task.pipeline_id
            async with source.paused(_scheduled(task)), sessions.begin() as db:
                if change == "expired":
                    current = await db.get(PipelineTaskRecord, task.id)
                    current.lease_expires_at = datetime.now(UTC) - timedelta(seconds=1)
                elif change == "limit":
                    update = PipelineTaskUpdate(max_rows_per_run=1)
                    await TaskService(db).update(task.workspace_id, task.id, update)
                else:
                    expected_pipeline = await _rebind(db, task)

            async with sessions() as db:
                current = await db.get(PipelineTaskRecord, task.id)
                finished = (await db.scalars(select(PipelineRunRecord))).one()
                assert current.pipeline_id == expected_pipeline
                if change == "limit":
                    assert current.max_rows_per_run == 1
                    assert finished.stats["config_snapshot"]["max_rows_per_run"] is None
                    assert "配置已变更" in finished.error_log
                assert current.execution_token is None and current.lease_expires_at is None
                assert not current.last_cursor_value
                assert finished.status == "failed" and finished.finished_at
                assert finished.dataset_version_id is None
                assert await db.scalar(select(DatasetRecord)) is None

    asyncio.run(run())


@pytest.mark.parametrize("late_failure", [False, True])
def test_takeover_finishes_expired_run_and_rejects_late_result(
    monkeypatch: pytest.MonkeyPatch, late_failure: bool
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as (sessions, task, source):
            source.fail_first = late_failure
            original = _scheduled(task)
            async with source.paused(original):
                async with sessions.begin() as db:
                    current = await db.get(PipelineTaskRecord, task.id)
                    current.lease_expires_at = datetime.now(UTC) - timedelta(seconds=1)
                await actions.process_task_message(_scheduled(task))
                async with sessions() as db:
                    stmt = select(PipelineRunRecord).where(
                        PipelineRunRecord.trigger_id == original["trigger_id"]
                    )
                    expired = (await db.scalars(stmt)).one()
                    assert expired.status == "failed" and expired.finished_at
                    assert expired.dataset_version_id is None
                    old_error = expired.error_log

            await actions.process_task_message(original)
            assert source.calls == 2
            async with sessions() as db:
                current = await db.get(PipelineTaskRecord, task.id)
                pipeline = await db.get(PipelineRecord, task.pipeline_id)
                assert current.status == pipeline.last_run_status == "success"
                assert current.last_cursor_value == "3"
                assert not current.last_error and not pipeline.last_run_error
                assert (await db.get(PipelineRunRecord, expired.id)).error_log == old_error
                version = (await db.scalars(select(DatasetVersionRecord))).one()
                assert version.rowcount == 1

    asyncio.run(run())


def test_second_task_creates_target_while_first_task_reads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as (sessions, task, source):
            other = _task(task.workspace_id, task.pipeline_id, task.created_by_user_id)
            async with sessions.begin() as db:
                db.add(other)
            async with source.paused(_scheduled(task)):
                await actions.process_task_message(_scheduled(other))

            async with sessions() as db:
                first = await db.get(PipelineTaskRecord, task.id)
                second = await db.get(PipelineTaskRecord, other.id)
                pipeline = await db.get(PipelineRecord, task.pipeline_id)
                assert second.status == "success" and second.last_cursor_value == "3"
                assert first.status == "failed" and not first.last_cursor_value
                assert pipeline.last_run_status == "success" and not pipeline.last_run_error
                dataset = (await db.scalars(select(DatasetRecord))).one()
                version = (await db.scalars(select(DatasetVersionRecord))).one()
                assert dataset.latest_version_id == version.id
                rows = await lake.read_rows(db, dataset.id, dataset.lake_columns, ["id"])
                assert rows == [{"id": "3"}]

    asyncio.run(run())


def test_precheck_failure_releases_lease_while_pipeline_is_locked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as (sessions, task, source):
            source.resume.set()
            async with sessions.begin() as db:
                await datasource_service.replace_grants(
                    db, task.workspace_id, source.source_id, task.created_by_user_id, []
                )
            async with sessions() as writer:
                # FOR NO KEY UPDATE 允许创建外键引用，但会阻塞直接更新流水线摘要。
                stmt = select(PipelineRecord).with_for_update(key_share=True, nowait=True)
                assert await writer.scalar(stmt)
                await actions.process_task_message(_scheduled(task))
                assert source.calls == 0
                async with sessions() as db:
                    current = await db.get(PipelineTaskRecord, task.id)
                    failed = (await db.scalars(select(PipelineRunRecord))).one()
                    assert current.status == failed.status == "failed"
                    assert failed.finished_at and "授权" in failed.error_log
                    assert current.execution_token is None and current.lease_expires_at is None
                    assert current.last_error == failed.error_log
                    assert await db.scalar(select(DatasetRecord)) is None

    asyncio.run(run())


def test_source_failure_releases_lease_while_another_writer_locks_pipeline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as (sessions, task, source):
            source.fail_first = True
            async with sessions() as writer:
                # 在首批取完后锁住流水线，直到独立会话能读到已提交的失败状态。
                async with source.paused(_scheduled(task)):
                    stmt = select(PipelineRecord).with_for_update(nowait=True)
                    assert await writer.scalar(stmt)
                async with sessions() as db:
                    current = await db.get(PipelineTaskRecord, task.id)
                    failed = (await db.scalars(select(PipelineRunRecord))).one()
                    assert current.status == failed.status == "failed"
                    assert current.execution_token is None and current.lease_expires_at is None
                    assert failed.finished_at and failed.error_log
                    assert not current.last_cursor_value
                    assert await db.scalar(select(DatasetRecord)) is None

    asyncio.run(run())


def test_delete_closes_and_detaches_run_before_slow_source_returns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as (sessions, task, source):
            message = _scheduled(task)
            async with source.paused(message):
                async with sessions.begin() as db:
                    await TaskService(db).delete(task.workspace_id, task.id)
                async with sessions() as db:
                    assert await db.get(PipelineTaskRecord, task.id) is None
                    closed = (await db.scalars(select(PipelineRunRecord))).one()
                    assert closed.status == "failed" and closed.finished_at
                    assert closed.task_id is None and closed.dataset_version_id is None

            await actions.process_task_message(message)
            assert source.calls == 1
            async with sessions() as db:
                finished = (await db.scalars(select(PipelineRunRecord))).one()
                assert finished.status == "failed" and finished.task_id is None
                assert finished.finished_at == closed.finished_at
                assert finished.error_log == closed.error_log
                assert await db.scalar(select(DatasetRecord)) is None
                assert await db.scalar(select(DatasetVersionRecord)) is None

    asyncio.run(run())


def test_database_failure_rolls_back_lake_and_releases_claim(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _database(monkeypatch) as (sessions, task, source):
            source.resume.set()
            message = _scheduled(task)
            write = DatasetRepository.add_changeset_rows
            reached_write = False

            async def fail_after_write(
                repo: DatasetRepository, rows: Sequence[dict[str, Any]]
            ) -> None:
                nonlocal reached_write
                await write(repo, rows)
                reached_write = True
                # 让整个事务进入失败状态，收尾必须先回滚再写失败记录。
                await repo.db.execute(text("SELECT 1 / 0"))

            with monkeypatch.context() as fault:
                fault.setattr(DatasetRepository, "add_changeset_rows", fail_after_write)
                await actions.process_task_message(message)
            assert reached_write
            await actions.process_task_message(message)
            assert source.calls == 1
            async with sessions() as db:
                current = await db.get(PipelineTaskRecord, task.id)
                failed = (await db.scalars(select(PipelineRunRecord))).one()
                assert current.status == failed.status == "failed"
                assert failed.finished_at and failed.dataset_version_id is None
                assert failed.error_log and "SELECT 1 / 0" not in failed.error_log
                assert current.last_error and "SELECT 1 / 0" not in current.last_error
                assert current.execution_token is None and current.lease_expires_at is None
                assert not current.last_cursor_value
                assert await db.scalar(select(DatasetRecord)) is None
                assert await db.scalar(select(DatasetVersionRecord)) is None
                assert await db.scalar(select(DatasetChangesetRecord)) is None
                assert await db.scalar(select(DatasetChangesetRowRecord)) is None
                tables = text(
                    "SELECT count(*) FROM pg_tables "
                    "WHERE schemaname = :schema AND left(tablename, 3) = 'ds_'"
                )
                assert await db.scalar(tables, {"schema": lake.LAKE_SCHEMA}) == 0

    asyncio.run(run())
