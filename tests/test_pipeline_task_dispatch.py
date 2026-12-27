"""数据任务的派发、重投去重与入站消息校验。"""

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import uuid4

import pytest
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from core.task_queue import TaskQueueUnavailable
from dataset.models import PipelineRunRecord, PipelineTaskRecord
from dataset.tasks import actions
from dataset.tasks.repository import TaskRepository
from dataset.tasks.schemas import TaskTrigger
from dataset.tasks.service import RunPrecheck, ScheduleSpec


@pytest.fixture
def publish(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    publisher = AsyncMock()
    monkeypatch.setattr(actions.task_queue, "publish", publisher)
    return publisher


def test_sync_jobs_only_updates_changed_schedules(monkeypatch: pytest.MonkeyPatch) -> None:
    # 只操作调度器的待启动队列，不启动计时器和后台线程。
    scheduler = AsyncIOScheduler(timezone=actions._SHANGHAI)
    monkeypatch.setattr(actions, "_scheduler", scheduler)
    reconcile = scheduler.add_job(
        actions._reconcile, "interval", seconds=300, id=actions._RECONCILE_JOB
    )
    unchanged = ScheduleSpec(uuid4(), uuid4(), "INTERVAL", "", 60, 1)
    edited = replace(unchanged, task_id=uuid4())
    removed = replace(unchanged, task_id=uuid4())
    new = replace(unchanged, task_id=uuid4())
    updated = replace(edited, schedule_version=2)
    actions._sync_jobs([unchanged, edited, removed])
    original = scheduler.get_job(f"{actions.JOB_PREFIX}{unchanged.task_id}")
    assert original is not None

    actions._sync_jobs([replace(unchanged), updated, new])

    assert len(scheduler.get_jobs()) == 4
    assert scheduler.get_job(reconcile.id) is reconcile
    assert scheduler.get_job(original.id) is original
    assert scheduler.get_job(f"{actions.JOB_PREFIX}{removed.task_id}") is None
    for spec in (new, updated):
        assert scheduler.get_job(f"{actions.JOB_PREFIX}{spec.task_id}").args == (spec,)


@pytest.mark.parametrize(("schedule_type", "seconds"), [("CRON", 60), ("INTERVAL", 120)])
def test_scheduled_trigger_is_shared_only_within_the_same_slot_and_plan(
    monkeypatch: pytest.MonkeyPatch, publish: AsyncMock, schedule_type: str, seconds: int
) -> None:
    spec = ScheduleSpec(
        workspace_id=uuid4(),
        task_id=uuid4(),
        schedule_type=schedule_type,
        cron_expression="* * * * *" if schedule_type == "CRON" else "",
        interval_seconds=seconds if schedule_type == "INTERVAL" else 0,
        schedule_version=3,
    )
    start = datetime(2026, 12, 24, 15, 6, tzinfo=actions._SHANGHAI)
    clock = Mock()
    clock.now.side_effect = [
        start,
        start + timedelta(seconds=seconds - 1),
        start + timedelta(seconds=seconds - 1),
        start + timedelta(seconds=seconds),
    ]
    monkeypatch.setattr(actions, "datetime", clock)
    asyncio.run(actions._fire(spec))
    asyncio.run(actions._fire(replace(spec)))
    asyncio.run(actions._fire(replace(spec, schedule_version=4)))
    asyncio.run(actions._fire(spec))

    first, peer, edited, later = publish.await_args_list
    topic, payload, message_id = first.args
    trigger = TaskTrigger.model_validate(payload)
    assert topic == actions.TOPIC
    assert trigger.task_id == spec.task_id and trigger.workspace_id == spec.workspace_id
    assert trigger.trigger_type == "scheduled" and trigger.schedule_version == 3
    assert trigger.dispatched_at == start
    assert message_id == f"pipeline.task:{spec.task_id}:{trigger.trigger_id}"
    assert peer.args[2] == message_id and peer.args[1]["trigger_id"] == trigger.trigger_id
    assert edited.args[1]["schedule_version"] == 4
    assert len({message_id, edited.args[2], later.args[2]}) == 3
    assert len({trigger.trigger_id, edited.args[1]["trigger_id"], later.args[1]["trigger_id"]}) == 3


def test_manual_trigger_scopes_retries_to_the_requesting_user(
    monkeypatch: pytest.MonkeyPatch, publish: AsyncMock
) -> None:
    db = MagicMock(spec=AsyncSession)
    workspace, task, user, other_user, key = (uuid4() for _ in range(5))
    monkeypatch.setattr(actions.TaskService, "check_trigger", AsyncMock(return_value=4))
    original = asyncio.run(actions.trigger(db, workspace, task, True, user, key))
    retry = asyncio.run(actions.trigger(db, workspace, task, True, user, key))
    other = asyncio.run(actions.trigger(db, workspace, task, True, other_user, key))
    fresh = asyncio.run(actions.trigger(db, workspace, task, True, user, None))
    another = asyncio.run(actions.trigger(db, workspace, task, True, user, None))

    assert original == retry
    assert len({original.trigger_id, other.trigger_id, fresh.trigger_id, another.trigger_id}) == 4
    assert publish.await_args_list[0].args[2] == publish.await_args_list[1].args[2]
    assert publish.await_args_list[0].args[2] != publish.await_args_list[2].args[2]
    for call, owner, result in zip(
        publish.await_args_list,
        (user, user, other_user, user, user),
        (original, retry, other, fresh, another),
        strict=True,
    ):
        topic, payload, message_id = call.args
        trigger = TaskTrigger.model_validate(payload)
        assert topic == actions.TOPIC
        assert trigger.task_id == task and trigger.workspace_id == workspace
        assert trigger.triggered_by_user_id == owner and trigger.trigger_type == "manual"
        assert trigger.schedule_version == 4 and trigger.full_refresh
        assert trigger.trigger_id == result.trigger_id
        assert message_id == f"pipeline.task:{task}:{result.trigger_id}"


def test_accepted_manual_retry_does_not_publish_or_change_refresh_mode(
    monkeypatch: pytest.MonkeyPatch, publish: AsyncMock
) -> None:
    db = MagicMock(spec=AsyncSession)
    workspace, task_id, user, key = (uuid4() for _ in range(4))
    task = PipelineTaskRecord(
        id=task_id,
        workspace_id=workspace,
        status="running",
        execution_token=str(uuid4()),
        lease_expires_at=datetime.now(UTC) + timedelta(hours=1),
    )
    stats = {"config_snapshot": {"full_refresh": False}}
    existing = PipelineRunRecord(task_id=task_id, stats=stats)
    lookup = AsyncMock(return_value=existing)
    monkeypatch.setattr(TaskRepository, "get", AsyncMock(return_value=task))
    monkeypatch.setattr(TaskRepository, "run_for_trigger", lookup)
    result = asyncio.run(actions.trigger(db, workspace, task_id, False, user, key))
    lookup.assert_awaited_once_with(task_id, result.trigger_id)
    assert result.status == "triggered" and result.task_id == task_id
    with pytest.raises(AgentException, match="全量刷新") as conflict:
        asyncio.run(actions.trigger(db, workspace, task_id, True, user, key))
    assert conflict.value.status_code == 409
    lookup.return_value = None
    with pytest.raises(AgentException, match="正在执行"):
        asyncio.run(actions.trigger(db, workspace, task_id, False, user, uuid4()))
    publish.assert_not_awaited()


def test_manual_dispatch_failure_allows_retry_with_the_same_id(
    monkeypatch: pytest.MonkeyPatch, publish: AsyncMock
) -> None:
    db = MagicMock(spec=AsyncSession)
    workspace, task, user, key = (uuid4() for _ in range(4))
    monkeypatch.setattr(actions.TaskService, "check_trigger", AsyncMock(return_value=2))
    unavailable = TaskQueueUnavailable("模拟派发异常")
    publish.side_effect = [unavailable, None]
    with pytest.raises(AgentException) as failed:
        asyncio.run(actions.trigger(db, workspace, task, False, user, key))
    assert failed.value.status_code == 503
    assert failed.value.error_code == "task_queue_unavailable"
    assert failed.value.__cause__ is unavailable
    assert str(unavailable) not in str(failed.value)
    accepted = asyncio.run(actions.trigger(db, workspace, task, False, user, key))
    first, retry = publish.await_args_list
    assert first.args[2] == retry.args[2]
    assert first.args[1]["trigger_id"] == accepted.trigger_id


def test_scheduled_dispatch_failure_leaves_retry_to_the_next_slot(
    publish: AsyncMock, caplog: pytest.LogCaptureFixture
) -> None:
    publish.side_effect = TaskQueueUnavailable("模拟派发异常")
    spec = ScheduleSpec(uuid4(), uuid4(), "INTERVAL", "", 60, 2)
    asyncio.run(actions._fire(spec))
    publish.assert_awaited_once()
    assert str(spec.task_id) in caplog.text


@pytest.fixture
def legacy_payload() -> dict[str, Any]:
    return {
        "workspace_id": str(uuid4()),
        "task_id": str(uuid4()),
        "trigger_type": "scheduled",
        "full_refresh": False,
        "dispatched_at": "2026-12-24T07:06:31.123456+00:00",
    }


@pytest.mark.parametrize("kind", ["manual", "scheduled"])
def test_legacy_redelivery_keeps_dispatch_time_and_first_schedule_version(
    monkeypatch: pytest.MonkeyPatch, legacy_payload: dict[str, Any], kind: str
) -> None:
    legacy_payload["trigger_type"] = kind
    begin = AsyncMock(return_value=RunPrecheck("skipped", "触发已处理"))
    execute = AsyncMock()
    monkeypatch.setattr(actions, "AsyncSessionLocal", MagicMock())
    monkeypatch.setattr(actions.TaskService, "begin_run", begin)
    monkeypatch.setattr(actions, "execute_ticket", execute)
    asyncio.run(actions.process_task_message(legacy_payload))
    asyncio.run(actions.process_task_message(legacy_payload.copy()))
    first, retry = begin.await_args_list
    trigger = first.args[0]
    assert first == retry
    assert trigger.trigger_id == f"legacy:{legacy_payload['dispatched_at']}"
    assert trigger.schedule_version == 1 and trigger.trigger_type == kind
    assert "trigger_id" not in legacy_payload
    execute.assert_not_awaited()


@pytest.mark.parametrize(
    "changes",
    [
        {"trigger_id": "scheduled:1:i100"},
        {"trigger_id": "scheduled:1:i100", "schedule_version": None},
        {"trigger_id": "scheduled:1:i100", "schedule_version": 0},
        {"schedule_version": 2},
        {"trigger_id": "", "schedule_version": 1},
        {"dispatched_at": "2026-12-24T15:06:31"},
        {"task_id": "无效任务"},
        {"trigger_type": "unknown"},
    ],
)
def test_invalid_trigger_is_discarded_before_opening_a_transaction(
    monkeypatch: pytest.MonkeyPatch, legacy_payload: dict[str, Any], changes: dict[str, Any]
) -> None:
    sessions = MagicMock()
    monkeypatch.setattr(actions, "AsyncSessionLocal", sessions)
    asyncio.run(actions.process_task_message({**legacy_payload, **changes}))
    sessions.begin.assert_not_called()
