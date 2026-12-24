"""非 SQL 引擎的事务边界、工作流互斥和附件清理顺序。"""

import asyncio
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from dataset.pipeline.actions import ScriptRun
from dataset.tasks import actions
from dataset.tasks.ingest import IngestBaseline
from dataset.tasks.schemas import TaskTrigger
from dataset.tasks.service import RunCompletion, RunTicket


@pytest.fixture
def events(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    trace: list[str] = []

    @asynccontextmanager
    async def transaction() -> AsyncIterator[AsyncSession]:
        trace.append("开始")
        try:
            yield MagicMock(spec=AsyncSession)
        except BaseException:
            trace.append("回滚")
            raise
        else:
            trace.append("提交")

    sessions = MagicMock()
    sessions.begin.side_effect = transaction
    monkeypatch.setattr(actions, "AsyncSessionLocal", sessions)
    return trace


@pytest.fixture
def ticket() -> RunTicket:
    definition = {"n8n": {"workflow_id": "sync"}}
    return RunTicket(
        workspace_id=uuid4(),
        task_id=uuid4(),
        token=str(uuid4()),
        run_id=uuid4(),
        pipeline_id=uuid4(),
        pipeline_name="同步",
        engine="n8n",
        definition=definition,
        trigger_type="manual",
        full_refresh=False,
        write_mode="append",
        skip_empty=True,
        soft_delete_column="",
        cursor_column="",
        run_params={},
        definitions=(),
        engine_columns=("id",),
        owner_user_id=uuid4(),
        triggered_by_user_id=uuid4(),
        pipeline_version=1,
        schedule_version=1,
        baseline=IngestBaseline(None, None, "同步 curated"),
        source=None,
        source_version=None,
    )


def test_python_runs_after_claim_commit_and_before_ingest(
    monkeypatch: pytest.MonkeyPatch, events: list[str], ticket: RunTicket
) -> None:
    definition = {"python": {"script": "result = []"}}
    python = replace(ticket, engine="python", definition=definition)
    trigger = TaskTrigger(
        workspace_id=python.workspace_id,
        task_id=python.task_id,
        trigger_id=f"manual:{python.triggered_by_user_id}:{uuid4()}",
        trigger_type="manual",
        triggered_by_user_id=python.triggered_by_user_id,
        schedule_version=python.schedule_version,
        dispatched_at=datetime.now(UTC),
    )

    async def run(script: str, **kwargs: Any) -> ScriptRun:
        events.append("Python")
        return ScriptRun(rows=[{"id": 1}], stdout="", error=None, traceback="", duration_ms=10)

    begin = AsyncMock(return_value=python)
    complete = AsyncMock(return_value=RunCompletion("success", (), 1))
    monkeypatch.setattr(actions.TaskService, "begin_run", begin)
    monkeypatch.setattr(actions.TaskService, "complete_run", complete)
    monkeypatch.setattr(actions.pipeline_actions, "run_python", run)
    asyncio.run(actions.process_task_message(trigger.model_dump(mode="json")))
    begin.assert_awaited_once_with(trigger)
    complete.assert_awaited_once()
    assert complete.await_args.args[1].row_count == 1
    assert events == ["开始", "提交", "Python", "开始", "提交"]


@pytest.mark.parametrize("outcome", ["success", "superseded", "failed", "cancelled"])
def test_n8n_locks_only_the_workflow_and_deletes_objects_after_commit(
    monkeypatch: pytest.MonkeyPatch, events: list[str], ticket: RunTicket, outcome: str
) -> None:
    invocation = f"task-run-{ticket.run_id}"
    asset_id = uuid4()
    rows = [{"id": "1"}]

    async def webhook(
        definition: dict[str, Any], payload: dict[str, Any]
    ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        assert payload["run_id"] == invocation
        acquire.assert_awaited_once()
        release.assert_not_awaited()
        events.append("工作流")
        if outcome == "cancelled":
            raise asyncio.CancelledError
        return rows, {}

    async def delete(keys: Sequence[str]) -> None:
        events.append(f"删除{keys[0]}")

    acquire = AsyncMock()
    release = AsyncMock()
    resolve = AsyncMock(return_value=(rows, [asset_id]))
    gateway = Mock(return_value=None)
    keys = ("未引用附件",) if outcome == "success" else ()
    complete = AsyncMock(return_value=RunCompletion(outcome, keys))
    if outcome == "failed":
        complete.side_effect = actions.PipelineRunError("入湖失败")
    fail = AsyncMock()
    abandon = AsyncMock(return_value=["本次上传"])
    monkeypatch.setattr(actions.pipeline_scripts, "acquire_engine_lock", acquire)
    monkeypatch.setattr(actions.pipeline_scripts, "release_engine_lock", release)
    monkeypatch.setattr(actions.n8n_actions, "run_published", webhook)
    monkeypatch.setattr(actions.asset_actions, "file_gateway", gateway)
    monkeypatch.setattr(actions.asset_actions, "resolve_run_refs", resolve)
    monkeypatch.setattr(actions.asset_actions, "delete_objects", delete)
    monkeypatch.setattr(actions.TaskService, "complete_run", complete)
    monkeypatch.setattr(actions.TaskService, "fail_run", fail)
    monkeypatch.setattr(actions.FileAssetService, "abandon", abandon)

    if outcome == "cancelled":
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(actions.execute_ticket(ticket))
        resolve.assert_not_awaited()
        complete.assert_not_awaited()
    else:
        assert asyncio.run(actions.execute_ticket(ticket)) == outcome
        expected = (ticket.workspace_id, ticket.pipeline_id, invocation, rows)
        assert resolve.await_args.args[1:] == expected
        assert complete.await_args.args[3:] == ([asset_id], invocation)
    acquire.assert_awaited_once()
    release.assert_awaited_once()
    assert acquire.await_args.args[1:4] == release.await_args.args[1:]
    assert gateway.call_args.args[0].invocation_id == invocation
    assert events[:5] == ["开始", "提交", "工作流", "开始", "提交"]
    if outcome == "success":
        fail.assert_not_awaited()
        abandon.assert_not_awaited()
        assert events[5:] == ["开始", "提交", "删除未引用附件"]
        return
    abandon.assert_awaited_once_with(ticket.pipeline_id, invocation)
    if outcome == "superseded":
        fail.assert_not_awaited()
    else:
        fail.assert_awaited_once()
        assert fail.await_args.args[0] == ticket
    if outcome == "failed":
        assert events[5:7] == ["开始", "回滚"]
        assert fail.await_args.args[1] == "入湖失败"
    assert events[-5:] == ["开始", "提交", "开始", "提交", "删除本次上传"]


def test_n8n_keeps_objects_if_abandon_commit_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    sessions = MagicMock()
    sessions.begin.return_value.__aexit__.side_effect = RuntimeError("附件事务提交失败")
    delete = AsyncMock()
    monkeypatch.setattr(actions, "AsyncSessionLocal", sessions)
    monkeypatch.setattr(actions.FileAssetService, "abandon", AsyncMock(return_value=["待删除"]))
    monkeypatch.setattr(actions.asset_actions, "delete_objects", delete)
    with pytest.raises(RuntimeError, match="附件事务提交失败"):
        asyncio.run(actions._abandon_uploads(uuid4(), "本次执行"))
    delete.assert_not_awaited()
