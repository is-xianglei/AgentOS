"""手动压缩先提交快照，预览失败或过期都不能撤销已提交的压缩。"""

import asyncio
from collections.abc import AsyncIterator
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from core.context_usage import ContextCapacity, ContextWindow
from core.errors import AgentException
from harness.app.ports import (
    ModelClient,
    ModelEventKind,
    ModelResolver,
    ModelSettings,
    ModelStreamEvent,
    ModelTurnResult,
    ResolvedModel,
)
from harness.domain.context import Context
from harness.domain.messages import ToolResult
from harness.domain.prompts.compaction import COMPRESSED_PREFIX
from harness.domain.roles.compactor import Compactor
from session import actions
from session.schemas import SessionCompactResponse
from session.service import ManualCompaction, SessionCompactionSource, SessionService, SessionView

SESSION_ID, USER_ID, WORKSPACE_ID = uuid4(), uuid4(), uuid4()


@pytest.fixture
def operations(monkeypatch: pytest.MonkeyPatch) -> Mock:
    ops = Mock()
    ops.db = Mock(spec=AsyncSession)
    ops.service = Mock(spec=SessionService)
    ops.models = Mock(spec=ModelResolver)
    ops.client = Mock(spec=ModelClient)
    ops.estimate = AsyncMock()
    monkeypatch.setattr(actions, "SessionService", Mock(return_value=ops.service))

    history = [{"role": "user", "content": "之前很长的对话内容" * 100}]
    ops.service.prepare_manual_compaction.return_value = SessionCompactionSource(
        history=history, snapshot_id=uuid4(), through_message_id=uuid4(),
    )
    session = Mock(spec=SessionView, id=SESSION_ID, user_id=USER_ID, workspace_id=WORKSPACE_ID)
    ops.service.finish_manual_compaction.return_value = ManualCompaction(
        session=session, turn_id=uuid4(), snapshot_id=uuid4(),
    )
    ops.service.save_compaction_preview.return_value = True
    ops.estimate.return_value = ContextWindow(
        model_id="lead", phase="completed", capacity=ContextCapacity(80_000, "endpoint_metadata"),
        input_tokens=3_000, output_tokens_so_far=0,
    )
    ops.summary = "保留关键决策"

    async def stream(
        context: Context[None], settings: ModelSettings,
    ) -> AsyncIterator[ModelStreamEvent]:
        assert context.messages and settings.model_id == "compact-model"
        result = ModelTurnResult(text=ops.summary, stop_reason="stop")
        yield ModelStreamEvent(kind=ModelEventKind.TURN_RESULT, result=result)

    ops.client.stream.side_effect = stream
    ops.models.resolve.return_value = ResolvedModel.from_client(ops.client, "compact-model")
    return ops


def _compact(ops: Mock) -> SessionCompactResponse:
    request = actions.compact_session(
        ops.db, SESSION_ID, USER_ID, WORKSPACE_ID, ops.models, ops.estimate,
    )
    return asyncio.run(request)


def test_commit_snapshot_before_estimation_and_preview_before_response(operations: Mock) -> None:
    ops = operations
    result = _compact(ops)
    assert [name for name, _, _ in ops.mock_calls] == [
        "service.prepare_manual_compaction",
        "models.resolve",
        "db.commit",
        "client.stream",
        "service.finish_manual_compaction",
        "db.commit",
        "estimate",
        "service.save_compaction_preview",
        "db.commit",
    ]
    ops.models.resolve.assert_awaited_once_with(ops.db, WORKSPACE_ID, USER_ID, "compact")
    source = ops.service.prepare_manual_compaction.return_value
    summary = COMPRESSED_PREFIX + ops.summary
    rows = [{"role": "user", "content": summary}]
    ops.service.finish_manual_compaction.assert_awaited_once_with(
        SESSION_ID, USER_ID, WORKSPACE_ID, base_snapshot_id=source.snapshot_id,
        through_message_id=source.through_message_id, messages=rows, summary=summary,
    )
    saved = ops.service.finish_manual_compaction.return_value
    ops.estimate.assert_awaited_once_with(ops.db, saved.session, rows)
    assert result.compacted and result.context_window is not None
    assert result.history_tokens_before == Compactor().estimate_tokens(source.history)
    assert result.history_tokens_after == Compactor().estimate_tokens(rows)
    assert result.context_window.model_id == "lead"
    assert result.context_window.compact_threshold_tokens == 60_000
    ops.service.save_compaction_preview.assert_awaited_once_with(saved, result.context_window)


@pytest.mark.parametrize("already_compacted", [False, True])
def test_no_new_history_skips_model_and_snapshot(operations: Mock, already_compacted: bool) -> None:
    history = [{"role": "user", "content": "已有摘要"}] if already_compacted else []
    operations.service.prepare_manual_compaction.return_value = SessionCompactionSource(
        history=history,
        snapshot_id=uuid4() if already_compacted else None,
        through_message_id=None,
    )
    result = _compact(operations)
    assert not result.compacted and result.context_window is None
    assert result.history_tokens_after == result.history_tokens_before
    operations.models.resolve.assert_not_awaited()
    operations.service.finish_manual_compaction.assert_not_awaited()
    operations.estimate.assert_not_awaited()


def test_longer_summary_does_not_replace_history(operations: Mock) -> None:
    operations.summary = "没有变短的摘要" * 500
    result = _compact(operations)
    assert not result.compacted and result.context_window is None
    assert result.history_tokens_after == result.history_tokens_before > 0
    operations.client.stream.assert_called_once()
    operations.db.commit.assert_awaited_once()
    operations.service.finish_manual_compaction.assert_not_awaited()
    operations.estimate.assert_not_awaited()


def test_summary_must_improve_on_micro_compacted_history(operations: Mock) -> None:
    history = []
    for index, length in enumerate((12_000, 600, 600, 600)):
        tool = ToolResult(str(index), "Bash", {}, "x" * length)
        history.append({"role": "tool", "content": tool.to_content()})
    operations.service.prepare_manual_compaction.return_value = SessionCompactionSource(
        history=history, snapshot_id=None, through_message_id=uuid4(),
    )
    operations.summary = "y" * 4_000
    compactor = Compactor()
    baseline = compactor.estimate_tokens(compactor.micro_compact(history))
    summary = [{"role": "user", "content": COMPRESSED_PREFIX + operations.summary}]
    assert baseline < compactor.estimate_tokens(summary) < compactor.estimate_tokens(history)

    result = _compact(operations)
    assert not result.compacted
    assert result.history_tokens_before == result.history_tokens_after == baseline
    operations.client.stream.assert_called_once()
    operations.service.finish_manual_compaction.assert_not_awaited()
    operations.estimate.assert_not_awaited()


def test_stale_snapshot_rejects_compaction_before_preview(operations: Mock) -> None:
    conflict = AgentException.message(
        "会话上下文已更新", status_code=409, error_code="session_compaction_stale",
    )
    operations.service.finish_manual_compaction.side_effect = conflict
    with pytest.raises(AgentException) as error:
        _compact(operations)
    assert error.value is conflict
    operations.db.commit.assert_awaited_once()
    operations.estimate.assert_not_awaited()


@pytest.mark.parametrize("stale", [False, True])
def test_unavailable_or_stale_preview_is_not_returned(operations: Mock, stale: bool) -> None:
    if stale:
        operations.service.save_compaction_preview.return_value = False
    else:
        operations.estimate.return_value = None
    result = _compact(operations)
    assert result.compacted and result.context_window is None
    assert operations.service.save_compaction_preview.await_count == int(stale)
    assert operations.db.commit.await_count == (3 if stale else 2)
    operations.db.rollback.assert_not_awaited()


@pytest.mark.parametrize("failure", ["estimate", "save", "commit"])
def test_preview_error_only_rolls_back_preview(operations: Mock, failure: str) -> None:
    if failure == "estimate":
        operations.estimate.side_effect = TimeoutError()
    elif failure == "save":
        operations.service.save_compaction_preview.side_effect = RuntimeError("写入失败")
    else:
        operations.db.commit.side_effect = [None, None, RuntimeError("提交失败")]
    result = _compact(operations)
    assert result.compacted and result.context_window is None
    assert result.history_tokens_after < result.history_tokens_before
    assert operations.db.commit.await_count == (3 if failure == "commit" else 2)
    operations.db.rollback.assert_awaited_once()
