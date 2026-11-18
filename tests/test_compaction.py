"""上下文压缩编排测试：L1 → 阈值 → Compactor 的 Context 调模型（事务之外）→ 经调用方的回调条件写回快照。

写回走真实的事务脚本 save_turn_snapshot 与 SessionService（仓储换成记录替身）：会话最新快照仍是读上下文时的
基线才写，基线变了（别处已压缩）就丢弃本次结果，只用于本轮请求（docs/short-transaction-design.md §12）。
"""

from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Any

import pytest

from core.errors import AgentException
from harness.app.compaction import ContextCompaction
from harness.app.ports import (
    ModelEventKind,
    ModelSettings,
    ModelStreamEvent,
    ModelTurnResult,
    ResolvedModel,
)
from runtime.scripts.turn import save_turn_snapshot
from session.repository import SessionRepository
from tests.fixtures.run_sync_session import ScriptUnitOfWork

pytestmark = pytest.mark.anyio

_HISTORY = [{"role": "user", "content": "这是一段足够长的历史上下文" * 4}]


class _Repo:
    """会话仓储替身：记录快照写入；latest 是会话当前最新快照的 ID。"""

    def __init__(self) -> None:
        self.snapshots: list[dict[str, Any]] = []
        self.latest: int | None = None

    def add_snapshot(
        self,
        session_id: int,
        messages: list[Any],
        summary: str,
        through_message_id: int,
        snapshot_type: str = "compact",
    ) -> SimpleNamespace:
        self.snapshots.append(
            {
                "session_id": session_id,
                "messages": messages,
                "summary": summary,
                "through_message_id": through_message_id,
                "snapshot_type": snapshot_type,
            }
        )
        return SimpleNamespace(id=len(self.snapshots))

    def latest_snapshot(self, session_id: int) -> SimpleNamespace | None:
        if self.latest is None:
            return None
        return SimpleNamespace(id=self.latest)


class _LLM:
    model = "compact-model"

    def __init__(self, text: str | None = "摘要") -> None:
        self.text = text
        self.contexts: list[Any] = []

    async def stream(self, context: Any, settings: ModelSettings) -> AsyncIterator[ModelStreamEvent]:
        self.contexts.append((context, settings))
        if self.text is not None:
            yield ModelStreamEvent(
                kind=ModelEventKind.TURN_RESULT, result=ModelTurnResult(text=self.text)
            )


def _saver(monkeypatch: pytest.MonkeyPatch, base: int | None = None) -> tuple[Any, _Repo]:
    """执行体给压缩的写回回调：经工作单元执行真实的 save_turn_snapshot，以 base 为基线。"""
    repo = _Repo()
    monkeypatch.setattr(
        SessionRepository, "add_snapshot", lambda self, *a, **k: repo.add_snapshot(*a, **k)
    )
    monkeypatch.setattr(
        SessionRepository,
        "latest_snapshot",
        lambda self, session_id: repo.latest_snapshot(session_id),
    )
    uow = ScriptUnitOfWork(object())

    async def save(messages: list[Any], summary: str, through_message_id: int) -> bool:
        return await uow.write(
            None, save_turn_snapshot, 7, base, messages, summary, through_message_id
        )

    return save, repo


async def test_snapshot_is_written_through_conditional_save(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    save, repo = _saver(monkeypatch)
    llm = _LLM()
    compaction = ContextCompaction(llm=llm, threshold=1)  # type: ignore[arg-type]

    compacted = await compaction.maybe_compact(
        7, list(_HISTORY), through_message_id=40, save=save
    )

    assert compacted == [{"role": "user", "content": "[Conversation compressed.]\n\n摘要"}]
    assert repo.snapshots == [
        {
            "session_id": 7,
            "messages": compacted,
            "summary": "[Conversation compressed.]\n\n摘要",
            "through_message_id": 40,
            "snapshot_type": "compact",
        }
    ]
    context, settings = llm.contexts[0]
    assert context.instruction is None
    assert settings.model_id == "compact-model"


async def test_snapshot_is_dropped_when_baseline_changed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """读上下文之后别处已写了新快照：本次结果只用于本轮请求，不覆盖。"""
    save, repo = _saver(monkeypatch, base=None)
    repo.latest = 5
    compaction = ContextCompaction(llm=_LLM(), threshold=1)  # type: ignore[arg-type]

    compacted = await compaction.maybe_compact(
        7, list(_HISTORY), through_message_id=40, save=save
    )

    assert compacted[0]["content"].endswith("摘要")
    assert repo.snapshots == []


async def test_no_snapshot_without_anchor_or_below_threshold(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    save, repo = _saver(monkeypatch)
    compaction = ContextCompaction(llm=_LLM(), threshold=1)  # type: ignore[arg-type]
    await compaction.maybe_compact(7, list(_HISTORY), save=save)

    compaction.threshold = 10_000
    result = await compaction.maybe_compact(7, list(_HISTORY), through_message_id=40, save=save)

    assert repo.snapshots == []
    assert result == _HISTORY


async def test_resolved_model_is_writable_and_default_model_is_lazy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    built: list[str] = []

    def _default() -> ResolvedModel:
        built.append("default")
        return ResolvedModel.from_client(_LLM("默认"))  # type: ignore[arg-type]

    compaction = ContextCompaction(threshold=1, default_model=_default)
    compaction.model = ResolvedModel.from_client(_LLM("注入"))  # type: ignore[arg-type]
    assert (await compaction.summarize(_HISTORY))[0]["content"].endswith("注入")
    assert built == []

    compaction.model = None
    assert (await compaction.summarize(_HISTORY))[0]["content"].endswith("默认")
    assert built == ["default"]


async def test_missing_turn_result_or_model_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    save, repo = _saver(monkeypatch)
    compaction = ContextCompaction(llm=_LLM(None), threshold=1)  # type: ignore[arg-type]
    with pytest.raises(AgentException, match="未产出终局结果"):
        await compaction.maybe_compact(7, list(_HISTORY), through_message_id=40, save=save)
    assert repo.snapshots == []

    with pytest.raises(AgentException, match="未配置压缩模型"):
        await ContextCompaction(threshold=1).summarize(_HISTORY)


async def test_agent_runtime_compaction_has_no_session_store() -> None:
    from tests.fixtures.harness_factory import make_agent_runtime

    runtime = make_agent_runtime(object(), user_id=3, workspace_id=2, llm=object())

    assert isinstance(runtime.compact_service, ContextCompaction)
    assert not hasattr(runtime.compact_service, "snapshots")
