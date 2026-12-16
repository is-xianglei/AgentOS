"""验证手动压缩的 HTTP 契约、历史快照和并发回写。"""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass, replace
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid7

import pytest
from httpx import ASGITransport, AsyncClient
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

from api.deps import get_current_active_user, get_current_workspace_id, get_db
from harness.adapters.mcp.tool import McpTool
from harness.app.memory_port import MemoryProvider
from harness.app.ports import (
    ModelClient,
    ModelEventKind,
    ModelResolver,
    ModelSettings,
    ModelStreamEvent,
    ModelTurnResult,
    ResolvedModel,
    ScopedToolProvider,
    ScopedTools,
)
from harness.bootstrap import default_harness
from harness.domain.context import Context
from harness.domain.mcp import McpToolRef
from harness.domain.memory import MemoryRecall, TurnRef
from harness.domain.messages import UserMessage
from harness.domain.tool import ToolPolicy, ToolScope
from main import app
from session.models import SessionRecord
from session.service import SessionService
from skill.models import SkillRecord
from user.models import UserRecord
from workspace.service import WorkspaceService


class SummaryModel(ModelClient):
    def __init__(self, db: AsyncSession) -> None:
        self.db = db
        self.summary = "用户正在与 Agent 讨论客户档案。"
        self.during_summary = AsyncMock()
        self.calls: list[Context[None]] = []

    @property
    def provider(self) -> str:
        return "openai"

    async def stream(
        self, context: Context[None], settings: ModelSettings,
    ) -> AsyncIterator[ModelStreamEvent]:
        assert not self.db.in_transaction(), "压缩模型执行时不应占用数据库事务"
        assert settings.model_id == "compact-test"
        self.calls.append(context)
        await self.during_summary()
        yield ModelStreamEvent(
            ModelEventKind.TURN_RESULT,
            result=ModelTurnResult(text=self.summary),
        )

    async def complete_structured[O: BaseModel](
        self, context: Context[O], settings: ModelSettings,
    ) -> O:
        raise AssertionError("压缩应使用流式摘要模型")


@dataclass
class CompactionHttp:
    db: AsyncSession
    session: SessionRecord
    client: AsyncClient
    model: SummaryModel
    models: MagicMock
    memory: MagicMock
    scope: MagicMock
    call_tool: AsyncMock

    @property
    def path(self) -> str:
        return f"/api/sessions/{self.session.id}/compact"


@pytest.fixture
async def compaction_db(postgres: AsyncSession) -> AsyncIterator[AsyncSession]:
    # 让接口回滚本次预览的事务时保留同一个测试里已经提交的压缩快照。
    async with AsyncSession(
        bind=postgres.bind,
        expire_on_commit=False,
        autoflush=False,
        join_transaction_mode="create_savepoint",
    ) as db:
        yield db


@pytest.fixture
async def compaction_http(
    compaction_db: AsyncSession, monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[CompactionHttp]:
    db = compaction_db
    suffix = uuid7().hex
    user = UserRecord(email=f"{suffix}@example.test", username=suffix, password="unused")
    db.add(user)
    await db.flush()
    workspace = await WorkspaceService(db).create_personal_workspace(user.id, suffix, None)
    session = SessionRecord(
        user_id=user.id, workspace_id=workspace.id, model_name="session-preview-model",
    )
    db.add(session)
    await db.flush()

    model = SummaryModel(db)
    models = MagicMock(spec=ModelResolver)
    models.resolve.return_value = ResolvedModel(model, ModelSettings(model_id="compact-test"))
    models.for_session.return_value = ResolvedModel(
        model, ModelSettings(model_id="agent-default"), context_length=20_000,
    )
    memory = MagicMock(spec=MemoryProvider)
    memory.inherited.return_value = MemoryRecall(
        instruction="已冻结的记忆目录。", message_prefix="已冻结的召回正文。",
    )
    call_tool = AsyncMock()
    ref = McpToolRef(uuid7(), "preview", 1, "lookup", "preview_lookup", "test-sha")
    policy = ToolPolicy(ref.model_name, "mcp", frozenset({"lead"}), frozenset({"lead"}))
    tool = McpTool(
        ref=ref,
        description="查询客户档案",
        parameters={"type": "object"},
        policy=policy,
        call=call_tool,
        call_timeout=1,
        max_output_chars=100,
    )
    scope = MagicMock(spec=ScopedToolProvider)
    scope.name = "mcp"
    scope.list_tools.return_value = ScopedTools((tool,))
    harness = replace(
        default_harness(),
        models=lambda: models,
        memory=lambda _: memory,
        scoped_tools=(scope,),
    )

    async def current_user() -> UserRecord:
        return user

    async def workspace_id() -> UUID:
        return workspace.id

    async def database() -> AsyncIterator[AsyncSession]:
        yield db
        await db.commit()

    monkeypatch.setitem(app.dependency_overrides, get_current_active_user, current_user)
    monkeypatch.setitem(app.dependency_overrides, get_current_workspace_id, workspace_id)
    monkeypatch.setitem(app.dependency_overrides, get_db, database)
    monkeypatch.setattr("api.deps.default_harness", lambda: harness)
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://testserver",
    ) as client:
        yield CompactionHttp(db, session, client, model, models, memory, scope, call_tool)


@pytest.mark.anyio
async def test_compact_persists_summary_for_next_turn(compaction_http: CompactionHttp) -> None:
    case = compaction_http
    service = SessionService(case.db)
    session_id = case.session.id
    original = UserMessage(text="讨论客户档案和跟进计划。" * 40).to_content()
    history = await service.add_message(session_id, "user", original)
    old_turn = await service.repo.insert_queued_turn(case.session, history.id, "user")
    await service.repo.bind_message_to_turn(history, old_turn.id)
    await service.repo.update_turn_status(old_turn, "failed")
    skill = SkillRecord(
        workspace_id=case.session.workspace_id,
        name="customer-records",
        description="整理客户档案" * 30,
        content="技能正文供按需读取。",
    )
    case.db.add(skill)
    await case.db.flush()

    response = await case.client.post(case.path)
    assert response.status_code == 200
    assert response.json()["error"] is None
    result = response.json()["data"]
    assert result["compacted"] is True
    assert 0 < result["history_tokens_after"] < result["history_tokens_before"]
    case.models.resolve.assert_awaited_once_with(
        case.db, case.session.workspace_id, case.session.user_id, "compact",
    )
    case.models.for_session.assert_awaited_once()
    assert case.models.for_session.await_args.args[-1] == "agent"
    assert case.session.workspace_id is not None and case.session.user_id is not None
    identity = ToolScope(workspace_id=case.session.workspace_id, user_id=case.session.user_id)
    case.scope.list_tools.assert_awaited_once_with(case.db, identity)
    turn_ref = TurnRef(case.session.workspace_id, case.session.user_id, session_id, old_turn.id)
    case.memory.inherited.assert_awaited_once_with(case.db, turn_ref)
    case.memory.recall.assert_not_awaited()
    case.call_tool.assert_not_awaited()

    window = result["context_window"]
    assert window["model_id"] == "session-preview-model"
    assert window["capacity_tokens"] == 20_000
    assert window["capacity_source"] == "endpoint_config"
    assert window["is_estimated"] is True
    assert window["phase"] == "completed"
    assert window["output_tokens_so_far"] == 0
    assert window["input_tokens"] == window["total_tokens"] > result["history_tokens_after"]
    categories = {entry["key"]: entry["tokens"] for entry in window["categories"]}
    assert set(categories) == {"system_prompt", "skills", "tools", "mcp", "memory", "conversation"}
    assert all(value > 0 for value in categories.values())
    assert sum(categories.values()) == window["total_tokens"]
    assert categories["conversation"] < result["history_tokens_before"]
    snapshot = await service.repo.latest_snapshot(session_id)
    assert snapshot is not None and snapshot.through_message_id == history.id
    assert (await service.list_messages(session_id))[0].content == original

    repeat = await case.client.post(case.path)
    assert repeat.status_code == 200
    assert repeat.json()["data"] == {
        "compacted": False,
        "history_tokens_before": result["history_tokens_after"],
        "history_tokens_after": result["history_tokens_after"],
        "context_window": None,
    }
    assert len(case.model.calls) == 1
    case.models.for_session.assert_awaited_once()

    new_content = UserMessage(text="继续跟进").to_content()
    message = await service.add_message(session_id, "user", new_content)
    turn = await service.repo.insert_queued_turn(case.session, message.id, "user")
    await service.repo.bind_message_to_turn(message, turn.id)
    context = await service.turn_context(turn.id, None)
    assert context.history == snapshot.messages
    assert context.current == [{"role": "user", "content": new_content}]


@pytest.mark.anyio
async def test_compact_rejects_turn_awaiting_interaction(compaction_http: CompactionHttp) -> None:
    case = compaction_http
    service = SessionService(case.db)
    message = await service.add_message(case.session.id, "user", "需要人工确认")
    turn = await service.repo.insert_queued_turn(case.session, message.id, "user")
    await service.repo.bind_message_to_turn(message, turn.id)
    await service.suspend_turn(case.session.id, turn.id)

    response = await case.client.post(case.path)
    assert response.status_code == 409
    assert response.json()["error"]["error_code"] == "session_busy"
    case.models.resolve.assert_not_awaited()
    case.models.for_session.assert_not_awaited()
    assert await service.repo.latest_snapshot(case.session.id) is None


@pytest.mark.anyio
@pytest.mark.parametrize("change", ["message", "snapshot"])
async def test_compact_rejects_stale_history(
    compaction_http: CompactionHttp, change: str,
) -> None:
    case = compaction_http
    service = SessionService(case.db)
    session_id = case.session.id
    history = await service.add_message(session_id, "user", "早先的会话历史。" * 60)

    async def change_history() -> None:
        if change == "message":
            await service.add_message(session_id, "user", "摘要生成期间写入的消息")
        else:
            other = [{"role": "user", "content": "另一请求保存的摘要"}]
            await service.save_compact_snapshot(session_id, other, "另一请求保存的摘要", history.id)
        await case.db.commit()

    case.model.during_summary.side_effect = change_history
    response = await case.client.post(case.path)

    assert response.status_code == 409
    assert response.json()["error"]["error_code"] == "session_compaction_stale"
    snapshot = await service.repo.latest_snapshot(session_id)
    if change == "message":
        assert snapshot is None
        assert len(await service.list_messages(session_id)) == 2
    else:
        assert snapshot is not None and snapshot.summary == "另一请求保存的摘要"


@pytest.mark.anyio
async def test_compact_rejects_empty_summary(compaction_http: CompactionHttp) -> None:
    case = compaction_http
    service = SessionService(case.db)
    await service.add_message(case.session.id, "user", "原聊天历史。" * 60)
    case.model.summary = " "

    response = await case.client.post(case.path)
    assert response.status_code == 502
    assert await service.repo.latest_snapshot(case.session.id) is None


@pytest.mark.anyio
async def test_compact_skips_a_larger_summary(compaction_http: CompactionHttp) -> None:
    case = compaction_http
    service = SessionService(case.db)
    await service.add_message(case.session.id, "user", "讨论客户档案。")
    case.model.summary = "本次讨论涉及客户档案。" * 60

    response = await case.client.post(case.path)
    assert response.status_code == 200
    data = response.json()["data"]
    assert data["compacted"] is False
    assert 0 < data["history_tokens_before"] == data["history_tokens_after"]
    assert data["context_window"] is None
    assert await service.repo.latest_snapshot(case.session.id) is None


@pytest.mark.anyio
@pytest.mark.parametrize("timeout", [False, True])
async def test_compact_keeps_snapshot_if_preview_fails(
    compaction_http: CompactionHttp, timeout: bool, monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = compaction_http
    service = SessionService(case.db)
    session_id = case.session.id
    message = await service.add_message(session_id, "user", "早先的会话历史。" * 80)
    message_id = message.id

    async def unavailable(*_args: object) -> None:
        if timeout:
            await asyncio.Event().wait()
        raise RuntimeError("预览不可用")

    monkeypatch.setattr("session.actions._CONTEXT_PREVIEW_TIMEOUT", 0.05)
    case.models.for_session.side_effect = unavailable

    response = await case.client.post(case.path)
    assert response.status_code == 200
    data = response.json()["data"]
    assert data["compacted"] is True
    assert data["history_tokens_after"] < data["history_tokens_before"]
    assert data["context_window"] is None
    snapshot = await service.repo.latest_snapshot(session_id)
    assert snapshot is not None and snapshot.through_message_id == message_id
