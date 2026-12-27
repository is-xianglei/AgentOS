"""用两个 PostgreSQL 会话验证 Workflow 冻结计划时后续发言仍能入队。"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.schema import CreateIndex, CreateSchema, CreateTable, DropSchema

from core.config import settings
from database.engine import connect_args
from harness.domain.execution import ExecutionTarget
from runtime.operations.workflow import checkpoint_workflow, freeze_workflow_plan
from session.models import SessionInputRecord, SessionTurnRecord
from session.repository import SessionRepository
from workflow.models import WorkflowTurnRecord
from workflow.service import WorkflowService


def test_workflow_progress_allows_queued_input_for_another_target(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")

    session_id, turn_id, user_id, workspace_id = uuid4(), uuid4(), uuid4(), uuid4()
    current = ExecutionTarget("workflow", uuid4())
    queued = ExecutionTarget("agent", uuid4())
    member = SimpleNamespace(agent_id=uuid4(), sort_order=0, agent=SimpleNamespace(name="设计"))
    definition = SimpleNamespace(mode="sequential", agents=[member])
    monkeypatch.setattr(WorkflowService, "require_runnable", AsyncMock(return_value=definition))

    async def scenario() -> None:
        # pg_temp 无法在两个连接间共享，改用本次测试独占的临时 schema。
        schema = f"workflow_{uuid4().hex}"
        engine = create_async_engine(url, connect_args=connect_args(settings))
        sessions = async_sessionmaker(
            engine.execution_options(schema_translate_map={"runtime": schema}),
            expire_on_commit=False,
        )
        try:
            async with sessions.begin() as setup:
                await setup.execute(CreateSchema(schema))
                for model in (SessionTurnRecord, SessionInputRecord, WorkflowTurnRecord):
                    table = model.__table__
                    await setup.execute(CreateTable(table, include_foreign_key_constraints=[]))
                    for index in table.indexes:
                        if index.unique:
                            await setup.execute(CreateIndex(index))
                turn = SessionTurnRecord(
                    id=turn_id,
                    session_id=session_id,
                    user_id=user_id,
                    workspace_id=workspace_id,
                    phase="preparing",
                    started_message_id=uuid4(),
                    execution_target=current.to_dict(),
                )
                setup.add(turn)
            try:
                async with sessions.begin() as running:
                    await freeze_workflow_plan(
                        running, session_id, turn_id, current.id, workspace_id
                    )
                    await checkpoint_workflow(running, turn_id, 3)
                    # 第一连接的阶段更新尚未提交，第二连接按真实入队顺序写输入、锁活跃轮次。
                    async with sessions.begin() as posting:
                        queue = SessionRepository(posting)
                        await queue.add_input(
                            session_id, user_id, "继续处理", [], execution_target=queued.to_dict()
                        )
                        assert await queue.lock_active_turn(session_id) == turn_id
                    assert running.in_transaction()
                async with sessions() as check:
                    saved = await check.get(SessionTurnRecord, turn_id)
                    assert saved.phase == "tools"
                    assert saved.execution_target == current.to_dict()
                    pending = await SessionRepository(check).list_pending_inputs(session_id)
                    assert [item.content for item in pending] == ["继续处理"]
                    assert pending[0].execution_target == queued.to_dict()
                    assert await WorkflowService(check).turn_stream_watermark(turn_id) == 3
            finally:
                async with engine.begin() as connection:
                    await connection.execute(DropSchema(schema, cascade=True))
        finally:
            await engine.dispose()

    asyncio.run(scenario())
