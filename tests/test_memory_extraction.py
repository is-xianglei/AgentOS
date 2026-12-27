"""用 PostgreSQL 临时表验证记忆提取的入队、执行、重复投递与事务回滚。"""

import asyncio
import json
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import ANY, AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from core.config import settings
from harness.app.ports import ModelClient, ModelResolver, ResolvedModel
from memory.jobs import actions
from memory.jobs.extraction import ExtractedMemory, MemoryExtractionResult
from memory.jobs.repository import MemoryJobRepository
from memory.jobs.service import MemoryJobService
from memory.models import (
    MemoryItemRecord,
    MemoryJobRecord,
    MemoryRevisionRecord,
    MemorySourceRecord,
    MemorySpaceRecord,
)
from memory.service import MemoryService
from model_service.service import ModelService
from session.models import SessionInputRecord, SessionMessage, SessionRecord, SessionTurnRecord
from tests.memory_db import memory_db

TABLES = (
    SessionRecord,
    SessionInputRecord,
    SessionMessage,
    SessionTurnRecord,
    MemorySpaceRecord,
    MemoryJobRecord,
    MemoryItemRecord,
    MemoryRevisionRecord,
    MemorySourceRecord,
)
WORKSPACE_ID, USER_ID, SESSION_ID, TURN_ID, START_ID = (uuid4() for _ in range(5))


async def _enqueue(
    db: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    provider_id: UUID | None,
) -> UUID:
    # 运行器会分段提交，所有新会话共用测试连接，在各自的保存点内执行。
    sessions = async_sessionmaker(
        bind=db.bind,
        autoflush=False,
        expire_on_commit=False,
        join_transaction_mode="create_savepoint",
    )
    monkeypatch.setattr(actions, "AsyncSessionLocal", sessions)
    monkeypatch.setattr(settings, "memory_dream_enabled", False)
    provider = None
    if provider_id is not None:
        provider = SimpleNamespace(provider_id=provider_id, model_name="workspace-model")
    monkeypatch.setattr(ModelService, "select_provider", AsyncMock(return_value=provider))

    session = SessionRecord(id=SESSION_ID, workspace_id=WORKSPACE_ID, user_id=USER_ID)
    start = SessionMessage(
        id=START_ID,
        session_id=SESSION_ID,
        turn_id=TURN_ID,
        role="user",
        content="记住我偏好中文",
    )
    reply = SessionMessage(
        id=uuid4(),
        session_id=SESSION_ID,
        turn_id=TURN_ID,
        role="assistant",
        content=[{"kind": "text", "text": "已了解"}],
    )
    turn = SessionTurnRecord(
        id=TURN_ID,
        session_id=SESSION_ID,
        workspace_id=WORKSPACE_ID,
        user_id=USER_ID,
        status="completed",
        started_message_id=start.id,
        completed_message_id=reply.id,
        completed_at=datetime.now(UTC),
    )
    submitted = SessionInputRecord(
        session_id=turn.session_id,
        user_id=turn.user_id,
        content=start.content,
        consumed_at=turn.completed_at,
        consumed_turn_id=turn.id,
        consumed_message_id=start.id,
    )
    db.add_all([session, start, submitted, reply, turn])
    await db.flush()
    jobs = MemoryJobService(db)
    fallback = Mock(return_value="default-model")
    job = await jobs.enqueue_extract(SESSION_ID, TURN_ID, env_model=fallback)
    duplicate = await jobs.enqueue_extract(SESSION_ID, TURN_ID, env_model=fallback)
    assert job.id == duplicate.id
    prompt_version = settings.memory_extractor_prompt_version
    assert job.idempotency_key == f"extract:{SESSION_ID}:{TURN_ID}:{prompt_version}"
    if provider_id is None:
        fallback.assert_called_with("memory_extractor")
        assert job.model == "default-model" and job.payload == {}
    else:
        fallback.assert_not_called()
        assert job.model == "workspace-model"
        assert job.payload == {"model_provider_id": str(provider_id)}
    await db.commit()
    db.expunge_all()
    return job.id


def _extraction_result() -> MemoryExtractionResult:
    candidate = ExtractedMemory(
        memory_key="reply-language",
        type="user",
        name="回复语言",
        description="偏好中文",
        body="用户希望使用中文回复。",
        preference_quote="记住我偏好中文",
        source_message_ids=[START_ID],
    )
    return MemoryExtractionResult(memories=[candidate])


@pytest.mark.parametrize("provider_id", [uuid4(), None], ids=["workspace", "default"])
def test_runner_persists_extraction_once(
    monkeypatch: pytest.MonkeyPatch,
    provider_id: UUID | None,
) -> None:
    async def run() -> None:
        async with memory_db(*TABLES) as db:
            job_id = await _enqueue(db, monkeypatch, provider_id)
            model = "workspace-model" if provider_id else "default-model"
            client = Mock(spec=ModelClient)
            client.complete_structured.return_value = _extraction_result()
            models = Mock(spec=ModelResolver)
            models.for_frozen_job.return_value = ResolvedModel.from_client(client, model)
            runner = actions.MemoryJobRunner(models=models, claim_scope=(WORKSPACE_ID, USER_ID))
            assert await runner.run_job(job_id, "extract") is None
            assert await runner.run_job(job_id, "extract") is None

            models.for_frozen_job.assert_awaited_once_with(
                ANY,
                WORKSPACE_ID,
                USER_ID,
                "memory_extractor",
                model=model,
                provider_id=provider_id,
            )
            client.complete_structured.assert_awaited_once()
            context, options = client.complete_structured.await_args.args
            assert context.output_type is MemoryExtractionResult
            assert options.model_id == model
            job = (await db.scalars(select(MemoryJobRecord))).one()
            assert job.status == "succeeded" and job.attempts == 1
            assert job.worker_id is None and job.lease_until is None and job.finished_at is not None
            space = (await db.scalars(select(MemorySpaceRecord))).one()
            item = (await db.scalars(select(MemoryItemRecord))).one()
            revision = (await db.scalars(select(MemoryRevisionRecord))).one()
            source = (await db.scalars(select(MemorySourceRecord))).one()
            assert space.id == job.space_id == item.space_id
            assert space.catalog_version == space.sessions_since_dream == 1
            assert item.memory_key == "reply-language" and item.source_kind == "extracted"
            assert item.scope_kind == "user" and item.scope_id is None
            assert revision.body == item.body == "用户希望使用中文回复。"
            assert revision.run_id == job_id and revision.revision == item.version == 1
            assert source.memory_id == revision.memory_id == item.id
            assert source.revision_id == revision.id and source.source_kind == "extracted"
            assert source.session_id == SESSION_ID and source.turn_id == TURN_ID
            assert source.from_message_id == source.to_message_id == START_ID
            assert job.payload["result"]["created_memory_ids"] == [str(item.id)]
            if provider_id is not None:
                assert job.payload["model_provider_id"] == str(provider_id)

    asyncio.run(run())


def test_failed_job_completion_rolls_back_extraction(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        async with memory_db(*TABLES) as db:
            monkeypatch.setattr(settings, "memory_job_max_attempts", 2)
            job_id = await _enqueue(db, monkeypatch, None)
            client = Mock(spec=ModelClient)
            client.complete_structured.return_value = _extraction_result()
            runner = actions.MemoryJobRunner(models=Mock(spec=ModelResolver), llm=client)
            # 在最后一步故障，确保记忆、证据与整理进度都随本次写入回滚。
            fail = AsyncMock(side_effect=RuntimeError("模拟任务完成失败"))
            monkeypatch.setattr(MemoryJobRepository, "mark_succeeded", fail)
            delay = await runner.run_job(job_id, "extract")
            fail.assert_awaited_once()
            assert delay is not None and delay > 0
            job = (await db.scalars(select(MemoryJobRecord))).one()
            assert job.status == "retry" and job.attempts == 1
            assert job.worker_id is None and job.lease_until is None
            assert job.payload == {}
            space = (await db.scalars(select(MemorySpaceRecord))).one()
            assert space.catalog_version == space.sessions_since_dream == 0
            for record in (MemoryItemRecord, MemoryRevisionRecord, MemorySourceRecord):
                assert await db.scalar(select(record.id)) is None

    asyncio.run(run())


def test_runner_separates_claimed_inputs_from_notifications(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with memory_db(*TABLES) as db:
            job_id = await _enqueue(db, monkeypatch, None)
            start = await db.get(SessionMessage, START_ID)
            first = (await db.scalars(select(SessionInputRecord))).one()
            first.additional_context = "所有项目都使用橙色"
            team = "以后统一用英文回复"
            notice = "每次都使用深色模式"
            second = SessionInputRecord(
                session_id=SESSION_ID, user_id=USER_ID, content="本项目请始终先测试",
                consumed_turn_id=TURN_ID, consumed_message_id=START_ID,
                consumed_at=first.consumed_at,
            )
            db.add(second)
            start.content = (
                f"{first.content}\n\n<team-inbox>{team}</team-inbox>\n\n"
                f"{second.content}\n\n<command-finished>{notice}</command-finished>"
            )
            await db.commit()
            result = _extraction_result()
            pref = result.memories[0]
            corrections = (
                ("test-first", "feedback", second.content),
                ("mail", "user", team),
                ("notice", "feedback", notice),
                ("joined", "user", f"{first.content}\n\n{second.content}"),
            )
            for key, kind, quote in corrections:
                fields = {"memory_key": key, "type": kind, "preference_quote": quote, "body": quote}
                result.memories.append(pref.model_copy(update=fields))
            client = Mock(spec=ModelClient)
            client.complete_structured.return_value = result
            runner = actions.MemoryJobRunner(models=Mock(spec=ModelResolver), llm=client)
            assert await runner.run_job(job_id, "extract") is None
            context, _ = client.complete_structured.await_args.args
            message = json.loads(context.messages[0].text)["messages"][0]
            assert message["inputs"] == [first.content, second.content]
            assert "content" not in message and message["current_turn"] is True
            for other in (team, notice, first.additional_context):
                assert other not in context.messages[0].text
            job = await db.get(MemoryJobRecord, job_id)
            assert job.status == "succeeded"
            assert job.payload["result"]["rejected_candidates"] == [
                {"memory_key": key, "reason": "missing_user_evidence"}
                for key in ("mail", "notice", "joined")
            ]
            rows = select(MemoryItemRecord.memory_key, MemoryItemRecord.scope_kind)
            assert dict((await db.execute(rows)).all()) == {
                "reply-language": "user", "test-first": "session",
            }
            excerpts = await db.scalars(select(MemorySourceRecord.source_excerpt))
            assert set(excerpts) == {first.content, second.content}

    asyncio.run(run())


@pytest.mark.parametrize("mutation", ["created", "edited", "deleted", "recreated"])
def test_runner_never_overwrites_a_changed_target(
    monkeypatch: pytest.MonkeyPatch, mutation: str,
) -> None:
    async def run() -> None:
        async with memory_db(*TABLES) as db:
            job_id = await _enqueue(db, monkeypatch, None)
            service = MemoryService(db)
            if mutation != "created":
                old = await service.create_memory(
                    WORKSPACE_ID, USER_ID, memory_key="reply-language", memory_type="user",
                    name="语言", description="英语", body="旧正文不应发送",
                )
                previous_id = old.item.id
                await db.commit()

            client = Mock(spec=ModelClient)
            runner = actions.MemoryJobRunner(models=Mock(spec=ModelResolver), llm=client)

            async def during_extraction(*_: object) -> MemoryExtractionResult:
                # 在模型已看到目录、写事务尚未开始时提交用户修改。
                if mutation == "edited":
                    await service.update_memory(
                        WORKSPACE_ID, USER_ID, previous_id, expected_version=1, body="手动修改",
                    )
                if mutation in ("deleted", "recreated"):
                    await service.delete_memory(
                        WORKSPACE_ID, USER_ID, previous_id, expected_version=1,
                    )
                if mutation in ("created", "recreated"):
                    await service.create_memory(
                        WORKSPACE_ID, USER_ID, memory_key="reply-language", memory_type="user",
                        name="语言", description="英语", body="新建正文",
                    )
                await db.commit()
                result = _extraction_result()
                if mutation == "edited":
                    result.memories[0].supplements_existing = True
                elif mutation != "created":
                    result.memories[0].supersedes_existing = True
                return result

            client.complete_structured.side_effect = during_extraction
            assert await runner.run_job(job_id, "extract") is None
            context, _ = client.complete_structured.await_args.args
            assert "旧正文不应发送" not in context.messages[0].text
            db.expunge_all()
            job = await db.get(MemoryJobRecord, job_id)
            assert job.status == "succeeded"
            assert job.payload["result"]["rejected_candidates"] == [
                {"memory_key": "reply-language", "reason": "stale_item"},
            ]
            active = select(MemoryItemRecord.body).where(MemoryItemRecord.status == "active")
            expected = {
                "created": ["新建正文"], "edited": ["手动修改"], "deleted": [], "recreated": ["新建正文"],
            }
            assert list(await db.scalars(active)) == expected[mutation]
            extracted = select(MemoryRevisionRecord.id).where(MemoryRevisionRecord.run_id == job_id)
            assert await db.scalar(extracted) is None

    asyncio.run(run())
