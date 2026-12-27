"""在 PostgreSQL 上贯通同一用户的提取、范围选择、冻结和续跑。"""

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Literal
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from application.models import ApplicationRecord, ApplicationVersionRecord
from core.config import settings
from core.errors import AgentException
from memory.jobs.extraction import ExtractedMemory, MemoryExtractionResult, MemoryExtractionService
from memory.models import (
    MemoryItemRecord,
    MemoryJobRecord,
    MemoryRevisionRecord,
    MemorySourceRecord,
    MemorySpaceRecord,
    TurnMemoryContextRecord,
)
from memory.recall.service import FrozenMemory, MemoryRecallService, MemorySelection
from memory.scope import USER_SCOPE, MemoryScope
from memory.service import MEMORY_BODY_MAX_BYTES, MemoryDetail, MemoryService
from session.models import (
    APPLICATION_DEVELOPMENT_KIND,
    APPLICATION_TARGET_KIND,
    SessionContextRecord,
    SessionInputRecord,
    SessionMessage,
    SessionRecord,
    SessionTurnRecord,
)
from tests.memory_db import memory_db

TABLES = (
    MemorySpaceRecord, MemoryItemRecord, MemoryRevisionRecord, MemorySourceRecord,
    MemoryJobRecord, TurnMemoryContextRecord, SessionRecord, SessionTurnRecord,
    SessionInputRecord, SessionMessage, SessionContextRecord,
    ApplicationRecord, ApplicationVersionRecord,
)
WORKSPACE, USER, SPACE = uuid4(), uuid4(), uuid4()


async def _turn(
    db: AsyncSession,
    request: str,
    *,
    app: UUID | None = None,
    session_id: UUID | None = None,
) -> tuple[SessionTurnRecord, MemoryJobRecord]:
    if session_id is None:
        session_id = uuid4()
        db.add(SessionRecord(id=session_id, workspace_id=WORKSPACE, user_id=USER))
    context_id = None
    if app is not None:
        if await db.get(ApplicationRecord, app) is None:
            application = ApplicationRecord(
                id=app, workspace_id=WORKSPACE, developer_user_id=USER, name=str(app),
            )
            db.add(application)
        draft = ApplicationVersionRecord(
            id=uuid4(), application_id=app, template_release_id=uuid4(), source_artifact_id=uuid4(),
        )
        context_id = uuid4()
        context = SessionContextRecord(
            id=context_id, session_id=session_id, kind=APPLICATION_DEVELOPMENT_KIND,
            target_kind=APPLICATION_TARGET_KIND, target_id=draft.id,
        )
        db.add_all([draft, context])
    now = datetime.now(UTC)
    turn = SessionTurnRecord(
        id=uuid4(), workspace_id=WORKSPACE, user_id=USER, session_id=session_id,
        context_id=context_id, status="completed", completed_at=now,
        started_message_id=uuid4(), completed_message_id=uuid4(),
    )
    start = SessionMessage(
        id=turn.started_message_id, session_id=session_id, turn_id=turn.id,
        role="user", content=request,
    )
    reply = SessionMessage(
        id=turn.completed_message_id, session_id=session_id, turn_id=turn.id,
        role="assistant", content=[{"kind": "text", "text": "已处理"}],
    )
    job = MemoryJobRecord(
        job_type="extract", space_id=SPACE, session_id=session_id, turn_id=turn.id,
        idempotency_key=f"extract:{turn.id}", status="running", worker_id="worker",
        lease_until=now + timedelta(hours=1),
    )
    submitted = SessionInputRecord(
        session_id=turn.session_id,
        user_id=turn.user_id,
        content=start.content,
        consumed_at=turn.completed_at,
        consumed_turn_id=turn.id,
        consumed_message_id=start.id,
    )
    db.add_all([turn, start, submitted, reply, job])
    await db.flush()
    return turn, job


def _project(turn: SessionTurnRecord, text: str) -> ExtractedMemory:
    return ExtractedMemory(
        memory_key="theme", type="project", name="主题", description=f"{text}摘要",
        body=f"{text}正文", source_message_ids=[turn.started_message_id],
    )


def test_extraction_and_recall_share_only_the_matching_scope() -> None:
    async def run() -> None:
        async with memory_db(*TABLES) as db:
            db.add(MemorySpaceRecord(id=SPACE, workspace_id=WORKSPACE, user_id=USER))
            extract = MemoryExtractionService(db)
            recall = MemoryRecallService(db)
            app_a, app_b = uuid4(), uuid4()
            first, job = await _turn(db, "甲用蓝色。所有项目都用中文回复。", app=app_a)
            pref = ExtractedMemory(
                memory_key="language", type="user", name="语言", description="中文",
                body="用中文回复", source_message_ids=[first.started_message_id],
                preference_quote="所有项目都用中文回复。",
            )
            candidates = [
                _project(first, "甲蓝色"),
                pref,
                pref.model_copy(update={"memory_key": "wrong", "preference_quote": "其他原话"}),
                pref.model_copy(update={"memory_key": "absent", "preference_quote": None}),
                _project(first, "完成一半").model_copy(
                    update={"memory_key": "progress", "session_only": True},
                ),
            ]
            result = MemoryExtractionResult(memories=candidates)
            source = await extract.load_source(job.id, "worker")
            applied = await extract.apply(source, "worker", result)
            blue, language = applied.created_ids
            assert applied.rejected_candidates == (
                {"memory_key": "wrong", "reason": "missing_user_evidence"},
                {"memory_key": "absent", "reason": "missing_user_evidence"},
                {"memory_key": "progress", "reason": "session_only"},
            )
            other, job = await _turn(db, "乙用绿色", app=app_b)
            source = await extract.load_source(job.id, "worker")
            assert [entry.id for entry in source.catalog_entries] == [language]
            result = MemoryExtractionResult(memories=[_project(other, "乙绿色")])
            (green,) = (await extract.apply(source, "worker", result)).created_ids
            ordinary, job = await _turn(db, "本会话使用灰色")
            result = MemoryExtractionResult(memories=[_project(ordinary, "本地灰色")])
            source = await extract.load_source(job.id, "worker")
            (gray,) = (await extract.apply(source, "worker", result)).created_ids
            plain, _ = await _turn(db, "新会话")
            again, job = await _turn(db, "甲的另一个草稿", app=app_a)
            source = await extract.load_source(job.id, "worker")
            assert {entry.id for entry in source.catalog_entries} == {language, blue}
            cases = (
                (plain, {}),
                (ordinary, {gray: MemoryScope("session", ordinary.session_id)}),
                (other, {green: MemoryScope("application", app_b)}),
                (again, {blue: MemoryScope("application", app_a)}),
            )
            for turn, local in cases:
                data = await recall.load_input(
                    WORKSPACE, USER, turn.id, session_id=turn.session_id,
                )
                visible = {entry.id: entry.scope for entry in data.catalog.snapshot.entries}
                assert visible == {language: USER_SCOPE, **local}
            assert data.recent_texts == ("甲的另一个草稿",)
            with pytest.raises(AgentException, match="不属于当前轮次"):
                await recall.freeze(
                    WORKSPACE, USER, plain.id, session_id=plain.session_id,
                    recall_input=data, selection=MemorySelection((blue,)),
                )
            for workspace, user, session in (
                (uuid4(), USER, again.session_id), (WORKSPACE, uuid4(), again.session_id),
                (WORKSPACE, USER, plain.session_id),
            ):
                with pytest.raises(AgentException, match="轮次归属"):
                    await recall.load_input(workspace, user, again.id, session_id=session)
            frozen = await recall.freeze(
                WORKSPACE, USER, again.id, session_id=again.session_id,
                recall_input=data, selection=MemorySelection((green, gray, blue, blue)),
            )
            body = frozen.memory.rendered_memories
            assert frozen.selected_count == 1 and body.count("甲蓝色正文") == 1
            assert not any(word in body for word in ("摘要", "绿色", "灰色", "中文", "完成一半"))
            repeated = await recall.freeze(
                WORKSPACE, USER, again.id, session_id=again.session_id,
                recall_input=data, selection=MemorySelection((language,)),
            )
            assert repeated == frozen
            uses = select(MemoryItemRecord.id, MemoryItemRecord.use_count)
            assert dict((await db.execute(uses)).all()) == {blue: 1, gray: 0, green: 0, language: 0}
            record = (await db.scalars(select(TurnMemoryContextRecord))).one()
            assert record.rendered_catalog == "" and record.byte_count == len(body.encode())
            request = await db.get(SessionMessage, again.started_message_id)
            assert request.content == "甲的另一个草稿"
            assert await recall.get_frozen_context(
                WORKSPACE, USER, again.id, session_id=plain.session_id,
            ) is None
            record.rendered_catalog = "历史目录"
            await db.flush()
            assert await recall.get_frozen_context(
                WORKSPACE, USER, again.id, session_id=again.session_id,
            ) == FrozenMemory("")
            assert record.rendered_memories == body and record.rendered_catalog == "历史目录"

    asyncio.run(run())


def test_closed_binding_cannot_fall_back_to_ordinary_session_or_freeze_stale_data() -> None:
    async def run() -> None:
        async with memory_db(*TABLES) as db:
            db.add(MemorySpaceRecord(id=SPACE, workspace_id=WORKSPACE, user_id=USER))
            extract = MemoryExtractionService(db)
            recall = MemoryRecallService(db)
            ordinary, job = await _turn(db, "普通会话内容")
            result = MemoryExtractionResult(memories=[_project(ordinary, "普通")])
            source = await extract.load_source(job.id, "worker")
            await extract.apply(source, "worker", result)
            turn, job = await _turn(db, "开发请求", app=uuid4(), session_id=ordinary.session_id)
            result = MemoryExtractionResult(memories=[_project(turn, "应用")])
            source = await extract.load_source(job.id, "worker")
            (item_id,) = (await extract.apply(source, "worker", result)).created_ids
            before = await recall.load_input(WORKSPACE, USER, turn.id, session_id=turn.session_id)
            assert before.recent_texts == ("开发请求",)
            assert [entry.id for entry in before.catalog.snapshot.entries] == [item_id]
            binding = await db.get(SessionContextRecord, turn.context_id)
            binding.status = "closed"
            await db.flush()
            after = await recall.load_input(WORKSPACE, USER, turn.id, session_id=turn.session_id)
            assert after.catalog.snapshot.entries == ()
            source = await extract.load_source(job.id, "worker")
            assert source.catalog_entries == ()
            assert {msg.id for msg in source.messages} == {
                turn.started_message_id, turn.completed_message_id,
            }
            applied = await extract.apply(source, "worker", result)
            assert applied.rejected_candidates == (
                {"memory_key": "theme", "reason": "missing_local_scope"},
            )
            frozen = await recall.freeze(
                WORKSPACE, USER, turn.id, session_id=turn.session_id,
                recall_input=before, selection=MemorySelection((item_id,)),
            )
            assert frozen.memory == FrozenMemory("") and frozen.selected_count == 0

    asyncio.run(run())


def test_manual_type_change_removes_a_preference_from_pending_recall() -> None:
    async def run() -> None:
        async with memory_db(*TABLES) as db:
            db.add(MemorySpaceRecord(id=SPACE, workspace_id=WORKSPACE, user_id=USER))
            turn, _ = await _turn(db, "偏好")
            service = MemoryService(db)
            detail = await service.create_memory(
                WORKSPACE, USER, memory_key="language", memory_type="user",
                name="语言", description="中文", body="用中文回复",
            )
            recall = MemoryRecallService(db)
            data = await recall.load_input(WORKSPACE, USER, turn.id, session_id=turn.session_id)
            assert len(data.catalog.snapshot.entries) == 1
            changed = await service.update_memory(
                WORKSPACE, USER, detail.item.id, expected_version=1, memory_type="feedback",
            )
            assert changed.item.scope_kind == "unassigned" and changed.item.scope_id is None
            frozen = await recall.freeze(
                WORKSPACE, USER, turn.id, session_id=turn.session_id,
                recall_input=data, selection=MemorySelection((detail.item.id,)),
            )
            assert frozen.memory == FrozenMemory("") and frozen.selected_count == 0

    asyncio.run(run())


def test_preference_needs_an_intact_current_input_even_after_truncation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with memory_db(*TABLES) as db:
            db.add(MemorySpaceRecord(id=SPACE, workspace_id=WORKSPACE, user_id=USER))
            extract = MemoryExtractionService(db)
            previous, _ = await _turn(db, "使用中文")
            turn, job = await _turn(db, "不要使用中文", session_id=previous.session_id)
            proposal = ExtractedMemory(
                memory_key="language", type="user", name="语言", description="中文",
                body="使用中文", preference_quote="使用中文", source_message_ids=[turn.started_message_id],
            )
            old = {"memory_key": "old", "source_message_ids": [previous.started_message_id]}
            candidates = [proposal, proposal.model_copy(update=old)]
            result = MemoryExtractionResult(memories=candidates)
            source = await extract.load_source(job.id, "worker")
            applied = await extract.apply(source, "worker", result)
            assert applied.rejected_candidates == (
                {"memory_key": "language", "reason": "missing_user_evidence"},
                {"memory_key": "old", "reason": "missing_user_evidence"},
            )
            for limit in (0, 1, 8):
                monkeypatch.setattr(settings, "memory_extractor_max_chars", limit)
                source = await extract.load_source(job.id, "worker")
                assert sum(len(message.text) for message in source.messages) <= limit
                visible = {message.id: message for message in source.messages}
                assert {turn.started_message_id, turn.completed_message_id} <= visible.keys()
                start = visible[turn.started_message_id]
                assert start.truncated and not start.content
                applied = await extract.apply(source, "worker", result)
                assert applied.rejected_count == 2 and not applied.created_ids
            assert await db.scalar(select(MemoryItemRecord.id)) is None

    asyncio.run(run())


def test_follow_up_input_is_evidence_only_while_still_claimed() -> None:
    async def run() -> None:
        async with memory_db(*TABLES) as db:
            db.add(MemorySpaceRecord(id=SPACE, workspace_id=WORKSPACE, user_id=USER))
            extract = MemoryExtractionService(db)
            turn, job = await _turn(db, "继续")
            mid = SessionMessage(
                id=uuid4(), session_id=turn.session_id, turn_id=turn.id,
                role="user", content="本项目先测试\n\n<team-inbox>改用英文</team-inbox>",
            )
            automated = SessionMessage(
                id=uuid4(), session_id=turn.session_id, turn_id=turn.id,
                role="user", content="以后使用英文",
            )
            submitted = SessionInputRecord(
                session_id=turn.session_id, user_id=USER, content="本项目先测试",
                consumed_at=turn.completed_at, consumed_turn_id=turn.id, consumed_message_id=mid.id,
            )
            reply = SessionMessage(
                id=uuid4(), session_id=turn.session_id, turn_id=turn.id,
                role="assistant", content="已确认",
            )
            turn.completed_message_id = reply.id
            db.add_all([mid, submitted, automated, reply])
            await db.flush()
            feedback = ExtractedMemory(
                memory_key="tests", type="feedback", name="测试", description="本项目先测试",
                body="本项目先测试", preference_quote=submitted.content, source_message_ids=[mid.id],
            )
            other = {
                "memory_key": "language", "type": "user", "preference_quote": automated.content,
                "source_message_ids": [automated.id],
            }
            candidates = [feedback, feedback.model_copy(update=other)]
            result = MemoryExtractionResult(memories=candidates)
            source = await extract.load_source(job.id, "worker")
            # 模型调用期间失去的来源不能落库，即使旧消息正文没变。
            submitted.consumed_at = None
            await db.flush()
            applied = await extract.apply(source, "worker", result)
            assert applied.rejected_count == 2 and not applied.created_ids
            submitted.consumed_at = turn.completed_at
            await db.flush()
            applied = await extract.apply(source, "worker", result)
            assert len(applied.created_ids) == 1
            assert applied.rejected_candidates == (
                {"memory_key": "language", "reason": "source_out_of_scope"},
            )
            evidence = (await db.scalars(select(MemorySourceRecord))).one()
            assert evidence.from_message_id == mid.id
            assert evidence.source_excerpt == submitted.content

    asyncio.run(run())


def test_supplement_preserves_body_and_sources_without_duplication_across_scopes() -> None:
    async def run() -> None:
        async with memory_db(*TABLES) as db:
            db.add(MemorySpaceRecord(id=SPACE, workspace_id=WORKSPACE, user_id=USER))
            extract = MemoryExtractionService(db)
            app = uuid4()
            first, job = await _turn(db, "应用用蓝色。所有项目都用深色主题。", app=app)
            local = _project(first, "蓝色")
            pref = ExtractedMemory(
                memory_key="theme", type="user", name="主题", description="全局深色",
                body="全局深色", preference_quote="所有项目都用深色主题。",
                source_message_ids=[first.started_message_id],
            )
            source = await extract.load_source(job.id, "worker")
            initial = MemoryExtractionResult(memories=[local, pref])
            local_id, pref_id = (await extract.apply(source, "worker", initial)).created_ids
            second, job = await _turn(db, "按钮圆角", app=app)
            source = await extract.load_source(job.id, "worker")
            # 同名的全局偏好在准备后被修改，不影响应用条目的追加。
            await MemoryService(db).update_memory(
                WORKSPACE, USER, pref_id, expected_version=1, body="全局浅色",
            )
            addition = _project(second, "按钮圆角")
            addition.supplements_existing = True
            result = MemoryExtractionResult(memories=[addition])
            applied = await extract.apply(source, "worker", result)
            assert applied.updated_ids == (local_id,) and applied.catalog_version == 3
            item = await db.get(MemoryItemRecord, local_id)
            assert item.version == 2 and item.body == f"{local.body}\n\n{addition.body}"
            assert (await db.get(MemoryItemRecord, pref_id)).body == "全局浅色"
            source = await extract.load_source(job.id, "worker")
            repeat = await extract.apply(source, "worker", result)
            assert repeat.unchanged_ids == (local_id,) and repeat.catalog_version == 3
            revisions = (
                select(MemoryRevisionRecord.body, MemorySourceRecord.from_message_id)
                .join(MemorySourceRecord, MemorySourceRecord.revision_id == MemoryRevisionRecord.id)
                .where(MemoryRevisionRecord.memory_id == local_id)
                .order_by(MemoryRevisionRecord.revision)
            )
            assert (await db.execute(revisions)).all() == [
                (local.body, first.started_message_id), (item.body, second.started_message_id),
            ]

    asyncio.run(run())


@pytest.mark.parametrize(
    ("original", "addition", "reason"),
    [
        ("使用中文", "不要使用中文", "conflict"),
        ("使用中文\n\n日期使用 ISO", "不要使用中文", "conflict"),
        ("旧事实", "重复事实\n\n重复事实", "conflict"),
        ("验证码为", "123456", "sensitive_content"),
        ("字" * (MEMORY_BODY_MAX_BYTES // 3), "元", "body_too_large"),
    ],
    ids=["negation", "paragraph", "repeated", "sensitive", "utf8-limit"],
)
def test_rejected_supplement_leaves_item_and_history_intact(
    original: str, addition: str, reason: str,
) -> None:
    async def run() -> None:
        async with memory_db(*TABLES) as db:
            db.add(MemorySpaceRecord(id=SPACE, workspace_id=WORKSPACE, user_id=USER))
            extract = MemoryExtractionService(db)
            turn, job = await _turn(db, "确定项目主题")
            initial = _project(turn, "初始")
            initial.body = original
            source = await extract.load_source(job.id, "worker")
            result = MemoryExtractionResult(memories=[initial])
            (item_id,) = (await extract.apply(source, "worker", result)).created_ids
            other, job = await _turn(db, "补充项目主题", session_id=turn.session_id)
            source = await extract.load_source(job.id, "worker")
            candidate = _project(other, "补充")
            candidate.supplements_existing = True
            candidate.body = addition
            result = MemoryExtractionResult(memories=[candidate])
            applied = await extract.apply(source, "worker", result)
            assert applied.rejected_candidates == ({"memory_key": "theme", "reason": reason},)
            item = await db.get(MemoryItemRecord, item_id)
            assert item.body == original and item.version == applied.catalog_version == 1
            assert (await db.scalars(select(MemoryRevisionRecord))).one().body == original
            assert (await db.scalars(select(MemorySourceRecord))).one().turn_id == turn.id

    asyncio.run(run())


def test_only_explicit_replacement_can_reverse_a_statement() -> None:
    async def run() -> None:
        async with memory_db(*TABLES) as db:
            db.add(MemorySpaceRecord(id=SPACE, workspace_id=WORKSPACE, user_id=USER))
            extract = MemoryExtractionService(db)
            first, job = await _turn(db, "使用中文")
            source = await extract.load_source(job.id, "worker")
            initial = _project(first, "中文")
            initial.body = "使用中文"
            result = MemoryExtractionResult(memories=[initial])
            (previous_id,) = (await extract.apply(source, "worker", result)).created_ids
            turn, job = await _turn(db, "不要使用中文", session_id=first.session_id)
            source = await extract.load_source(job.id, "worker")
            change = _project(turn, "更正")
            change.body = "不要使用中文"
            conflicting = (
                {}, {"supersedes_existing": True, "supplements_existing": True},
                {"type": "reference", "supersedes_existing": True},
            )
            for flags in conflicting:
                candidate = change.model_copy(update=flags)
                result = MemoryExtractionResult(memories=[candidate])
                applied = await extract.apply(source, "worker", result)
                assert applied.rejected_candidates == (
                    {"memory_key": "theme", "reason": "conflict"},
                )
                assert applied.catalog_version == 1
                assert (await db.scalars(select(MemorySourceRecord))).one().turn_id == first.id
            change.supersedes_existing = True
            result = MemoryExtractionResult(memories=[change])
            applied = await extract.apply(source, "worker", result)
            assert applied.superseded_ids == (previous_id,)
            (new_id,) = applied.created_ids
            previous = await db.get(MemoryItemRecord, previous_id)
            assert previous.status == "superseded" and previous.superseded_by_id == new_id
            assert (await db.get(MemoryItemRecord, new_id)).body == change.body
            audit = select(MemoryRevisionRecord).where(MemoryRevisionRecord.run_id == job.id)
            assert {row.memory_id for row in await db.scalars(audit)} == {previous_id, new_id}

    asyncio.run(run())


@pytest.mark.parametrize("deleted", [False, True], ids=["newer-turn", "manual-deletion"])
def test_late_extraction_does_not_reverse_newer_decisions(deleted: bool) -> None:
    async def run() -> None:
        async with memory_db(*TABLES) as db:
            db.add(MemorySpaceRecord(id=SPACE, workspace_id=WORKSPACE, user_id=USER))
            extract = MemoryExtractionService(db)
            earlier, pending = await _turn(db, "原定蓝色")
            # 临时表共用同一个外层事务，显式区分两次入队时间。
            pending.created_at -= timedelta(minutes=5)
            later, job = await _turn(db, "改为绿色", session_id=earlier.session_id)
            source = await extract.load_source(job.id, "worker")
            result = MemoryExtractionResult(memories=[_project(later, "绿色")])
            (item_id,) = (await extract.apply(source, "worker", result)).created_ids
            if deleted:
                await MemoryService(db).delete_memory(WORKSPACE, USER, item_id, expected_version=1)
            # 前一个任务推迟到用户更正或删除之后才读取目录，此时模型读到的版本也是最新的。
            source = await extract.load_source(pending.id, "worker")
            change = _project(earlier, "蓝色")
            change.supersedes_existing = not deleted
            separate = _project(earlier, "另一条").model_copy(update={"memory_key": "other"})
            result = MemoryExtractionResult(memories=[change, separate])
            applied = await extract.apply(source, "worker", result)
            assert applied.rejected_candidates == ({"memory_key": "theme", "reason": "stale_item"},)
            assert len(applied.created_ids) == 1 and not applied.superseded_ids
            items = select(MemoryItemRecord.body).where(MemoryItemRecord.memory_key == "theme")
            assert list(await db.scalars(items)) == ([] if deleted else ["绿色正文"])

    asyncio.run(run())


async def _pending_language_change(
    db: AsyncSession,
) -> tuple[MemoryDetail, MemoryJobRecord, ExtractedMemory]:
    db.add(MemorySpaceRecord(id=SPACE, workspace_id=WORKSPACE, user_id=USER))
    await db.flush()
    initial = await MemoryService(db).create_memory(
        WORKSPACE, USER, memory_key="language", memory_type="user",
        name="语言", description="中文", body="用中文回复",
    )
    request = "所有项目改用英文回复。"
    turn, pending = await _turn(db, request)
    # 临时表的 now() 固定为外层事务开始时间，初始偏好须早于待处理任务。
    pending.created_at -= timedelta(minutes=5)
    pending.base_catalog_version = initial.catalog_version
    for row in (initial.item, initial.revisions[0], initial.sources[0]):
        row.created_at = pending.created_at - timedelta(minutes=5)
    await db.flush()
    change = ExtractedMemory(
        memory_key="language", type="user", name="语言", description="英文",
        body="用英文回复", preference_quote=request, source_message_ids=[turn.started_message_id],
    )
    return initial, pending, change


def test_late_extraction_cannot_restore_a_manually_demoted_preference() -> None:
    async def run() -> None:
        async with memory_db(*TABLES) as db:
            initial, pending, change = await _pending_language_change(db)
            changed = await MemoryService(db).update_memory(
                WORKSPACE, USER, initial.item.id, expected_version=1, memory_type="feedback",
            )
            assert initial.revisions[0].created_at < pending.created_at
            assert pending.created_at < changed.revisions[0].created_at
            extract = MemoryExtractionService(db)
            # 旧任务在手动改分类之后才读目录，模型视角下该全局偏好已不存在。
            source = await extract.load_source(pending.id, "worker")
            assert not source.catalog_entries and source.catalog_version == 2
            result = MemoryExtractionResult(memories=[change])
            applied = await extract.apply(source, "worker", result)
            assert applied.rejected_candidates == (
                {"memory_key": "language", "reason": "stale_item"},
            )
            assert not applied.created_ids and applied.catalog_version == changed.catalog_version
            item = (await db.scalars(select(MemoryItemRecord))).one()
            assert item.id == initial.item.id and item.version == 2
            assert (item.memory_type, item.scope_kind, item.body) == (
                "feedback", "unassigned", "用中文回复",
            )

    asyncio.run(run())


def test_late_extraction_respects_reconfirmation_without_a_new_revision() -> None:
    async def run() -> None:
        async with memory_db(*TABLES) as db:
            initial, pending, change = await _pending_language_change(db)
            request = "所有项目还是用中文回复。"
            later, job = await _turn(db, request, session_id=pending.session_id)
            job.base_catalog_version = initial.catalog_version
            await db.flush()
            assert initial.revisions[0].created_at < pending.created_at < job.created_at
            extract = MemoryExtractionService(db)
            source = await extract.load_source(job.id, "worker")
            confirmation = ExtractedMemory(
                memory_key="language", type="user", name="语言", description="中文",
                body="用中文回复", preference_quote=request,
                source_message_ids=[later.started_message_id],
            )
            result = MemoryExtractionResult(memories=[confirmation])
            confirmed = await extract.apply(source, "worker", result)
            assert confirmed.unchanged_ids == (initial.item.id,)
            assert confirmed.catalog_version == pending.base_catalog_version == 1

            # 目录版本、条目版本和原修订都没变，只有新轮次的来源能挡住较早的替换。
            source = await extract.load_source(pending.id, "worker")
            assert source.catalog_version == pending.base_catalog_version
            change.supersedes_existing = True
            result = MemoryExtractionResult(memories=[change])
            applied = await extract.apply(source, "worker", result)
            assert applied.rejected_candidates == (
                {"memory_key": "language", "reason": "stale_item"},
            )
            assert not applied.superseded_ids and applied.catalog_version == 1
            item = (await db.scalars(select(MemoryItemRecord))).one()
            assert (item.body, item.version, item.status) == ("用中文回复", 1, "active")
            revision = (await db.scalars(select(MemoryRevisionRecord))).one()
            assert revision.id == initial.revisions[0].id
            evidence = select(MemorySourceRecord.turn_id).where(
                MemorySourceRecord.source_kind == "extracted",
            )
            assert (await db.scalars(evidence)).one() == later.id

    asyncio.run(run())


@pytest.mark.parametrize(
    ("kind", "fact"),
    [("project", "项目统一使用蓝色主题。"), ("reference", "主题规范见 design.md。")],
    ids=["project", "reference"],
)
def test_deleted_memory_requires_current_evidence_to_be_recreated(
    kind: Literal["project", "reference"], fact: str,
) -> None:
    async def run() -> None:
        async with memory_db(*TABLES) as db:
            db.add(MemorySpaceRecord(id=SPACE, workspace_id=WORKSPACE, user_id=USER))
            extract = MemoryExtractionService(db)
            first, original = await _turn(db, fact)
            original.created_at -= timedelta(minutes=5)
            await db.flush()
            source = await extract.load_source(original.id, "worker")
            candidate = ExtractedMemory(
                memory_key="theme", type=kind, name="主题", description=fact,
                body=fact, source_message_ids=[first.started_message_id],
            )
            result = MemoryExtractionResult(memories=[candidate])
            (item_id,) = (await extract.apply(source, "worker", result)).created_ids
            deleted = await MemoryService(db).delete_memory(
                WORKSPACE, USER, item_id, expected_version=1,
            )
            current, job = await _turn(db, f"请重新记住，{fact}", session_id=first.session_id)
            job.created_at += timedelta(minutes=1)
            job.base_catalog_version = deleted.catalog_version
            await db.flush()
            source = await extract.load_source(job.id, "worker")
            assert not source.catalog_entries and source.catalog_version == job.base_catalog_version
            assert first.started_message_id in {message.id for message in source.messages}
            applied = await extract.apply(source, "worker", result)
            assert applied.rejected_candidates == (
                {"memory_key": "theme", "reason": "missing_current_evidence"},
            )
            assert applied.catalog_version == deleted.catalog_version
            assert await db.scalar(select(MemoryItemRecord.id)) is None

            # 只增加本轮确认，允许历史作为辅助依据，两条来源各自记录真实轮次。
            candidate.source_message_ids.append(current.started_message_id)
            result = MemoryExtractionResult(memories=[candidate])
            applied = await extract.apply(source, "worker", result)
            (new_id,) = applied.created_ids
            assert new_id != item_id and applied.catalog_version == deleted.catalog_version + 1
            evidence = select(MemorySourceRecord.turn_id, MemorySourceRecord.from_message_id).where(
                MemorySourceRecord.memory_id == new_id,
            )
            assert set(await db.execute(evidence)) == {
                (first.id, first.started_message_id), (current.id, current.started_message_id),
            }

    asyncio.run(run())


def test_extraction_cannot_redirect_candidates_if_the_application_changes() -> None:
    async def run() -> None:
        async with memory_db(*TABLES) as db:
            db.add(MemorySpaceRecord(id=SPACE, workspace_id=WORKSPACE, user_id=USER))
            extract = MemoryExtractionService(db)
            first, job = await _turn(db, "甲的主题", app=uuid4())
            source = await extract.load_source(job.id, "worker")
            other, _ = await _turn(db, "乙的主题", app=uuid4())
            binding = await db.get(SessionContextRecord, first.context_id)
            binding.target_id = (await db.get(SessionContextRecord, other.context_id)).target_id
            await db.flush()
            result = MemoryExtractionResult(memories=[_project(first, "甲")])
            applied = await extract.apply(source, "worker", result)
            assert applied.rejected_candidates == (
                {"memory_key": "theme", "reason": "scope_changed"},
            )
            assert await db.scalar(select(MemoryItemRecord.id)) is None

    asyncio.run(run())
