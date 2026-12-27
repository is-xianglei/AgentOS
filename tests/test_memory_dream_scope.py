"""记忆整理按范围隔离模型输入，落库前再次检查变更边界。"""

import asyncio
import json
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from harness.app.ports import ModelClient
from memory.jobs.actions import dream_with_llm
from memory.jobs.dream import (
    DreamArchiveOperation,
    DreamMemoryTarget,
    DreamMergeOperation,
    DreamOperation,
    DreamSupersedeOperation,
    DreamUpdateOperation,
    MemoryDreamFailure,
    MemoryDreamResult,
    MemoryDreamService,
    PreparedDream,
)
from memory.jobs.service import finish_dream
from memory.models import (
    MemoryItemRecord,
    MemoryJobRecord,
    MemoryRevisionRecord,
    MemorySourceRecord,
    MemorySpaceRecord,
)
from memory.repository import MemoryDreamEntry, MemoryRepository
from memory.scope import UNASSIGNED_SCOPE, USER_SCOPE, MemoryScope
from memory.service import MemoryService
from tests.memory_db import memory_db

DREAM_TABLES = (
    MemoryJobRecord, MemorySpaceRecord, MemoryItemRecord,
    MemoryRevisionRecord, MemorySourceRecord,
)


def _prepare(scopes: list[MemoryScope]) -> PreparedDream:
    entries: list[MemoryDreamEntry] = []
    for index, scope in enumerate(scopes):
        entry = MemoryDreamEntry(
            item_id=uuid4(), revision_id=uuid4(), version=1,
            scope=scope, memory_key=f"key-{index}",
            memory_type="user" if scope == USER_SCOPE else "project",
            name=f"标题{index}", description=f"摘要{index}", body=f"正文{index}",
            source_kind="extracted", last_used_at=None, use_count=0,
        )
        entries.append(entry)
    return PreparedDream(
        job_id=uuid4(), space_id=uuid4(), user_id=uuid4(), workspace_id=uuid4(),
        model="test", prompt_version="v1", base_catalog_version=1, entries=tuple(entries),
    )


def test_dream_model_only_sees_one_scope_per_request() -> None:
    target = uuid4()
    scopes = [
        MemoryScope("application", target), USER_SCOPE, MemoryScope("session", target),
        MemoryScope("application", uuid4()), MemoryScope("application", target), UNASSIGNED_SCOPE,
    ]
    prepared = _prepare(scopes)
    client = Mock(spec=ModelClient)
    client.complete_structured.return_value = MemoryDreamResult()
    result = asyncio.run(dream_with_llm(prepared, client))

    assert not result.operations
    assert client.complete_structured.await_count == len(set(scopes) - {UNASSIGNED_SCOPE})
    seen: set[UUID] = set()
    for call in client.complete_structured.await_args_list:
        context, _ = call.args
        (message,) = context.messages
        batch = json.loads(message.text)["active_memories"]
        ids = {UUID(item["item_id"]) for item in batch}
        included = [entry for entry in prepared.entries if entry.item_id in ids]
        assert len({entry.scope for entry in included}) == 1
        assert {item["body"] for item in batch} == {entry.body for entry in included}
        assert not seen.intersection(ids)
        seen.update(ids)
    assert seen == {entry.item_id for entry in prepared.entries if entry.scope != UNASSIGNED_SCOPE}


def test_dream_skips_snapshot_with_only_unassigned_entries() -> None:
    prepared = _prepare([UNASSIGNED_SCOPE, UNASSIGNED_SCOPE])
    client = Mock(spec=ModelClient)
    result = asyncio.run(dream_with_llm(prepared, client))
    assert not result.operations
    client.complete_structured.assert_not_awaited()


def test_dream_rejects_output_referencing_other_request() -> None:
    prepared = _prepare([MemoryScope("application", uuid4()) for _ in range(2)])
    first, second = prepared.entries
    # 即使目标在任务总快照中且不会被修改，替代操作也不能跨模型请求引用。
    operation = DreamSupersedeOperation(
        action="supersede", item_id=first.item_id, by_item_id=second.item_id,
    )
    client = Mock(spec=ModelClient)
    client.complete_structured.return_value = MemoryDreamResult(operations=[operation])
    with pytest.raises(MemoryDreamFailure) as failure:
        asyncio.run(dream_with_llm(prepared, client))
    assert failure.value.code == "operation_scope_invalid" and not failure.value.retryable
    client.complete_structured.assert_awaited_once()


def test_dream_scopes_share_input_and_operation_budgets(monkeypatch: pytest.MonkeyPatch) -> None:
    prepared = _prepare([MemoryScope("application", uuid4()) for _ in range(3)])
    monkeypatch.setattr(settings, "memory_dream_max_operations", 2)
    client = Mock(spec=ModelClient)
    replies: list[MemoryDreamResult] = []
    for entry in prepared.entries:
        archive = DreamArchiveOperation(action="archive", item_id=entry.item_id)
        replies.append(MemoryDreamResult(operations=[archive]))
    client.complete_structured.side_effect = replies
    result = asyncio.run(dream_with_llm(prepared, client))
    assert result.referenced_item_ids == {entry.item_id for entry in prepared.entries[:2]}
    first, second = client.complete_structured.await_args_list
    assert "最多返回 2 个操作" in first.args[0].text_instruction()
    assert "最多返回 1 个操作" in second.args[0].text_instruction()

    # 单个范围可以容纳，整批超限仍须在发出第一次请求前拒绝。
    single_size = len(first.args[0].messages[0].text)
    monkeypatch.setattr(settings, "memory_dream_max_input_chars", single_size)
    client.reset_mock()
    with pytest.raises(MemoryDreamFailure) as failure:
        asyncio.run(dream_with_llm(prepared, client))
    assert failure.value.code == "dream_input_too_large"
    client.complete_structured.assert_not_awaited()


def test_dream_rejects_combined_output_above_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    first = MemoryScope("application", uuid4())
    second = MemoryScope("application", uuid4())
    prepared = _prepare([first, first, second, second])
    monkeypatch.setattr(settings, "memory_dream_max_operations", 2)
    archives = [
        DreamArchiveOperation(action="archive", item_id=entry.item_id)
        for entry in prepared.entries
    ]
    client = Mock(spec=ModelClient)
    client.complete_structured.side_effect = [
        MemoryDreamResult(operations=archives[:1]),
        MemoryDreamResult(operations=archives[2:]),
    ]
    with pytest.raises(MemoryDreamFailure) as failure:
        asyncio.run(dream_with_llm(prepared, client))
    assert failure.value.code == "invalid_dream_output" and not failure.value.retryable


async def _freeze_two_applications(db: AsyncSession) -> PreparedDream:
    space = MemorySpaceRecord(user_id=uuid4(), workspace_id=uuid4(), catalog_version=2)
    db.add(space)
    await db.flush()
    repository = MemoryRepository(db)
    for name in ("应用甲", "应用乙"):
        item = MemoryItemRecord(
            space_id=space.id, scope_kind="application", scope_id=uuid4(),
            memory_type="project", memory_key="project", name=name,
            description=name, body=name, source_kind="extracted",
        )
        db.add(item)
        await db.flush()
        await repository.create_revision(
            space.workspace_id, space.user_id, space, item, actor_type="extractor", actor_id=None,
        )
    job = MemoryJobRecord(
        job_type="dream", space_id=space.id, idempotency_key="dream:scope",
        status="running", worker_id="worker", lease_until=datetime.now(UTC) + timedelta(hours=1),
    )
    db.add(job)
    await db.flush()
    prepared = await MemoryDreamService(db).freeze(job.id, "worker", model="test")
    await db.commit()
    return prepared


def test_dream_apply_excludes_unassigned_entries_from_snapshot_and_operations() -> None:
    async def run() -> None:
        async with memory_db(*DREAM_TABLES) as db:
            workspace_id, user_id = uuid4(), uuid4()
            memories = MemoryService(db)
            ids: list[UUID] = []
            for key in ("first", "second"):
                detail = await memories.create_memory(
                    workspace_id, user_id, memory_key=key, memory_type="project",
                    name=key, description="历史项目", body="原始正文",
                )
                ids.append(detail.item.id)
            repo = MemoryRepository(db)
            space = await repo.get_space(workspace_id, user_id)
            assert space is not None
            assert await repo.count_active_items(workspace_id, user_id, space.id) == 2
            count = await repo.count_active_items(workspace_id, user_id, space.id, for_dream=True)
            assert count == 0
            job = MemoryJobRecord(
                job_type="dream", space_id=space.id, idempotency_key="dream:unassigned",
                status="running", worker_id="worker",
                lease_until=datetime.now(UTC) + timedelta(hours=1),
            )
            db.add(job)
            await db.flush()
            prepared = await MemoryDreamService(db).freeze(job.id, "worker", model="test")
            assert not prepared.entries and not prepared.revision_ids
            await db.commit()
            target = DreamMemoryTarget(
                memory_key="first", type="project", name="项目", description="摘要", body="合并",
            )
            merge = DreamMergeOperation(action="merge", source_ids=ids, target=target)
            result = MemoryDreamResult(operations=[merge])
            with pytest.raises(MemoryDreamFailure) as failure:
                async with db.begin():
                    await finish_dream(db, prepared.job_id, "worker", prepared, result)
            assert failure.value.code == "operation_scope_invalid" and not failure.value.retryable
            items = list(await db.scalars(select(MemoryItemRecord)))
            assert len(items) == 2 and all(i.version == 1 and i.status == "active" for i in items)

    asyncio.run(run())


def test_dream_apply_checks_scope_and_rolls_back_same_key_in_two_applications() -> None:
    async def run() -> None:
        async with memory_db(*DREAM_TABLES) as db:
            prepared = await _freeze_two_applications(db)
            first, second = prepared.entries
            assert first.scope.kind == second.scope.kind == "application"
            assert first.scope != second.scope
            target = DreamMemoryTarget(
                memory_key=first.memory_key, type="project", name="项目",
                description="整理后的摘要", body="整理后的正文",
            )
            merge = DreamMergeOperation(
                action="merge", source_ids=[first.item_id, second.item_id], target=target,
            )
            supersede = DreamSupersedeOperation(
                action="supersede", item_id=first.item_id, by_item_id=second.item_id,
            )
            promote = DreamUpdateOperation(
                action="update", item_id=first.item_id, expected_version=first.version,
                target=target.model_copy(update={"type": "user"}),
            )
            rejected: list[tuple[DreamOperation, str]] = [
                (merge, "operation_scope_invalid"),
                (supersede, "operation_scope_invalid"),
                (promote, "user_memory_protected"),
            ]
            for operation, code in rejected:
                result = MemoryDreamResult(operations=[operation])
                with pytest.raises(MemoryDreamFailure) as failure:
                    async with db.begin():
                        await finish_dream(db, prepared.job_id, "worker", prepared, result)
                assert failure.value.code == code and not failure.value.retryable

            operations: list[DreamOperation] = []
            for entry in prepared.entries:
                update = DreamUpdateOperation(
                    action="update", item_id=entry.item_id, expected_version=entry.version,
                    target=target.model_copy(update={"body": f"{entry.body}已整理"}),
                )
                operations.append(update)
            result = MemoryDreamResult(operations=operations)
            async with db.begin():
                applied = await finish_dream(db, prepared.job_id, "worker", prepared, result)
            assert applied.catalog_version == prepared.base_catalog_version + 1
            assert applied.operation_count == 2
            async with db.begin():
                await MemoryDreamService(db).rollback_dream(
                    prepared.workspace_id, prepared.user_id, prepared.job_id,
                    expected_after_catalog_version=applied.catalog_version,
                )
            items = list(await db.scalars(select(MemoryItemRecord)))
            original = {entry.scope.target_id: entry.body for entry in prepared.entries}
            assert {item.scope_id: item.body for item in items} == original
            assert all(item.version == 3 and item.status == "active" for item in items)

    asyncio.run(run())
