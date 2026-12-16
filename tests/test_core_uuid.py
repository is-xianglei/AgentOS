"""验证业务域的 UUID 引用能在结构化参数、JSON 和数据库之间往返。"""

import json
from secrets import token_hex
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from pydantic import ValidationError
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from core.errors import AgentException
from core.redis_client import RedisClients
from department.repository import DepartmentRepository
from harness.adapters.tools.builtin.task import TaskUpdateInput, TaskUpdateTool
from harness.domain.tool import ToolCaller
from memory.jobs.actions import RedisRetentionCoordinator
from memory.jobs.extraction import ExtractedMemory
from memory.models import MemorySpaceRecord
from memory.service import MemoryService
from session.models import SessionRecord
from task.models import TaskRecord
from task.service import TaskService
from user.schemas import UserUpdateRequest
from workflow.models import WorkflowMode, WorkflowTurnRecord
from workflow.service import WorkflowPlan
from workspace.models import WorkspaceRecord


def test_tool_arguments_use_uuids_internally_and_json_text_in_ledger() -> None:
    task_id, blocker_id = uuid7(), uuid7()
    tool = TaskUpdateTool()
    raw = {"id": task_id.hex, "add_blocked_by": [str(blocker_id)]}
    normalized = tool.normalize_arguments(raw)
    assert normalized == {"id": str(task_id), "add_blocked_by": [str(blocker_id)]}
    parsed = tool.parse_arguments(json.loads(json.dumps(normalized)))
    assert isinstance(parsed, TaskUpdateInput)
    assert parsed.id == task_id and parsed.add_blocked_by == [blocker_id]
    with pytest.raises(AgentException, match="工具参数校验失败"):
        tool.normalize_arguments({"id": 123})

    run_id = uuid7()
    call = ToolCaller.subagent(uuid7(), run_id).key("调用")
    assert ToolCaller.subagent_run_of(call.caller_key) == run_id
    assert ToolCaller.subagent_run_of("lead") is None


def test_user_preferences_validate_model_references_and_keep_other_settings() -> None:
    workspace_id, provider_id = uuid7(), uuid7()
    preferences = {
        "model_defaults_by_workspace": {str(workspace_id): str(provider_id)},
        "theme": "dark",
    }
    update = UserUpdateRequest.model_validate({"preferences": preferences})
    assert update.preferences is not None
    assert update.preferences.model_defaults_by_workspace == {workspace_id: provider_id}
    assert update.model_dump(mode="json", exclude_unset=True) == {"preferences": preferences}
    invalid = {"model_defaults_by_workspace": {str(workspace_id): 1}}
    with pytest.raises(ValidationError):
        UserUpdateRequest.model_validate({"preferences": invalid})


def test_extractor_accepts_uuid_text_and_keeps_other_fields_strict() -> None:
    message_id = uuid7()
    raw = {
        "memory_key": "format",
        "type": "feedback",
        "name": "格式偏好",
        "description": "简洁表达",
        "body": "请尽量使用短句。",
        "source_message_ids": [str(message_id)],
    }
    candidate = ExtractedMemory.model_validate(raw)
    assert candidate.source_message_ids == [message_id]
    assert candidate.model_dump(mode="json")["source_message_ids"] == [str(message_id)]
    with pytest.raises(ValidationError):
        ExtractedMemory.model_validate({**raw, "source_message_ids": [1]})
    with pytest.raises(ValidationError):
        ExtractedMemory.model_validate({**raw, "supersedes_existing": "true"})


def test_workflow_restores_frozen_members_and_merge_order() -> None:
    first, second = uuid7(), uuid7()
    members = [
        {"agent_id": str(first), "name": "甲"},
        {"agent_id": str(second), "name": "乙"},
    ]
    record = WorkflowTurnRecord(
        mode=WorkflowMode.PARALLEL.value,
        members=members,
        merge_agent_ids=[str(second), str(first)],
    )
    plan = WorkflowPlan.of(record)
    assert plan.member(first).name == "甲"
    assert plan.merge_agent_ids == (second, first)


@pytest.mark.anyio
async def test_memory_purge_confirmation_is_bound_to_user_and_workspace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "jwt_secret_key", token_hex(32))
    workspace_id, user_id = uuid7(), uuid7()
    space = MemorySpaceRecord(id=uuid7(), catalog_version=3)
    async with AsyncSession() as db:
        service = MemoryService(db)
        service.repo.get_space = AsyncMock(return_value=space)
        service.repo.purge_space = AsyncMock()
        confirmation = await service.issue_purge_confirmation(workspace_id, user_id)
        claims = {
            "confirmation_token": confirmation.confirmation_token,
            "expected_catalog_version": confirmation.expected_catalog_version,
        }
        with pytest.raises(AgentException, match="确认令牌无效"):
            await service.purge_memories(uuid7(), user_id, **claims)
        with pytest.raises(AgentException, match="确认令牌无效"):
            await service.purge_memories(workspace_id, uuid7(), **claims)
        service.repo.purge_space.assert_not_awaited()
        await service.purge_memories(workspace_id, user_id, **claims)
        service.repo.purge_space.assert_awaited_once_with(workspace_id, user_id, space)


@pytest.mark.anyio
async def test_retention_cursor_round_trip_and_restart() -> None:
    redis = AsyncMock()
    coordinator = RedisRetentionCoordinator(RedisClients(redis, redis))
    space_id = uuid7()
    await coordinator.save_cursor(space_id)
    key, value = redis.set.await_args.args
    assert value == str(space_id)
    redis.get.side_effect = [value, "invalid", None]
    assert await coordinator.load_cursor() == space_id
    assert await coordinator.load_cursor() is None
    await coordinator.save_cursor(None)
    redis.delete.assert_awaited_once_with(key)
    assert await coordinator.load_cursor() is None


@pytest.mark.anyio
async def test_task_dependencies_round_trip_and_unblock(postgres: AsyncSession) -> None:
    session = SessionRecord()
    postgres.add(session)
    await postgres.flush()
    tasks = TaskService(postgres)
    first = (await tasks.create(session.id, "准备")).task
    second = (await tasks.create(session.id, "检查")).task
    result = await tasks.create(session.id, "提交", blocked_by=[first.id, first.id])
    assert result.task.id.version == 7 and result.task.blocked_by == [first.id]
    stmt = select(func.jsonb_typeof(TaskRecord.blocked_by[0])).where(
        TaskRecord.id == result.task.id
    )
    assert await postgres.scalar(stmt) == "string"
    changed = await tasks.update(
        session.id, result.task.id, add_blocked_by=[second.id], remove_blocked_by=[first.id]
    )
    assert changed.task.blocked_by == [second.id]
    assert not (await tasks.claim_task(session.id, result.task.id, "甲")).claimed
    completed = await tasks.update(session.id, second.id, status="completed")
    data = json.loads(json.dumps(completed.snapshot.to_dict()))["data"]
    assert data["session_id"] == str(session.id)
    rows = {row["id"]: row for row in data["tasks"]}
    assert rows[str(result.task.id)]["blocked_by"] == []
    assert (await tasks.claim_task(session.id, result.task.id, "甲")).claimed


@pytest.mark.anyio
async def test_department_tree_paths_use_uuid_arrays(postgres: AsyncSession) -> None:
    tag = uuid7().hex
    workspace = WorkspaceRecord(name=tag, slug=tag, display_name="部门树测试")
    postgres.add(workspace)
    await postgres.flush()
    departments = DepartmentRepository(postgres)
    await departments.lock_tree(workspace.id)
    root = await departments.create(workspace.id, "总公司")
    branch = await departments.create(workspace.id, "分公司", parent_id=root.id)
    team = await departments.create(workspace.id, "项目组", parent_id=branch.id)
    assert await departments.list_ancestors(workspace.id, team.id) == [branch, root]
    assert await departments.list_descendants(workspace.id, root.id) == [branch, team]
