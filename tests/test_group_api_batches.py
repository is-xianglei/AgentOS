import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from api import deps
from core.config import settings
from core.error_handlers import agent_error_handler, validation_error_handler
from core.errors import AgentException
from core.responses import ErrorBody, PageResponse
from group import api as group_api
from group.models import GroupMemberRecord, GroupRecord
from group.schemas import (
    GroupJoinResponse,
    GroupMemberBatchInviteItem,
    GroupMemberBatchInviteResponse,
    GroupResponse,
)
from group.service import GroupService

type GroupClient = tuple[TestClient, UUID, UUID]


@pytest.fixture
def group_client() -> GroupClient:
    workspace_id, actor_id = uuid4(), uuid4()
    app = FastAPI()
    app.include_router(group_api.router, prefix="/api")
    app.add_exception_handler(AgentException, agent_error_handler)
    app.add_exception_handler(RequestValidationError, validation_error_handler)
    app.dependency_overrides[deps.get_db] = object
    app.dependency_overrides[deps.get_current_active_user] = lambda: SimpleNamespace(id=actor_id)
    app.dependency_overrides[deps.get_current_workspace_id] = lambda: workspace_id
    return TestClient(app), workspace_id, actor_id


def test_group_invite_accepts_one_or_many(
    group_client: GroupClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, workspace_id, actor_id = group_client
    group_id, first, second = uuid4(), uuid4(), uuid4()
    member = GroupJoinResponse(group_id=group_id, user_id=first, role="member", status="joined")
    error = ErrorBody(error_code="GROUP_MEMBER_EXISTS", message="用户已经有群组成员或申请记录")
    results = [
        GroupMemberBatchInviteItem(user_id=first, member=member),
        GroupMemberBatchInviteItem(user_id=second, error=error),
    ]
    batch = AsyncMock(return_value=GroupMemberBatchInviteResponse(results=results))
    single = AsyncMock(return_value=member)
    monkeypatch.setattr(group_api.group_scripts, "invite_members", batch)
    monkeypatch.setattr(group_api.group_scripts, "invite_member", single)
    path = f"/api/workspaces/{workspace_id}/groups/{group_id}/members/invite"

    single_response = client.post(path, json={"user_id": str(first)})
    batch_response = client.post(path, json={"user_ids": [str(first), str(second)]})
    assert client.post(path, json={"user_ids": []}).status_code == 422
    assert client.post(path, json={"user_ids": [str(first)] * 101}).status_code == 422
    ambiguous = client.post(path, json={"user_id": str(first), "user_ids": [str(second)]})
    assert ambiguous.status_code == 422

    assert single_response.status_code == 200
    assert single_response.json()["data"]["status"] == "joined"
    assert batch_response.status_code == 200
    rows = batch_response.json()["data"]["results"]
    assert rows[0]["member"]["status"] == "joined"
    assert rows[1]["error"]["error_code"] == "GROUP_MEMBER_EXISTS"
    assert single.await_args.args[1:] == (workspace_id, group_id, actor_id, first, "member")
    assert batch.await_args.args[1:] == (workspace_id, group_id, actor_id, [first, second], "member")


def test_group_list_passes_bounded_timezone_aware_filters(
    group_client: GroupClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, workspace_id, _ = group_client
    path = f"/api/workspaces/{workspace_id}/groups"
    list_groups = AsyncMock(
        return_value=PageResponse[GroupResponse](items=[], total=4, limit=2, offset=4)
    )
    monkeypatch.setattr(group_api.group_scripts, "list_groups", list_groups)
    params = {
        "created_from": "2026-12-01T00:00:00+08:00",
        "created_to": "2026-12-02T00:00:00+08:00",
        "limit": 2,
        "offset": 4,
    }

    response = client.get(path, params=params)
    assert client.get(path, params={"created_from": "2026-12-01T00:00:00"}).status_code == 422
    assert client.get(path, params={"created_from": "1764547200"}).status_code == 422
    assert client.get(path, params={"limit": 201}).status_code == 422
    assert response.status_code == 200
    assert response.json()["data"] == {"items": [], "total": 4, "limit": 2, "offset": 4}
    list_groups.assert_awaited_once()
    assert list_groups.await_args.kwargs == {
        "created_from": datetime(2026, 11, 30, 16, tzinfo=UTC),
        "created_to": datetime(2026, 12, 1, 16, tzinfo=UTC),
        "limit": 2,
        "offset": 4,
    }


def test_group_list_rejects_an_empty_time_range() -> None:
    service = GroupService(object())
    service.workspace_service.require_active_membership = AsyncMock()
    service.repo.list_visible = AsyncMock()
    date = datetime(2026, 12, 1, tzinfo=UTC)

    with pytest.raises(AgentException) as raised:
        asyncio.run(service.list_groups(uuid4(), uuid4(), created_from=date, created_to=date))

    assert raised.value.error_code == "GROUP_CREATED_RANGE_INVALID"
    service.repo.list_visible.assert_not_awaited()


def test_group_batch_forbidden_before_looking_up_targets() -> None:
    service = GroupService(object())
    service._require_group_manager = AsyncMock(
        side_effect=AgentException.message("无权管理该群组", status_code=403)
    )
    service.workspace_service.list_active_member_user_ids = AsyncMock()

    with pytest.raises(AgentException) as raised:
        asyncio.run(service.invite_members(uuid4(), uuid4(), uuid4(), [uuid4()], "member"))

    assert raised.value.status_code == 403
    service.workspace_service.list_active_member_user_ids.assert_not_awaited()


def test_group_page_and_batch_invite_on_postgresql() -> None:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    if settings.test_database_url == settings.database_url:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")

    workspace_id, actor_id, other_workspace_id = uuid4(), uuid4(), uuid4()
    joined_id, pending_id, restore_id, invalid_id = (uuid4() for _ in range(4))
    race_id, new_id = sorted([uuid4(), uuid4()])
    start = datetime(2026, 12, 1, tzinfo=UTC)
    end = start + timedelta(days=1)

    async def verify() -> None:
        engine = create_async_engine(settings.test_database_url)
        try:
            async with engine.connect() as connection, connection.begin():
                await connection.execute(
                    text(
                        "CREATE TEMP TABLE groups (id uuid PRIMARY KEY, workspace_id uuid, "
                        "name text, slug text, description text, avatar_url text, group_type text, "
                        "created_by uuid, owner_id uuid, visibility text, join_mode text, "
                        "settings jsonb, is_active boolean, created_at timestamptz DEFAULT now(), "
                        "updated_at timestamptz DEFAULT now(), is_deleted boolean, "
                        "deleted_at timestamptz)"
                    )
                )
                await connection.execute(
                    text(
                        "CREATE TEMP TABLE group_members (id uuid PRIMARY KEY, group_id uuid, "
                        "user_id uuid, role text, invited_by uuid, joined_at timestamptz, "
                        "created_at timestamptz DEFAULT now(), updated_at timestamptz DEFAULT now(), "
                        "is_deleted boolean, deleted_at timestamptz)"
                    )
                )
                await connection.execute(
                    text(
                        "CREATE UNIQUE INDEX ix_group_members_group_user ON group_members "
                        "(group_id, user_id) WHERE is_deleted = false"
                    )
                )
                await connection.execution_options(schema_translate_map={"organization": "pg_temp"})
                async with AsyncSession(bind=connection) as db:
                    first, second = sorted([uuid4(), uuid4()])
                    private_id = uuid4()
                    group_rows = [
                        (first, workspace_id, "workspace", True, False, start),
                        (second, workspace_id, "workspace", True, False, start),
                        (private_id, workspace_id, "private", True, False, start),
                        (uuid4(), workspace_id, "workspace", True, False, end),
                        (uuid4(), workspace_id, "workspace", False, False, start),
                        (uuid4(), workspace_id, "workspace", True, True, start),
                        (uuid4(), other_workspace_id, "workspace", True, False, start),
                    ]
                    for group_id, scope, visibility, active, deleted, created in group_rows:
                        db.add(
                            GroupRecord(
                                id=group_id,
                                workspace_id=scope,
                                name="并列群组",
                                slug=group_id.hex,
                                created_by=actor_id,
                                owner_id=actor_id,
                                visibility=visibility,
                                is_active=active,
                                is_deleted=deleted,
                                created_at=created,
                            )
                        )
                    existing_users = [
                        (joined_id, start, False),
                        (pending_id, None, False),
                        (restore_id, start, True),
                        (race_id, start, False),
                    ]
                    for user_id, joined_at, deleted in existing_users:
                        db.add(
                            GroupMemberRecord(
                                group_id=first,
                                user_id=user_id,
                                role="member",
                                joined_at=joined_at,
                                is_deleted=deleted,
                            )
                        )
                    await db.flush()

                    service = GroupService(db)
                    service.workspace_service.require_active_membership = AsyncMock(
                        return_value=SimpleNamespace(id=actor_id)
                    )
                    service.authz.allows_member = AsyncMock(return_value=False)
                    page, total = await service.list_groups(
                        workspace_id, actor_id, created_from=start, created_to=end, limit=1, offset=1
                    )
                    assert [row.id for row in page] == [second]
                    assert total == 2

                    service.authz.allows_member = AsyncMock(return_value=True)
                    service.workspace_service.list_active_member_user_ids = AsyncMock(
                        return_value=[pending_id, joined_id, restore_id, new_id, race_id]
                    )
                    create_or_restore = service.member_repo.create_or_restore

                    async def save_or_hit_conflict(**kwargs: object) -> GroupMemberRecord | None:
                        if kwargs["user_id"] == race_id:
                            # 模拟预查后另一请求先写入，通过真实唯一索引触发保存点回滚。
                            db.add(GroupMemberRecord(**kwargs))
                            await db.flush()
                        return await create_or_restore(**kwargs)

                    service.member_repo.create_or_restore = save_or_hit_conflict
                    input_ids = [
                        pending_id, invalid_id, joined_id, restore_id, new_id, race_id, new_id
                    ]
                    invited = await service.invite_members(
                        workspace_id, first, actor_id, input_ids, "admin"
                    )
                    assert [row.user_id for row in invited.results] == input_ids[:-1]
                    by_id = {row.user_id: row for row in invited.results}
                    assert by_id[joined_id].error.error_code == "GROUP_MEMBER_EXISTS"
                    assert by_id[pending_id].error.error_code == "GROUP_MEMBER_EXISTS"
                    assert by_id[race_id].error.error_code == "GROUP_MEMBER_EXISTS"
                    assert by_id[invalid_id].error.error_code == "WORKSPACE_MEMBER_TARGET_INVALID"
                    assert by_id[restore_id].member.role == by_id[new_id].member.role == "admin"
                    assert (await service.member_repo.get(first, pending_id)).joined_at is None
                    assert (await service.member_repo.get(first, joined_id)).role == "member"
                    assert (await service.member_repo.get(first, new_id)).role == "admin"
        finally:
            await engine.dispose()

    asyncio.run(verify())
