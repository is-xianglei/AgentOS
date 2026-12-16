"""验证用户列表筛选、分页和工作区访问边界。"""

import logging
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime
from secrets import token_hex
from uuid import UUID, uuid4

import pytest
from httpx import ASGITransport, AsyncClient, Response
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from auth.actions import issue_tokens
from auth.schemas import UserInfo
from authorization.service import AuthorizationService
from core.config import settings
from database.engine import get_db
from department.models import DepartmentRecord
from group.models import GroupMemberRecord, GroupRecord
from main import app
from user.models import UserRecord
from workspace.models import WorkspaceMemberRecord, WorkspaceRecord

pytestmark = pytest.mark.anyio
USERS_PATH = "/api/users"


@dataclass(frozen=True)
class UserListContext:
    workspace_id: UUID
    other_workspace_id: UUID
    owner: UserRecord
    admin: UserRecord
    member: UserRecord


@pytest.fixture
async def user_client(
    postgres: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[AsyncClient]:
    async def get_test_db() -> AsyncSession:
        return postgres

    monkeypatch.setattr(settings, "jwt_secret_key", token_hex(32))
    monkeypatch.setitem(app.dependency_overrides, get_db, get_test_db)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://testserver") as client:
        yield client


@pytest.fixture
async def directory(postgres: AsyncSession) -> UserListContext:
    tag = uuid4().hex
    workspace = WorkspaceRecord(name=tag, slug=tag, display_name="用户查询测试")
    other_tag = f"{tag}-other"
    other_workspace = WorkspaceRecord(name=other_tag, slug=other_tag, display_name="其他工作区")
    postgres.add_all([workspace, other_workspace])
    owner, admin, member = await add_users(postgres, tag, ["owner", "admin", "member"])
    joined_at = datetime.now(UTC)
    memberships = [
        WorkspaceMemberRecord(
            workspace_id=workspace.id, user_id=user.id, joined_at=joined_at
        )
        for user in (owner, admin, member)
    ]
    postgres.add_all(memberships)
    await postgres.flush()
    authz = AuthorizationService(postgres)
    await authz.initialize_admin(workspace.id, memberships[0].id, owner.id)
    roles = await authz.list_roles(workspace.id, owner.id)
    await authz.replace_member_roles(workspace.id, memberships[1].id, owner.id, [roles[0].id])
    return UserListContext(workspace.id, other_workspace.id, owner, admin, member)


async def add_users(db: AsyncSession, tag: str, names: list[str]) -> list[UserRecord]:
    users = [
        UserRecord(username=f"{tag}-{name}", email=f"{uuid4().hex}@example.test", password="fixture")
        for name in names
    ]
    db.add_all(users)
    await db.flush()
    return users


def auth_headers(user: UserRecord, workspace_id: UUID) -> dict[str, str]:
    tokens = issue_tokens(UserInfo.model_validate(user), workspace_id)
    return {"Authorization": f"Bearer {tokens.access_token}"}


def response_user_ids(response: Response) -> list[UUID]:
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["error"] is None
    return [UUID(user["id"]) for user in body["data"]]


async def test_username_substring_and_exact_phone(
    user_client: AsyncClient, postgres: AsyncSession, directory: UserListContext
) -> None:
    tag = uuid4().hex
    alice, similar, deleted = await add_users(postgres, tag, ["A%lice", "Axlice", "alice-old"])
    phone = f"0{uuid4().int % 10**20:020d}"
    alice.phone = deleted.phone = phone
    similar.phone = f"{phone}0"
    deleted.is_deleted = True
    await postgres.flush()
    headers = auth_headers(directory.admin, directory.workspace_id)
    outside = await user_client.get(USERS_PATH, params={"phone": phone}, headers=headers)
    assert response_user_ids(outside) == []
    assert (await user_client.get(f"{USERS_PATH}/{alice.id}", headers=headers)).status_code == 404
    directory.admin.is_platform_admin = True
    await postgres.flush()
    # 请求复用测试会话，鉴权读取同一用户前需加载数据库更新的审计时间。
    await postgres.refresh(directory.admin, attribute_names=["updated_at"])

    search = await user_client.get(
        USERS_PATH, params={"username": f"{tag[12:].upper()}-a"}, headers=headers
    )
    assert response_user_ids(search) == [similar.id, alice.id]
    literal = await user_client.get(USERS_PATH, params={"username": f"{tag}-A%"}, headers=headers)
    assert response_user_ids(literal) == [alice.id]
    exact = await user_client.get(USERS_PATH, params={"phone": phone}, headers=headers)
    assert response_user_ids(exact) == [alice.id]
    partial = await user_client.get(USERS_PATH, params={"phone": phone[1:]}, headers=headers)
    assert response_user_ids(partial) == []


async def test_department_and_group_filters_intersect_before_pagination(
    user_client: AsyncClient, postgres: AsyncSession, directory: UserListContext
) -> None:
    tag = uuid4().hex
    first, second, dept_only, group_only, invited, removed = await add_users(
        postgres, tag, ["first", "second", "dept-only", "group-only", "invited", "removed"]
    )
    phone = f"0{uuid4().int % 10**20:020d}"
    first.phone = second.phone = dept_only.phone = phone
    department = DepartmentRecord(workspace_id=directory.workspace_id, name="直属部门")
    other_department = DepartmentRecord(workspace_id=directory.other_workspace_id, name="其他部门")
    group = GroupRecord(
        workspace_id=directory.workspace_id,
        name="协作组",
        slug=tag,
        owner_id=first.id,
        created_by=first.id,
    )
    other_group = GroupRecord(
        workspace_id=directory.other_workspace_id,
        name="其他工作区群组",
        slug=tag,
        owner_id=first.id,
        created_by=first.id,
    )
    postgres.add_all([department, other_department, group, other_group])
    await postgres.flush()
    child = DepartmentRecord(
        workspace_id=directory.workspace_id, name="下级部门", parent_id=department.id
    )
    postgres.add(child)
    await postgres.flush()

    joined_at = datetime.now(UTC)
    for user in (first, second, dept_only, group_only, invited, removed):
        postgres.add(
            WorkspaceMemberRecord(
                workspace_id=directory.workspace_id,
                user_id=user.id,
                department_id=child.id if user is group_only else department.id,
                joined_at=None if user is invited else joined_at,
                is_deleted=user is removed,
            )
        )
        postgres.add(
            GroupMemberRecord(
                group_id=group.id,
                user_id=user.id,
                role="owner" if user is first else "member",
                joined_at=None if user is dept_only else joined_at,
            )
        )
    # 即便存在历史残留的跨工作区关联，其他工作区的部门和群组也不会被命中。
    await postgres.execute(
        update(WorkspaceMemberRecord)
        .where(
            WorkspaceMemberRecord.workspace_id == directory.workspace_id,
            WorkspaceMemberRecord.user_id == directory.member.id,
        )
        .values(department_id=other_department.id)
    )
    postgres.add(
        GroupMemberRecord(
            group_id=group.id, user_id=directory.member.id, joined_at=joined_at, is_deleted=True
        )
    )
    postgres.add(GroupMemberRecord(group_id=other_group.id, user_id=first.id, joined_at=joined_at))
    await postgres.flush()
    headers = auth_headers(directory.admin, directory.workspace_id)

    dept = await user_client.get(
        USERS_PATH, params={"department_id": str(department.id)}, headers=headers
    )
    assert response_user_ids(dept) == [dept_only.id, second.id, first.id]
    members = await user_client.get(USERS_PATH, params={"group_id": str(group.id)}, headers=headers)
    assert response_user_ids(members) == [group_only.id, second.id, first.id]
    filters = {
        "department_id": str(department.id),
        "group_id": str(group.id),
        "username": tag.upper(),
        "phone": phone,
        "limit": 1,
        "offset": 1,
    }
    page = await user_client.get(USERS_PATH, params=filters, headers=headers)
    assert response_user_ids(page) == [first.id]

    for outside_workspace in ({"department_id": str(other_department.id)}, {"group_id": str(other_group.id)}):
        miss = await user_client.get(USERS_PATH, params=outside_workspace, headers=headers)
        assert response_user_ids(miss) == []

    group.visibility = "private"
    await postgres.flush()
    filters = {"group_id": str(group.id)}
    visible = await user_client.get(USERS_PATH, params=filters, headers=headers)
    assert response_user_ids(visible) == [group_only.id, second.id, first.id]
    owner_headers = auth_headers(directory.owner, directory.workspace_id)
    visible = await user_client.get(USERS_PATH, params=filters, headers=owner_headers)
    assert response_user_ids(visible) == [group_only.id, second.id, first.id]
    postgres.add(GroupMemberRecord(group_id=group.id, user_id=directory.admin.id, joined_at=joined_at))
    await postgres.flush()
    visible = await user_client.get(USERS_PATH, params=filters, headers=headers)
    assert response_user_ids(visible) == [group_only.id, second.id, first.id, directory.admin.id]
    group.is_deleted = True
    await postgres.flush()
    deleted = await user_client.get(USERS_PATH, params=filters, headers=headers)
    assert response_user_ids(deleted) == []


async def test_user_list_requires_admin_and_valid_filters(
    user_client: AsyncClient, directory: UserListContext
) -> None:
    assert (await user_client.get(USERS_PATH)).status_code == 401
    member_headers = auth_headers(directory.member, directory.workspace_id)
    assert (await user_client.get(USERS_PATH, headers=member_headers)).status_code == 403
    headers = auth_headers(directory.admin, directory.workspace_id)
    for params in ({"department_id": 0}, {"group_id": "bad"}, {"phone": ""}, {"limit": 0}):
        invalid = await user_client.get(USERS_PATH, params=params, headers=headers)
        assert invalid.status_code == 422
    assert (await user_client.get(USERS_PATH, headers=headers)).status_code == 200


def test_user_list_access_log_omits_phone() -> None:
    logger = logging.getLogger("uvicorn.access")
    args = ("127.0.0.1:1234", "GET", f"{USERS_PATH}?phone=2025550123", "1.1", 200)
    record = logger.makeRecord(
        logger.name, logging.INFO, __file__, 0, '%s - "%s %s HTTP/%s" %d', args, None
    )

    assert logger.filter(record)
    assert record.args == ("127.0.0.1:1234", "GET", USERS_PATH, "1.1", 200)
