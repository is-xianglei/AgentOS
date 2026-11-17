"""TeamDefinitionService 保存期校验、名单准入与请求 Schema 的单元测试。

用替身替换 Repository 与协作 Service，只验证本域业务规则；部分唯一索引、CHECK 约束与软删除
留给 tests/test_team_definition_pg.py 的真实 PostgreSQL 集成测试。
"""

from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import ValidationError

from core.errors import AgentException
from team_definition import service as service_module
from team_definition.schemas import (
    TeamDefinitionCreateRequest,
    TeamDefinitionMemberItem,
    TeamDefinitionUpdateRequest,
)
from team_definition.service import TeamDefinitionMemberInput, TeamDefinitionService
from tests.fixtures.run_sync_session import RunSyncSession

pytestmark = pytest.mark.anyio


class _FakeWorkspaceService:
    def __init__(self, db) -> None:
        pass

    def require_workspace_role(self, workspace_id, user_id, roles) -> None:
        return None

    def require_active_membership(self, workspace_id, user_id) -> None:
        return None


@pytest.fixture(autouse=True)
def _fake_workspace(monkeypatch: pytest.MonkeyPatch) -> None:
    """工作区成员与角色校验放行：被测 Service 经过渡写法 run_sync 调用 WorkspaceService。"""
    monkeypatch.setattr(service_module, "WorkspaceService", _FakeWorkspaceService)


class _FakeAgentDefinitionService:
    """existing_ids 之外的 Agent 视为不在本工作区；disabled_ids 里的 Agent 已停用。"""

    def __init__(self, existing_ids: set[int], disabled_ids: frozenset[int] = frozenset()):
        self.existing_ids = existing_ids
        self.disabled_ids = disabled_ids
        self.bindable_calls: list[list[int]] = []
        self.runnable_calls: list[int] = []

    async def require_bindable_agent_ids(self, workspace_id, agent_ids):
        self.bindable_calls.append(list(agent_ids))
        missing = [agent_id for agent_id in agent_ids if agent_id not in self.existing_ids]
        if missing:
            raise AgentException.message(
                "绑定的Agent不存在", {"agent_ids": missing}, status_code=404
            )
        return list(dict.fromkeys(agent_ids))

    async def require_runnable(self, agent_id, workspace_id):
        self.runnable_calls.append(agent_id)
        if agent_id not in self.existing_ids:
            raise AgentException.message("Agent不存在", status_code=404)
        if agent_id in self.disabled_ids:
            raise AgentException.message("Agent已停用", status_code=409)
        return SimpleNamespace(id=agent_id)


class _FakeRepo:
    def __init__(self, record: Any = None, *, taken_name: str | None = None):
        self.record = record
        self.taken_name = taken_name
        self.created: list[dict[str, Any]] = []
        self.replaced: list[tuple[int, list[Any]]] = []
        self.updated = 0

    async def get_by_name(self, workspace_id, name, *, exclude_definition_id=None):
        if name == self.taken_name:
            return SimpleNamespace(id=99, name=name)
        return None

    async def create(self, **fields):
        self.created.append(fields)
        self.record = SimpleNamespace(id=7, members=[], **fields)
        return self.record

    async def replace_members(self, definition_id, members):
        self.replaced.append((definition_id, list(members)))

    async def get(self, workspace_id, definition_id):
        return self.record

    async def get_for_update(self, workspace_id, definition_id):
        return self.record

    async def update(self, record):
        self.updated += 1
        return record


def _service(repo: _FakeRepo, agents: _FakeAgentDefinitionService) -> TeamDefinitionService:
    service = TeamDefinitionService.__new__(TeamDefinitionService)
    service.db = RunSyncSession()
    service.repo = repo
    service.agent_definition_service = agents
    return service


def _member(agent_id: int, name: str, sort_order: int = 0) -> TeamDefinitionMemberInput:
    return TeamDefinitionMemberInput(
        agent_id=agent_id, name=name, role=f"{name}的角色", sort_order=sort_order
    )


async def _create(service: TeamDefinitionService, members: list[TeamDefinitionMemberInput]):
    return await service.create_definition(
        workspace_id=1,
        actor_user_id=1,
        name="周报小组",
        description=None,
        is_enabled=True,
        members=members,
    )


# ---------- 保存期校验 ----------


async def test_create_rejects_taken_name_with_409() -> None:
    agents = _FakeAgentDefinitionService({1})
    service = _service(_FakeRepo(taken_name="周报小组"), agents)

    with pytest.raises(AgentException) as exc_info:
        await _create(service, [_member(1, "writer")])

    assert (exc_info.value.message, exc_info.value.status_code) == ("Team名称已存在", 409)
    assert agents.bindable_calls == []


async def test_create_allows_same_agent_under_different_member_names() -> None:
    repo = _FakeRepo()
    agents = _FakeAgentDefinitionService({1, 2})
    service = _service(repo, agents)

    record = await _create(
        service, [_member(1, "writer", 1), _member(1, "reviewer", 0), _member(2, "editor")]
    )

    assert record.id == 7
    assert agents.bindable_calls == [[1, 1, 2]]
    ((definition_id, rows),) = repo.replaced
    assert definition_id == 7
    assert [(row.agent_id, row.name, row.sort_order) for row in rows] == [
        (1, "writer", 1),
        (1, "reviewer", 0),
        (2, "editor", 0),
    ]


@pytest.mark.parametrize(
    ("members", "message"),
    [
        ([], "Team至少需要1个成员"),
        ([TeamDefinitionMemberInput(1, "lead", "主持")], "成员名不能是 lead 或 *"),
        ([TeamDefinitionMemberInput(1, "*", "广播")], "成员名不能是 lead 或 *"),
        ([_member(1, "writer"), _member(2, "writer")], "成员名在Team内必须唯一"),
    ],
    ids=["empty", "lead", "star", "duplicated"],
)
async def test_create_rejects_invalid_members_with_422(
    members: list[TeamDefinitionMemberInput], message: str
) -> None:
    agents = _FakeAgentDefinitionService({1, 2})
    repo = _FakeRepo()
    service = _service(repo, agents)

    with pytest.raises(AgentException) as exc_info:
        await _create(service, members)

    assert (exc_info.value.message, exc_info.value.status_code) == (message, 422)
    assert agents.bindable_calls == [] and repo.created == []


async def test_create_rejects_agent_outside_workspace_with_404() -> None:
    repo = _FakeRepo()
    service = _service(repo, _FakeAgentDefinitionService({1}))

    with pytest.raises(AgentException) as exc_info:
        await _create(service, [_member(1, "writer"), _member(9, "reviewer")])

    assert exc_info.value.status_code == 404
    assert exc_info.value.details == {"agent_ids": [9]}
    assert repo.created == []


async def test_update_checks_members_before_touching_fields() -> None:
    record = SimpleNamespace(id=7, name="周报小组", is_enabled=True, members=[])
    repo = _FakeRepo(record)
    service = _service(repo, _FakeAgentDefinitionService({1}))

    with pytest.raises(AgentException):
        await service.update_definition(
            1, 7, 1, {"is_enabled": False}, members=[_member(1, "a"), _member(1, "a")]
        )

    assert record.is_enabled is True
    assert repo.updated == 0 and repo.replaced == []


# ---------- 新建会话时取名单 ----------


def _definition(*, is_enabled: bool = True) -> SimpleNamespace:
    """成员按 id 声明，sort_order 故意打乱，同一 Agent 出现两次。"""
    members = [
        SimpleNamespace(id=11, agent_id=1, name="writer", role="写手", sort_order=1),
        SimpleNamespace(id=12, agent_id=1, name="reviewer", role="审稿", sort_order=0),
        SimpleNamespace(id=13, agent_id=2, name="editor", role="编辑", sort_order=1),
    ]
    return SimpleNamespace(id=7, name="周报小组", is_enabled=is_enabled, members=members)


async def test_require_launch_roster_orders_members_and_checks_each_agent() -> None:
    agents = _FakeAgentDefinitionService({1, 2})
    service = _service(_FakeRepo(_definition()), agents)

    roster = await service.require_launch_roster(7, 1)

    assert (roster.definition_id, roster.name) == (7, "周报小组")
    assert [(m.name, m.role, m.agent_id) for m in roster.members] == [
        ("reviewer", "审稿", 1),
        ("writer", "写手", 1),
        ("editor", "编辑", 2),
    ]
    assert agents.runnable_calls == [1, 1, 2]


@pytest.mark.parametrize(
    ("record", "message", "status"),
    [(None, "Team不存在", 404), (_definition(is_enabled=False), "Team已停用", 409)],
    ids=["missing", "disabled"],
)
async def test_require_launch_roster_rejects_missing_or_disabled(
    record: Any, message: str, status: int
) -> None:
    agents = _FakeAgentDefinitionService({1, 2})
    service = _service(_FakeRepo(record), agents)

    with pytest.raises(AgentException) as exc_info:
        await service.require_launch_roster(7, 1)

    assert (exc_info.value.message, exc_info.value.status_code) == (message, status)
    assert agents.runnable_calls == []


@pytest.mark.parametrize(
    ("agents", "message", "status"),
    [
        (_FakeAgentDefinitionService({1}), "Team成员「editor」不可用：Agent不存在", 404),
        (
            _FakeAgentDefinitionService({1, 2}, frozenset({2})),
            "Team成员「editor」不可用：Agent已停用",
            409,
        ),
    ],
    ids=["agent_deleted", "agent_disabled"],
)
async def test_require_launch_roster_reports_member_name_when_agent_unavailable(
    agents: _FakeAgentDefinitionService, message: str, status: int
) -> None:
    service = _service(_FakeRepo(_definition()), agents)

    with pytest.raises(AgentException) as exc_info:
        await service.require_launch_roster(7, 1)

    assert (exc_info.value.message, exc_info.value.status_code) == (message, status)
    assert exc_info.value.details == {"member": "editor", "agent_id": 2}


# ---------- 请求 Schema ----------


def _item(**overrides: Any) -> dict[str, Any]:
    return {"agent_id": 1, "name": "writer", "role": "写手", **overrides}


def test_member_item_strips_and_rejects_reserved_names() -> None:
    item = TeamDefinitionMemberItem.model_validate(_item(name="  writer ", role=" 写手 "))
    assert (item.name, item.role, item.sort_order) == ("writer", "写手", 0)

    for bad in (
        _item(name="lead"),
        _item(name=" * "),
        _item(name="   "),
        _item(role="  "),
        _item(agent_id=0),
        _item(sort_order=-1),
        _item(extra=1),
    ):
        with pytest.raises(ValidationError):
            TeamDefinitionMemberItem.model_validate(bad)


def test_create_request_rejects_duplicated_names_but_allows_same_agent() -> None:
    ok = TeamDefinitionCreateRequest.model_validate(
        {"name": " 周报小组 ", "members": [_item(), _item(name="reviewer")]}
    )
    assert ok.name == "周报小组" and ok.is_enabled is True
    assert [member.agent_id for member in ok.members] == [1, 1]

    for bad in (
        {"name": "周报小组", "members": [_item(), _item(agent_id=2)]},
        {"name": "周报小组", "members": []},
        {"name": "  ", "members": [_item()]},
    ):
        with pytest.raises(ValidationError):
            TeamDefinitionCreateRequest.model_validate(bad)


def test_update_request_follows_patch_rules() -> None:
    assert TeamDefinitionUpdateRequest.model_validate({"description": None}).description is None
    replaced = TeamDefinitionUpdateRequest.model_validate({"members": [_item()]})
    assert replaced.model_fields_set == {"members"}

    for bad in (
        {},
        {"name": None},
        {"is_enabled": None},
        {"members": None},
        {"members": []},
        {"members": [_item(), _item(agent_id=2)]},
    ):
        with pytest.raises(ValidationError):
            TeamDefinitionUpdateRequest.model_validate(bad)


def test_routes_are_registered_under_team_definitions() -> None:
    from main import app

    routes = {
        (route.path, method)
        for route in app.routes
        if getattr(route, "path", "").startswith("/api/team-definitions")
        for method in getattr(route, "methods", ())
    }
    assert routes == {
        ("/api/team-definitions", "POST"),
        ("/api/team-definitions", "GET"),
        ("/api/team-definitions/{definition_id}", "GET"),
        ("/api/team-definitions/{definition_id}", "PATCH"),
        ("/api/team-definitions/{definition_id}", "DELETE"),
    }
