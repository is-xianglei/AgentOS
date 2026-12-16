"""业务授权、权限目录和路由绑定契约。"""

from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from fastapi.dependencies.utils import get_flat_dependant
from fastapi.routing import APIRoute
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from api.deps import get_current_workspace_id
from authorization.api import scoped_workspace
from authorization.catalog import PERMISSION_CATALOG, Permission
from authorization.endpoints import ENDPOINTS, SCOPED_ENDPOINTS, required_permission
from authorization.policy import allows
from authorization.schemas import RoleCreateRequest, RoleUpdateRequest
from authorization.service import AuthorizationService
from core.errors import AgentException
from main import app
from permission.service import _require_global_admin
from workspace.schemas import WorkspaceMemberInviteRequest
from workspace.service import WorkspaceService


def test_union_and_default_deny() -> None:
    workspace_id, member_id = uuid7(), uuid7()
    grants = [(uuid7(), "agent.read"), (uuid7(), "skill.write"), (uuid7(), "unknown.read")]
    assert allows(workspace_id, member_id, Permission.AGENT_READ, grants)
    assert allows(workspace_id, member_id, Permission.SKILL_WRITE, grants)
    assert not allows(workspace_id, member_id, Permission.AGENT_WRITE, grants)
    assert not allows(workspace_id, member_id, Permission.AGENT_READ, [])
    assert not allows(workspace_id, member_id, Permission.ROLE_MANAGE, grants)


def test_permission_catalog_covers_each_code_once_and_protects_admin_grants() -> None:
    assert len(PERMISSION_CATALOG) == len(Permission)
    assert {code for code, *_ in PERMISSION_CATALOG} == set(Permission)
    for code, category, name, _ in PERMISSION_CATALOG:
        assert category.strip() and name.strip(), code
    protected = {code for code, _, _, delegable in PERMISSION_CATALOG if not delegable}
    assert protected == {Permission.ROLE_MANAGE, Permission.WORKSPACE_DELETE}


def test_permission_routes() -> None:
    registered = set()
    for module, names in SCOPED_ENDPOINTS.items():
        registered.update((module, name) for name in names)
    for module, mapping in ENDPOINTS.items():
        for names in mapping.values():
            registered.update((module, name) for name in names)
    for route in app.routes:
        if not isinstance(route, APIRoute):
            continue
        key = (route.endpoint.__module__, route.endpoint.__name__)
        deps = get_flat_dependant(route.dependant).dependencies
        if any(d.call is get_current_workspace_id for d in deps):
            required_permission(*key)
            registered.discard(key)
    assert not registered
    with pytest.raises(AgentException):
        required_permission('agent.api', 'future_endpoint')


def test_invite_cannot_set_role() -> None:
    with pytest.raises(ValidationError):
        WorkspaceMemberInviteRequest.model_validate({'email': 'demo@example.com', 'role': 'admin'})


@pytest.mark.anyio
async def test_workspace_boundary_and_revocation(monkeypatch: pytest.MonkeyPatch) -> None:
    workspace_id, other_workspace_id, user_id, member_id = uuid7(), uuid7(), uuid7(), uuid7()
    with pytest.raises(AgentException) as error:
        await scoped_workspace(workspace_id, other_workspace_id)
    assert error.value.status_code == 403
    authz = AuthorizationService(AsyncMock(spec=AsyncSession))
    membership = AsyncMock(return_value=SimpleNamespace(id=member_id))
    monkeypatch.setattr(WorkspaceService, 'require_active_membership', membership)
    grants = AsyncMock(side_effect=[[(uuid7(), "skill.write")], [], []])
    monkeypatch.setattr(authz.repo, 'grants', grants)
    await authz.require(workspace_id, user_id, Permission.SKILL_WRITE)
    grants.assert_awaited_once_with(workspace_id, member_id)
    assert not await authz.allowed(other_workspace_id, user_id, Permission.SKILL_WRITE)
    grants.assert_awaited_with(other_workspace_id, member_id)
    with pytest.raises(AgentException):
        await authz.require(workspace_id, user_id, Permission.SKILL_WRITE)


@pytest.mark.anyio
async def test_protected_roles_and_directory(monkeypatch: pytest.MonkeyPatch) -> None:
    authz = AuthorizationService(AsyncMock(spec=AsyncSession))
    monkeypatch.setattr(authz, '_lock_role_management', AsyncMock())
    workspace_id, member_id, actor_id = uuid7(), uuid7(), uuid7()
    admin = SimpleNamespace(id=uuid7(), is_system=True)
    monkeypatch.setattr(authz.repo, 'role', AsyncMock(return_value=admin))
    monkeypatch.setattr(authz.repo, 'roles', AsyncMock(return_value=[admin]))
    point = SimpleNamespace(code='role.manage', delegable=False)
    monkeypatch.setattr(authz.repo, 'permissions', AsyncMock(return_value=[point]))
    with pytest.raises(AgentException, match='系统 Admin'):
        await authz.delete_role(workspace_id, actor_id, admin.id)
    update = RoleUpdateRequest(name='其他', permission_codes=[])
    with pytest.raises(AgentException, match='系统 Admin'):
        await authz.update_role(workspace_id, actor_id, admin.id, update)
    for code in ('role.manage', 'unknown.read'):
        with pytest.raises(AgentException):
            request = RoleCreateRequest(name="自定义", permission_codes=[code])
            await authz.create_role(workspace_id, actor_id, request)
    with pytest.raises(AgentException, match='不属于'):
        await authz.replace_member_roles(workspace_id, member_id, actor_id, [uuid7()])
    monkeypatch.setattr(authz.repo, 'admin_member_ids', AsyncMock(return_value=[member_id]))
    with pytest.raises(AgentException, match='至少一位'):
        await authz.replace_member_roles(workspace_id, member_id, actor_id, [])


@pytest.mark.anyio
async def test_global_tool_rule_awaits_permission(monkeypatch: pytest.MonkeyPatch) -> None:
    check = AsyncMock()
    monkeypatch.setattr(AuthorizationService, 'require', check)
    user_id, workspace_id = uuid7(), uuid7()
    await _require_global_admin(AsyncMock(spec=AsyncSession), user_id, workspace_id)
    check.assert_awaited_once_with(workspace_id, user_id, Permission.TOOL_RULE_MANAGE)
