from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pytest import MonkeyPatch

from api import deps
from authorization.catalog import Permission
from authorization.endpoints import required_permission
from core.error_handlers import agent_error_handler
from core.errors import AgentException
from workspace import api as workspace_api
from workspace.schemas import (
    WorkspaceInvitationCreatedResponse,
    WorkspaceInvitationEmailResponse,
)


@pytest.mark.parametrize(("name", "expected_name"), [(None, None), ("  王小明  ", "王小明")])
def test_registration_mail_route_uses_current_workspace_and_invite_permission(
    monkeypatch: MonkeyPatch,
    name: str | None,
    expected_name: str | None,
) -> None:
    workspace_id = uuid4()
    actor_id = uuid4()
    db = object()
    now = datetime.now(UTC)
    expires_at = now + timedelta(days=14)
    invitation = WorkspaceInvitationCreatedResponse(
        id=uuid4(),
        token="test-invitation-token",
        expires_at=expires_at,
        created_at=now,
    )
    result = WorkspaceInvitationEmailResponse(
        invitation=invitation,
        registration_url="https://hyperreal.example.com/#/workspace-invite/test-invitation-token",
        email_status="failed",
    )
    send = AsyncMock(return_value=result)
    monkeypatch.setattr(workspace_api.workspace_actions, "send_registration_invitation", send)
    app = FastAPI()
    app.include_router(workspace_api.router, prefix="/workspaces")
    app.add_exception_handler(AgentException, agent_error_handler)
    app.dependency_overrides[deps.get_db] = lambda: db
    app.dependency_overrides[deps.get_current_active_user] = lambda: SimpleNamespace(id=actor_id)
    app.dependency_overrides[deps.get_current_workspace_id] = lambda: workspace_id
    payload = {"email": "invitee@example.com", "expires_at": expires_at.isoformat()}
    if name is not None:
        payload["recipient_name"] = name

    with TestClient(app) as client:
        denied = client.post(f"/workspaces/{uuid4()}/invitation-links/email", json=payload)
        invalid_payload = {**payload, "recipient_name": "名" * 129}
        invalid = client.post(
            f"/workspaces/{workspace_id}/invitation-links/email", json=invalid_payload
        )
        send.assert_not_awaited()
        response = client.post(f"/workspaces/{workspace_id}/invitation-links/email", json=payload)

    endpoint = workspace_api.send_registration_invitation
    assert required_permission(endpoint.__module__, endpoint.__name__) == Permission.MEMBER_INVITE
    assert denied.status_code == 403
    assert invalid.status_code == 422
    assert response.status_code == 201
    assert response.json()["data"] == result.model_dump(mode="json")
    send.assert_awaited_once_with(
        db,
        workspace_id,
        actor_id,
        "invitee@example.com",
        expires_at,
        recipient_name=expected_name,
        request_id=None,
    )
