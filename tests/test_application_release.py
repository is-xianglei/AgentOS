import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, call
from uuid import uuid4

import pytest

import database.registry  # noqa: F401
from application.models import ApplicationRecord, ApplicationReleaseEventRecord
from application.schemas import (
    ApplicationPublishRequest,
    ApplicationReleaseEventResponse,
    ApplicationRollbackRequest,
)
from application.service import ApplicationService
from core.errors import AgentException
from session.service import SessionService


@pytest.mark.parametrize("operation", ["publish", "replay", "rollback", "invalid_build"])
def test_release_only_cleans_development_sessions_when_publishing(
    monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    db = AsyncMock()
    service = ApplicationService(db)
    workspace_id, user_id, application_id, version_id, current_id, build_id = (
        uuid4() for _ in range(6)
    )
    application = SimpleNamespace(
        id=application_id, current_version_id=current_id, visibility="private"
    )
    version = SimpleNamespace(
        id=version_id, version_type="draft", edit_sequence=1, build_id=None
    )
    runtime = SimpleNamespace(status="ready", latest_build_id=build_id, active_build_id=build_id)
    release_steps = AsyncMock()
    monkeypatch.setattr(service, "_require_developer", AsyncMock(return_value=application))
    monkeypatch.setattr(service, "_require_version", AsyncMock(return_value=version))
    monkeypatch.setattr(service.repo, "get_runtime", AsyncMock(return_value=runtime))
    monkeypatch.setattr(service.repo, "get_workspace", AsyncMock(return_value=None))
    monkeypatch.setattr(service.repo, "number_in_use", AsyncMock(return_value=False))
    monkeypatch.setattr(service.repo, "event_by_request", AsyncMock(return_value=None))
    monkeypatch.setattr(service, "_verify_release", release_steps.verify)
    monkeypatch.setattr(
        SessionService, "delete_application_development_sessions", release_steps.delete
    )

    async def switch_release(
        _application: ApplicationRecord, event: ApplicationReleaseEventRecord
    ) -> None:
        event.id = uuid4()
        event.created_at = datetime.now(UTC)

    release_steps.switch.side_effect = switch_release
    monkeypatch.setattr(service.repo, "switch_release", release_steps.switch)
    if operation == "rollback":
        version.version_type = "release"
        version.build_id = build_id
        payload: ApplicationPublishRequest | ApplicationRollbackRequest
        payload = ApplicationRollbackRequest(
            expected_current_version_id=current_id,
            reason="回到稳定版本",
            client_request_id=uuid4(),
        )
    else:
        payload = ApplicationPublishRequest(
            application_version_id=version_id,
            expected_edit_sequence=1,
            build_id=build_id,
            version_number="1.2.3",
            visibility="workspace",
            expected_current_version_id=current_id,
            client_request_id=uuid4(),
        )

    async def release_once() -> ApplicationReleaseEventResponse:
        return await service.release(workspace_id, user_id, application_id, version_id, payload)

    if operation == "invalid_build":
        release_steps.verify.side_effect = AgentException.message("当前构建与应用版本不匹配")
        with pytest.raises(AgentException, match="当前构建与应用版本不匹配"):
            asyncio.run(release_once())
        assert version.version_type == "draft"
        assert release_steps.mock_calls == [call.verify(workspace_id, user_id, version, build_id)]
        return

    result = asyncio.run(release_once())
    assert result.event_type == ("rollback" if operation == "rollback" else "publish")
    assert version.version_type == "release"
    if operation == "rollback":
        release_steps.delete.assert_not_awaited()
    else:
        assert runtime.is_deleted is True
        release_steps.delete.assert_awaited_once_with(workspace_id, version_id)
        assert [entry[0] for entry in release_steps.mock_calls] == ["verify", "delete", "switch"]
    db.commit.assert_not_awaited()

    if operation == "replay":
        service.repo.event_by_request.return_value = result
        release_steps.reset_mock()
        assert asyncio.run(release_once()) == result
        assert release_steps.mock_calls == []


def test_development_context_checks_version_after_taking_publish_locks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = ApplicationService(AsyncMock())
    workspace_id, user_id, application_id, version_id = (uuid4() for _ in range(4))
    locks = AsyncMock()
    locks.application.return_value = SimpleNamespace(id=application_id)
    draft = SimpleNamespace(application_id=application_id, version_type="draft")
    released = SimpleNamespace(application_id=application_id, version_type="release")
    locks.version.side_effect = [draft, released]
    monkeypatch.setattr(service, "_require_developer", locks.application)
    monkeypatch.setattr(service, "_require_version", locks.version)

    with pytest.raises(AgentException, match="正式版本已冻结"):
        asyncio.run(
            service.get_development_context(workspace_id, user_id, None, version_id, lock=True)
        )

    assert locks.mock_calls == [
        call.version(None, version_id),
        call.application(workspace_id, user_id, application_id, lock=True),
        call.version(application_id, version_id, lock=True),
    ]
