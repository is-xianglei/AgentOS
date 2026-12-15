"""应用开发源码读取必须服从会话冻结的草稿基线。"""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from application.service import ApplicationService
from core.errors import AgentException

pytestmark = pytest.mark.anyio


class FakeApplicationRepository:
    def __init__(self, application: SimpleNamespace) -> None:
        self.application = application
        self.template_source = SimpleNamespace(name="template-source")
        self.revisions: dict[int, SimpleNamespace] = {}
        self.sources: dict[int, SimpleNamespace] = {}

    async def get_template_source(self, application_id: int) -> SimpleNamespace:
        assert application_id == self.application.id
        return self.template_source

    async def get_revision(
        self, application_id: int, revision_id: int | None
    ) -> SimpleNamespace | None:
        assert application_id == self.application.id
        return self.revisions.get(revision_id) if revision_id is not None else None

    async def get_source(
        self, application_id: int, artifact_id: int
    ) -> SimpleNamespace | None:
        assert application_id == self.application.id
        return self.sources.get(artifact_id)


def development_service(
    monkeypatch: pytest.MonkeyPatch,
    *,
    current_revision_id: int | None,
) -> tuple[ApplicationService, FakeApplicationRepository, AsyncMock]:
    application = SimpleNamespace(id=7, draft_revision_id=current_revision_id)
    repository = FakeApplicationRepository(application)
    service = ApplicationService(object())
    service.repo = repository
    monkeypatch.setattr(
        service,
        "_require_developer",
        AsyncMock(return_value=application),
    )
    read_source = AsyncMock(side_effect=lambda _workspace_id, artifact: artifact.name.encode())
    monkeypatch.setattr("application.service.actions.read_source", read_source)
    return service, repository, read_source


async def test_template_base_reads_template_source_when_still_current(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service, repository, read_source = development_service(
        monkeypatch,
        current_revision_id=None,
    )

    result = await service.get_development_source(2, 3, 7, None)

    assert result == b"template-source"
    read_source.assert_awaited_once_with(2, repository.template_source)


async def test_template_base_conflicts_after_another_session_saves_first_draft(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service, _, read_source = development_service(
        monkeypatch,
        current_revision_id=11,
    )

    with pytest.raises(AgentException) as error:
        await service.get_development_source(2, 3, 7, None)

    assert error.value.status_code == 409
    assert error.value.error_code == "application_revision_conflict"
    assert error.value.details["current_revision_id"] == "11"
    assert read_source.await_count == 0


async def test_revision_base_reads_that_revision_when_still_current(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service, repository, read_source = development_service(
        monkeypatch,
        current_revision_id=11,
    )
    source = SimpleNamespace(name="revision-source")
    repository.revisions[11] = SimpleNamespace(source_artifact_id=19)
    repository.sources[19] = source

    result = await service.get_development_source(2, 3, 7, 11)

    assert result == b"revision-source"
    read_source.assert_awaited_once_with(2, source)


async def test_revision_base_conflicts_after_another_session_advances_draft(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service, _, read_source = development_service(
        monkeypatch,
        current_revision_id=12,
    )

    with pytest.raises(AgentException) as error:
        await service.get_development_source(2, 3, 7, 11)

    assert error.value.status_code == 409
    assert error.value.error_code == "application_revision_conflict"
    assert error.value.details["current_revision_id"] == "12"
    assert read_source.await_count == 0
