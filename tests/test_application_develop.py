"""从应用正式版派生草稿时，只允许更换原有本体的发布版。"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid7

import pytest
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

import database.registry  # noqa: F401
from application.schemas import ApplicationDevelopRequest
from application.service import ApplicationService
from core.errors import AgentException
from ontology.service import OntologyService, ReleaseContract, ReleaseRef


@pytest.fixture
def branch(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    service = ApplicationService(AsyncSession())
    workspace, user, app, version = uuid7(), uuid7(), uuid7(), uuid7()
    customer, order, product = uuid7(), uuid7(), uuid7()
    original, other, replacement, unrelated = uuid7(), uuid7(), uuid7(), uuid7()
    base = SimpleNamespace(
        id=version,
        version_type="release",
        source_artifact_id=uuid7(),
        template_release_id=uuid7(),
        definition={"schema_version": 2, "ontologies": []},
    )
    owners = {original: customer, other: order, replacement: customer, unrelated: product}
    inherited = [original, other]
    refs = {
        key: ReleaseRef(owners[key], key, "v1", None, "本体")
        for key in inherited
    }

    async def contracts(
        self: OntologyService,
        workspace_id: UUID,
        release_ids: list[UUID],
        *,
        lock: bool,
    ) -> dict[UUID, ReleaseContract]:
        assert workspace_id == workspace
        assert not lock
        return {
            key: ReleaseContract(owners[key], key, "v2", {}, None, None)
            for key in release_ids if key in owners
        }

    monkeypatch.setattr(OntologyService, "release_contracts", contracts)
    monkeypatch.setattr(service.ontology, "release_details", AsyncMock(return_value=refs))
    monkeypatch.setattr(service.repo, "get_development_target", AsyncMock(return_value=object()))
    monkeypatch.setattr(service.repo, "get_version", AsyncMock(return_value=base))
    monkeypatch.setattr(service.repo, "binding_ids", AsyncMock(return_value=inherited))
    monkeypatch.setattr(service.repo, "save_version", AsyncMock())
    monkeypatch.setattr(service, "_queue", AsyncMock())
    monkeypatch.setattr(service, "_versions", AsyncMock(return_value=[object()]))
    return SimpleNamespace(
        service=service,
        args=(workspace, user, app, version),
        base=base,
        inherited=inherited,
        customer=customer,
        replacement=replacement,
        unrelated=unrelated,
    )


@pytest.mark.parametrize("change", [True, False])
def test_develop_uses_selected_releases_for_draft_and_build(
    branch: SimpleNamespace, change: bool,
) -> None:
    service = branch.service
    original, other = branch.inherited
    selected = [other, branch.replacement] if change else None
    request = ApplicationDevelopRequest(version_number="1.0.1", ontology_release_ids=selected)
    asyncio.run(service.develop(*branch.args, request))

    draft, ids = service.repo.save_version.await_args.args
    assert ids == (selected if change else [original, other])
    assert draft.base_version_id == branch.base.id
    assert draft.source_artifact_id == branch.base.source_artifact_id
    assert draft.version_number == "1.0.1"
    assert branch.inherited == [original, other]
    service._queue.assert_awaited_once_with(draft, ids)
    if not change:
        service.ontology.release_details.assert_not_awaited()


def test_develop_rejects_invalid_bindings_before_save(branch: SimpleNamespace) -> None:
    service = branch.service
    original, other = branch.inherited
    with pytest.raises(ValidationError):
        ApplicationDevelopRequest(ontology_release_ids=[])
    choices = [
        [original],
        [original, other, branch.unrelated],
        [original, branch.unrelated],
        [original, branch.replacement],
        [original, original],
        [other, uuid7()],
    ]
    for ids in choices:
        request = ApplicationDevelopRequest(ontology_release_ids=ids)
        with pytest.raises(AgentException) as exc:
            asyncio.run(service.develop(*branch.args, request))
        assert exc.value.status_code == 422
    service.repo.save_version.assert_not_awaited()
    service._queue.assert_not_awaited()


def test_develop_rejects_missing_capability(branch: SimpleNamespace) -> None:
    service = branch.service
    declaration = {
        "ontology_id": str(branch.customer),
        "objects": [{"object_type_id": str(uuid7()), "fields": ["name"]}],
    }
    branch.base.definition["ontologies"] = [declaration]
    ids = [branch.replacement, branch.inherited[1]]
    request = ApplicationDevelopRequest(ontology_release_ids=ids)
    with pytest.raises(AgentException) as exc:
        asyncio.run(service.develop(*branch.args, request))
    assert exc.value.error_code == "application_ontology_incompatible"
    service.repo.save_version.assert_not_awaited()
    service._queue.assert_not_awaited()
