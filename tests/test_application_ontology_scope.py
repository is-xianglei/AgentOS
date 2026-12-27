"""本体发布版查询按真实回合、工具审核及会话授权选择查询范围。"""

import json
from dataclasses import replace
from typing import Any
from unittest.mock import AsyncMock, call
from uuid import uuid4

import pytest

from application.service import ApplicationService
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from harness.domain.execution import ExecutionKind
from ontology.schemas import OntologyPage
from ontology.service import OntologyService, ReleaseContract, ReleaseRef
from session.models import APPLICATION_DEVELOPMENT_KIND
from session.service import SessionService
from tests.test_application_plan_mode import _RELEASE, _draft, _execution, _invoke
from tests.test_execution_context_tools import _Turn


@pytest.mark.parametrize("target", [None, "agent"])
@pytest.mark.parametrize("args", [{}, {"page": 1}, {"page": 2}, {"name": "  "}])
def test_development_defaults_to_pinned_releases_after_normalization(
    monkeypatch: pytest.MonkeyPatch, target: ExecutionKind | None, args: dict[str, Any],
) -> None:
    turn = _Turn(monkeypatch)
    execution = _execution(turn, turn.configure(APPLICATION_DEVELOPMENT_KIND, target))
    execution.executor.active_plan.return_value = None
    draft = _draft(monkeypatch, execution)
    orders = ReleaseRef(uuid4(), draft.ontology_release_ids[0], "2", None, "订单")
    products = ReleaseRef(uuid4(), uuid4(), "1", None, "商品")
    ids = (orders.release_id, products.release_id)
    load = AsyncMock(return_value=replace(draft, ontology_release_ids=ids))
    details = AsyncMock(return_value={products.release_id: products, orders.release_id: orders})
    search = AsyncMock()
    check = AsyncMock()
    monkeypatch.setattr(ApplicationService, "get_development_context", load)
    monkeypatch.setattr(OntologyService, "release_details", details)
    monkeypatch.setattr(OntologyService, "list_page", search)
    monkeypatch.setattr(AuthorizationService, "require", check)

    output = _invoke(execution, _RELEASE, args)
    assert not output.is_error
    assert json.loads(output.text) == {
        "scope": "application",
        "application_id": str(draft.application_id),
        "application_version_id": str(draft.application_version_id),
        "ontology_bindings": [
            {
                "ontology_id": str(item.ontology_id),
                "ontology_name": item.ontology_name,
                "ontology_release_id": str(item.release_id),
                "version_number": item.version_number,
            }
            for item in (orders, products)
        ],
    }
    owner = execution.run.workspace_id, execution.run.user_id
    load.assert_awaited_once_with(*owner, None, draft.application_version_id, lock=False)
    assert check.await_args_list == [
        call(*owner, Permission.APPLICATION_WRITE), call(*owner, Permission.ONTOLOGY_READ),
    ]
    details.assert_awaited_once_with(
        execution.run.workspace_id, release_ids=list(ids), include_deleted=True
    )
    search.assert_not_awaited()


def test_empty_or_missing_bindings_never_expand_to_workspace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    turn = _Turn(monkeypatch)
    execution = _execution(turn, turn.configure(APPLICATION_DEVELOPMENT_KIND))
    execution.executor.active_plan.return_value = None
    draft = _draft(monkeypatch, execution)
    load = AsyncMock(return_value=replace(draft, ontology_release_ids=()))
    search = AsyncMock()
    details = AsyncMock(return_value={})
    monkeypatch.setattr(ApplicationService, "get_development_context", load)
    monkeypatch.setattr(OntologyService, "list_page", search)
    monkeypatch.setattr(OntologyService, "release_details", details)

    empty = _invoke(execution, _RELEASE)
    assert not empty.is_error and json.loads(empty.text)["ontology_bindings"] == []
    details.assert_not_awaited()
    load.return_value = draft
    missing = _invoke(execution, _RELEASE)
    assert missing.is_error and "绑定的本体发布版缺失" in missing.text
    search.assert_not_awaited()


@pytest.mark.parametrize(
    ("kind", "args", "name", "page"),
    [
        (None, {}, None, 1),
        (APPLICATION_DEVELOPMENT_KIND, {"scope": "workspace"}, None, 1),
        (APPLICATION_DEVELOPMENT_KIND, {"scope": "workspace", "page": 2}, None, 2),
        (APPLICATION_DEVELOPMENT_KIND, {"name": "客户"}, "客户", 1),
    ],
)
def test_workspace_listing_requires_explicit_search_in_development(
    monkeypatch: pytest.MonkeyPatch, kind: str | None, args: dict[str, Any],
    name: str | None, page: int,
) -> None:
    turn = _Turn(monkeypatch)
    execution = _execution(turn, turn.configure(kind, None))
    execution.executor.active_plan.return_value = None
    spec = execution.configuration.tools.get(_RELEASE).to_spec()
    assert ("scope" in spec.input_schema["properties"]) == (kind is not None)
    assert ("当前应用草稿绑定" in spec.description) == (kind is not None)
    context = AsyncMock()
    access = AsyncMock()
    results = OntologyPage(items=[], total=0, page=page, page_size=50)
    search = AsyncMock(return_value=results)
    monkeypatch.setattr(SessionService, "require_turn_context", context)
    monkeypatch.setattr(SessionService, "require_write_access", access)
    monkeypatch.setattr(AuthorizationService, "require", AsyncMock())
    monkeypatch.setattr(OntologyService, "list_page", search)

    output = _invoke(execution, _RELEASE, args)
    assert not output.is_error and json.loads(output.text) == results.model_dump()
    run = execution.run
    search.assert_awaited_once_with(
        run.workspace_id, name=name, domain=None, page=page, page_size=50,
    )
    if kind is None:
        access.assert_awaited_once_with(run.session_id, run.user_id, run.workspace_id)
        context.assert_not_awaited()
    else:
        context.assert_awaited_once_with(
            run.session_id, run.turn_id, run.user_id, run.workspace_id, kind, lock=False,
        )


def test_development_can_inspect_a_candidate_before_changing_a_binding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    turn = _Turn(monkeypatch)
    execution = _execution(turn, turn.configure(APPLICATION_DEVELOPMENT_KIND))
    execution.executor.active_plan.return_value = None
    _draft(monkeypatch, execution)
    other = ReleaseRef(uuid4(), uuid4(), "2", None, "客户")
    contract = ReleaseContract(other.ontology_id, other.release_id, "2", {}, uuid4(), {})
    details = AsyncMock(return_value={other.release_id: other})
    contracts = AsyncMock(return_value={other.release_id: contract})
    monkeypatch.setattr(OntologyService, "release_details", details)
    monkeypatch.setattr(OntologyService, "release_contracts", contracts)

    releases = _invoke(execution, _RELEASE, {"ontology_id": str(other.ontology_id)})
    assert json.loads(releases.text) == [
        {"ontology_release_id": str(other.release_id), "version_number": "2"},
    ]
    args = {"ontology_release_id": str(other.release_id)}
    receipt = _invoke(execution, _RELEASE, args)
    assert not receipt.is_error
    assert json.loads(receipt.text)["ontology_id"] == str(other.ontology_id)
    assert _invoke(execution, _RELEASE, {**args, "ontology_id": str(uuid4())}).is_error
    assert _invoke(execution, _RELEASE, {"application_id": str(uuid4())}).is_error
    details.assert_awaited_once_with(execution.run.workspace_id, ontology_id=other.ontology_id)


@pytest.mark.parametrize("args", [{}, {"name": "客户"}, {"scope": "workspace"}])
@pytest.mark.parametrize("failure", ["stale", "application", "ontology"])
def test_development_denies_expired_session_or_revoked_permissions_before_lookup(
    monkeypatch: pytest.MonkeyPatch, args: dict[str, Any], failure: str,
) -> None:
    turn = _Turn(monkeypatch)
    execution = _execution(turn, turn.configure(APPLICATION_DEVELOPMENT_KIND, None))
    execution.executor.active_plan.return_value = None
    _draft(monkeypatch, execution)
    if failure == "stale":
        stale = AgentException.message("草稿绑定已变化", status_code=409)
        monkeypatch.setattr(SessionService, "require_turn_context", AsyncMock(side_effect=stale))
    else:
        denied = AgentException.message("权限已撤销", status_code=403)
        outcomes = [denied] if failure == "application" else [None, denied]
        monkeypatch.setattr(AuthorizationService, "require", AsyncMock(side_effect=outcomes))
    search = AsyncMock()
    details = AsyncMock()
    monkeypatch.setattr(OntologyService, "list_page", search)
    monkeypatch.setattr(OntologyService, "release_details", details)

    output = _invoke(execution, _RELEASE, args)
    assert output.is_error
    assert ("草稿绑定已变化" if failure == "stale" else "权限已撤销") in output.text
    search.assert_not_awaited()
    details.assert_not_awaited()
