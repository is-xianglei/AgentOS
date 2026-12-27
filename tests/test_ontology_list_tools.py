import asyncio
import json
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.service import AuthorizationService
from harness.adapters.tools.builtin.application_workspace import ApplicationOntologyReleasesTool
from harness.adapters.tools.builtin.ontology import OntologyListTool
from harness.domain.tool import PydanticTool, ToolCaller, ToolContext, ToolProfile
from ontology.repository import OntologyRepository
from ontology.service import OntologyService
from session.service import SessionService


@pytest.mark.parametrize(
    ("tool", "profile", "arguments", "expected_name", "offset", "limit", "expected_result"),
    [
        (OntologyListTool(), "user_agent", {"name": " 订单 "}, "订单", 0, 100, []),
        (OntologyListTool(), "user_agent", {}, None, 0, 100, []),
        (
            ApplicationOntologyReleasesTool(),
            "lead",
            {"name": " 订单 ", "page": 2},
            "订单",
            50,
            50,
            {"items": [], "total": 0, "page": 2, "page_size": 50},
        ),
        (
            ApplicationOntologyReleasesTool(),
            "lead",
            {},
            None,
            0,
            50,
            {"items": [], "total": 0, "page": 1, "page_size": 50},
        ),
    ],
)
def test_ontology_list_tools_accept_existing_inputs(
    monkeypatch: pytest.MonkeyPatch,
    tool: PydanticTool,
    profile: ToolProfile,
    arguments: dict[str, Any],
    expected_name: str | None,
    offset: int,
    limit: int,
    expected_result: list[Any] | dict[str, Any],
) -> None:
    workspace_id, user_id, session_id, turn_id = (uuid4() for _ in range(4))
    require = AsyncMock()
    session_write_access = AsyncMock()
    repo_list = AsyncMock(return_value=([], 0))
    monkeypatch.setattr(AuthorizationService, "require", require)
    monkeypatch.setattr(SessionService, "require_write_access", session_write_access)
    monkeypatch.setattr(OntologyRepository, "list_page", repo_list)
    monkeypatch.setattr(OntologyService, "list_items", AsyncMock(return_value=[]))

    async def verify() -> None:
        async with AsyncSession() as db:
            context = ToolContext(
                session_id=session_id,
                db=db,
                turn_id=turn_id,
                user_id=user_id,
                workspace_id=workspace_id,
                profile=profile,
                call=ToolCaller.lead(turn_id).key("查询本体"),
            )
            result = await tool.execute(arguments, context)
        assert not result.is_error
        assert json.loads(result.text) == expected_result

    asyncio.run(verify())

    repo_list.assert_awaited_once_with(
        workspace_id,
        name=expected_name,
        description=None,
        keyword=None,
        domain_id=None,
        offset=offset,
        limit=limit,
    )
    permissions = [Permission.ONTOLOGY_READ]
    if profile == "lead":
        permissions.insert(0, Permission.APPLICATION_WRITE)
        session_write_access.assert_awaited_once_with(session_id, user_id, workspace_id)
    assert [call.args for call in require.await_args_list] == [
        (workspace_id, user_id, permission) for permission in permissions
    ]


def test_model_facing_parameters_explain_ontology_query_modes() -> None:
    ontology_properties = OntologyListTool().to_spec().input_schema["properties"]
    assert set(ontology_properties) == {"name"}
    assert ontology_properties["name"]["default"] is None
    assert "名称" in ontology_properties["name"]["description"]

    application_properties = ApplicationOntologyReleasesTool().to_spec().input_schema["properties"]
    expected = {
        "name": (None, "名称"),
        "ontology_id": (None, "本体"),
        "ontology_release_id": (None, "发布"),
        "page": (1, "页"),
    }
    assert set(application_properties) == expected.keys()
    for name, (default, phrase) in expected.items():
        assert application_properties[name]["default"] == default
        assert phrase in application_properties[name]["description"]
