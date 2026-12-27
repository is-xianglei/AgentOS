"""开发预览元素随发言快照传递，业务对象仍按当前应用能力校验。"""

import asyncio
import json
from dataclasses import replace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from application.definition import ApplicationDefinition, RuntimeCapabilities
from application.runtime_service import ApplicationRuntimeService, RuntimeAccess
from core.errors import AgentException
from harness.adapters.tools.builtin.application_runtime import (
    ApplicationRuntimeGetPageContextTool,
    PageInput,
)
from harness.domain.tool import ToolCaller, ToolContext
from session.schemas import ApplicationPageContext, ApplicationPreviewElement, ApplicationSelection
from session.service import ApplicationInputView, SessionService

_ELEMENT = {
    "tag": "button",
    "label": "查询订单",
    "selector": '[data-agentos-preview-view="main"] [data-agentos-preview-id="orders"] > button',
}


@pytest.fixture
def page() -> ApplicationPageContext:
    return ApplicationPageContext(
        application_version_id=uuid4(),
        build_id=uuid4(),
        page_instance_id=uuid4(),
        state_version=1,
        route="/orders",
        preview_element=ApplicationPreviewElement.model_validate(_ELEMENT),
    )


def test_empty_element_keeps_previous_input_shape(page: ApplicationPageContext) -> None:
    original = page.model_dump(mode="json", exclude={"preview_element"})
    assert ApplicationPageContext.model_validate(original).model_dump(mode="json") == original
    explicit_null = {**original, "preview_element": None}
    assert ApplicationPageContext.model_validate(explicit_null).model_dump(mode="json") == original


@pytest.mark.parametrize("field,limit", [("tag", 64), ("label", 120), ("selector", 1024)])
def test_preview_element_bounds(field: str, limit: int) -> None:
    valid = {**_ELEMENT, field: "字" * limit}
    assert ApplicationPreviewElement.model_validate(valid).model_dump() == valid
    for invalid in ("", "  ", "字" * (limit + 1), 1):
        with pytest.raises(ValidationError):
            ApplicationPreviewElement.model_validate({**_ELEMENT, field: invalid})


def test_element_stays_within_page_limits(page: ApplicationPageContext) -> None:
    data = page.model_dump(mode="json")
    for extra in ({"html": "<button>"}, {"label": "查\x00询"}):
        data["preview_element"] = {**_ELEMENT, **extra}
        with pytest.raises(ValidationError):
            ApplicationPageContext.model_validate(data)
    data["preview_element"] = None
    data["filters"] = {"query": ""}
    empty = ApplicationPageContext.model_validate(data)
    data["filters"]["query"] = "a" * (32 * 1024 - len(empty.model_dump_json().encode()))
    ApplicationPageContext.model_validate(data)
    data["preview_element"] = _ELEMENT
    with pytest.raises(ValidationError, match="32 KiB"):
        ApplicationPageContext.model_validate(data)


def test_page_tool_reads_only_authorized_development_element(
    monkeypatch: pytest.MonkeyPatch, page: ApplicationPageContext,
) -> None:
    inputs = [ApplicationInputView(uuid4(), "source", "把这个按钮改成蓝色", page)]
    monkeypatch.setattr(SessionService, "application_inputs", AsyncMock(return_value=inputs))
    access = RuntimeAccess(
        workspace_id=uuid4(),
        user_id=uuid4(),
        session_id=uuid4(),
        application_id=uuid4(),
        application_version_id=page.application_version_id,
        build_id=page.build_id,
        mode="development",
        edit_sequence=1,
        sdk_version="1.1.0",
        ontologies=(),
        definition=ApplicationDefinition(),
        capabilities=RuntimeCapabilities(),
        contracts={},
    )
    resolve = AsyncMock(return_value=access)
    monkeypatch.setattr(ApplicationRuntimeService, "resolve", resolve)
    turn_id = uuid4()
    ctx = ToolContext(
        session_id=access.session_id,
        turn_id=turn_id,
        workspace_id=access.workspace_id,
        user_id=access.user_id,
        db=Mock(spec=AsyncSession),
        profile="lead",
        call=ToolCaller.lead(turn_id).key("page"),
    )
    tool = ApplicationRuntimeGetPageContextTool()
    result = json.loads(asyncio.run(tool.run(PageInput(), ctx)))
    assert result["application_context"]["preview_element"] == _ELEMENT
    assert result["application_context"]["selected"] == []

    resolve.return_value = replace(access, mode="production")
    with pytest.raises(AgentException, match="仅应用开发会话") as denied:
        asyncio.run(tool.run(PageInput(), ctx))
    assert denied.value.status_code == 403

    resolve.return_value = access
    selection = ApplicationSelection(ontology_id=uuid4(), object_type_id=uuid4(), instance_id="1")
    page.selected.append(selection)
    with pytest.raises(AgentException, match="超出当前应用的授权范围"):
        asyncio.run(tool.run(PageInput(), ctx))
