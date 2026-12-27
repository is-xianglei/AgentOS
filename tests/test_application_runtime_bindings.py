"""按本轮发言所属版本列出应用绑定，本体清单不能授予页面和数据操作能力。"""

import asyncio
import json
from dataclasses import replace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from application.definition import ApplicationDefinition, OntologyDefinition, RuntimeCapabilities
from application.runtime_service import (
    ApplicationRuntimeService,
    RuntimeAccess,
    RuntimeBinding,
    RuntimeMode,
)
from core.errors import AgentException
from core.event_bus import NullStreamBus
from harness.adapters.tools.builtin.application_runtime import (
    ApplicationRuntimeGetPageContextTool,
    ApplicationRuntimeReadInput,
    ApplicationRuntimeReadTool,
    ApplicationRuntimeRunActionInput,
    ApplicationRuntimeRunActionTool,
    ApplicationUICommandInput,
    ApplicationUICommandTool,
    PageInput,
)
from harness.domain.tool import ToolCaller, ToolContext
from ontology.service import OntologyService, ReleaseContract, ReleaseRef
from session.schemas import ApplicationPageContext
from session.service import ApplicationInputView, SessionService


@pytest.fixture
def access(monkeypatch: pytest.MonkeyPatch) -> RuntimeAccess:
    bindings = []
    contracts = {}
    details = {}
    for name in ("订单", "库存"):
        ontology_id, release_id = uuid4(), uuid4()
        binding = RuntimeBinding(
            ontology_id=ontology_id, ontology_release_id=release_id,
            version_number="3", compatibility="compatible",
        )
        bindings.append(binding)
        snapshot = {"description": "内部契约内容"}
        contracts[ontology_id] = ReleaseContract(
            ontology_id, release_id, "3", snapshot, uuid4(), {},
        )
        details[release_id] = ReleaseRef(ontology_id, release_id, "3", None, name)
    monkeypatch.setattr(OntologyService, "release_details", AsyncMock(return_value=details))
    # 第二个本体已绑定，但未声明运行数据能力。
    scope = OntologyDefinition(ontology_id=bindings[0].ontology_id)
    return RuntimeAccess(
        workspace_id=uuid4(), user_id=uuid4(), session_id=uuid4(), application_id=uuid4(),
        application_version_id=uuid4(), build_id=uuid4(), mode="production", edit_sequence=1,
        sdk_version="1.1.0", ontologies=tuple(bindings), contracts=contracts,
        definition=ApplicationDefinition(ontologies=[scope]),
        capabilities=RuntimeCapabilities(ontologies=[scope]),
    )


@pytest.fixture
def ctx(monkeypatch: pytest.MonkeyPatch, access: RuntimeAccess) -> ToolContext:
    inputs = [
        ApplicationInputView(
            uuid4(), "current", "当前有哪些本体", None,
            production_version_id=access.application_version_id,
        )
    ]
    monkeypatch.setattr(SessionService, "application_inputs", AsyncMock(return_value=inputs))
    monkeypatch.setattr(ApplicationRuntimeService, "resolve", AsyncMock(return_value=access))
    turn_id = uuid4()
    db = Mock(spec=AsyncSession, bind=None)
    return ToolContext(
        session_id=access.session_id, turn_id=turn_id, workspace_id=access.workspace_id,
        user_id=access.user_id, db=db, bus=NullStreamBus(), profile="lead",
        call=ToolCaller.lead(turn_id).key("page"),
    )


@pytest.mark.parametrize("mode", ["development", "production"])
def test_bound_ontologies_are_distinct_from_runtime_capabilities(
    ctx: ToolContext, access: RuntimeAccess, mode: RuntimeMode,
) -> None:
    page = ApplicationPageContext(
        application_version_id=access.application_version_id, build_id=access.build_id,
        page_instance_id=uuid4(), state_version=1, route="/orders",
    )
    SessionService.application_inputs.return_value = [
        ApplicationInputView(uuid4(), "current", "当前有哪些本体", page)
    ]
    ApplicationRuntimeService.resolve.return_value = replace(access, mode=mode)
    tool = ApplicationRuntimeGetPageContextTool()
    result = json.loads(asyncio.run(tool.run(PageInput(), ctx)))
    assert result["has_page"] and result["mode"] == mode
    assert result["application_context"] == page.model_dump(mode="json")
    assert result["capabilities"] == access.capabilities.model_dump(mode="json")
    assert result["ontology_bindings_complete"]
    assert [item["ontology_name"] for item in result["ontology_bindings"]] == ["订单", "库存"]
    assert [item["version_number"] for item in result["ontology_bindings"]] == ["3", "3"]
    release_ids = [item.ontology_release_id for item in access.ontologies]
    OntologyService.release_details.assert_awaited_once_with(
        access.workspace_id, release_ids=release_ids, include_deleted=True
    )
    ApplicationRuntimeService.resolve.assert_awaited_once_with(
        access.workspace_id, access.user_id, access.session_id, build_id=page.build_id,
        for_write=False,
    )
    page.build_id = uuid4()
    with pytest.raises(AgentException, match="应用版本或构建已变化"):
        asyncio.run(tool.run(PageInput(), ctx))
    OntologyService.release_details.assert_awaited_once()


def test_production_without_page_only_lists_pinned_bindings(
    ctx: ToolContext, access: RuntimeAccess,
) -> None:
    tool = ApplicationRuntimeGetPageContextTool()
    result = json.loads(asyncio.run(tool.run(PageInput(), ctx)))
    assert result["source_input_id"] == "current"
    assert result["application_version_id"] == str(access.application_version_id)
    assert not result["has_page"] and result["ontology_bindings_complete"]
    assert "application_context" not in result and "capabilities" not in result
    assert [item["ontology_name"] for item in result["ontology_bindings"]] == ["订单", "库存"]
    ApplicationRuntimeService.resolve.assert_awaited_once_with(
        access.workspace_id, access.user_id, access.session_id,
    )


@pytest.mark.parametrize("mismatch", [None, "ontology_id", "release_id"])
def test_missing_permission_or_mismatched_release_never_exposes_hidden_names(
    ctx: ToolContext, access: RuntimeAccess, mismatch: str | None,
) -> None:
    first, second = access.ontologies
    contracts = {}
    if mismatch:
        contracts[first.ontology_id] = access.contracts[first.ontology_id]
        contracts[second.ontology_id] = replace(
            access.contracts[second.ontology_id], **{mismatch: uuid4()},
        )
    ApplicationRuntimeService.resolve.return_value = replace(access, contracts=contracts)
    output = asyncio.run(ApplicationRuntimeGetPageContextTool().run(PageInput(), ctx))
    assert "库存" not in output and "内部契约内容" not in output
    assert str(second.ontology_release_id) not in output
    result = json.loads(output)
    assert not result["ontology_bindings_complete"]
    if mismatch:
        assert [item["ontology_name"] for item in result["ontology_bindings"]] == ["订单"]
        OntologyService.release_details.assert_awaited_once_with(
            access.workspace_id, release_ids=[first.ontology_release_id], include_deleted=True
        )
    else:
        assert result["ontology_bindings"] == []
        OntologyService.release_details.assert_not_awaited()


def test_missing_page_preserves_input_and_context_restrictions(ctx: ToolContext) -> None:
    tool = ApplicationRuntimeGetPageContextTool()
    inputs = SessionService.application_inputs.return_value
    inputs.append(ApplicationInputView(uuid4(), "another", "另一个请求", None))
    summaries = json.loads(asyncio.run(tool.run(PageInput(), ctx)))
    assert [item["source_input_id"] for item in summaries["inputs"]] == ["current", "another"]
    with pytest.raises(AgentException, match="唯一的 source_input_id"):
        asyncio.run(tool.run(PageInput(source_input_id="other-turn"), ctx))
    ApplicationRuntimeService.resolve.assert_not_awaited()
    args = PageInput(source_input_id="another")
    with pytest.raises(AgentException, match="没有页面快照") as failure:
        asyncio.run(tool.run(args, ctx))
    assert failure.value.status_code == 409
    ApplicationRuntimeService.resolve.assert_not_awaited()
    inputs[1] = replace(inputs[1], production_version_id=uuid4())
    with pytest.raises(AgentException, match="目标已变化"):
        asyncio.run(tool.run(args, ctx))
    OntologyService.release_details.assert_not_awaited()


def test_binding_lookup_does_not_enable_data_commands_or_actions_without_page(
    ctx: ToolContext, access: RuntimeAccess,
) -> None:
    ontology_id = access.ontologies[0].ontology_id
    query = ApplicationRuntimeReadInput(
        ontology_id=ontology_id, element_id=uuid4(), method="objects.list",
    )
    command = ApplicationUICommandInput(command="refresh")
    action = ApplicationRuntimeRunActionInput(
        ontology_id=ontology_id, action_id=uuid4(), client_request_id=uuid4(),
    )
    with pytest.raises(AgentException, match="没有页面快照"):
        asyncio.run(ApplicationRuntimeReadTool().run(query, ctx))
    with pytest.raises(AgentException, match="没有页面快照"):
        asyncio.run(ApplicationUICommandTool().run(command, ctx))
    with pytest.raises(AgentException, match="没有页面快照"):
        asyncio.run(ApplicationRuntimeRunActionTool().run(action, ctx))
    ApplicationRuntimeService.resolve.assert_not_awaited()
    OntologyService.release_details.assert_not_awaited()
