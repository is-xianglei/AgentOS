"""主 Agent 的草稿并发、发言快照、工具授权与页面命令恢复。"""

from __future__ import annotations

import json
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID, uuid7

import pytest
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from application import actions, commands
from application.context import create_development_session
from application.definition import ApplicationDefinition, RuntimeCapabilities, UICommandDefinition
from application.runtime_context import create_runtime_session
from application.runtime_service import ApplicationRuntimeService, RuntimeAccess
from core.errors import AgentException
from core.events import RuntimeEvent
from core.run_state import TurnState, fold
from harness.adapters.tools.builtin_provider import builtin_tool_set
from harness.domain.messages import ToolCall
from harness.domain.tool import ToolContext
from ontology.models import OntologyDomainRecord, OntologyRecord, OntologyVersionRecord
from runtime.lead import LeadExecution, LeadRun
from runtime.operations.interaction import ApprovedCall, InteractionBatch
from runtime.turn_config import TurnConfiguration
from session.contexts import context_only_tool_names, require_context_kind
from session.schemas import ApplicationPageContext, SessionSendMessageRequest
from session.service import ApplicationInputView, ClientInputReplay, SessionService
from tools.service import LedgerEntry
from user.models import UserRecord
from workspace.service import WorkspaceService


def _page() -> ApplicationPageContext:
    return ApplicationPageContext(
        application_version_id=uuid7(),
        build_id=uuid7(),
        page_instance_id=uuid7(),
        state_version=1,
        route="/orders",
        filters={"status": ["new"]},
    )


def test_application_tools_are_scoped_to_the_lead_and_context() -> None:
    tools = builtin_tool_set()
    names = [name for name in tools.names if name.startswith("application_")]
    lead = set(tools.callable_names(names, "lead"))
    assert set(names) == lead
    assert not tools.callable_names(names, "subagent")
    assert lead - context_only_tool_names() == {
        "application_catalog",
        "application_ontology_releases",
        "application_create",
        "application_develop",
    }
    for key in ("application_runtime", "application_development"):
        kind = require_context_kind(key)
        assert tuple(tool.name for tool in kind.tools) == kind.tool_pack
    assert (
        "application_runtime_run_action"
        not in require_context_kind("application_development").tool_pack
    )
    assert (
        "application_apply_file_changes"
        not in require_context_kind("application_runtime").tool_pack
    )


@pytest.mark.anyio
async def test_development_tools_exclude_session_files_even_after_skill_load(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tools = builtin_tool_set()
    ordinary = TurnConfiguration.for_lead(None, tools=tools, subagents=None)
    draft = TurnConfiguration.for_lead(
        None, tools=tools, subagents=None, context_kind="application_development"
    )
    session_files = {
        "Read",
        "Write",
        "Edit",
        "Glob",
        "Grep",
        "Bash",
        "BashOutput",
        "BashStop",
        "BashList",
        "SkillRun",
    }
    assert session_files <= ordinary.gateway.registry.names
    assert {"Skill", "SkillResource", "AskUserQuestion", "read_artifact"} <= draft.tools.names
    assert "application_apply_file_changes" in draft.gateway.registry.names
    assert "application_ontology_releases" in draft.tools.names
    monkeypatch.setattr(
        "harness.adapters.tools.builtin.skill.load_body", AsyncMock(return_value="Write")
    )
    monkeypatch.setattr(
        "harness.adapters.tools.builtin.skill.read_skill_resources", AsyncMock(return_value=[])
    )
    ctx = ToolContext(
        db=AsyncMock(spec=AsyncSession),
        session_id=uuid7(),
        workspace_id=uuid7(),
        profile="lead",
        allowed_tool_names=draft.gateway.registry.names,
    )
    loaded = await draft.tools.get("Skill").execute({"name": "frontend"}, ctx)
    assert "Write" in loaded.text and "SkillRun" not in loaded.text
    assert session_files.isdisjoint(draft.gateway.registry.names)
    for plan in (True, False):
        assert session_files.isdisjoint(draft.tools_for_mode(plan).names)
    with pytest.raises(AgentException):
        draft.tools.validate_input("Write", {"file_path": "src/App.tsx", "content": ""})


@pytest.mark.anyio
async def test_pending_file_approval_cannot_restore_session_write_in_development(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    configuration = TurnConfiguration.for_lead(
        None, tools=builtin_tool_set(), subagents=None, context_kind="application_development"
    )
    calls = AsyncMock()
    lead = LeadExecution(
        run=LeadRun(uuid7(), uuid7(), uuid7(), uuid7()),
        bus=AsyncMock(),
        configuration=configuration,
        calls=calls,
        reviewer=AsyncMock(),
        memory=AsyncMock(),
        compaction=AsyncMock(),
    )
    grant = AsyncMock()
    monkeypatch.setattr("runtime.lead.grant_always_allow", grant)
    call = ToolCall(id="old-write", tool_name="Write", arguments={})
    approved = ApprovedCall(call, always_allow_scope="session")
    batch = InteractionBatch(uuid7(), uuid7(), (call,), (), approved, None, {})
    entry = LedgerEntry(uuid7(), call.id, "awaiting_interaction", 1, None, None, False)
    await lead._run_approved(batch, approved, entry)
    grant.assert_not_awaited()
    calls.settle_awaiting.assert_awaited_once()
    assert calls.settle_awaiting.await_args.args[2].is_error


def test_page_requires_bound_session_and_rejects_unbounded_filters() -> None:
    page = _page()
    with pytest.raises(ValidationError):
        SessionSendMessageRequest(content="查看", application_context=page)
    with pytest.raises(ValidationError):
        ApplicationPageContext.model_validate(
            {
                **page.model_dump(),
                "filters": {"text": "大" * 32_768},
            }
        )


def test_command_reconnect_preserves_id_and_clears_completed_command() -> None:
    session_id, command_id = uuid7(), uuid7()
    state = fold(TurnState(), RuntimeEvent.session_ready(session_id, "应用", "running").to_dict())
    ready = RuntimeEvent("application_development_ready", {"session_id": uuid7()}, sequence=1)
    state = fold(state, ready.to_dict())
    command = RuntimeEvent("application_ui_command", {"command_id": command_id}, sequence=2)
    state = fold(state, command.to_dict())
    recovered = TurnState.from_dict(json.loads(json.dumps(state.to_dict())))
    assert recovered.session_id == str(session_id)
    assert recovered.application_development_ready == ready.to_dict()["data"]
    assert recovered.application_ui_command == {"command_id": str(command_id)}
    result = {"type": "tool_result", "sequence": 3, "tool": {"name": "application_ui_command"}}
    finished = fold(recovered, result)
    assert fold(finished, command.to_dict()).application_ui_command is None


@pytest.fixture
async def owner(postgres: AsyncSession) -> tuple[UUID, UUID]:
    suffix = uuid7().hex
    user = UserRecord(username=suffix, email=f"{suffix}@example.test", password="fixture")
    postgres.add(user)
    await postgres.flush()
    workspace = await WorkspaceService(postgres).create_personal_workspace(user.id, suffix, None)
    return workspace.id, user.id


async def _invoke(name: str, ctx: ToolContext, args: dict[str, Any]) -> dict[str, Any]:
    result = await builtin_tool_set().get(name).execute(args, ctx)
    assert not result.is_error, result.text
    return json.loads(result.text)


@pytest.mark.anyio
async def test_agent_creates_draft_and_detects_stale_second_session(
    postgres: AsyncSession,
    owner: tuple[UUID, UUID],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace_id, user_id = owner
    objects: dict[str, bytes] = {}

    async def store(key: str, data: bytes, content_type: str) -> None:
        objects[key] = data

    async def read(key: str) -> bytes:
        return objects[key]

    monkeypatch.setattr(actions.object_storage, "put_object", store)
    monkeypatch.setattr(actions.object_storage, "get_object", read)
    monkeypatch.setattr(actions.settings, "cube_template_id", "test-template")
    monkeypatch.setattr(actions, "template_manifest", actions.template_manifest.__wrapped__)
    domain = OntologyDomainRecord(workspace_id=workspace_id, name="测试")
    postgres.add(domain)
    await postgres.flush()
    ontology = OntologyRecord(workspace_id=workspace_id, domain_id=domain.id, name="订单")
    postgres.add(ontology)
    await postgres.flush()
    release = OntologyVersionRecord(
        ontology_id=ontology.id,
        version_number="v1",
        node_kind="release",
        lifecycle_status="released",
        snapshot_hash="0" * 64,
    )
    postgres.add(release)
    await postgres.flush()
    sessions = SessionService(postgres)
    lead = await sessions.create(user_id=user_id, workspace_id=workspace_id)

    async def context(session_id: UUID) -> ToolContext:
        admission = await sessions.admit_message(session_id, "开发应用", user_id, workspace_id)
        return ToolContext(
            profile="lead",
            db=postgres,
            user_id=user_id,
            workspace_id=workspace_id,
            session_id=session_id,
            turn_id=admission.turn_id,
        )

    request = {
        "name": "订单面板",
        "description": "按客户汇总订单，支持下钻到明细",
        "ontology_release_ids": [str(release.id)],
    }
    created = await _invoke("application_create", await context(lead.id), request)
    first = await context(UUID(created["session_id"]))
    version_id = UUID(created["application_version_id"])
    second_session = await create_development_session(
        postgres, user_id, workspace_id, UUID(created["application_id"]), version_id
    )
    second = await context(second_session.id)
    assert second_session.metadata["application_version_id"] == str(version_id)
    draft = await _invoke("application_describe_draft", first, {})
    assert draft["description"] == request["description"]
    sequence = draft["expected_edit_sequence"]
    definition = {"schema_version": 2, "ontologies": [{"ontology_id": str(ontology.id)}]}
    changes = {
        "expected_edit_sequence": sequence,
        "changes": [{"path": "src/example.ts", "content": "export const amount = 42"}],
        "definition": definition,
    }
    saved = await _invoke("application_apply_file_changes", first, changes)
    assert saved["application_version_id"] == str(version_id)
    assert saved["expected_edit_sequence"] == sequence + 1
    with pytest.raises(AgentException) as exc:
        await _invoke("application_apply_file_changes", second, changes)
    assert exc.value.error_code == "application_version_conflict"
    latest = await _invoke("application_describe_draft", second, {})
    assert latest["definition"]["ontologies"][0]["ontology_id"] == str(ontology.id)
    source = await _invoke("application_read_file", second, {"path": "src/example.ts"})
    assert source["content"] == "export const amount = 42"
    protected = {
        "expected_edit_sequence": sequence + 1,
        "changes": [{"path": "deno.json", "content": "{}"}],
    }
    with pytest.raises(AgentException) as exc:
        await _invoke("application_apply_file_changes", second, protected)
    assert exc.value.error_code == "application_file_protected"


@pytest.mark.anyio
async def test_page_context_survives_replay_and_merged_inputs(
    postgres: AsyncSession,
    owner: tuple[UUID, UUID],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace_id, user_id = owner
    page = _page()
    target = AsyncMock(return_value=(page.application_version_id, "订单"))
    monkeypatch.setattr(ApplicationRuntimeService, "production_target", target)
    application_id = uuid7()
    session = await create_runtime_session(postgres, user_id, workspace_id, application_id)
    access = RuntimeAccess(
        workspace_id,
        user_id,
        session.id,
        application_id,
        page.application_version_id,
        1,
        page.build_id,
        "production",
        "1.0.0",
        (),
        ApplicationDefinition(),
        RuntimeCapabilities(),
        {},
    )
    monkeypatch.setattr(ApplicationRuntimeService, "resolve", AsyncMock(return_value=access))
    sessions = SessionService(postgres)
    params = (session.id, "分析当前页面", user_id, workspace_id)
    first = page.model_dump(mode="json")
    admitted = await sessions.admit_message(*params, application_context=first, client_input_id="a")
    replay = await sessions.admit_message(*params, application_context=first, client_input_id="a")
    assert isinstance(replay, ClientInputReplay) and replay.turn_id == admitted.turn_id
    other = {**first, "page_instance_id": str(uuid7()), "state_version": 2, "route": "/items"}
    with pytest.raises(AgentException) as exc:
        await sessions.admit_message(*params, application_context=other, client_input_id="a")
    assert exc.value.status_code == 409
    with pytest.raises(AgentException):
        invalid = {**first, "build_id": str(uuid7())}
        await sessions.admit_message(*params, application_context=invalid, client_input_id="b")
    await sessions.admit_message(*params, application_context=other, client_input_id="b")
    await sessions.admit_message(*params, client_input_id="c")
    # 本轮首条发言和随后认领的一批发言均可定位，批次大小只限制单次认领。
    monkeypatch.setattr("session.service.INPUT_CLAIM_LIMIT", 2)
    claimed = await sessions.claim_round_inputs(session.id, admitted.turn_id)
    assert claimed.client_input_ids == ("b", "c")
    ctx = ToolContext(
        db=postgres,
        profile="lead",
        user_id=user_id,
        workspace_id=workspace_id,
        turn_id=admitted.turn_id,
        session_id=session.id,
    )
    tool = "application_runtime_get_page_context"
    assert [item["source_input_id"] for item in (await _invoke(tool, ctx, {}))["inputs"]] == [
        "a",
        "b",
        "c",
    ]
    assert (await _invoke(tool, ctx, {"source_input_id": "a"}))["application_context"] == first
    assert (await _invoke(tool, ctx, {"source_input_id": "b"}))["application_context"] == other
    with pytest.raises(AgentException):
        await _invoke(tool, ctx, {"source_input_id": "c"})
    with pytest.raises(AgentException):
        await sessions.application_inputs(session.id, admitted.turn_id, uuid7(), workspace_id)


@pytest.mark.anyio
async def test_command_requires_declared_schema_before_dispatch() -> None:
    page = _page()
    command = UICommandDefinition(
        name="open",
        description="打开详情",
        input_schema={"type": "object", "required": ["instanceId"]},
    )
    access = RuntimeAccess(
        uuid7(),
        uuid7(),
        uuid7(),
        uuid7(),
        page.application_version_id,
        1,
        page.build_id,
        "production",
        "1.0.0",
        (),
        ApplicationDefinition(),
        RuntimeCapabilities(ui_commands=[command]),
        {},
    )
    source = ApplicationInputView(uuid7(), "a", "查看", page)
    bus = AsyncMock()
    for name, status in [("missing", 403), ("open", 422)]:
        with pytest.raises(AgentException) as exc:
            await commands.send_ui_command(bus, access, source, name, {})
        assert exc.value.status_code == status
    bus.emit.assert_not_awaited()
