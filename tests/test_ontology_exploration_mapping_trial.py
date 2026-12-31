"""对话试跑必须沿用工作台冻结语义，冻结后仍需将实际回执交给主代理。"""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid7

import pytest
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from harness.domain.tool import ReplayPolicy, ToolCallKey, ToolContext
from ontology import actions
from ontology.exploration import EXPLORATION_KIND, TARGET_KIND, service, tools
from ontology.exploration.mapping_trial import run_mapping_trial
from ontology.exploration.schemas import ExplorationState
from ontology.service import OntologyService
from session.contexts import SessionContextView
from session.service import SessionService


@pytest.fixture
def trial(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    db = Mock(spec=AsyncSession)
    workspace_id, user_id = uuid7(), uuid7()
    state = ExplorationState(
        ontology_id=uuid7(), ontology_name="设备", version_id=uuid7(), version_number="0.2",
    )
    context = SimpleNamespace(
        id=uuid7(), session_id=uuid7(), kind=EXPLORATION_KIND, target_kind=TARGET_KIND,
        target_id=state.version_id, state=state.model_dump(mode="json"), state_version=1,
        status="active", is_deleted=False,
    )
    snapshot = {"mappings": [{"id": "device"}], "link_mappings": [{"id": "contains"}]}
    version = SimpleNamespace(
        id=state.version_id, ontology_id=state.ontology_id, version_number=state.version_number,
        lifecycle_status="editing", node_kind="draft", revision=4, snapshot_hash="expected",
        snapshot=snapshot,
    )
    result = {
        "counts": {"objects": 25, "links": 20, "facts": 70, "datasets": 2},
        "actions_executed": 0,
        "side_effects": "blocked",
        "warnings": [],
        "errors": [],
        "sentinels": [{"planned_action_samples": ["private"]}],
        "retained_action_keys": ["private"],
    }
    record = SimpleNamespace(id=uuid7(), version_id=version.id, status="passed", result=result)
    run = AsyncMock(return_value=record)
    auth = AsyncMock()
    owner = SimpleNamespace(id=state.ontology_id)
    ontology_lookup = AsyncMock(return_value=owner)
    version_lookup = AsyncMock(return_value=version)
    monkeypatch.setattr(AuthorizationService, "require", auth)
    monkeypatch.setattr(OntologyService, "get_ontology", ontology_lookup)
    monkeypatch.setattr(OntologyService, "get_version", version_lookup)
    monkeypatch.setattr(actions, "run_trial", run)
    return SimpleNamespace(
        workspace_id=workspace_id, user_id=user_id, db=db, context=context, version=version,
        record=record, run=run, auth=auth, owner=owner, ontology_lookup=ontology_lookup,
        version_lookup=version_lookup,
    )


def test_trial_binds_and_locks_workspace_and_omits_business_data(trial: SimpleNamespace) -> None:
    t = trial
    result = asyncio.run(run_mapping_trial(t.db, t.context, t.user_id, t.workspace_id, "4:expected"))
    t.auth.assert_awaited_once_with(t.workspace_id, t.user_id, Permission.ONTOLOGY_EXECUTE)
    t.ontology_lookup.assert_awaited_once_with(t.workspace_id, t.owner.id, for_update=True)
    t.version_lookup.assert_awaited_once_with(t.owner, t.version.id, for_update=True)
    t.db.refresh.assert_any_await(t.context, with_for_update={"key_share": True})
    t.db.refresh.assert_any_await(t.version)
    t.run.assert_awaited_once_with(t.db, t.workspace_id, t.owner.id, t.version.id, t.user_id)
    assert result["status"] == "passed" and result["frozen"]
    assert result["counts"] == t.record.result["counts"]
    assert result["target_version_id"] == str(t.version.id)
    assert result["revision"] == "4:expected" and result["trial_id"] == str(t.record.id)
    assert "private" not in json.dumps(result)
    assert result["actions_executed"] == 0 and result["side_effects"] == "blocked"
    t.db.commit.assert_not_awaited()


def test_tool_requires_separate_confirmation_and_current_turn(
    trial: SimpleNamespace, monkeypatch: pytest.MonkeyPatch,
) -> None:
    t = trial
    turn_id = uuid7()
    ctx = ToolContext(
        session_id=t.context.session_id, db=t.db, turn_id=turn_id, user_id=t.user_id,
        workspace_id=t.workspace_id, profile="lead", call=ToolCallKey(turn_id, "lead", "trial"),
    )
    tool = tools.RunMappingTrialTool()
    assert tool.policy.requires_approval and tool.policy.replay == ReplayPolicy.NEVER
    with pytest.raises(ValidationError):
        tool.input_model.model_validate({"base_revision": "4:expected", "confirm": "true"})
    args = tool.input_model(base_revision="4:expected", confirm=False)
    with pytest.raises(AgentException, match="冻结当前编辑版本"):
        asyncio.run(tool.run(args, ctx))
    t.run.assert_not_awaited()
    lookup = AsyncMock(return_value=uuid7())
    monkeypatch.setattr(SessionService, "require_turn_context_id", lookup)
    monkeypatch.setattr(SessionService, "require_write_access", AsyncMock())
    monkeypatch.setattr(tools, "active_context", AsyncMock(return_value=t.context))
    args.confirm = True
    with pytest.raises(AgentException, match="上下文已失效"):
        asyncio.run(tool.run(args, ctx))
    t.run.assert_not_awaited()
    lookup.return_value = t.context.id
    report = json.loads(asyncio.run(tool.run(args, ctx)))
    assert report["frozen"] and report["counts"]["links"] == 20
    t.run.assert_awaited_once()


@pytest.mark.parametrize("cause", [
    "denied", "id_mismatch", "inactive", "stale", "frozen", "no_mapping",
])
def test_rejects_unsafe_or_stale_trials(trial: SimpleNamespace, cause: str) -> None:
    t = trial
    if cause == "denied":
        t.auth.side_effect = AgentException.message("无权试跑", status_code=403)
    elif cause == "id_mismatch":
        t.context.target_id = uuid7()
    elif cause == "inactive":
        t.context.status = "suspended"
    elif cause == "stale":
        async def refresh(item: SimpleNamespace, **kwargs: object) -> None:
            if item is t.version:
                item.revision += 1

        t.db.refresh.side_effect = refresh
    elif cause == "frozen":
        t.version.lifecycle_status = "trial_ready"
    else:
        t.version.snapshot.clear()
    with pytest.raises(AgentException) as caught:
        asyncio.run(run_mapping_trial(t.db, t.context, t.user_id, t.workspace_id, "4:expected"))
    if cause == "stale":
        assert caught.value.error_code == "conflict"
        assert caught.value.details["current_revision"] == "5:expected"
    if cause == "denied":
        t.db.refresh.assert_not_awaited()
    t.run.assert_not_awaited()


@pytest.mark.parametrize("status", ["passed", "failed", "stale"])
def test_zero_counts_and_failure_diagnostics(trial: SimpleNamespace, status: str) -> None:
    t = trial
    t.record.status = status
    t.record.result["counts"].update(objects=0, links=0, facts=0)
    if status != "passed":
        t.record.result["errors"] = [
            {"code": "trial_execution_failed", "message": "private"},
            {"code": "mapping_property_missing", "field": "ref_code", "details": "private"},
        ]
    result = asyncio.run(run_mapping_trial(t.db, t.context, t.user_id, t.workspace_id, "4:expected"))
    assert result["status"] == status
    assert "private" not in json.dumps(result)
    if status == "passed":
        assert {item["code"] for item in result["warnings"]} == {
            "mapping_objects_empty", "mapping_links_empty",
        }
    else:
        assert not result["frozen"] and not result["warnings"]
        assert result["errors"][1]["field"] == "ref_code"


def test_frozen_prompt_can_finish_without_reopening_edit_tools(
    trial: SimpleNamespace, monkeypatch: pytest.MonkeyPatch,
) -> None:
    t = trial
    view = SessionContextView.of(t.context)
    t.version.lifecycle_status = "trial_ready"
    ledger = AsyncMock()
    monkeypatch.setattr(service, "question_ledger", ledger)
    args = t.db, view, t.user_id, t.workspace_id
    material = asyncio.run(service._prompt_material(*args))
    summary = json.loads(material.split("\n", 1)[1])
    assert not summary["editable"] and summary["lifecycle_status"] == "trial_ready"
    assert summary["version_id"] == str(t.version.id)
    t.auth.assert_awaited_once_with(t.workspace_id, t.user_id, Permission.ONTOLOGY_READ)
    ledger.assert_not_awaited()
    with pytest.raises(AgentException) as edit_error:
        asyncio.run(service._resolve_target(*args))
    assert edit_error.value.error_code == "exploration_target_not_editable"
    with pytest.raises(AgentException):
        asyncio.run(service._collaboration_source(t.db, view, uuid7(), t.user_id, t.workspace_id))
    t.version.id = uuid7()
    with pytest.raises(AgentException, match="目标版本已变化"):
        asyncio.run(service._prompt_material(*args))
