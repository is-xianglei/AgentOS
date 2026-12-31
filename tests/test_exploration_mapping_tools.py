"""通过正式组装根检查探索映射的可见范围、执行身份与审批契约。"""

import asyncio
import json
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid7

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from agent.service import AgentRuntimeConfig
from core.errors import AgentException
from harness import bootstrap
from harness.domain.budget import ToolCallBudget
from harness.domain.messages import ToolCall
from harness.domain.review import SOURCE_CAPABILITY, SOURCE_PERMISSION, ReviewRequest
from harness.domain.tool import ReplayPolicy, ToolCallKey, ToolContext
from harness.domain.tool_identity import ToolProfile
from ontology.exploration import EXPLORATION_KIND, tools
from permission.service import PermissionService
from runtime.turn_config import TurnConfiguration
from session.contexts import context_only_tool_names
from session.models import APPLICATION_RUNTIME_KIND

READS = ("search_mapping_sources", "get_mapping_context")
APPROVALS = ("apply_data_mappings", "run_mapping_trial")
MAPPING_TOOLS = (*READS, "preview_data_mappings", *APPROVALS)


@pytest.fixture
def turn() -> TurnConfiguration:
    return TurnConfiguration.for_lead(
        None, tools=bootstrap.platform_tool_set(), subagents=None,
        context_kind=EXPLORATION_KIND, context_id=uuid7(),
    )


@pytest.fixture
def arguments() -> dict[str, dict[str, Any]]:
    dataset_id = str(uuid7())
    obj = {
        "object_type_id": str(uuid7()), "dataset_id": dataset_id,
        "bindings": [{"property": "code", "column": "asset_code"}],
    }
    link = {
        "link_type_id": str(uuid7()), "edge_dataset_id": dataset_id,
        "src_key": "asset_code", "tgt_key": "ref_code",
    }
    return {
        "search_mapping_sources": {"kind": "pipeline", "search": "资产"},
        "get_mapping_context": {"dataset_ids": [dataset_id]},
        "preview_data_mappings": {"base_revision": "r1", "objects": [obj], "links": [link]},
        "apply_data_mappings": {"preview_id": str(uuid7()), "confirm": True},
        "run_mapping_trial": {"base_revision": "r2", "confirm": True},
    }


def test_mapping_tools_only_in_exploration_turns(turn: TurnConfiguration) -> None:
    platform = bootstrap.platform_tool_set()
    names = set(MAPPING_TOOLS)
    assert names <= context_only_tool_names()
    assert not names.intersection(platform.names)
    for kind in (None, APPLICATION_RUNTIME_KIND):
        other = TurnConfiguration.for_lead(
            None, tools=platform, subagents=None, context_kind=kind,
            context_id=uuid7() if kind else None,
        )
        assert not names.intersection(other.tools.names | other.gateway.registry.names)
        assert not names.intersection(other.policies.names)

    agent = AgentRuntimeConfig(
        agent_id=uuid7(), name="建模助手", description=None, system_prompt="",
        model_name=None, tool_runtime_names=(), skill_names=(), skill_ids=(),
    )
    custom = TurnConfiguration.for_agent(
        None, agent, tools=platform, subagents=None,
        context_kind=EXPLORATION_KIND, context_id=uuid7(),
    )
    for lead in (turn, custom):
        specs = {spec.name: spec for spec in lead.tools_for_mode(False).to_specs()}
        assert names <= specs.keys() and names <= lead.gateway.registry.names
        assert names <= lead.policies.names
        assert not names.intersection(lead.tools_for_mode(True).names)
        assert "冻结" in specs["run_mapping_trial"].description
        for name in names:
            assert specs[name].input_schema["additionalProperties"] is False
            policy = lead.policies.policy_for(name)
            assert policy.callable_profiles == {"lead", "user_agent"}
            assert not policy.can_bind("user_agent")
            assert policy.replay is (ReplayPolicy.SAFE if name in READS else ReplayPolicy.NEVER)


@pytest.mark.parametrize("name", MAPPING_TOOLS)
def test_default_review_and_subagent_denial(
    turn: TurnConfiguration,
    arguments: dict[str, dict[str, Any]],
    name: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = bootstrap.builtin_harness()
    permissions = PermissionService(Mock(spec=AsyncSession))
    lookup = AsyncMock(return_value=None)
    monkeypatch.setattr(permissions.repo, "find_match", lookup)
    call = ToolCall("mapping", name, arguments[name])
    request = ReviewRequest(
        session_id=uuid7(), workspace_id=uuid7(), profile="lead", agent_type="lead",
        budget=ToolCallBudget(1, 1), tools=turn.tools_for_mode(False), policies=turn.policies,
    )
    decision = asyncio.run(harness.main_reviewer(permissions).review(call, request))
    assert decision.source == SOURCE_PERMISSION
    if name in APPROVALS:
        assert decision.behavior == "ask" and decision.interaction == "tool_approval"
        assert decision.arguments == arguments[name]
    else:
        assert decision.behavior == "allow"

    # 即使继承了主线的完整策略集，子代理也必须在访问权限规则前被拒绝。
    lookup.reset_mock()
    child = ReviewRequest(
        session_id=request.session_id, workspace_id=request.workspace_id,
        profile="subagent", agent_type="Explore", budget=ToolCallBudget(1, 1),
        policies=turn.policies,
    )
    denied = asyncio.run(harness.subagent_reviewer(permissions).review(call, child))
    assert denied.behavior == "deny" and denied.source == SOURCE_CAPABILITY
    lookup.assert_not_awaited()


@pytest.mark.parametrize(
    ("profile", "caller", "stale"),
    [
        ("subagent", "lead", False), ("delegate", "lead", False), ("teammate", "lead", False),
        ("lead", "child", False), ("user_agent", "lead", True),
    ],
)
def test_execution_rechecks_current_lead(
    turn: TurnConfiguration,
    arguments: dict[str, dict[str, Any]],
    profile: ToolProfile,
    caller: str,
    stale: bool,
) -> None:
    turn_id = uuid7()
    db = Mock(spec=AsyncSession)
    ctx = ToolContext(
        session_id=uuid7(), workspace_id=uuid7(), user_id=uuid7(), turn_id=turn_id, db=db,
        profile=profile, call=ToolCallKey(uuid7() if stale else turn_id, caller, "mapping"),
    )
    for name in MAPPING_TOOLS:
        with pytest.raises(AgentException) as cause:
            asyncio.run(turn.gateway.registry.get(name).execute(arguments[name], ctx))
        assert cause.value.status_code == 403
    assert not db.mock_calls


@pytest.mark.parametrize("name", APPROVALS)
def test_rejects_missing_or_coerced_confirmation_and_cross_target_arguments(
    turn: TurnConfiguration, arguments: dict[str, dict[str, Any]], name: str,
) -> None:
    valid = arguments[name]
    invalid = [
        {"confirm": True},
        {key: value for key, value in valid.items() if key != "confirm"},
        {**valid, "confirm": "true"},
        {**valid, "confirm": 1},
        {**valid, "version_id": str(uuid7())},
        {**valid, "session_id": str(uuid7())},
        {**valid, "objects": arguments["preview_data_mappings"]["objects"]},
        {**valid, "links": arguments["preview_data_mappings"]["links"]},
    ]
    for data in invalid:
        with pytest.raises(AgentException, match="工具参数校验失败"):
            turn.tools.validate_input(name, data)


def test_apply_only_forwards_confirmed_preview_to_bound_session(
    turn: TurnConfiguration,
    arguments: dict[str, dict[str, Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = Mock()
    service.apply = AsyncMock(return_value={"saved": True, "trial_run": False})
    factory = Mock(return_value=service)
    trial = AsyncMock()
    monkeypatch.setattr(tools, "ExplorationMappingService", factory)
    monkeypatch.setattr(tools, "run_mapping_trial", trial)
    turn_id = uuid7()
    ctx = ToolContext(
        session_id=uuid7(), workspace_id=uuid7(), user_id=uuid7(), turn_id=turn_id,
        db=Mock(spec=AsyncSession), profile="lead", call=ToolCallKey(turn_id, "lead", "save"),
    )
    tool = turn.gateway.registry.get("apply_data_mappings")
    valid = arguments[tool.name]
    with pytest.raises(AgentException, match="确认"):
        asyncio.run(tool.execute({**valid, "confirm": False}, ctx))
    factory.assert_not_called()
    result = asyncio.run(tool.execute(valid, ctx))
    assert not result.is_error and json.loads(result.text) == service.apply.return_value
    factory.assert_called_once_with(
        ctx.db, ctx.workspace_id, ctx.user_id, ctx.session_id, ctx.turn_id,
    )
    service.apply.assert_awaited_once_with(UUID(valid["preview_id"]))
    trial.assert_not_awaited()


def test_trial_only_forwards_separately_confirmed_revision(
    turn: TurnConfiguration,
    arguments: dict[str, dict[str, Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    context, user_id = Mock(), uuid7()
    context_check = AsyncMock(return_value=(context, user_id))
    trial = AsyncMock(return_value={"status": "passed", "frozen": True})
    monkeypatch.setattr(tools, "_context", context_check)
    monkeypatch.setattr(tools, "run_mapping_trial", trial)
    turn_id, workspace_id = uuid7(), uuid7()
    db = Mock(spec=AsyncSession)
    ctx = ToolContext(
        session_id=uuid7(), workspace_id=workspace_id, user_id=user_id, turn_id=turn_id, db=db,
        profile="lead", call=ToolCallKey(turn_id, "lead", "trial"),
    )
    tool = turn.gateway.registry.get("run_mapping_trial")
    valid = arguments[tool.name]
    with pytest.raises(AgentException, match="试跑通过会冻结"):
        asyncio.run(tool.execute({**valid, "confirm": False}, ctx))
    context_check.assert_not_awaited()
    trial.assert_not_awaited()

    result = asyncio.run(tool.execute(valid, ctx))
    assert not result.is_error and json.loads(result.text) == trial.return_value
    context_check.assert_awaited_once_with(db, ctx, check_target=False)
    trial.assert_awaited_once_with(db, context, user_id, workspace_id, valid["base_revision"])
