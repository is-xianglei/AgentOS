"""主模型按请求读取模式与材料，保持工具、指令、预算和恢复语义一致。"""

import asyncio
import json
from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import uuid4

import pytest
from jsonschema import Draft202012Validator

from harness.adapters.mcp.pool import McpConnectFailed, McpConnectionLost
from harness.adapters.mcp.tool import McpTool
from harness.adapters.models.anthropic_client import AnthropicClient
from harness.adapters.models.openai_client import OpenAIClient
from harness.app.compaction import CompactedHistory
from harness.app.loop import LoopRound
from harness.app.ports import ModelSettings, ResolvedModel
from harness.bootstrap import builtin_harness
from harness.domain.context import Context, estimate_context_input
from harness.domain.mcp import McpToolRef
from harness.domain.messages import ToolResult, UserMessage
from harness.domain.review import PLAN_MODE_AGENT_TYPES, PLAN_MODE_ALLOWED_TOOLS
from harness.domain.roles.assistant import Assistant
from harness.domain.tool import ToolContext
from ontology.exploration import EXPLORATION_KIND
from runtime import lead_loop
from runtime.lead_context import lead_role
from runtime.lead_loop import LeadLoopPolicy
from runtime.turn_config import TurnConfiguration
from session.models import APPLICATION_DEVELOPMENT_KIND, APPLICATION_RUNTIME_KIND
from session.service import TurnContext


def _instruction(context: Context[None]) -> str:
    assert isinstance(context.instruction, tuple)
    return "\n".join(block.text for block in context.instruction)


@pytest.mark.parametrize(
    ("kind", "action", "limit"),
    [
        (APPLICATION_DEVELOPMENT_KIND, "application_save_draft", "预览只读"),
        (APPLICATION_RUNTIME_KIND, "application_runtime_run_action", "正式应用"),
        (EXPLORATION_KIND, "apply_draft", "业务澄清"),
    ],
)
def test_plan_and_final_prompts_only_describe_available_operations(
    kind: str, action: str, limit: str,
) -> None:
    config = TurnConfiguration.for_lead(
        None, tools=builtin_harness().tools, subagents=None, delegate_catalog="内部助手甲",
        context_kind=kind, context_id=uuid4(),
    )
    session = Mock(system_prompt="限本次项目")
    role = lead_role(session, config, skills_catalog="设计规约", memory=None)
    normal = role.context((), config.tools_for_mode(False).to_specs())
    assert action in _instruction(normal) and "内部助手甲" in _instruction(normal)
    assert "设计规约" in _instruction(normal)
    assert "ELI5" not in _instruction(normal)
    planned = lead_role(
        session, config, skills_catalog="设计规约", memory=None, active_plan="保存的计划",
    )
    plan = planned.context((), config.tools_for_mode(True).to_specs())
    assert {tool.name for tool in plan.tools} <= PLAN_MODE_ALLOWED_TOOLS
    text = _instruction(plan)
    assert "保存的计划" in text and "WritePlan" in text and "ExitPlanMode" in text
    assert limit in text and "限本次项目" in text
    assert action not in text and "内部助手甲" not in text
    agent = next(tool for tool in plan.tools if tool.name == "Agent")
    assert "general-purpose" not in agent.description and "verification" not in agent.description
    assert "agent_id" not in json.dumps(agent.input_schema)
    schema = Draft202012Validator(agent.input_schema)
    for agent_type in PLAN_MODE_AGENT_TYPES:
        assert schema.is_valid({"agent_type": agent_type, "prompt": "查看已有实现"})
    assert not schema.is_valid({"agent_id": str(uuid4()), "prompt": "查看已有实现"})
    assert not schema.is_valid({"agent_type": "verification", "prompt": "验收"})
    assert not schema.is_valid({"prompt": "未给类型"})
    assert OpenAIClient._encode_response_tools([agent])[0]["parameters"] == agent.input_schema
    assert AnthropicClient._encode_tools([agent])[0]["input_schema"] == agent.input_schema
    assert "agent_id" in config.tools.get("Agent").parameters["properties"]
    for current_role in (role, planned):
        final = current_role.final_context([UserMessage("当前请求")])
        final_text = _instruction(final)
        assert not final.tools and "只能生成答复" in final_text
        assert "限本次项目" in final_text and limit in final_text
        assert ("保存的计划" in final_text) == (current_role is planned)
        for unavailable in (action, "内部助手甲", "设计规约", "WritePlan", "ExitPlanMode"):
            assert unavailable not in final_text


def test_final_request_retains_verification_interpretation_only_with_a_receipt() -> None:
    role = Assistant(today=date(2026, 1, 1))
    content = json.dumps({"report": "VERDICT: PASS", "verdict": "PARTIAL"})
    receipt = ToolResult("review", "Agent", {"agent_type": "verification"}, content)
    final = role.final_context([receipt])
    assert not final.tools and "verdict_note" in _instruction(final)
    assert "不能推翻降级判定" in _instruction(final)
    unrelated = ToolResult("explore", "Agent", {"agent_type": "Explore"}, content)
    assert "verdict_note" not in _instruction(role.final_context([unrelated]))
    assert "verdict_note" not in _instruction(role.final_context([UserMessage(content)]))


def test_sandbox_and_interaction_instructions_follow_actual_tools() -> None:
    tools = builtin_harness().tools
    role = Assistant(today=date(2026, 1, 1), skills_catalog="可选技能", delegate_catalog="协作者")
    read_only = role.context((), tools.only("Read").to_specs())
    text = _instruction(read_only)
    assert "相对路径以会话工作区为基准" in text and "2026-01-01" in text
    assert "AskUserQuestion" not in text and "答复中提出必要问题" in text
    assert "可选技能" not in text and "协作者" not in text
    interactive = role.context((), tools.only("AskUserQuestion").to_specs())
    assert "AskUserQuestion" in _instruction(interactive)
    assert "会话沙箱" not in _instruction(interactive)


def test_lead_refreshes_after_tools_and_excludes_temporary_material_from_history(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = Mock(id=uuid4(), model_name=None, system_prompt=None)
    turn = Mock(id=uuid4())
    history = [{"role": "user", "content": "先前历史"}]
    current = [{"role": "user", "content": "选第二个"}]
    source = TurnContext(
        history=history, current=current, through_message_id=uuid4(), snapshot_id=None,
    )
    candidate = CompactedHistory(UserMessage("历史摘要"), 300, 10)
    plans = AsyncMock(side_effect=["", "按第二项处理", None, None])
    materials = AsyncMock(side_effect=["账本一", "账本二", "账本三", "账本四"])
    save = AsyncMock(return_value=True)
    monkeypatch.setattr(lead_loop, "AsyncSessionLocal", MagicMock())
    monkeypatch.setattr(lead_loop, "load_turn_context", AsyncMock(return_value=source))
    monkeypatch.setattr(lead_loop, "read_active_plan", plans)
    monkeypatch.setattr(lead_loop, "read_context_material", materials)
    monkeypatch.setattr(lead_loop, "save_turn_snapshot", save)
    model = ResolvedModel(Mock(provider="openai"), ModelSettings("test"))
    config = TurnConfiguration.for_lead(
        None, tools=builtin_harness().tools, subagents=None, model=model,
        context_kind=EXPLORATION_KIND, context_id=uuid4(),
    )
    compact = AsyncMock(side_effect=[None, candidate, None, None])
    execution = Mock(
        configuration=config, team=None, stop_hooks=AsyncMock(return_value=None),
        compaction=SimpleNamespace(maybe_compact=compact),
        run=SimpleNamespace(workspace_id=uuid4(), user_id=uuid4()),
    )
    role = lead_role(session, config, skills_catalog="", memory=None)
    policy = LeadLoopPolicy(
        execution, session=session, turn=turn, rendered_memories=None,
        role=role, budget=Mock(), assembler=Mock(), step=Mock(),
    )

    async def scenario() -> None:
        first = await policy.load_context(LoopRound(0))
        second = await policy.load_context(LoopRound(1))
        third = await policy.load_context(LoopRound(2))
        final = await policy._load_request(final=True)
        assert "尚未创建" in _instruction(first.context)
        assert "尚未创建" not in _instruction(second.context)
        assert "按第二项处理" in _instruction(second.context)
        assert second.context.messages == (
            candidate.message, UserMessage("选第二个"), UserMessage("账本二"),
        )
        assert "apply_draft" not in {spec.name for spec in second.context.tools}
        assert "apply_draft" in {spec.name for spec in third.context.tools}
        assert "Plan Mode 已启用" not in _instruction(third.context)
        assert not final.context.tools
        for request, snapshot in zip(
            (first, second, third, final), ("账本一", "账本二", "账本三", "账本四"), strict=True,
        ):
            assert request.context.messages[-1] == UserMessage(snapshot)
            assert snapshot not in _instruction(request.context)
            breakdown, _ = estimate_context_input(request.context)
            assert request.settings.budget.input_tokens == sum(value for _, value in breakdown)
        policy._assistant_message_id = uuid4()
        monkeypatch.setattr(policy, "_finish", AsyncMock())
        await policy.on_no_tool_calls(LoopRound(2), Mock())

    asyncio.run(scenario())
    assert plans.await_count == materials.await_count == 4
    assert all(call.args[1] == history for call in compact.await_args_list)
    assert save.await_args.args[3] == candidate.rows()
    execution.stop_hooks.assert_awaited_once_with(current)
    assert source.current == [{"role": "user", "content": "选第二个"}]


@pytest.mark.parametrize("final", [False, True])
def test_delivery_refreshes_plan_and_material_alongside_team_mail(
    monkeypatch: pytest.MonkeyPatch, final: bool,
) -> None:
    session = Mock(id=uuid4(), model_name=None, system_prompt=None)
    turn = Mock(id=uuid4())
    user = {"role": "user", "content": "核对订单"}
    mail = {"role": "user", "content": "审查已送达"}
    before = TurnContext(history=[], current=[user], through_message_id=None, snapshot_id=None)
    after = TurnContext(history=[], current=[user, mail], through_message_id=None, snapshot_id=None)
    monkeypatch.setattr(lead_loop, "AsyncSessionLocal", MagicMock())
    monkeypatch.setattr(lead_loop, "load_turn_context", AsyncMock(side_effect=[before, after]))
    monkeypatch.setattr(lead_loop, "read_active_plan", AsyncMock(side_effect=[None, "等待复核"]))
    materials = AsyncMock(side_effect=["旧画布", "最新画布"])
    monkeypatch.setattr(lead_loop, "read_context_material", materials)
    model = ResolvedModel(Mock(provider="openai"), ModelSettings("test"))
    config = TurnConfiguration.for_lead(
        None, tools=builtin_harness().tools, subagents=None, model=model,
        context_kind=EXPLORATION_KIND, context_id=uuid4(),
    )
    team = Mock(
        before_request=AsyncMock(return_value=not final), settle=AsyncMock(return_value=True),
        state=SimpleNamespace(phase="integrating"),
    )
    execution = Mock(
        configuration=config, team=team,
        compaction=SimpleNamespace(maybe_compact=AsyncMock(return_value=None)),
        run=SimpleNamespace(workspace_id=uuid4(), user_id=uuid4()),
    )
    role = lead_role(session, config, skills_catalog="", memory=None)
    policy = LeadLoopPolicy(
        execution, session=session, turn=turn, rendered_memories=None,
        role=role, budget=Mock(), assembler=Mock(), step=Mock(),
    )
    request = asyncio.run(policy._load_request(final=final))
    assert policy._step.defer_answer
    team.before_request.assert_awaited_once_with(before.current)
    assert team.settle.await_count == int(final)
    assert "等待复核" in _instruction(request.context)
    assert "apply_draft" not in {spec.name for spec in request.context.tools}
    assert request.context.messages == (
        UserMessage("核对订单"), UserMessage("审查已送达"), UserMessage("最新画布"),
    )


@pytest.mark.parametrize(
    ("failure", "expected", "attempts"),
    [
        (McpConnectFailed("临时不可达", retryable=True), "请求未发送", 2),
        (McpConnectionLost(), "结果未知", 1),
        (TimeoutError(), "结果未知", 1),
    ],
)
def test_mcp_distinguishes_not_sent_and_unknown_results(
    failure: Exception, expected: str, attempts: int,
) -> None:
    call = AsyncMock(side_effect=failure)
    ref = McpToolRef(uuid4(), "test", 1, "save", "mcp__test__save", "schema")
    tool = McpTool(
        ref=ref, description="保存", parameters={}, policy=Mock(), call=call,
        call_timeout=10, max_output_chars=100,
    )
    result = asyncio.run(tool.execute({}, ToolContext(session_id=uuid4())))
    assert result.is_error and expected in result.text
    assert call.await_count == attempts
