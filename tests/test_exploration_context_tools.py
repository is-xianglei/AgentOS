"""回合配置的上下文工具包可见性测试。"""

from __future__ import annotations

from harness.adapters.tools.builtin_provider import builtin_tool_set
from ontology.exploration import EXPLORATION_TOOLS
from runtime.turn_config import TurnConfiguration


def _config(**kwargs) -> TurnConfiguration:
    return TurnConfiguration.for_lead(
        None,
        tools=builtin_tool_set(),
        subagents=None,
        **kwargs,
    )


def test_exploration_tools_hidden_without_active_context():
    config = _config()
    assert set(EXPLORATION_TOOLS).isdisjoint(config.tools.names)
    assert config.context_prompt is None


def test_active_context_adds_pack_and_prompt_only():
    config = _config(
        context_kind="ontology_exploration",
        context_id=7,
        context_state={
            "ontology_name": "订单履约",
            "version_number": "v0.1",
            "canvas": {"objects": [], "behaviors": []},
        },
    )
    assert set(EXPLORATION_TOOLS) <= config.tools.names
    assert "业务澄清工作台" in (config.context_prompt or "")
    assert "质量门" in (config.context_prompt or "")
    # 全局工具照常可用，别的领域工具不会因为上下文出现。
    assert "TaskCreate" in config.tools.names
    assert "OntologyList" not in config.tools.names
    assert config.tools.policy_for("apply_draft").requires_approval is True


def test_unknown_context_kind_does_not_leak_tools():
    config = _config(context_kind="pipeline_steward")
    assert set(EXPLORATION_TOOLS).isdisjoint(config.tools.names)
    assert config.context_prompt is None
