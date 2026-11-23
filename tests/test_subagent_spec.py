"""SubAgentSpec.runtime_name 与 public_name 的回归测试。

runtime_name 是子代理的运行标识(运行记录、事件、权限、日志共用)。内置 spec 不传
display_name 时必须逐字节回落到 agent_type 枚举值,保证改造前后行为一致;
动态构造的 spec(如 workflow 成员)传入 display_name 后以其为标识。
public_name 是子运行的显示名:数据库 Agent 取 agents.name 原文(不带前缀、不截断),
内置子代理取 agent_type 值;agent_id 与 agent_name 同有同无,构造时校验。
"""

import pytest

from agent.service import AgentRuntimeConfig
from core.errors import AgentException
from harness.adapters.tools.builtin.agent import (
    DELEGATE_DISPLAY_NAME_MAX_LENGTH,
    DELEGATE_DISPLAY_NAME_PREFIX,
)
from harness.app.subagent_catalog import build_agent_spec, build_teammate_spec, get_subagent_spec
from harness.domain.roles.subagent import AgentType, SubAgentSpec
from runtime.workflow import build_member_display_name


@pytest.mark.parametrize("agent_type", list(AgentType))
def test_builtin_spec_runtime_name_falls_back_to_enum_value(agent_type: AgentType) -> None:
    spec = get_subagent_spec(agent_type)
    assert spec.display_name == ""
    assert spec.runtime_name == agent_type.value
    # 内置 spec 不携带数据库 Agent 主键,事件与运行记录形状保持原样。
    assert spec.agent_id is None


def test_explore_spec_runtime_name_is_explore() -> None:
    assert get_subagent_spec(AgentType.EXPLORE).runtime_name == "Explore"


def test_display_name_overrides_runtime_name() -> None:
    spec = SubAgentSpec(
        agent_type=AgentType.GENERAL_PURPOSE,
        system_prompt="测试用人格",
        display_name="wf-测试",
    )
    assert spec.runtime_name == "wf-测试"
    # agent_type 只表示能力档位,不受 display_name 影响。
    assert spec.agent_type is AgentType.GENERAL_PURPOSE


def test_spec_agent_id_is_readable_when_provided() -> None:
    spec = SubAgentSpec(
        agent_type=AgentType.GENERAL_PURPOSE,
        system_prompt="测试用人格",
        display_name="wf-测试",
        agent_id=7,
        agent_name="测试",
    )
    assert spec.agent_id == 7
    assert spec.agent_name == "测试"


@pytest.mark.parametrize(
    ("agent_id", "agent_name"),
    [(7, ""), (None, "审稿人")],
    ids=["agent_id_without_name", "name_without_agent_id"],
)
def test_db_agent_spec_requires_agent_name(agent_id: int | None, agent_name: str) -> None:
    """agent_id 与 agent_name 必须同时有或同时无:只给一个在构造时就抛错,不留到运行时。"""
    with pytest.raises(AgentException) as exc_info:
        SubAgentSpec(
            agent_type=AgentType.GENERAL_PURPOSE,
            system_prompt="测试用人格",
            display_name="wf-测试",
            agent_id=agent_id,
            agent_name=agent_name,
        )
    assert exc_info.value.message == "子代理规格的 agent_id 与 agent_name 必须同时提供或同时为空"


def _config(name: str) -> AgentRuntimeConfig:
    return AgentRuntimeConfig(
        agent_id=7,
        system_prompt="你是审稿人",
        model_name=None,
        tool_runtime_names=("Read",),
        skill_ids=(),
        skill_names=(),
        name=name,
        description=None,
    )


def test_build_agent_spec_takes_agent_name_from_config() -> None:
    """agent_name 取 config.name 原文:不带前缀、不截断;display_name 仍是带前缀(并截断)的运行标识。"""
    long_name = "审" * 128
    delegate_display = f"{DELEGATE_DISPLAY_NAME_PREFIX}{long_name}"[
        :DELEGATE_DISPLAY_NAME_MAX_LENGTH
    ]
    delegate = build_agent_spec(
        _config(long_name), display_name=delegate_display, tool_profile="delegate"
    )
    member = build_agent_spec(
        _config(long_name),
        display_name=build_member_display_name(long_name),
        tool_profile="workflow_node",
    )

    for spec, prefix in ((delegate, "delegate-"), (member, "wf-")):
        assert spec.agent_id == 7
        assert spec.agent_name == long_name
        assert spec.public_name == long_name
        assert spec.runtime_name.startswith(prefix)
        assert len(spec.runtime_name) == 120


def test_build_teammate_spec_takes_agent_name_from_config() -> None:
    """自建 Agent 当队友同样带 agent_id,显示名一并取 config.name,运行标识照旧带 teammate- 前缀。"""
    spec = build_teammate_spec(_config("审稿人"))

    assert (spec.agent_id, spec.agent_name, spec.public_name) == (7, "审稿人", "审稿人")
    assert spec.runtime_name == "teammate-审稿人"


@pytest.mark.parametrize("agent_type", list(AgentType))
def test_builtin_spec_public_name_is_agent_type(agent_type: AgentType) -> None:
    spec = get_subagent_spec(agent_type)

    assert spec.agent_name == ""
    assert spec.public_name == agent_type.value
