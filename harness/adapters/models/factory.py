"""解析子代理显式声明的模型覆盖。"""

from harness.domain.roles.subagent import SubAgentSpec


def resolve_subagent_model(spec: SubAgentSpec, override: str | None = None) -> str | None:
    """保留显式模型覆盖；未指定时沿用运行时已解析的工作区模型。"""
    return override or spec.model
