"""LLM 客户端工厂:按全局 provider 与场景档位创建客户端。

模型解析在本层完成(场景覆盖 > provider 主模型,2 层回落),客户端构造时
收到的已是解析好的模型,不再自行读配置。provider 未配置、取值不支持、
api_key 缺失、模型解析不出时一律抛中文 AgentException,不做静默兜底。
"""

from core.config import settings
from core.errors import AgentException
from harness.adapters.models.anthropic_client import AnthropicClient
from harness.adapters.models.openai_client import OpenAIClient
from harness.domain.roles.subagent import SubAgentSpec

_SUPPORTED_PROVIDERS = ("anthropic", "openai")

# 已注册场景,与 Settings 中 {provider}_{scenario}_model 字段一一对应;
# 场景拼错属编码错误,直接抛错而非静默回落主模型。
_KNOWN_SCENARIOS = frozenset(
    {
        "agent",
        "subagent",
        "subagent_fast",
        "compact",
        "memory_selector",
        "memory_extractor",
        "memory_dream",
        "workflow",
    }
)


def _blank_to_none(value: str | None) -> str | None:
    """把 None / 空串 / 纯空白统一归一成 None(.env 留空的键会读成空串)。"""
    if value is None:
        return None
    stripped = value.strip()
    return stripped or None


def _require_provider() -> str:
    """读取并校验全局 provider,未配置或不支持时抛中文错误。"""
    provider = _blank_to_none(settings.llm_provider)
    if not provider:
        raise AgentException.message(
            "未配置 LLM provider，请在 .env 中设置 AGENTOS_LLM_PROVIDER"
            "（可选值：anthropic / openai）"
        )
    if provider not in _SUPPORTED_PROVIDERS:
        raise AgentException.message(
            f"不支持的 LLM provider：{provider}，可选值：anthropic / openai"
        )
    return provider


def _resolve_model(provider: str, scenario: str | None) -> str:
    """按「场景覆盖 > provider 主模型」解析模型,两级都为空则抛中文错误。

    场景覆盖未配置时回落主模型是既定语义(覆盖本就是可选项);
    主模型也未配置属必填项缺失,直接抛错,不存在硬编码模型兜底。
    """
    if scenario is not None:
        if scenario not in _KNOWN_SCENARIOS:
            raise AgentException.message(
                f"未知的 LLM 场景：{scenario}，"
                f"可选值：{'、'.join(sorted(_KNOWN_SCENARIOS))}"
            )
        scenario_model = _blank_to_none(getattr(settings, f"{provider}_{scenario}_model"))
        if scenario_model:
            return scenario_model

    model = _blank_to_none(getattr(settings, f"{provider}_model"))
    if not model:
        raise AgentException.message(
            f"未配置 {provider} 的模型，请设置 AGENTOS_{provider.upper()}_MODEL，"
            f"或为该场景设置 AGENTOS_{provider.upper()}_<SCENARIO>_MODEL"
        )
    return model


def resolve_scenario_model(scenario: str | None = None) -> str:
    """解析当前 provider 下指定场景最终生效的模型名。

    供只需模型名而不新建客户端的调用方使用(如 SubAgent 速度档的逐调用覆盖、
    Memory Job 入队时冻结模型)。校验规则与 create_model_client 一致。
    """
    return _resolve_model(_require_provider(), scenario)


def resolve_subagent_model(spec: SubAgentSpec, override: str | None = None) -> str | None:
    """按优先级定出子代理本次调用使用的模型,None 表示继承客户端的档位模型。

    优先级:显式入参 > spec 固定声明 > 场景档位解析(仅速度档)。
    默认档返回 None:SubAgentRunner 的客户端已按 subagent 场景解析过模型
    ({provider}_subagent_model → {provider}_model),无需重复解析。
    速度档按 {provider}_subagent_fast_model → {provider}_model 两层回落,
    在调用时惰性解析而非导入期,避免 provider 未配置时崩掉模块导入。
    .env 里留空的键会被读成空串,一律归一成 None,避免把 "" 当模型名发给 API。
    """
    explicit = _blank_to_none(override) or _blank_to_none(spec.model)
    if explicit is not None:
        return explicit
    if spec.model_scenario != "subagent":
        return resolve_scenario_model(spec.model_scenario)
    return None


def create_model_client(scenario: str | None = None) -> AnthropicClient | OpenAIClient:
    """按 .env 的全局 provider 创建客户端,场景解析出的模型作为客户端的默认模型名。

    Args:
        scenario: 场景标识(agent/subagent/subagent_fast/compact/
                  memory_selector/memory_extractor/memory_dream/workflow),
                  None 表示直接使用 provider 主模型。

    Returns:
        AnthropicClient 或 OpenAIClient;只带端点配置,思考强度与输出上限按调用经
        ModelSettings 传入,未指定思考强度时沿用 .env 的 {provider}_thinking_*。
    """
    provider = _require_provider()
    model = _resolve_model(provider, scenario)

    if provider == "anthropic":
        api_key = _blank_to_none(settings.anthropic_api_key)
        if not api_key:
            raise AgentException.message(
                "LLM provider 为 anthropic，但未配置 AGENTOS_ANTHROPIC_API_KEY"
            )
        return AnthropicClient(
            model=model,
            api_key=api_key,
            base_url=settings.anthropic_base_url,
            max_retries=settings.anthropic_max_retries,
            timeout=settings.anthropic_timeout_seconds,
        )

    # _require_provider 已保证取值合法,走到这里只能是 openai。
    api_key = _blank_to_none(settings.openai_api_key)
    if not api_key:
        raise AgentException.message(
            "LLM provider 为 openai，但未配置 AGENTOS_OPENAI_API_KEY"
        )
    return OpenAIClient(
        model=model,
        api_key=api_key,
        base_url=settings.openai_base_url,
        reasoning_source="env:openai",
        max_retries=settings.openai_max_retries,
        timeout=settings.openai_timeout_seconds,
    )
