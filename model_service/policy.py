"""思考档位的统一策略。"""

from typing import Any

from core.errors import AgentException

REASONING_KEYS = ("low", "medium", "high", "xhigh", "max")
DEEPSEEK_KEYS = ("low", "high", "max")
DEEPSEEK_ALIASES = {"minimal": "low", "medium": "high", "xhigh": "high", "ultra": "max"}
LEGACY_LEVELS = [{"key": key, "value": key} for key in ("medium", "high", "max")]
MODEL_SCENARIOS = (
    "agent",
    "subagent",
    "subagent_fast",
    "compact",
    "memory_selector",
    "memory_extractor",
    "memory_dream",
    "workflow",
)
DEFAULT_SCENARIO_MAX_TOKENS = {
    "agent": 131072,
    "subagent": 131072,
    "subagent_fast": 131072,
    "compact": 131072,
    "memory_selector": 256,
    "memory_extractor": 4096,
    "memory_dream": 8192,
    "workflow": 131072,
}


def validate_reasoning_config(
    extra: dict[str, Any], provider_type: str, provider: str = "",
) -> None:
    """严格保留上游映射类型，避免把数值预算改成字符串。"""
    if "fast_reasoning_effort" in extra and (
        provider_type != "chat" or extra["fast_reasoning_effort"] != "none"
    ):
        raise AgentException.message("快速参数仅支持对话模型的 none 显式映射", status_code=400)
    enabled = extra.get("supports_reasoning_effort", False)
    levels = extra.get("reasoning_effort_levels")
    default = extra.get("default_reasoning_effort")
    if type(enabled) is not bool:
        raise AgentException.message("多档思考开关必须为布尔值", status_code=400)
    if not enabled:
        if levels is not None or default is not None:
            raise AgentException.message("请先开启多档思考强度再配置档位", status_code=400)
        return
    if provider_type != "chat":
        raise AgentException.message("只有对话模型能配置思考强度", status_code=400)
    if "reasoning_effort_levels" not in extra:
        if default is not None and default not in {row["key"] for row in LEGACY_LEVELS}:
            raise AgentException.message("默认思考档位不在兼容档位中", status_code=400)
        return
    if not isinstance(levels, list) or not 1 <= len(levels) <= 5:
        raise AgentException.message("思考档位须为1至5档", status_code=400)
    keys: list[str] = []
    for level in levels:
        if not isinstance(level, dict):
            raise AgentException.message("思考档位格式不正确", status_code=400)
        key = level.get("key")
        value = level.get("value")
        # 上游映射值可以是正整数（思考预算 token 数）或不带首尾空白的非空短字符串（档位名）。
        # 用 type() 而非 isinstance，避免 True/False 被当作整数接受。
        if type(value) is int:
            valid_value = value > 0
        elif isinstance(value, str):
            valid_value = bool(value) and value == value.strip() and len(value) <= 64
        else:
            valid_value = False
        if key not in REASONING_KEYS or key in keys or not valid_value:
            raise AgentException.message("思考档位或上游映射值无效", status_code=400)
        if resolve_thinking_protocol(provider, extra) == "deepseek":
            if DEEPSEEK_ALIASES.get(value, value) not in DEEPSEEK_KEYS:
                raise AgentException.message(
                    "DeepSeek 思考档位仅支持 low、high、max", status_code=400,
                )
        keys.append(key)
    if default not in keys:
        raise AgentException.message("默认思考档位必须在已配置档位中", status_code=400)


def resolve_thinking_protocol(provider: str, extra: dict[str, Any]) -> str:
    """确定开关思考所用的参数协议：优先用显式配置，否则按供应商推断。

    快速档位的能力判断和客户端构造必须使用同一套推断规则，因此集中在这里。
    """
    configured = extra.get("thinking_protocol")
    if configured:
        return configured
    if provider == "deepseek":
        return "deepseek"
    if provider == "openai":
        return "openai"
    return "chat_template"


def fast_capabilities(provider: str, extra: dict[str, Any]) -> dict[str, Any]:
    """快速档位的实际行为：前端据此提示 fast 档是关闭思考（disabled）还是沿用模型默认（model_default）。

    原生 reasoning_effort 协议未声明 none 映射时关不掉思考。
    """
    protocol = resolve_thinking_protocol(provider, extra)
    # Anthropic 和非 openai 协议都能显式关闭思考；openai 协议需要配置 none 映射才能关闭。
    disabled = provider == "anthropic" or protocol != "openai" or (
        extra.get("fast_reasoning_effort") == "none"
    )
    return {"fast_behavior": "disabled" if disabled else "model_default"}


def effective_reasoning_config(provider: str, extra: dict[str, Any]) -> dict[str, Any]:
    """按 DeepSeek 实际接收的档位合并别名，兼容已保存的五档配置，不修改 ORM。"""
    if resolve_thinking_protocol(provider, extra) != "deepseek":
        return extra
    if not extra.get("supports_reasoning_effort"):
        return extra
    default_key = extra.get("default_reasoning_effort", "high")
    default = default_key
    enabled: set[str] = set()
    configured = extra.get("reasoning_effort_levels")
    if configured is None:
        enabled.update(DEEPSEEK_KEYS)
    else:
        for item in configured:
            value = item["value"]
            key = DEEPSEEK_ALIASES.get(value, value)
            # 旧自定义映射不应导致整个工作区的模型列表读取失败。
            if key not in DEEPSEEK_KEYS:
                return extra
            enabled.add(key)
            if item["key"] == default_key:
                default = key
    levels = [{"key": key, "value": key} for key in DEEPSEEK_KEYS if key in enabled]
    return {
        **extra,
        "reasoning_effort_levels": levels,
        "default_reasoning_effort": DEEPSEEK_ALIASES.get(default, default),
    }


def reasoning_capabilities(extra: dict[str, Any], provider: str = "") -> dict[str, Any]:
    """读取模型的思考档位能力；开启但未配置档位时沿用 medium/high/max 兼容档位。"""
    extra = effective_reasoning_config(provider, extra)
    enabled = bool(extra.get("supports_reasoning_effort"))
    levels = extra.get("reasoning_effort_levels", LEGACY_LEVELS) if enabled else []
    default = extra.get("default_reasoning_effort", "medium")
    if levels and default not in {item["key"] for item in levels}:
        default = levels[0]["key"]
    return {
        "supports_reasoning_effort": enabled,
        "reasoning_effort_levels": levels,
        "default_reasoning_effort": default,
        "reasoning_effort_configured": "reasoning_effort_levels" in extra,
    }


def normalize_effort(extra: dict[str, Any], effort: str, provider: str = "") -> str:
    """把请求的思考强度收敛到模型实际支持的档位，不支持时回落到模型默认档位。"""
    if effort == "fast":
        return "fast"
    policy = reasoning_capabilities(extra, provider)
    if resolve_thinking_protocol(provider, extra) == "deepseek":
        effort = DEEPSEEK_ALIASES.get(effort, effort)
    if not policy["supports_reasoning_effort"]:
        return "medium"
    keys = {level["key"] for level in policy["reasoning_effort_levels"]}
    return effort if effort in keys else policy["default_reasoning_effort"]
