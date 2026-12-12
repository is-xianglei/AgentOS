"""读取官方模型规格与兼容端点声明的窗口容量。"""

from collections.abc import Awaitable, Callable
from urllib.parse import urlsplit

from pydantic import BaseModel

from core.context_usage import ContextCapacity, ContextMeasurement
from harness.adapters.models.context_usage import (
    RequestBody,
    cached_token_count,
    read_cached_token_count,
)

_ENDPOINT_FIELDS = ("context_length", "context_window", "max_model_len", "max_context_length")

# OpenAI Models API 不提供窗口上限。以下是开发者文档的 Context window 字段，
# 按文档列出的模型 ID 和快照记录：https://developers.openai.com/api/docs/models
_OPENAI_WINDOWS = {
    1_050_000: (
        "gpt-6.3-astra", "gpt-6.2-astra", "gpt-6.2-sol", "gpt-6.1-sol", "gpt-6.1-terra",
        "gpt-6-astra", "gpt-6-sol", "gpt-6-luna", "gpt-6-cyber",
        "gpt-5.6-sol", "gpt-5.6-terra", "gpt-5.6-luna",
        "gpt-5.5", "gpt-5.5-2026-04-23", "gpt-5.5-pro", "gpt-5.5-pro-2026-04-23",
        "gpt-5.4", "gpt-5.4-2026-03-05", "gpt-5.4-pro", "gpt-5.4-pro-2026-03-05",
    ),
    1_047_576: (
        "gpt-4.1", "gpt-4.1-2025-04-14", "gpt-4.1-mini", "gpt-4.1-mini-2025-04-14",
        "gpt-4.1-nano", "gpt-4.1-nano-2025-04-14",
    ),
    400_000: (
        "gpt-5.6-cyber", "gpt-5.4-mini", "gpt-5.4-mini-2026-03-17",
        "gpt-5.4-nano", "gpt-5.4-nano-2026-03-17", "gpt-5.3-codex",
        "gpt-5.2", "gpt-5.2-2025-12-11", "gpt-5.2-pro", "gpt-5.2-pro-2025-12-11", "gpt-5.2-codex",
        "gpt-5.1", "gpt-5.1-2025-11-13", "gpt-5.1-codex", "gpt-5.1-codex-max", "gpt-5.1-codex-mini",
        "gpt-5", "gpt-5-2025-08-07", "gpt-5-pro", "gpt-5-pro-2025-10-06", "gpt-5-codex",
        "gpt-5-mini", "gpt-5-mini-2025-08-07", "gpt-5-nano", "gpt-5-nano-2025-08-07", "chat-latest",
    ),
    200_000: (
        "o3", "o3-2025-04-16", "o3-mini", "o3-mini-2025-01-31", "o3-pro", "o3-pro-2025-06-10",
        "o4-mini", "o4-mini-2025-04-16", "o1", "o1-2024-12-17", "o1-pro", "o1-pro-2025-03-19",
    ),
    128_000: (
        "gpt-4o", "gpt-4o-2024-05-13", "gpt-4o-2024-08-06", "gpt-4o-2024-11-20",
        "gpt-4o-mini", "gpt-4o-mini-2024-07-18", "o1-mini", "o1-mini-2024-09-12",
    ),
}


def is_official_endpoint(base_url: str, host: str) -> bool:
    url = urlsplit(base_url)
    return url.scheme == "https" and url.netloc.lower() in {host, f"{host}:443"}


def openai_context_capacity(base_url: str, model_id: str) -> ContextCapacity | None:
    if not is_official_endpoint(base_url, "api.openai.com"):
        return None
    for tokens, model_ids in _OPENAI_WINDOWS.items():
        if model_id in model_ids:
            return ContextCapacity(tokens, "official_docs")
    return None


async def measure_model_capacity(
    endpoint: tuple[str, str | None],
    model_id: str,
    retrieve: Callable[[str], Awaitable[BaseModel]],
    *,
    official_anthropic: bool = False,
) -> ContextMeasurement | None:
    """读取指定模型的元数据并短期缓存容量。"""
    fields = ("max_input_tokens",) if official_anthropic else _ENDPOINT_FIELDS

    async def read_capacity(request: RequestBody) -> int | None:
        info = await retrieve(request["model"])
        data = info.model_dump()
        for field in fields:
            tokens = data.get(field)
            if type(tokens) is int and tokens > 0:
                return tokens
        return None

    probe = {"model": model_id, "capacity_fields": fields}
    tokens = await cached_token_count(endpoint, probe, read_capacity)
    if tokens is None:
        return None
    source = "official_api" if official_anthropic else "endpoint_metadata"
    return ContextMeasurement(capacity=ContextCapacity(tokens, source))


def cached_model_capacity(
    endpoint: tuple[str, str | None], model_id: str, *, official_anthropic: bool = False,
) -> ContextCapacity | None:
    """复用流式路径已经获取的容量，预览不额外请求模型元数据。"""
    fields = ("max_input_tokens",) if official_anthropic else _ENDPOINT_FIELDS
    probe = {"model": model_id, "capacity_fields": fields}
    tokens = read_cached_token_count(endpoint, probe)
    if tokens is None:
        return None
    source = "official_api" if official_anthropic else "endpoint_metadata"
    return ContextCapacity(tokens, source)
