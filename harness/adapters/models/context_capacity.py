"""仅从实际调用模型的元数据读取上下文窗口，供预算、生成和模型探测共用。"""

import asyncio
import logging
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Literal
from urllib.parse import urlsplit

from anthropic import APIStatusError as AnthropicStatusError
from anthropic import AsyncAnthropic
from openai import APIStatusError as OpenAIStatusError
from openai import AsyncOpenAI

from core.context_usage import ContextCapacity, ContextCapacitySource, ContextMeasurement
from harness.adapters.models.context_usage import (
    Endpoint,
    RequestBody,
    cached_token_count,
    read_cached_token_count,
)

logger = logging.getLogger(__name__)
_METADATA_TIMEOUT = 1.0
_MISSING_CAPACITY_TTL = 30.0
# 优先取总窗口。仅声明输入窗口时保守地在其中预留输出，不能用输出上限推算容量。
_WINDOW_FIELDS = (
    "context_length", "context_window", "max_model_len", "max_context_length", "max_input_tokens",
)


def metadata_context_length(metadata: Mapping[str, object]) -> int | None:
    for name in _WINDOW_FIELDS:
        tokens = metadata.get(name)
        if type(tokens) is int and tokens > 0:
            return tokens
    return None


def find_model_metadata(data: object, model_id: str) -> dict[str, Any]:
    """兼容三种列表形状，只接受服务返回的指定模型。"""
    rows = data
    if isinstance(rows, dict):
        rows = rows.get("data", rows.get("models"))
    if not isinstance(rows, list):
        raise TypeError("模型元数据列表格式错误")
    for row in rows:
        if isinstance(row, dict) and (row.get("id") or row.get("name")) == model_id:
            return row
    return {}


async def _read_capacity(client: AsyncAnthropic | AsyncOpenAI, model_id: str) -> int | None:
    """优先查模型详情。部分兼容服务只在模型列表中返回窗口，列表必须匹配模型名。"""
    models = client.models.with_raw_response
    try:
        detail = await models.retrieve(model_id)
    except (AnthropicStatusError, OpenAIStatusError) as exc:
        if exc.status_code not in {404, 405, 501}:
            raise
    else:
        # 直接读取 JSON，保留 SDK 标准类型之外的扩展字段和原始类型。
        try:
            metadata = detail.http_response.json()
        except ValueError:
            # 部分仅支持列表的网关会为未知路径返回 HTML。
            metadata = None
        if isinstance(metadata, dict):
            tokens = metadata_context_length(metadata)
            if tokens is not None:
                return tokens

    listing = await models.list()
    metadata = find_model_metadata(listing.http_response.json(), model_id)
    return metadata_context_length(metadata)


@dataclass(frozen=True)
class ModelCapacityReader:
    """每个客户端持有自己的连接信息，同一端点的不同模型及协议分别缓存。"""

    provider: Literal["openai", "anthropic"]
    endpoint: Endpoint = field(repr=False)

    @property
    def source(self) -> ContextCapacitySource:
        base_url = self.endpoint[0]
        if not base_url:
            return "official_api"
        host = "api.anthropic.com" if self.provider == "anthropic" else "api.openai.com"
        url = urlsplit(base_url)
        if url.scheme == "https" and url.netloc.lower() in {host, f"{host}:443"}:
            return "official_api"
        return "endpoint_metadata"

    async def probe(
        self, model_id: str, *, timeout: float = _METADATA_TIMEOUT,
    ) -> int | None:
        """主动探测使用新连接，调用方决定超时和失败处理策略。"""
        base_url, api_key = self.endpoint
        if self.provider == "anthropic":
            async with AsyncAnthropic(
                base_url=base_url, api_key=api_key, max_retries=0, timeout=timeout,
            ) as anthropic:
                return await _read_capacity(anthropic, model_id)
        async with AsyncOpenAI(
            base_url=base_url, api_key=api_key, max_retries=0, timeout=timeout,
        ) as openai:
            return await _read_capacity(openai, model_id)

    def cached(self, model_id: str) -> ContextCapacity | None:
        """直接流式调用时，已缓存的容量可以在首个内容块之前发出。"""
        probe = {"model": model_id, "capacity_provider": self.provider}
        tokens = read_cached_token_count(self.endpoint, probe)
        if tokens is None:
            return None
        return ContextCapacity(tokens, self.source)

    async def fetch(
        self, model_id: str, *, client: AsyncAnthropic | AsyncOpenAI | None = None,
    ) -> ContextCapacity | None:
        """详情和列表共享一次等待时限。查询失败只影响容量，短暂缓存空结果。"""
        async def read(request: RequestBody) -> int | None:
            try:
                async with asyncio.timeout(_METADATA_TIMEOUT):
                    if client is not None:
                        return await _read_capacity(client, request["model"])
                    return await self.probe(request["model"])
            except Exception as exc:  # noqa: BLE001
                # 上游异常正文可能含有凭据，仅记录模型、异常类型和状态码。
                logger.debug(
                    "读取上下文容量失败",
                    extra={
                        "model_id": model_id,
                        "error_type": type(exc).__name__,
                        "status_code": getattr(exc, "status_code", None),
                    },
                )
                return None

        probe = {"model": model_id, "capacity_provider": self.provider}
        tokens = await cached_token_count(
            self.endpoint, probe, read, missing_ttl=_MISSING_CAPACITY_TTL,
        )
        if tokens is None:
            return None
        return ContextCapacity(tokens, self.source)

    async def measure(
        self, model_id: str, client: AsyncAnthropic | AsyncOpenAI,
    ) -> ContextMeasurement | None:
        capacity = await self.fetch(model_id, client=client)
        if capacity is None:
            return None
        return ContextMeasurement(capacity=capacity)
