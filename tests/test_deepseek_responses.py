"""通过本地 HTTP 替身验证 DeepSeek 接入及跨供应商的历史回放。"""

import asyncio
import json
from dataclasses import replace
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid7

import httpx2
import pytest
from openai import AsyncOpenAI
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from harness.adapters.models import openai_client
from harness.adapters.models.anthropic_client import AnthropicClient, _extract_thinking
from harness.adapters.models.builder import build_resolved_model
from harness.adapters.models.openai_client import OpenAIClient
from harness.app.ports import Effort, ModelEventKind
from harness.domain.context import Context
from harness.domain.messages import AssistantMessage, ThinkingBlock, ToolCall, ToolResult, UserMessage
from model_service import actions
from model_service.policy import (
    REASONING_KEYS,
    normalize_effort,
    reasoning_capabilities,
    validate_reasoning_config,
)
from model_service.schemas import ReasoningProbeRequest
from model_service.service import ProviderEndpoint


@pytest.fixture
def endpoint() -> ProviderEndpoint:
    extra = {
        "supports_reasoning_effort": True,
        "reasoning_effort_levels": [{"key": key, "value": key} for key in REASONING_KEYS],
        "default_reasoning_effort": "high",
    }
    return ProviderEndpoint(
        uuid7(), uuid7(), "deepseek", "chat", f"https://{uuid7()}.invalid/v1",
        "fake", "deepseek-flash", extra,
    )


def test_deepseek_discovery_and_probe(monkeypatch: pytest.MonkeyPatch) -> None:
    probe = ReasoningProbeRequest(
        provider="deepseek", base_url="https://model.invalid/v1",
        api_key=SecretStr("fake"), model_name="deepseek-flash",
    )
    effort = {"supported_levels": ["none", *REASONING_KEYS], "default_level": "high"}
    rows = {probe.model_name: {"effort": effort}}
    monkeypatch.setattr(actions, "_model_metadata", AsyncMock(return_value=rows))
    active = AsyncMock()
    monkeypatch.setattr(actions, "_probe_chat", active)
    db = AsyncSession()
    models = asyncio.run(actions.detect_models(db, uuid7(), probe))
    passive = asyncio.run(actions.detect_reasoning(db, uuid7(), probe))
    assert passive == models[0].reasoning
    active.assert_not_awaited()
    probe.active = True
    result = asyncio.run(actions.detect_reasoning(db, uuid7(), probe))
    assert result["levels"] == passive["levels"]
    assert result["default"] == passive["default"] == "high"
    assert list(result["statuses"]) == ["low", "high", "max"]
    assert [call.args[1] for call in active.await_args_list] == [
        Effort.LOW, Effort.HIGH, Effort.MAX,
    ]


def test_saved_deepseek_levels_are_normalized_without_mutation(endpoint: ProviderEndpoint) -> None:
    extra = endpoint.extra_config
    extra["default_reasoning_effort"] = "xhigh"
    policy = reasoning_capabilities(extra, "deepseek")
    assert [row["key"] for row in policy["reasoning_effort_levels"]] == ["low", "high", "max"]
    assert policy["default_reasoning_effort"] == "high"
    assert normalize_effort(extra, "xhigh", "deepseek") == "high"
    assert normalize_effort(extra, "xhigh", "openai") == "xhigh"
    assert len(extra["reasoning_effort_levels"]) == 5
    assert extra["default_reasoning_effort"] == "xhigh"


def test_invalid_deepseek_mapping_is_rejected_on_save(endpoint: ProviderEndpoint) -> None:
    extra = endpoint.extra_config
    extra["reasoning_effort_levels"][0]["value"] = 2048
    with pytest.raises(AgentException, match="DeepSeek"):
        validate_reasoning_config(extra, "chat", "deepseek")
    validate_reasoning_config(extra, "chat", "anthropic")


@pytest.mark.parametrize(
    ("effort", "expected"),
    [
        (Effort.FAST, "none"), (Effort.LOW, "low"), (Effort.MEDIUM, "high"),
        (Effort.HIGH, "high"), (Effort.XHIGH, "high"), (Effort.MAX, "max"),
    ],
)
def test_responses_sdk_and_tool_replay(
    monkeypatch: pytest.MonkeyPatch, endpoint: ProviderEndpoint, effort: Effort, expected: str,
) -> None:
    resolved = build_resolved_model(endpoint, effort, 131072)
    client = resolved.client
    assert isinstance(client, OpenAIClient)
    calls: list[str] = []
    reasoning = {"type": "reasoning", "content": [{"type": "reasoning_text", "text": "计划"}]}
    tool = {"type": "function_call", "name": "read", "call_id": "call_1", "arguments": "{}"}

    def respond(request: httpx2.Request) -> httpx2.Response:
        calls.append(request.url.path)
        body = json.loads(request.content)
        assert body["reasoning"] == {"effort": expected}
        assert not {"thinking", "reasoning_effort", "include"} & body.keys()
        assert body["input"] == [
            {"role": "assistant", "content": "GPT 正文"},
            {"role": "assistant", "content": "Claude 正文"},
            {"role": "user", "content": "继续"},
        ]
        if request.url.path.endswith("/input_tokens"):
            return httpx2.Response(200, json={"input_tokens": 12})
        assert body["stream"] and body["store"] is False
        event = {"type": "response.completed", "response": {"output": [reasoning, tool]}}
        return httpx2.Response(
            200, headers={"content-type": "text/event-stream"},
            content=f"data: {json.dumps(event)}\n\n".encode(),
        )

    def sdk(**kwargs: Any) -> AsyncOpenAI:
        http = httpx2.AsyncClient(transport=httpx2.MockTransport(respond))
        return AsyncOpenAI(http_client=http, **kwargs)

    monkeypatch.setattr(openai_client, "AsyncOpenAI", sdk)
    gpt = ThinkingBlock("GPT 推理", "rs_old", "opaque", source="openai")
    old = ThinkingBlock("历史思考", "old_signature")
    claude = ThinkingBlock("Claude 思考", "signed", source="anthropic")
    history = (
        AssistantMessage.from_turn("GPT 正文", [], [gpt, old]),
        AssistantMessage.from_turn("Claude 正文", [], [claude]),
        UserMessage("继续"),
    )
    context: Context[None] = Context(None, history)

    async def run() -> None:
        assert await client.count_context_input(context, resolved.settings) == 12
        events = [event async for event in client.stream(context, resolved.settings)]
        result = next(event.result for event in events if event.kind == ModelEventKind.TURN_RESULT)
        assert result and result.thinking
        assert result.thinking[0].source == f"deepseek:{endpoint.provider_id}"
        assistant = AssistantMessage.from_turn(result.text, result.tool_calls, result.thinking)
        saved = AssistantMessage.from_content(assistant.to_content())
        messages = (saved, ToolResult("call_1", "read", {}, "ok"))
        encoded = client._encode_response_input(messages)
        assert encoded[0] == reasoning
        assert encoded[1]["call_id"] == encoded[2]["call_id"] == "call_1"
        assert encoded[2]["output"] == "ok"
        assert client._encode_messages(messages)[0]["reasoning_content"] == "计划"
        other = build_resolved_model(
            replace(endpoint, provider_id=uuid7()), effort, 131072
        ).client
        assert isinstance(other, OpenAIClient)
        assert other._encode_response_input(messages) == encoded[1:]
        assert "reasoning_content" not in other._encode_messages(messages)[0]

    asyncio.run(run())
    assert calls == ["/v1/responses/input_tokens", "/v1/responses"]
    if effort == Effort.HIGH:
        assert client._thinking_kwargs(effort)["reasoning_effort"] == "high"


def test_reverse_switch_keeps_only_matching_reasoning() -> None:
    gpt = ThinkingBlock("推理", "rs_gpt", "encrypted", source="openai")
    deepseek = ThinkingBlock("思考", "ds_id", source="deepseek")
    blocks = [{"type": "thinking", "thinking": "分析", "signature": "signed"}]
    claude = _extract_thinking(blocks)
    call = ToolCall("call_2", "read")
    answer = AssistantMessage.from_turn("正文", [call], [gpt, deepseek, *claude])
    messages = (answer, ToolResult("call_2", "read", {}, "ok"))
    client = OpenAIClient("gpt", api_key="fake", thinking_protocol="openai")
    encoded = client._encode_response_input(messages)
    assert encoded[0]["encrypted_content"] == "encrypted"
    assert len(encoded) == 4 and encoded[1]["content"] == "正文"
    native = AnthropicClient._encode_messages(messages)
    assert native[0]["content"][0] == blocks[0]
    assert len(native[0]["content"]) == 3
    assert native[1]["content"][0]["tool_use_id"] == "call_2"
