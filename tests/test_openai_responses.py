"""OpenAI Responses API 的请求编码与流事件适配测试。"""

import asyncio
from types import SimpleNamespace
from typing import Any
from uuid import uuid7

import pytest

import harness.adapters.models.openai_client as openai_client_module
from core.errors import AgentException
from harness.adapters.models.openai_client import (
    OpenAIClient,
    _OpenAIResponsesAdapter,
)
from harness.app.ports import ModelCallError, ModelEventKind, ModelSettings
from harness.domain.context import Context, ToolSpec
from harness.domain.messages import (
    ArtifactReference,
    AssistantMessage,
    ThinkingBlock,
    ToolCall,
    ToolResult,
    UserMessage,
)


def test_responses_input_encodes_messages_tools_and_images() -> None:
    image = ArtifactReference(
        artifact_id=uuid7(),
        filename="diagram.png",
        content_type="image/png",
        data=b"image-data",
    )
    messages = (
        UserMessage(text="请检查", artifacts=(image,)),
        AssistantMessage.from_turn(
            "我先查询",
            [ToolCall(id="call-1", tool_name="search", arguments={"query": "abc"})],
            [
                ThinkingBlock(
                    text="先分析需求",
                    signature="rs_1",
                    redacted_data="encrypted-reasoning",
                )
            ],
        ),
        ToolResult(
            tool_call_id="call-1",
            tool_name="search",
            arguments={"query": "abc"},
            content="无结果",
            is_error=True,
        ),
    )

    encoded = OpenAIClient._encode_response_input(messages)

    assert encoded[0]["role"] == "user"
    assert encoded[0]["content"][0] == {"type": "input_text", "text": "请检查"}
    assert encoded[0]["content"][2] == {
        "type": "input_image",
        "image_url": "data:image/png;base64,aW1hZ2UtZGF0YQ==",
    }
    assert encoded[1] == {
        "type": "reasoning",
        "id": "rs_1",
        "summary": [{"type": "summary_text", "text": "先分析需求"}],
        "content": [{"type": "reasoning_text", "text": "先分析需求"}],
        "encrypted_content": "encrypted-reasoning",
    }
    assert encoded[2] == {"role": "assistant", "content": "我先查询"}
    assert encoded[3] == {
        "type": "function_call",
        "call_id": "call-1",
        "name": "search",
        "arguments": '{"query": "abc"}',
    }
    assert encoded[4] == {
        "type": "function_call_output",
        "call_id": "call-1",
        "output": "[工具执行失败] 无结果",
    }
    assert OpenAIClient._encode_response_tools(
        [ToolSpec(name="search", description="搜索", input_schema={"type": "object"})]
    ) == [
        {
            "type": "function",
            "name": "search",
            "description": "搜索",
            "parameters": {"type": "object"},
            "strict": False,
        }
    ]


def test_responses_adapter_builds_text_tool_call_and_usage() -> None:
    adapter = _OpenAIResponsesAdapter()
    events = []
    events.extend(
        adapter.adapt(
            {
                "type": "response.reasoning_text.delta",
                "item_id": "rs_1",
                "output_index": 0,
                "delta": "准备调用工具。",
            }
        )
    )
    events.extend(
        adapter.adapt(
            {
                "type": "response.output_text.delta",
                "delta": "我来查一下。",
            }
        )
    )
    events.extend(
        adapter.adapt(
            {
                "type": "response.output_item.added",
                "output_index": 1,
                "item": {
                    "type": "function_call",
                    "id": "fc-1",
                    "call_id": "call-1",
                    "name": "search",
                    "arguments": "",
                },
            }
        )
    )
    events.extend(
        adapter.adapt(
            {
                "type": "response.function_call_arguments.delta",
                "output_index": 1,
                "item_id": "fc-1",
                "delta": '{"query":',
            }
        )
    )
    events.extend(
        adapter.adapt(
            {
                "type": "response.function_call_arguments.done",
                "output_index": 1,
                "item_id": "fc-1",
                "arguments": '{"query":"weather"}',
            }
        )
    )
    events.extend(
        adapter.adapt(
            {
                "type": "response.completed",
                "response": {
                    "output": [
                        {
                            "type": "reasoning",
                            "id": "rs_1",
                            "content": [
                                {"type": "reasoning_text", "text": "准备调用工具。"}
                            ],
                            "encrypted_content": "sealed-reasoning",
                        },
                        {
                            "type": "message",
                            "content": [{"type": "output_text", "text": "我来查一下。"}],
                        },
                        {
                            "type": "function_call",
                            "call_id": "call-1",
                            "name": "search",
                            "arguments": '{"query":"weather"}',
                        },
                    ],
                    "usage": {
                        "input_tokens": 12,
                        "output_tokens": 9,
                        "input_tokens_details": {"cached_tokens": 3},
                    },
                },
            }
        )
    )
    events.extend(adapter.finalize())

    assert events[-1].kind is ModelEventKind.TURN_RESULT
    result = events[-1].result
    assert result is not None
    assert result.text == "我来查一下。"
    assert result.thinking == [
        ThinkingBlock(
            text="准备调用工具。",
            signature="rs_1",
            redacted_data="sealed-reasoning",
        )
    ]
    assert result.tool_calls == [
        ToolCall(id="call-1", tool_name="search", arguments={"query": "weather"})
    ]
    assert result.usage is not None
    assert result.usage.input_tokens == 12
    assert result.usage.output_tokens == 9
    assert result.usage.cache_read_input_tokens == 3
    assert result.stop_reason == "tool_calls"
    assert any(event.kind is ModelEventKind.TOOL_USE for event in events)


def test_responses_adapter_maps_incomplete_and_rejects_bad_tool_json() -> None:
    incomplete = _OpenAIResponsesAdapter()
    incomplete.adapt(
        {
            "type": "response.incomplete",
            "response": {
                "output": [],
                "incomplete_details": {"reason": "max_output_tokens"},
            },
        }
    )
    terminal = incomplete.finalize()[0]
    assert terminal.result is not None
    assert terminal.result.stop_reason == "length"

    malformed = _OpenAIResponsesAdapter()
    malformed.adapt(
        {
            "type": "response.output_item.added",
            "output_index": 0,
            "item": {
                "type": "function_call",
                "call_id": "call-bad",
                "name": "search",
                "arguments": "",
            },
        }
    )
    malformed.adapt(
        {
            "type": "response.function_call_arguments.done",
            "output_index": 0,
            "item_id": "fc-bad",
            "arguments": "{",
        }
    )
    with pytest.raises(AgentException):
        malformed.adapt(
            {
                "type": "response.completed",
                "response": {
                    "output": [
                        {
                            "type": "function_call",
                            "call_id": "call-bad",
                            "name": "search",
                            "arguments": "{",
                        }
                    ]
                },
            }
        )


def test_responses_adapter_converts_failed_response() -> None:
    adapter = _OpenAIResponsesAdapter()

    with pytest.raises(ModelCallError, match="上游失败") as exc_info:
        adapter.adapt(
            {
                "type": "response.failed",
                "response": {
                    "error": {"code": "upstream_failure", "message": "上游失败"}
                },
            }
        )

    assert exc_info.value.sdk_error_type == "ResponseFailedError"


def test_stream_calls_responses_api_and_closes_raw_stream(monkeypatch) -> None:
    captured: dict[str, Any] = {}

    class FakeRawStream:
        def __init__(self) -> None:
            self.closed = False
            self._events = iter(
                [
                    {
                        "type": "response.output_text.delta",
                        "delta": "答复",
                    },
                    {
                        "type": "response.completed",
                        "response": {
                            "output": [
                                {
                                    "type": "message",
                                    "content": [{"type": "output_text", "text": "答复"}],
                                }
                            ],
                            "usage": {"input_tokens": 4, "output_tokens": 2},
                        },
                    },
                ]
            )

        async def __aenter__(self) -> "FakeRawStream":
            return self

        async def __aexit__(self, exc_type, exc, traceback) -> None:
            self.closed = True

        def __aiter__(self) -> "FakeRawStream":
            return self

        async def __anext__(self) -> dict[str, Any]:
            try:
                return next(self._events)
            except StopIteration:
                raise StopAsyncIteration

    class FakeResponses:
        async def create(self, **kwargs: Any) -> FakeRawStream:
            captured["request"] = kwargs
            return raw_stream

    class FakeAsyncOpenAI:
        def __init__(self, **kwargs: Any) -> None:
            captured["client"] = kwargs
            self.responses = FakeResponses()

    raw_stream = FakeRawStream()
    monkeypatch.setattr(openai_client_module, "AsyncOpenAI", FakeAsyncOpenAI)
    monkeypatch.setattr(
        openai_client_module,
        "app_settings",
        SimpleNamespace(openai_thinking_enabled=False, openai_reasoning_effort=None),
    )

    client = OpenAIClient(
        model="fallback",
        api_key="test-key",
        base_url="https://api.example.test/v1",
        timeout=10,
    )
    context = Context[None](
        instruction="系统指令",
        messages=(UserMessage(text="你好"),),
        tools=(ToolSpec(name="search", description="搜索", input_schema={}),),
    )

    async def consume() -> list[Any]:
        return [
            event
            async for event in client.stream(
                context,
                ModelSettings(model_id="resolved-model", max_tokens=77),
            )
        ]

    events = asyncio.run(consume())
    request = captured["request"]

    assert captured["client"]["timeout"] == 10
    assert request["model"] == "resolved-model"
    assert request["instructions"] == "系统指令"
    assert request["input"] == [{"role": "user", "content": "你好"}]
    assert request["max_output_tokens"] == 77
    assert request["tools"][0]["name"] == "search"
    assert "reasoning" not in request
    assert "include" not in request
    assert request["stream"] is True
    assert request["store"] is False
    assert "messages" not in request
    assert "max_completion_tokens" not in request
    assert raw_stream.closed is True
    assert events[-1].result is not None
    assert events[-1].result.text == "答复"

