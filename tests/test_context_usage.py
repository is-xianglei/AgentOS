"""主 Agent 的模型计数、分类及 SSE 续播契约。"""

import asyncio
import json
from datetime import date
from itertools import count
from typing import Any
from uuid import uuid7

import httpx
import httpx2
import pytest
from anthropic import AsyncAnthropic
from openai import AsyncOpenAI

from core.context_usage import ContextCapacity, ContextCategory, ContextWindow
from core.event_bus import RunStreamBus
from core.events import MAIN, EventType, RunEvent, StreamEvent
from core.run_events import LocalRunEventStore
from core.run_state import TurnState, fold
from harness.adapters.models.anthropic_client import AnthropicClient
from harness.adapters.models.openai_client import OpenAIClient
from harness.app.ports import Effort, ModelSettings, ResolvedModel
from harness.domain.context import Context, PromptBlock, ToolSpec
from harness.domain.memory import MemoryRecall
from harness.domain.messages import ArtifactReference, AssistantMessage, ToolResult, UserMessage
from harness.domain.roles.assistant import Assistant
from runtime.lead_context import estimate_context_window
from runtime.step import AgentStep
from runtime.stream_assembler import TurnEventAssembler
from runtime.turn_follow import _subscribe


def _sse(*events: dict[str, Any]) -> bytes:
    return "".join(
        f"event: {event['type']}\ndata: {json.dumps(event, ensure_ascii=False)}\n\n"
        for event in events
    ).encode()


class _Offsets:
    def __init__(self) -> None:
        self._ids = count(1)

    async def take(self) -> int:
        return next(self._ids)


@pytest.mark.anyio
async def test_responses_usage_survives_tool_loop_and_reconnect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    count_requests: list[dict[str, Any]] = []
    generation_requests: list[dict[str, Any]] = []
    counted_during_generation = asyncio.Event()

    async def upstream(request: httpx2.Request) -> httpx2.Response:
        body = json.loads(request.content)
        if request.url.path == "/v1/responses/input_tokens":
            count_requests.append(body)
            instructions = body.get("instructions", "")
            messages = json.dumps(body["input"], ensure_ascii=False)
            tool_names = {tool["name"] for tool in body.get("tools", [])}
            tokens = 7
            if "系统节" in instructions:
                tokens += 12
            if "技能目录行" in instructions:
                tokens += 4
            if "记忆目录行" in instructions:
                tokens += 5
            if "召回正文" in messages:
                tokens += 6
            if "skill" in tool_names:
                tokens += 8
            if "external_query" in tool_names:
                tokens += 13
            if "实际请求" in messages:
                tokens += 38
            return httpx2.Response(
                200, json={"object": "response.input_tokens", "input_tokens": tokens}
            )

        assert request.url.path == "/v1/responses"
        generation_requests.append(body)
        if body.get("tools"):
            # 只有模型流还没开始就推送了输入计数，服务端才发首包。
            await counted_during_generation.wait()
            output = [{
                "type": "function_call", "id": "fc_1", "call_id": "call_1",
                "name": "external_query", "arguments": "{}", "status": "completed",
            }]
            usage = {
                "input_tokens": 100,
                "output_tokens": 6,
                "input_tokens_details": {"cached_tokens": 30},
            }
        else:
            output = [{
                "type": "message", "role": "assistant", "id": "msg_1", "status": "completed",
                "content": [{"type": "output_text", "text": "答复", "annotations": []}],
            }]
            usage = {"input_tokens": 76, "output_tokens": 7}
        final = {"type": "response.completed", "response": {"output": output, "usage": usage}}
        return httpx2.Response(
            200, headers={"content-type": "text/event-stream"}, content=_sse(final)
        )

    store = LocalRunEventStore(maxlen=8)
    session_id, turn_id = uuid7(), uuid7()
    bus = RunStreamBus(store, str(turn_id), _Offsets(), TurnState())
    windows: list[dict[str, Any]] = []

    async def emit(event: StreamEvent) -> None:
        await bus.emit(event)
        if event.type is EventType.CONTEXT_USAGE:
            window = event.to_dict()["context_window"]
            windows.append(window)
            if window["input_tokens"] is not None:
                counted_during_generation.set()

    role = Assistant(
        cwd="/example",
        today=date(2026, 12, 12),
        session_prompt="系统节",
        skills_catalog="技能目录行",
        memory=MemoryRecall(instruction="记忆目录行", message_prefix="召回正文"),
    )
    tools = (
        ToolSpec("skill", "查阅 Skill", {"type": "object"}),
        ToolSpec("external_query", "搜索", {"type": "object"}, source="mcp:connected"),
    )
    artifact = ArtifactReference(
        artifact_id=uuid7(), filename="sample.pdf", content_type="application/pdf"
    )
    messages = (UserMessage(text="召回正文\n\n实际请求", artifacts=(artifact,)),)
    settings = ModelSettings(model_id="gpt-5.4-2026-03-05", effort=Effort.LOW, max_tokens=128)
    async with httpx2.AsyncClient(transport=httpx2.MockTransport(upstream)) as http_client:
        monkeypatch.setattr(
            "harness.adapters.models.openai_client.AsyncOpenAI",
            lambda **kwargs: AsyncOpenAI(http_client=http_client, **kwargs),
        )
        llm = OpenAIClient(
            "fallback",
            api_key="test-context-responses",
            base_url="https://api.openai.com/v1",
            thinking_protocol="openai",
        )
        assembler = TurnEventAssembler(MAIN, session_id, turn_id=turn_id)
        step = AgentStep(llm, assembler, emit, report_context_usage=True)
        await bus.emit(RunEvent.run_started(str(turn_id), session_id))
        async with asyncio.timeout(5):
            first = await step.run(role.context(messages, tools), settings)
            tool_result = ToolResult("call_1", "external_query", {}, "工具返回")
            assistant = AssistantMessage.from_content(first.assistant_blocks)
            final_messages = messages + (assistant, tool_result)
            last = await step.run(role.final_context(final_messages), settings)
        await bus.write_terminal(RunEvent.run_end(str(turn_id), "completed"))
        await bus.close()

    assert last.llm_result.text == "答复"
    assert any(w["phase"] == "generating" and w["is_estimated"] for w in windows)
    first_window = next(w for w in windows if w["phase"] == "tool_running")
    assert first_window["capacity_tokens"] == 1_050_000
    assert first_window["capacity_source"] == "official_docs"
    assert first_window["total_tokens"] == 106  # Responses 的 input_tokens 已含缓存命中。
    assert {v["key"]: v["tokens"] for v in first_window["categories"]} == {
        "system_prompt": 12, "skills": 4, "memory": 11, "tools": 8, "mcp": 13, "conversation": 58,
    }
    assert all(v["is_estimated"] for v in first_window["categories"])
    assert not first_window["is_estimated"]
    latest = windows[-1]
    assert latest["phase"] == "completed"
    assert latest["total_tokens"] == sum(v["tokens"] for v in latest["categories"]) == 83
    assert {v["key"]: v["tokens"] for v in latest["categories"]}["mcp"] == 0
    assert "tools" not in generation_requests[1]

    # 完整计数与生成共享同一份出站输入，探针只带占位消息。第二次调用复用稳定分项计数。
    assert len(count_requests) == 8  # 六个基线及分项探针、两个完整输入。
    first_count = next(row for row in count_requests if "sample.pdf" in str(row.get("input")))
    expected = generation_requests[0]
    assert first_count == {
        key: expected[key] for key in ("model", "input", "instructions", "tools", "reasoning")
    }
    assert first_count["reasoning"] == {"effort": "low"}

    async def probe(_):
        return None

    monkeypatch.setattr("runtime.turn_follow.get_run_event_store", lambda: store)
    frames = [frame async for frame in _subscribe(turn_id, probe)]
    assert frames[0]["type"] == "run_snapshot"
    assert frames[0]["state"]["session_id"] == str(session_id)
    assert frames[0]["state"]["context_usage"] == latest
    assert frames[0]["state"]["context_usage_sequence"] < frames[0]["sequence"]
    assert frames[1]["type"] == "run_end"


@pytest.mark.anyio
async def test_anthropic_usage_uses_real_input_and_official_capacity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths: list[str] = []
    counts: list[dict[str, Any]] = []

    async def upstream(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        paths.append(path)
        if path == "/v1/models/claude-sonnet":
            return httpx.Response(200, json={
                "id": "claude-sonnet", "type": "model", "display_name": "Claude Sonnet",
                "created_at": "2026-07-01T00:00:00Z",
                "max_input_tokens": 200_000,
                "max_tokens": 64_000,
            })
        body = json.loads(request.content)
        if path == "/v1/messages/count_tokens":
            counts.append(body)
            tokens = 9 + sum(len(block["text"]) for block in body.get("system") or [])
            return httpx.Response(200, json={"input_tokens": tokens})

        assert path == "/v1/messages"
        assert body["system"][0]["cache_control"] == {"type": "ephemeral"}
        assert body["messages"] == [{"role": "user", "content": "实际请求"}]
        block_start = {
            "type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""},
        }
        block_delta = {
            "type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "答复"},
        }
        data = _sse(
            {"type": "message_start", "message": {
                "id": "msg_1", "type": "message", "role": "assistant", "content": [],
                "model": "claude-sonnet", "stop_reason": None, "stop_sequence": None,
                "usage": {
                    "input_tokens": 23, "output_tokens": 1, "cache_creation_input_tokens": 10,
                    "cache_read_input_tokens": 50,
                },
            }},
            block_start,
            block_delta,
            {"type": "content_block_stop", "index": 0},
            {"type": "message_delta", "delta": {"stop_reason": "end_turn", "stop_sequence": None},
             "usage": {"output_tokens": 12}},
            {"type": "message_stop"},
        )
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=data)

    emitted: list[StreamEvent] = []

    async def emit(event: StreamEvent) -> None:
        emitted.append(event)

    # 短指令便于让 mock 明确区分供应商的精确输入与估算分项。
    context = Context(
        instruction=(PromptBlock("系统指令", cache_breakpoint=True),),
        messages=(UserMessage("实际请求"),),
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(upstream)) as http_client:
        monkeypatch.setattr(
            "harness.adapters.models.anthropic_client.AsyncAnthropic",
            lambda **kwargs: AsyncAnthropic(http_client=http_client, **kwargs),
        )
        llm = AnthropicClient(
            "fallback", api_key="test-context-claude", base_url="https://api.anthropic.com"
        )
        assembler = TurnEventAssembler(MAIN, uuid7(), turn_id=None)
        step = AgentStep(llm, assembler, emit, report_context_usage=True)
        settings = ModelSettings(model_id="claude-sonnet", max_tokens=128, effort=Effort.LOW)
        await step.run(context, settings)

    assert "/v1/models/claude-sonnet" in paths
    assert len(counts) == 2
    assert all(row["messages"] == [{"role": "user", "content": "."}] for row in counts)
    assert all(row["thinking"]["type"] == "adaptive" for row in counts)
    assert all(row["output_config"]["effort"] == "low" for row in counts)
    windows = [e.to_dict()["context_window"] for e in emitted if e.type is EventType.CONTEXT_USAGE]
    assert any(w["phase"] == "generating" and w["input_tokens"] == 83 for w in windows)
    assert windows[-1]["total_tokens"] == 95
    assert windows[-1]["capacity_tokens"] == 200_000
    assert windows[-1]["capacity_source"] == "official_api"
    assert not windows[-1]["is_estimated"]
    assert llm.cached_context_capacity("claude-sonnet") == ContextCapacity(200_000, "official_api")


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("count_result", "configured_capacity"),
    [("missing", None), ("timeout", 9000), ("overcount", 9000)],
)
async def test_unusable_count_breakdown_falls_back_to_local_estimates(
    monkeypatch: pytest.MonkeyPatch, count_result: str, configured_capacity: int | None,
) -> None:
    count_calls = 0
    models_calls = 0

    async def upstream(request: httpx2.Request) -> httpx2.Response:
        nonlocal count_calls, models_calls
        if request.url.path == "/v1/models/deepseek-flash":
            models_calls += 1
            return httpx2.Response(200, json={
                "id": "deepseek-flash", "object": "model", "created": 0, "owned_by": "gateway",
                "context_window": 96_000,
            })
        if request.url.path == "/v1/responses/input_tokens":
            count_calls += 1
            if count_result == "timeout":
                await asyncio.Event().wait()
            if count_result == "overcount":
                body = json.loads(request.content)
                tokens = 1
                if body["input"][0]["content"] == "你好":
                    tokens = 200
                else:
                    instructions = body.get("instructions", "")
                    if instructions:
                        tokens += 35
                    if "技能目录" in instructions:
                        tokens += 5
                    if body.get("tools"):
                        tokens += 20
                return httpx2.Response(
                    200, json={"object": "response.input_tokens", "input_tokens": tokens}
                )
            return httpx2.Response(404, json={"error": {"message": "No token counting"}})
        terminal = {
            "type": "response.completed",
            "response": {"usage": {"input_tokens": 25, "output_tokens": 3}},
        }
        return httpx2.Response(
            200, headers={"content-type": "text/event-stream"}, content=_sse(terminal)
        )

    emitted: list[StreamEvent] = []

    async def emit(event: StreamEvent) -> None:
        emitted.append(event)

    if count_result == "timeout":
        monkeypatch.setattr("harness.adapters.models.context_usage._MEASUREMENT_TIMEOUT", 0.05)
    async with httpx2.AsyncClient(transport=httpx2.MockTransport(upstream)) as http_client:
        monkeypatch.setattr(
            "harness.adapters.models.openai_client.AsyncOpenAI",
            lambda **kwargs: AsyncOpenAI(http_client=http_client, **kwargs),
        )
        llm = OpenAIClient(
            "fallback", api_key=f"test-count-{count_result}", base_url="https://gateway.example/v1"
        )
        assembler = TurnEventAssembler(MAIN, uuid7(), turn_id=None)
        step = AgentStep(
            llm, assembler, emit, report_context_usage=True, context_length=configured_capacity
        )
        sections = ((ContextCategory.SYSTEM_PROMPT, "系统指令"), (ContextCategory.SKILLS, "技能目录"))
        context = Context(
            instruction=(PromptBlock("系统指令\n\n技能目录", sections=sections),),
            messages=(UserMessage("你好"),),
            tools=(ToolSpec("external_query", "搜索资料", {"type": "object"}, source="mcp:example"),),
        )
        async with asyncio.timeout(2):
            await step.run(context, ModelSettings(model_id="deepseek-flash", max_tokens=128))

    if count_result == "overcount":
        assert count_calls == 5
        windows = [
            e.to_dict()["context_window"] for e in emitted if e.type is EventType.CONTEXT_USAGE
        ]
        assert any(
            w["phase"] == "generating" and w["input_tokens"] == 200
            and {v["key"]: v["tokens"] for v in w["categories"]}["system_prompt"] == 35
            for w in windows if w["categories"]
        )
    else:
        assert count_calls == 2
    window = emitted[-1].to_dict()["context_window"]
    assert window["phase"] == "completed"
    assert window["input_tokens"] == 25
    assert window["output_tokens_so_far"] == 3
    assert window["total_tokens"] == 28
    if configured_capacity is None:
        assert models_calls == 1
        assert window["capacity_tokens"] == 96_000
        assert window["capacity_source"] == "endpoint_metadata"
    else:
        assert models_calls == 0
        assert window["capacity_tokens"] == configured_capacity
        assert window["capacity_source"] == "endpoint_config"
    assert not window["is_estimated"]
    assert [v["key"] for v in window["categories"]] == list(ContextCategory)
    categories = {v["key"]: v["tokens"] for v in window["categories"]}
    assert sum(categories.values()) == 28
    assert all(v["is_estimated"] for v in window["categories"])
    assert 0 < categories["system_prompt"] < 25
    assert categories["skills"] > 0
    assert categories["mcp"] > 0
    assert categories["conversation"] > 3
    assert categories["tools"] == categories["memory"] == 0


@pytest.mark.anyio
@pytest.mark.parametrize("provider", ["openai", "anthropic"])
async def test_compaction_preview_counts_inline_image_with_model_input(
    monkeypatch: pytest.MonkeyPatch, provider: str,
) -> None:
    http = httpx2 if provider == "openai" else httpx
    path = "/v1/responses/input_tokens"
    if provider == "anthropic":
        path = "/v1/messages/count_tokens"

    async def upstream(request: httpx2.Request | httpx.Request) -> httpx2.Response | httpx.Response:
        assert request.url.path == path
        body = json.loads(request.content)
        assert body["model"] == "preview-model"
        assert body["tools"][0]["name"] == "preview_lookup"
        payload = json.dumps(body, ensure_ascii=False)
        assert "压缩后的会话摘要" in payload
        assert "dGVzdC1pbWFnZQ==" in payload
        assert "当前系统提示" in payload
        return http.Response(200, json={"input_tokens": 240, "object": "response.input_tokens"})

    image = ArtifactReference(uuid7(), "example.png", "image/png", data=b"test-image")
    context = Context[None](
        instruction="当前系统提示",
        messages=(UserMessage("压缩后的会话摘要", artifacts=(image,)),),
        tools=(ToolSpec("preview_lookup", "客户档案查询", source="mcp:preview"),),
    )
    async with http.AsyncClient(transport=http.MockTransport(upstream)) as client:
        if provider == "openai":
            monkeypatch.setattr(
                "harness.adapters.models.openai_client.AsyncOpenAI",
                lambda **kwargs: AsyncOpenAI(http_client=client, **kwargs),
            )
            llm = OpenAIClient(
                "fallback", api_key="test-image", base_url="https://api.openai.com/v1",
            )
        else:
            monkeypatch.setattr(
                "harness.adapters.models.anthropic_client.AsyncAnthropic",
                lambda **kwargs: AsyncAnthropic(http_client=client, **kwargs),
            )
            llm = AnthropicClient(
                "fallback", api_key="test-image", base_url="https://api.anthropic.com",
            )
        settings = ModelSettings(model_id="preview-model")
        resolved = ResolvedModel(llm, settings, count_input=llm.count_context_input)
        window = await estimate_context_window(context, resolved, settings)

    assert window is not None
    assert window.input_tokens == 240
    assert window.is_estimated
    assert window.output_tokens_so_far == 0


def test_resumed_run_drops_usage_beyond_committed_watermark() -> None:
    session_id, turn_id = uuid7(), str(uuid7())
    initial = RunEvent.run_started(turn_id, session_id)
    window = ContextWindow("model", "generating", input_tokens=12)
    snapshot = StreamEvent.context_usage(session_id, window)
    resumed = RunEvent.run_started(turn_id, session_id)
    for sequence, event in enumerate((initial, snapshot, resumed), start=1):
        event.sequence = sequence

    state = fold(TurnState(), initial.to_dict())
    state = fold(state, snapshot.to_dict())
    state = fold(TurnState.from_dict(state.to_dict()), resumed.to_dict())
    assert state.context_usage is not None

    interrupted = RunEvent.run_resumed(turn_id, attempt=2, watermark=1)
    interrupted.sequence = 4
    interrupted_state = fold(state, interrupted.to_dict())
    assert interrupted_state.context_usage is None
    assert interrupted_state.context_usage_sequence is None

    committed = RunEvent.run_resumed(turn_id, attempt=2, watermark=2)
    committed.sequence = 4
    committed_state = fold(state, committed.to_dict())
    assert committed_state.context_usage == snapshot.to_dict()["context_window"]
