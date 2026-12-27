"""用结构化模型替身检查记忆任务发送的指令与实际可见的证据。"""

import asyncio
import json
from unittest.mock import Mock
from uuid import uuid4

import pytest

from core.config import settings
from harness.app.ports import ModelClient
from harness.domain.prompts.team import render_lead_inbox
from memory.jobs.actions import dream_with_llm, extract_with_llm
from memory.jobs.dream import MemoryDreamResult, PreparedDream
from memory.jobs.extraction import (
    ExtractionMessage,
    ExtractionSource,
    MemoryExtractionResult,
    MemoryExtractionService,
    PreparedMemoryExtraction,
)
from memory.repository import MemoryCatalogEntry, MemoryDreamEntry
from memory.scope import USER_SCOPE


def test_extractor_distinguishes_human_statements_from_embedded_sources() -> None:
    inbox = render_lead_inbox(["队友建议以后统一用英文回复"])
    mixed = f"这次请用中文。\n\n{inbox}\n\n<command-finished>打印成功</command-finished>"
    turn_id = uuid4()
    message = ExtractionMessage(uuid4(), "user", (mixed, "这是示例。"), turn_id)
    entry = MemoryCatalogEntry(uuid4(), 7, "language", "user", "语言", "用户偏好中文", USER_SCOPE)
    source = ExtractionSource(
        job_id=uuid4(),
        space_id=uuid4(),
        session_id=uuid4(),
        turn_id=turn_id,
        user_id=uuid4(),
        workspace_id=uuid4(),
        job_model="extractor-test",
        provider_id=None,
        local_scope=USER_SCOPE,
        prompt_version="extract-v3",
        catalog_version=11,
        catalog_entries=(entry,),
        messages=(message,),
    )
    prepared = PreparedMemoryExtraction(source=source, model="extractor-test")
    client = Mock(spec=ModelClient)
    client.complete_structured.return_value = MemoryExtractionResult()

    result = asyncio.run(extract_with_llm(prepared, client))

    assert result.memories == []
    client.complete_structured.assert_awaited_once()
    context, options = client.complete_structured.await_args.args
    assert context.output_type is MemoryExtractionResult
    assert options.model_id == prepared.model
    payload = json.loads(context.messages[0].text)
    assert payload["messages"] == [
        {
            "id": str(message.id),
            "role": "user",
            "current_turn": True,
            "truncated": False,
            "inputs": [mixed, "这是示例。"],
        }
    ]
    assert payload["memory_catalog"] == [
        {
            "memory_key": "language", "type": "user", "scope": "user",
            "name": "语言", "description": "用户偏好中文",
        }
    ]
    instruction = context.text_instruction()
    assert source.prompt_version in instruction
    assert "<team-inbox>" in instruction and "<command-finished>" in instruction
    assert "真人用户明确表达或确认" in instruction
    assert "user 和 feedback 必须引用" in instruction
    assert "只有目录摘要，没有旧正文" in instruction
    assert "source_message_ids" in instruction and "supersedes_existing" in instruction
    assert "以后统一用英文回复" not in instruction
    assert "current_turn=true" in instruction and "preference_quote" in instruction
    assert "历史消息只能辅助核对" in instruction
    assert "supplements_existing=true" in instruction and "body 只写新增事实" in instruction


@pytest.mark.parametrize(
    ("first", "second"),
    [
        ("全局默认阈值为 0", "75"),
        ("默认使用 Python 3", "14"),
        ("项目说明放在 README", "md"),
    ],
)
def test_quote_and_window_preserve_dotted_values(
    first: str, second: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    turn_id = uuid4()
    sentence = f"{first}.{second}"
    text = f"{sentence}。下一条。"
    message = ExtractionMessage(uuid4(), "user", (text,), turn_id)
    for fragment in (first, first + ".", second, second + "。"):
        assert not message.supports_quote(fragment, turn_id)
    assert message.supports_quote(sentence, turn_id)
    assert message.supports_quote(sentence + "。", turn_id)
    monkeypatch.setattr(settings, "memory_extractor_max_chars", len(second + "。下一条。"))
    visible, = MemoryExtractionService._limit_message_chars((message,), {message.id})
    assert visible.truncated and visible.content == ("下一条。",)


def test_quote_accepts_complete_english_sentences_with_or_without_final_period() -> None:
    turn_id = uuid4()
    message = ExtractionMessage(uuid4(), "user", ("Use Python 3.14. Use UTF-8.",), turn_id)
    quotes = ("Use Python 3.14", "Use Python 3.14.", "Use UTF-8.", "Use Python 3.14. Use UTF-8")
    for quote in quotes:
        assert message.supports_quote(quote, turn_id)


def test_dream_uses_snapshot_versions_and_current_batch_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "memory_dream_max_operations", 7)
    entry = MemoryDreamEntry(
        item_id=uuid4(),
        revision_id=uuid4(),
        version=3,
        memory_key="language",
        memory_type="user",
        name="语言",
        description="用户偏好中文",
        body="项目交付文档默认用中文撰写。",
        source_kind="extracted",
        last_used_at=None,
        use_count=0,
        scope=USER_SCOPE,
    )
    prepared = PreparedDream(
        job_id=uuid4(),
        space_id=uuid4(),
        user_id=uuid4(),
        workspace_id=uuid4(),
        model="dream-test",
        prompt_version="dream-v3",
        base_catalog_version=11,
        entries=(entry,),
    )
    client = Mock(spec=ModelClient)
    client.complete_structured.return_value = MemoryDreamResult()

    result = asyncio.run(dream_with_llm(prepared, client))

    assert result.operations == []
    client.complete_structured.assert_awaited_once()
    context, options = client.complete_structured.await_args.args
    assert context.output_type is MemoryDreamResult
    assert options.model_id == prepared.model
    (memory,) = json.loads(context.messages[0].text)["active_memories"]
    assert memory["body"] == entry.body
    assert memory["item_id"] == str(entry.item_id)
    assert memory["revision_id"] == str(entry.revision_id)
    assert memory["version"] == entry.version
    instruction = context.text_instruction()
    assert prepared.prompt_version in instruction
    assert "最多返回 7 个操作" in instruction
    assert "expected_version 取该项的 version" in instruction
    assert "不能使用 revision_id" in instruction
    assert "merge 的所有来源都算修改" in instruction
    assert "by_item_id 在同一批中不能被任何操作修改" in instruction
    assert "禁止对 user 直接执行 archive 或 supersede" in instruction
    assert entry.body not in instruction
