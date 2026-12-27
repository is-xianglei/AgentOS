"""主代理和子代理只接收命中正文，未命中时记忆用量为零。"""

import asyncio
from datetime import date
from unittest.mock import Mock
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from core.context_usage import ContextCategory
from harness.adapters.memory.builtin_provider import BuiltinMemoryProvider
from harness.domain.context import estimate_context_input, messages_from_rows
from harness.domain.memory import TurnRef
from harness.domain.messages import UserMessage
from harness.domain.prompts.memory import MEMORY_TRUST_RULES
from harness.domain.roles.assistant import Assistant
from harness.domain.roles.subagent import AgentType, SubAgent, SubAgentSpec
from memory.recall.actions import MemoryRecallRunner
from memory.recall.service import FrozenMemory
from session.repository import SessionRepository
from session.service import SessionService

BODY = '<relevant_memories data-trust="historical-reference">偏好简体中文</relevant_memories>'


@pytest.mark.parametrize("body", ["", BODY])
def test_only_selected_memory_enters_lead_and_child_message_copies(body: str) -> None:
    turn = TurnRef(uuid4(), uuid4(), uuid4(), uuid4())
    db = Mock(spec=AsyncSession)
    frozen = FrozenMemory(rendered_memories=body)
    provider = BuiltinMemoryProvider(models=Mock())
    runner = Mock(spec=MemoryRecallRunner)
    runner.get_or_create_context.return_value = frozen
    runner.get_frozen_context.return_value = frozen
    provider.recall_runner = runner
    recall = asyncio.run(provider.recall(turn))
    inherited = asyncio.run(provider.inherited(db, turn))
    assert (recall is None) == (not body)
    assert inherited == recall

    start = Mock(id=uuid4(), role="user", content="你好")
    followup = Mock(id=uuid4(), role="user", content="补充一句")
    sessions = SessionService(db)
    repo = Mock(spec=SessionRepository)
    repo.get_turn.return_value = Mock(
        id=turn.turn_id, session_id=turn.session_id, started_message_id=start.id,
    )
    repo.latest_snapshot.return_value = None
    repo.list_messages_range.side_effect = [[], [start, followup]]
    repo.turn_states.return_value = {}
    repo.input_contexts.return_value = {}
    sessions.repo = repo
    prefix = recall.message_prefix if recall else None
    source = asyncio.run(sessions.turn_context(turn.turn_id, prefix))
    messages = messages_from_rows(source.current)
    expected = UserMessage(f"{body}\n\n你好" if body else "你好")
    assert start.content == "你好" and source.history == []
    assert messages == (expected, UserMessage("补充一句"))

    role = Assistant(today=date(2026, 1, 1), memory=recall)
    for request in (role.context(messages, ()), role.final_context(messages)):
        assert isinstance(request.instruction, tuple)
        instruction = "\n".join(block.text for block in request.instruction)
        assert MEMORY_TRUST_RULES in instruction
        assert "Memory Catalog" not in instruction and BODY not in instruction
        assert request.messages == messages
        assert request.recalled_memory == (body or None)
        breakdown, _ = estimate_context_input(request)
        assert dict(breakdown)[ContextCategory.MEMORY] == (len(body.encode()) + 3) // 4

    spec = SubAgentSpec(AgentType.GENERAL_PURPOSE, "协助用户")
    child = SubAgent(spec, memory_prefix=inherited.message_prefix if inherited else None)
    original = (UserMessage("你好"),)
    request = child.context(original, ())
    assert request.messages == (expected,) and original == (UserMessage("你好"),)
    assert isinstance(request.instruction, str)
    assert BODY not in request.instruction and "Memory Catalog" not in request.instruction
    assert (MEMORY_TRUST_RULES in request.instruction) == bool(body)
