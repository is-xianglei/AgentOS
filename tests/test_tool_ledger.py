"""用 PostgreSQL 验证工具账本的 JSONB 存储类型和恢复时的文本协议。"""

import json
from uuid import uuid7

import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from harness.domain.tool import ReplayPolicy, ToolCaller, ToolOutput
from session.models import SessionRecord
from tools.models import ToolCallRecord
from tools.service import LedgerCall, LedgerEntry, ToolService

pytestmark = pytest.mark.anyio

OUTPUT_CASES = [
    ('  {"items": [1, null], "名称": "客户", "原文": "[1]"}\n', "object"),
    ('[{"ok": true}, "中文"]', "array"),
    ("{}", "object"),
    ("[]", "array"),
    ("普通输出\n", "string"),
    ("", "string"),
    ('{"截断":', "string"),
    ('"文本"', "string"),
    ("42", "string"),
    ("true", "string"),
    ("null", "string"),
    ("[NaN]", "string"),
    (r'{"value":"\u0000"}', "string"),
    (r'["\ud800"]', "string"),
]


@pytest.fixture
async def call(postgres: AsyncSession) -> LedgerCall:
    session = SessionRecord()
    postgres.add(session)
    await postgres.flush()
    key = ToolCaller.lead(uuid7()).key("call-1")
    return LedgerCall(session.id, "test_tool", key, ReplayPolicy.NEVER)


async def read_entry(tools: ToolService, call: LedgerCall) -> LedgerEntry:
    key = call.key
    assert key is not None
    entries = await tools.ledger_entries(key.run_id, key.caller_key, [key.tool_use_id])
    return entries[key.tool_use_id]


@pytest.mark.parametrize(("text", "kind"), OUTPUT_CASES)
async def test_tool_output_round_trip(
    postgres: AsyncSession, call: LedgerCall, text: str, kind: str
) -> None:
    tools = ToolService(postgres)
    ticket = await tools.record_intent(call, {})
    await tools.finish_intent(ticket, ToolOutput.ok(text))
    assert not await tools.late_result(ticket, ToolOutput.ok("重复结果"))

    stmt = select(func.jsonb_typeof(ToolCallRecord.output_data)).where(
        ToolCallRecord.id == ticket.record_id
    )
    assert await postgres.scalar(stmt) == kind
    record = await tools.get_call(ticket.record_id)
    assert record is not None and record.status == "succeeded"
    result = (await read_entry(tools, call)).to_output()
    assert not result.is_error
    if kind == "string":
        assert record.output_data == result.text == text
    else:
        assert record.output_data == json.loads(result.text) == json.loads(text)


async def test_awaiting_result_is_structured_and_can_only_settle_once(
    postgres: AsyncSession, call: LedgerCall
) -> None:
    tools = ToolService(postgres)
    record_id = await tools.record_awaiting(call, {})
    waiting = await tools.get_call(record_id)
    assert waiting is not None and waiting.status == "awaiting_interaction"
    await tools.settle_awaiting(record_id, ToolOutput.ok('["选项一", "选项二"]'))
    with pytest.raises(AgentException, match="已不在等待中"):
        await tools.settle_awaiting(record_id, ToolOutput.error("已取消"))

    entry = await read_entry(tools, call)
    assert entry.status == "succeeded"
    record = await tools.get_call(record_id)
    assert record is not None
    assert record.output_data == json.loads(entry.to_output().text) == ["选项一", "选项二"]


async def test_late_result_after_approval_uses_latest_attempt(
    postgres: AsyncSession, call: LedgerCall
) -> None:
    tools = ToolService(postgres)
    record_id = await tools.record_awaiting(call, {})
    waiting = await tools.get_call(record_id)
    assert waiting is not None and waiting.attempt == 0
    ticket = await tools.resume_intent(await read_entry(tools, call), {})
    assert await tools.late_result(ticket, ToolOutput.ok('{"count": 2}'))

    record = await tools.get_call(record_id)
    assert record is not None and record.attempt == ticket.attempt == 1
    entry = await read_entry(tools, call)
    assert entry.status == "succeeded" and entry.attempt == 1
    assert record.output_data == json.loads(entry.to_output().text) == {"count": 2}


async def test_tool_failure_keeps_error_text(postgres: AsyncSession, call: LedgerCall) -> None:
    tools = ToolService(postgres)
    ticket = await tools.record_intent(call, {})
    error = ToolOutput.error('{"message":"执行失败"}')
    assert await tools.late_result(ticket, error)
    record = await tools.get_call(ticket.record_id)
    assert record is not None and record.status == "failed"
    assert record.output_data is None and record.error_message == error.text
    assert (await read_entry(tools, call)).to_output() == error
