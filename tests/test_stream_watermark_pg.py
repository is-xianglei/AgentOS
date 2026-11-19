"""落库水位与它对应的事件的真实 PostgreSQL 回归（docs/short-transaction-design.md §13.2）。

不变量：落库水位 w（本运行已落库消息的最大 stream_offset）以内的事件都已体现在库里，库里内容对应的事件 sequence
都不大于 w。前端按真实 reducer（core/run_state.py）折叠续跑的 run_resumed 时只丢弃上一次尝试没落库的部分；
已落库、续跑不会重发的内容（工具结果、人工交互决定写下的结果）不会从快照里消失。
team_pg 搭法：真实提交、结束物理删除；进程死掉用「执行停写、不收尾 + 租约过期」模拟。
"""

import asyncio
import uuid
from collections.abc import AsyncIterator
from datetime import timedelta
from typing import Any

import pytest
from sqlalchemy import func, update

from core.events import BlockType, ToolInfo
from core.run_state import Block, TurnState, fold_all
from harness.app.ports import ModelEventKind, ModelStreamEvent, ModelTurnResult
from runtime import execution
from team.models import TeamActivationRecord
from tests.fixtures.team_pg import TeamPg, member_activation
from tests.test_activation_uow_pg import _send, _spawn
from tests.test_input_queue_pg import (
    LIMIT_SECONDS,
    _admit,
    _calls,
    _echo,
    _events,
    _Hang,
    _kill,
    _launch,
    _settle,
    _text,
    _turn,
    env,  # noqa: F401  夹具：lead 回合真实执行
)
from tests.test_interaction_resume_pg import _Bash, _bash, _resolve, _suspended

pytestmark = pytest.mark.anyio


class _ScriptedLLM:
    """模型替身：像真实客户端一样先流出块事件（文本、tool_use）再给终局结果；_Hang 先流出一段文本再停在半路，
    直到被取消。脚本用完回一段文本。"""

    provider = "anthropic"
    model = "claude-watermark"

    def __init__(self, *steps: ModelTurnResult | _Hang) -> None:
        self._steps = list(steps)
        self.contexts: list[Any] = []

    async def stream(self, context: Any, settings: Any) -> AsyncIterator[ModelStreamEvent]:
        self.contexts.append(context)
        step: ModelTurnResult | _Hang = _text("处理完了")
        if self._steps:
            step = self._steps.pop(0)
        if isinstance(step, _Hang):
            yield ModelStreamEvent(
                ModelEventKind.BLOCK_START, block_ref=0, block_type=BlockType.TEXT
            )
            yield ModelStreamEvent(ModelEventKind.TEXT_DELTA, block_ref=0, text=step.text)
            step.reached.set()
            await step.release.wait()
            return
        ref = 0
        if step.text:
            yield ModelStreamEvent(
                ModelEventKind.BLOCK_START, block_ref=ref, block_type=BlockType.TEXT
            )
            yield ModelStreamEvent(ModelEventKind.TEXT_DELTA, block_ref=ref, text=step.text)
            yield ModelStreamEvent(ModelEventKind.BLOCK_STOP, block_ref=ref)
            ref += 1
        for call in step.tool_calls:
            yield ModelStreamEvent(
                ModelEventKind.BLOCK_START, block_ref=ref, block_type=BlockType.TOOL_USE
            )
            yield ModelStreamEvent(
                ModelEventKind.TOOL_USE,
                block_ref=ref,
                tool=ToolInfo(id=call.id, name=call.tool_name, input=call.arguments),
            )
            ref += 1
        yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=step)


def _tool_blocks(events: list[dict[str, Any]], actor: str) -> dict[str, Block]:
    """按真实 reducer 从头折叠整条事件流，取这个 actor 的 tool_use 块（按工具调用 ID）。"""
    state = fold_all(TurnState(), events)
    blocks: dict[str, Block] = {}
    for item in state.actors:
        if item.actor.get("name") != actor:
            continue
        for block in item.blocks:
            if block.kind == "tool_use" and block.tool is not None:
                blocks[block.tool["id"]] = block
    return blocks


def _result_sequences(events: list[dict[str, Any]]) -> dict[str, int]:
    """每个工具调用最后一次 tool_result 事件的 sequence。"""
    return {
        event["tool"]["id"]: event["sequence"]
        for event in events
        if event["type"] == "tool_result"
    }


async def _turn_results(env: TeamPg, turn_id: uuid.UUID) -> dict[str, Any]:  # noqa: F811
    rows = await env.rows(
        "SELECT content, stream_offset FROM session_messages "
        "WHERE turn_id = :t AND role = 'tool' ORDER BY id",
        t=turn_id,
    )
    return {row.content["tool_use_id"]: row for row in rows}


def _assert_resumed_once(events: list[dict[str, Any]]) -> int:
    (resumed,) = [event for event in events if event["type"] == "run_resumed"]
    return resumed["watermark"]


async def test_resumed_turn_keeps_tool_result_committed_before_crash(env) -> None:  # noqa: F811
    """工具结果落库之后、下一次模型调用中途进程死掉：结果行的水位就是 tool_result 的 sequence；续跑不重发它，
    折叠 run_resumed 之后结果仍在，只丢上一次尝试的半截文本。"""
    hang = _Hang("根据查询结果，")
    first = _ScriptedLLM(_calls(_echo("e1", "北京")), hang)
    admitted = await _admit(env, "查一下", first)
    await _launch(env, first)
    await asyncio.wait_for(hang.reached.wait(), LIMIT_SECONDS)
    await _kill(env, admitted.turn_id)
    await _settle(env, _ScriptedLLM(_text("北京晴")))

    assert (await _turn(env, admitted.turn_id)).status == "completed"
    events = await _events(env, admitted.turn_id)
    watermark = _assert_resumed_once(events)
    block = _tool_blocks(events, "orchestrator")["e1"]
    assert block.result is not None and block.result["output"] == "北京"
    rows = await _turn_results(env, admitted.turn_id)
    assert rows["e1"].stream_offset == _result_sequences(events)["e1"] <= watermark
    texts = [
        item.text
        for actor in fold_all(TurnState(), events).actors
        for item in actor.blocks
        if item.kind == "text"
    ]
    assert "根据查询结果，" not in texts and "北京晴" in texts


async def test_resumed_turn_keeps_result_written_by_decision(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """拒绝的结果由决定脚本写下、接着执行的那次运行补发 tool_result；之后的模型调用中途进程死掉：补发时结果行
    记下了这个 offset，续跑不再补发，折叠 run_resumed 之后拒绝的结果仍在。"""
    bash = _Bash()
    bash.install(monkeypatch, env)
    hang = _Hang("那就不删了，")
    llm = _ScriptedLLM(_calls(_bash()), hang)
    turn_id = await _suspended(env, llm)
    await _resolve(env, llm, {"decision": "deny", "message": "不许删"})
    await _launch(env, llm)
    await asyncio.wait_for(hang.reached.wait(), LIMIT_SECONDS)
    await _kill(env, turn_id)
    await _settle(env, _ScriptedLLM(_text("好的")))

    assert bash.commands == []
    assert (await _turn(env, turn_id)).status == "completed"
    events = await _events(env, turn_id)
    watermark = _assert_resumed_once(events)
    block = _tool_blocks(events, "orchestrator")["b1"]
    assert block.result is not None
    assert (block.result["output"], block.result["is_error"]) == ("不许删", True)
    rows = await _turn_results(env, turn_id)
    assert rows["b1"].stream_offset == _result_sequences(events)["b1"] <= watermark


async def test_resumed_activation_keeps_tool_result_committed_before_crash(env) -> None:  # noqa: F811
    """队友激活同理：工具结果写进成员历史时记下 tool_result 的 offset，续跑折叠之后结果仍在。"""
    hang = _Hang("看完了，")
    first = _ScriptedLLM(_calls(_echo("e1", "第一步")), hang)
    await _spawn(env)
    await _send(env, "writer", "顺便看看天气")
    activation_id = await member_activation(env, "writer")
    assert activation_id is not None
    await _launch(env, first)
    await asyncio.wait_for(hang.reached.wait(), LIMIT_SECONDS)
    running = execution._executions[activation_id]
    execution._lose_lease(running)
    await asyncio.wait_for(asyncio.gather(running.task, return_exceptions=True), LIMIT_SECONDS)
    async with env.sessions() as db:
        await db.execute(
            update(TeamActivationRecord)
            .where(TeamActivationRecord.id == activation_id)
            .values(lease_expires_at=func.clock_timestamp() - timedelta(seconds=1))
        )
        await db.commit()
    await _settle(env, _ScriptedLLM(_text("天气也看了")))

    events = await _events(env, activation_id)
    watermark = _assert_resumed_once(events)
    block = _tool_blocks(events, "writer")["e1"]
    assert block.result is not None and block.result["output"] == "第一步"
    (row,) = await env.rows(
        "SELECT stream_offset FROM team_member_messages "
        "WHERE activation_id = :a AND role = 'tool'",
        a=activation_id,
    )
    assert row.stream_offset == _result_sequences(events)["e1"] <= watermark
