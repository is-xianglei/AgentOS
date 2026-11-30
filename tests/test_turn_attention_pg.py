"""「需要人工处理」提示卡的数据（P2）的真实 PostgreSQL 回归。

P2：回合上显示提示卡，列出结果未知的工具、参数摘要与开始时间。修正前 tool_calls 不经任何接口暴露，历史回合的
needs_attention 只能从最新一轮的 active-turn 得到。GET /api/sessions/{session_id}/turns 按起始消息先后列出会话的回合
（含历史回合）与每个回合账本里结果未知的工具调用（工具名、参数摘要、开始时间、状态 unknown）。
开始时间是结果未知的那次执行开始的时间：审批之后才执行的调用不是挂起时记下的时间。
team_pg 搭法：真实提交、结束物理删除。参数摘要与子运行发起的调用的 sub_run_id 另有不连库的单测。
"""

import asyncio
import json
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from core.events import subagent_run_key
from harness.domain.tool import ToolCaller
from session import api as session_api
from session.service import SessionService, TurnSummary, list_session_turns
from tests.fixtures.team_pg import TeamPg
from tests.test_input_queue_pg import (
    LIMIT_SECONDS,
    _admit,
    _calls,
    _kill,
    _launch,
    _ScriptedLLM,
    _settle,
    _text,
    env,  # noqa: F401  夹具：lead 回合真实执行
)
from tests.test_interaction_resume_pg import _Bash, _bash, _resolve, _suspended
from tools.service import INPUT_SUMMARY_MAX_CHARS, UnknownCall, summarize_input

pytestmark = pytest.mark.anyio


async def _turns(env: TeamPg) -> list[Any]:  # noqa: F811
    """经回合列表接口读会话的回合。"""
    response = await session_api.list_session_turns(
        env.session_id,
        SimpleNamespace(state=SimpleNamespace(request_id="turn-attention")),
        env.harness().detached_uow(),
        SimpleNamespace(id=env.user_id),  # type: ignore[arg-type]
        env.workspace_id,
    )
    return list(response["data"])


async def test_needs_attention_turn_lists_unknown_call_and_stays_listed_after_next_turn(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """已批准的 never 工具执行中进程死掉 → 回合 needs_attention；回合列表给出它的状态与结果未知的调用（参数摘要、
    审批之后执行开始的时间、状态 unknown）。用户接着发言、新回合完成之后，历史回合的状态与调用照样列出。"""
    bash = _Bash(hang=True)
    bash.install(monkeypatch, env)
    llm = _ScriptedLLM(_calls(_bash()))
    turn_id = await _suspended(env, llm)
    await _resolve(env, llm)
    decided_at = await env.scalar("SELECT clock_timestamp()")
    await _launch(env, llm)
    await asyncio.wait_for(bash.started.wait(), LIMIT_SECONDS)
    await _kill(env, turn_id)
    await _settle(env, _ScriptedLLM())
    later = await _admit(env, "那先不管了，说点别的", _ScriptedLLM(_text("好的")))
    await _settle(env, _ScriptedLLM(_text("好的")))

    first, second = await _turns(env)
    assert (first.turn_id, first.status) == (turn_id, "needs_attention")
    (call,) = first.unknown_tool_calls
    assert (call.tool_use_id, call.tool_name, call.status, call.sub_run_id) == (
        "b1",
        "Bash",
        "unknown",
        None,
    )
    assert json.loads(call.input_summary) == {"command": "rm -rf build", "run_in_background": False}
    assert call.started_at > decided_at
    assert (second.turn_id, second.status, second.unknown_tool_calls) == (
        later.turn_id,
        "completed",
        [],
    )
    assert first.started_message_id < second.started_message_id


def test_input_summary_is_compact_json_truncated_by_characters() -> None:
    """参数摘要：紧凑 JSON（不转义中文、保持键序），超过上限按字符截断并以省略号结尾。"""
    assert summarize_input({"b": 1, "a": "中文"}) == '{"b":1,"a":"中文"}'
    long = summarize_input({"content": "字" * 500})
    assert len(long) == INPUT_SUMMARY_MAX_CHARS + 1 and long.endswith("…")
    assert long[:INPUT_SUMMARY_MAX_CHARS] == ('{"content":"' + "字" * 500)[:INPUT_SUMMARY_MAX_CHARS]
    exact = {"k": "x" * (INPUT_SUMMARY_MAX_CHARS - 8)}
    assert summarize_input(exact) == json.dumps(exact, separators=(",", ":"))


def test_sub_run_id_of_unknown_call(monkeypatch: pytest.MonkeyPatch) -> None:
    """回合列表（不连库）：lead 自己的调用 sub_run_id 为空；子运行发起的调用为 run-{子运行ID}，与流里 subagent_event
    的 sub_run_id 同一个函数生成。"""
    turn_id = uuid4()
    started_at = datetime(2026, 11, 23, 8, 0, tzinfo=UTC)

    def _call(caller: ToolCaller, tool_use_id: str) -> UnknownCall:
        return UnknownCall(
            run_id=turn_id,
            caller_key=caller.caller_key,
            tool_use_id=tool_use_id,
            tool_name="Bash",
            source=None,
            input_args={"command": "ls"},
            started_at=started_at,
        )

    summary = TurnSummary(
        turn_id=turn_id,
        status="needs_attention",
        started_message_id=1,
        created_at=started_at,
        unknown_calls=(
            _call(ToolCaller.lead(turn_id), "b1"),
            _call(ToolCaller.subagent(turn_id, 31), "s1"),
        ),
    )
    monkeypatch.setattr(SessionService, "require_read_access", lambda self, *args: None)
    monkeypatch.setattr(SessionService, "turn_summaries", lambda self, session_id: [summary])

    (turn,) = list_session_turns(object(), 7, 3, 2)  # type: ignore[arg-type]

    assert [(call.tool_use_id, call.sub_run_id) for call in turn.unknown_tool_calls] == [
        ("b1", None),
        ("s1", "run-31"),
    ]
    assert turn.unknown_tool_calls[1].sub_run_id == subagent_run_key(31)
