"""停止按钮对任何未终结、不在等人的回合都有效的真实 PostgreSQL 回归（P1，前端契约整理待确认第 6 条）。

租约过期、等调度器续跑的 running 回合（持有者崩溃、失联或进程关闭交还）修正前一律 409「该轮次没有执行中的任务」，
这段窗口里点停止会失败。修正后与执行中的回合同一条路：取消脚本锁轮次行，按落库水位补写事件流里的在途内容、悬空的
tool_use 补「已取消」，清残留租约、写终态并补写 run_end(interrupted, cancelled)；旧持有者之后的写被围栏挡住，调度器
不再续跑它。queued 与已决定待认领的回合原本就能停止（tests/test_input_queue_pg.py）。
team_pg 搭法：真实提交、结束物理删除；进程死掉用「执行停写、不收尾 + 租约过期」模拟。
"""

import asyncio

import pytest

from core.errors import AgentException, LeaseLostError
from core.event_bus import NullStreamBus
from harness.app.uow_port import RunFence
from runtime.scripts.turn import begin_turn_round
from session.service import SessionService
from tests.fixtures.run_sync_session import RunSyncProxy
from tests.test_input_queue_pg import (
    _ASK,
    LIMIT_SECONDS,
    _admit,
    _calls,
    _events,
    _Hang,
    _kill,
    _launch,
    _ScriptedLLM,
    _settle,
    _turn,
    env,  # noqa: F401  夹具：lead 回合真实执行
)

pytestmark = pytest.mark.anyio


async def test_stop_running_turn_whose_lease_expired_before_resume(env) -> None:  # noqa: F811
    """执行在模型调用中途死掉、租约过期、调度器还没续跑：停止成功，在途文本按水位补写一次，回合 interrupted
    （user_cancelled），补写 run_end；旧持有者的写在围栏处失租；调度器之后不再认领它。"""
    hang = _Hang("先写个开头")
    first_llm = _ScriptedLLM(hang)
    first = await _admit(env, "写一篇长文", first_llm)
    await _launch(env, first_llm)
    await asyncio.wait_for(hang.reached.wait(), LIMIT_SECONDS)
    old_owner = (await _turn(env, first.turn_id)).lease_owner
    await _kill(env, first.turn_id)
    expired = await _turn(env, first.turn_id)

    harness = env.harness()
    service = harness.agent_service(
        harness.request_uow(), user_id=env.user_id, workspace_id=env.workspace_id
    )
    termination = await service.cancel_turn(env.session_id, first.turn_id)
    with pytest.raises(LeaseLostError):
        await harness.unit_of_work(NullStreamBus()).write(
            RunFence("turn", first.turn_id, old_owner),
            begin_turn_round,
            env.session_id,
            first.turn_id,
            True,
            offset=None,
        )
    later = _ScriptedLLM()
    await _settle(env, later)

    assert (expired.status, expired.lease_owner) == ("running", old_owner)
    assert (termination.status, termination.session_status) == ("interrupted", "idle")
    turn = await _turn(env, first.turn_id)
    assert (turn.status, turn.end_reason, turn.lease_owner, turn.attempt) == (
        "interrupted",
        "user_cancelled",
        None,
        1,
    )
    assert later.contexts == []
    rows = await env.rows(
        "SELECT role, content FROM session_messages WHERE turn_id = :t ORDER BY id",
        t=first.turn_id,
    )
    assert [(row.role, row.content) for row in rows] == [
        ("user", "写一篇长文"),
        ("assistant", [{"kind": "text", "text": "先写个开头"}]),
    ]
    run_end = (await _events(env, first.turn_id))[-1]
    assert (run_end["type"], run_end["status"], run_end["cancelled"]) == (
        "run_end",
        "interrupted",
        True,
    )


async def test_stop_rejects_waiting_and_finished_turns(env) -> None:  # noqa: F811
    """等人的回合改用交互取消接口（409，不论残留租约），已结束的回合 409「没有执行中的任务」，都不改业务状态。"""
    llm = _ScriptedLLM(_calls(_ASK))
    waiting = await _admit(env, "查天气", llm)
    await _settle(env, llm)
    harness = env.harness()
    service = harness.agent_service(
        harness.request_uow(), user_id=env.user_id, workspace_id=env.workspace_id
    )

    with pytest.raises(AgentException) as asked:
        await service.cancel_turn(env.session_id, waiting.turn_id)
    async with env.sessions() as db:
        await RunSyncProxy(db, SessionService).cancel_interaction_turn(waiting.turn_id)
        await db.commit()
    with pytest.raises(AgentException) as ended:
        await service.cancel_turn(env.session_id, waiting.turn_id)

    assert (asked.value.status_code, asked.value.message) == (
        409,
        "轮次正在等待人工交互,请使用交互取消接口",
    )
    assert (ended.value.status_code, ended.value.message) == (409, "该轮次没有执行中的任务")
    assert (await _turn(env, waiting.turn_id)).end_reason == "interaction_cancelled"
