"""队友激活终态一律写 run_end 的真实 PostgreSQL 回归（与 lead 回合对齐，前端契约整理待确认第 5 条）。

执行尝试到上限的激活由调度器在认领脚本里按 crash_loop 失败收尾。lead 回合的同一情况会清租约、为 run_end 分配 offset 并补写
run_end(failed)；修正前激活只交回给 lead 的唤醒提示，事件流里没有 run_end，激活订阅方要连续空读三轮（约 15 秒）才按库里状态
合成 run_end。
team_pg 搭法：真实提交、结束物理删除；进程死掉用「执行停写、不收尾 + 租约过期」模拟。
"""

import asyncio
from datetime import timedelta
from typing import Any

import pytest
from sqlalchemy import func, update

from core.config import settings
from runtime import execution, turn_follow
from team.models import TeamActivationRecord
from tests.fixtures.team_pg import TeamPg, member_activation, member_status
from tests.test_activation_uow_pg import _send, _spawn
from tests.test_input_queue_pg import LIMIT_SECONDS, _Hang, _ScriptedLLM, env  # noqa: F401

pytestmark = pytest.mark.anyio

# 订阅方读到 run_end 的时限：远小于合成 run_end 要等的三轮空读（每轮 5 秒）。
PROMPT_SECONDS = 3.0


async def _activation_events(env: TeamPg, activation_id: Any) -> list[dict[str, Any]]:  # noqa: F811
    return [event for _, event in (await env.store.capture(str(activation_id))).entries]


async def test_crash_loop_activation_writes_run_end_and_subscriber_ends_promptly(
    env, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    """激活执行中进程死掉，尝试次数已到上限：调度器认领时按 crash_loop 失败收尾，清租约、补写 run_end(failed)，
    sequence 是为它分配的 offset；订阅方随即读到它结束，不必等合成。"""
    monkeypatch.setattr(turn_follow, "get_run_event_store", lambda: env.store)
    hang = _Hang("想一想")
    llm = _ScriptedLLM(hang)
    await _spawn(env)
    await _send(env, "writer", "写一段问候语")
    activation_id = await member_activation(env, "writer")
    assert activation_id is not None
    await env.scheduler.run_once(env.team_runtime(llm))
    await asyncio.wait_for(hang.reached.wait(), LIMIT_SECONDS)
    running = execution._executions[activation_id]
    execution._lose_lease(running)
    await asyncio.wait_for(asyncio.gather(running.task, return_exceptions=True), LIMIT_SECONDS)
    async with env.sessions() as db:
        await db.execute(
            update(TeamActivationRecord)
            .where(TeamActivationRecord.id == activation_id)
            .values(
                attempt=settings.run_max_attempts,
                lease_expires_at=func.clock_timestamp() - timedelta(seconds=1),
            )
        )
        await db.commit()

    await env.scheduler.run_once(env.team_runtime(_ScriptedLLM()))
    read = env.harness().detached_uow().read
    frames = await asyncio.wait_for(
        _collect(turn_follow.subscribe_activation(activation_id, read)), PROMPT_SECONDS
    )

    (row,) = await env.rows(
        "SELECT status, end_reason, lease_owner, last_event_offset FROM team_activations "
        "WHERE id = :a",
        a=activation_id,
    )
    assert (row.status, row.end_reason, row.lease_owner) == ("failed", "crash_loop", None)
    run_end = (await _activation_events(env, activation_id))[-1]
    assert run_end == {
        "type": "run_end",
        "turn_id": str(activation_id),
        "status": "failed",
        "sequence": row.last_event_offset,
    }
    assert frames[-1] == run_end
    assert await member_status(env, "writer") == "idle"


async def _collect(frames: Any) -> list[dict[str, Any]]:
    return [frame async for frame in frames]
