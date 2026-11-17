"""问答链路日志回归测试(AC5 派生执行层)。

锁死两条日志语义,全程 Fake/monkeypatch,不碰真实数据库与 LLM:
- 启动队友激活失败、调度器认领失败都必须留下 logger.exception 现场
  (激活在后台执行,失败没有订阅方能看到,服务端日志是唯一凭据);
- ContextCompaction 触发/跳过压缩时必须输出含 token 估算的中文日志。
"""

import asyncio
import logging
from collections.abc import AsyncIterator
from typing import Any
from uuid import uuid4

import pytest

from core.run_events import LocalRunEventStore
from harness.app.compaction import ContextCompaction
from harness.app.ports import ModelEventKind, ModelStreamEvent, ModelTurnResult
from runtime import team as team_module
from runtime.scheduler import RunScheduler
from runtime.team import TeamRuntime
from team.service import ActivationClaim, ActivationClaims

pytestmark = pytest.mark.anyio

_SID = 42


# ---------- 用例组 1:启动队友激活失败、调度器认领失败都必须留下 logger.exception ----------


def _claim(name: str) -> ActivationClaim:
    return ActivationClaim(
        activation_id=uuid4(),
        session_id=_SID,
        member_id=1,
        member_name=name,
        agent_type="general-purpose",
        owner="owner-a",
    )


def _unused(*args: Any, **kwargs: Any) -> Any:
    raise AssertionError("启动激活不应构造运行器或 lead 运行时")


class _FakeClaimUow:
    """调度器的认领网关替身：交回给定的认领结果，或抛出给定的异常。"""

    def __init__(self, claims: list[ActivationClaim] | Exception) -> None:
        self._claims = claims

    async def write(self, script: Any, /, *args: Any, **kwargs: Any) -> ActivationClaims:
        if isinstance(self._claims, Exception):
            raise self._claims
        claims, self._claims = self._claims, []
        return ActivationClaims(claims=tuple(claims))


class _NoLeads:
    async def wake_lead(self, session_id: int) -> None:
        raise AssertionError("本组用例没有给 lead 的提示")


def _scheduler(claims: list[ActivationClaim] | Exception) -> RunScheduler:
    return RunScheduler(
        uow=_FakeClaimUow(claims),  # type: ignore[arg-type]
        new_owner=lambda: "owner-a",
        poll_seconds=0.01,
        max_local=4,
        lease_seconds=lambda: 60.0,
        max_attempts=3,
    )


def _install_launch_fakes(
    monkeypatch: pytest.MonkeyPatch,
    claims: list[ActivationClaim],
    failing_names: set[str],
) -> list[str]:
    """替换后台执行与会话团队流,返回启动激活的成员顺序。"""
    launched: list[str] = []
    names = {claim.activation_id: claim.member_name for claim in claims}

    async def _launch(*, activation_id: Any, **kwargs: Any) -> None:
        name = names[activation_id]
        launched.append(name)
        if name in failing_names:
            raise RuntimeError("激活启动故障注入")

    monkeypatch.setattr(team_module, "launch_activation_execution", _launch)
    monkeypatch.setattr(team_module, "get_run_event_store", lambda: LocalRunEventStore(maxlen=100))
    return launched


def _team_runtime() -> TeamRuntime:
    return TeamRuntime(
        session_factory=_unused,
        runners=_unused,
        teammates=_unused,
        lead=_unused,
        max_auto_turns=5,
    )


async def test_activation_launch_failure_logs_exception_and_continues(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """单个队友的激活启动失败落 logger.exception,带 session_id/activation_id,调度器接着启动其余队友。"""
    claims = [_claim("先崩者"), _claim("幸存者")]
    launched = _install_launch_fakes(monkeypatch, claims, failing_names={"先崩者"})
    runtime = _team_runtime()

    with caplog.at_level(logging.ERROR, logger="runtime.team"):
        # 正常返回本身就是断言:异常必须被隔离在启动方法内部,不得中断这一轮认领。
        assert await _scheduler(claims).run_once(runtime, _NoLeads()) == 2

    assert launched == ["先崩者", "幸存者"]
    failures = [r for r in caplog.records if "启动队友激活失败" in r.message]
    assert len(failures) == 1
    record = failures[0]
    assert record.session_id == _SID
    assert record.activation_id == str(claims[0].activation_id)
    # exc_info 非空证明用的是 logger.exception 而非 logger.error:复盘全靠堆栈。
    assert record.exc_info is not None


async def test_claim_failure_logs_exception_without_stopping_scheduler(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """认领失败只留 logger.exception 现场,调度器循环不退出,下一轮照常认领。"""
    launched = _install_launch_fakes(monkeypatch, [], failing_names=set())
    scheduler = _scheduler(RuntimeError("认领故障注入"))

    with caplog.at_level(logging.ERROR, logger="runtime.scheduler"):
        scheduler.start(_team_runtime(), _NoLeads())
        for _ in range(100):
            if any("调度器本轮认领失败" in r.message for r in caplog.records):
                break
            await asyncio.sleep(0.01)
        running = scheduler._task is not None and not scheduler._task.done()
        await scheduler.stop()

    assert launched == []
    failures = [r for r in caplog.records if "调度器本轮认领失败" in r.message]
    assert failures and failures[0].exc_info is not None
    assert running


# ---------- 用例组 2:上下文压缩触发时输出前后 token 估算 ----------


class _FakeSessionRepo:
    """会话服务替身;through_message_id 为 None 的用例不应触碰快照写入。"""

    async def save_compact_snapshot(self, *args: Any, **kwargs: Any) -> None:
        raise AssertionError("through_message_id=None 时不应写快照")


class _FakeCompactLLM:
    """压缩 LLM 替身:直接产出终局摘要,不发真实请求。"""

    async def stream(self, context: Any, settings: Any) -> AsyncIterator[ModelStreamEvent]:
        yield ModelStreamEvent(
            kind=ModelEventKind.TURN_RESULT,
            result=ModelTurnResult(text="已完成事项、当前状态与关键决策摘要"),
        )


class _ForbiddenLLM:
    """未触发压缩的用例不允许任何 LLM 调用,一旦调用立即失败。"""

    def stream(self, *args: Any, **kwargs: Any) -> AsyncIterator[ModelStreamEvent]:
        raise AssertionError("未超阈值不应调用 LLM")


async def test_compact_triggered_logs_token_estimates(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """R6.3:超阈值时输出触发与完成两条 INFO,含前后 token 估算与耗时。"""
    service = ContextCompaction(_FakeSessionRepo(), llm=_FakeCompactLLM(), threshold=1)
    messages = [{"role": "user", "content": "这是一段足够长的历史上下文" * 4}]

    with caplog.at_level(logging.INFO, logger="harness.app.compaction"):
        compacted = await service.maybe_compact(_SID, messages)

    triggered = [r for r in caplog.records if "上下文超过阈值" in r.message]
    finished = [r for r in caplog.records if "上下文自动压缩完成" in r.message]
    assert len(triggered) == 1
    assert len(finished) == 1
    assert triggered[0].session_id == _SID
    assert triggered[0].est_tokens_before > 1
    assert triggered[0].threshold == 1
    assert finished[0].session_id == _SID
    assert finished[0].est_tokens_before == triggered[0].est_tokens_before
    assert finished[0].est_tokens_after > 0
    assert finished[0].duration_ms >= 0
    # 压缩路径真实走通:历史被替换成单条摘要消息。
    assert len(compacted) == 1
    assert "摘要" in compacted[0]["content"]


async def test_compact_skipped_logs_debug_only(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """R6.3:未超阈值只落一条 DEBUG 跳过日志,不出现触发/完成 INFO,不调用 LLM。"""
    service = ContextCompaction(_FakeSessionRepo(), llm=_ForbiddenLLM(), threshold=10_000)
    messages = [{"role": "user", "content": "短对话"}]

    with caplog.at_level(logging.DEBUG, logger="harness.app.compaction"):
        result = await service.maybe_compact(_SID, messages)

    assert result == messages
    skipped = [r for r in caplog.records if "上下文未超阈值" in r.message]
    assert len(skipped) == 1
    assert skipped[0].levelno == logging.DEBUG
    assert skipped[0].session_id == _SID
    assert skipped[0].est_tokens <= 10_000
    assert skipped[0].threshold == 10_000
    assert not any("上下文超过阈值" in r.message for r in caplog.records)
    assert not any("自动压缩完成" in r.message for r in caplog.records)
