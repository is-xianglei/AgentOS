"""一次执行的工具调用落库：工具效果账本与结果行，lead、子代理、队友共用。

RunCalls 既是工具网关的 CallBinding，也是执行体的结果收尾（没经网关的调用只写结果行）。
差异只在构造参数：发起方（账本键）与结果行去处（lead 写会话消息、队友写成员历史、子代理不写）。
工具状态写入当前 AsyncSession，结果事件随后发出；没有结果行的子代理由执行体直接发出事件。
"""

from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Literal
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from core.event_bus import RunBus
from core.events import BusEvent
from harness.app.sandbox_port import SandboxAccess, SandboxCallScope, SessionSandbox
from harness.app.tool_set import ToolSet
from harness.domain.messages import ToolCall
from harness.domain.tool import (
    Reconcilable,
    ReconcileVerdict,
    ReplayPolicy,
    ShellAccess,
    Tool,
    ToolCaller,
    ToolCallKey,
    ToolContext,
    ToolOutput,
    ToolProfile,
    WakeSink,
)
from runtime.execution import commit_tool_batch
from runtime.operations.calls import (
    ResultTarget,
    RunCall,
    fail_call,
    finish_call,
    read_ledger,
    record_call_result,
    reject_call,
    settle_awaiting_call,
    settle_recorded_call,
    start_call,
)
from tools.actions import CallLedger, CallSite
from tools.service import LedgerCall, LedgerEntry, LedgerTicket


class RunCalls:
    """一次执行的工具调用落库方式，构造参数全部由运行时按执行给出。

    caller 是账本里的发起方（None 表示没有根运行，记录不带账本键，只在测试里出现）；target 是结果行去处，
    None 表示历史只在内存里；bus 是本执行的事件出口，工具结果写入当前 AsyncSession 后在这里发出 tool_result；
    sandboxes 是组装根注入的会话沙箱入口，按调用给出门面；wake 是本进程的运行启动提示口。
    independent_member 仅用于独立持有数据库会话的协作成员，允许在执行前单独提交工具意图。
    """

    def __init__(
        self,
        *,
        session_id: UUID,
        caller: ToolCaller | None,
        target: ResultTarget | None,
        db: AsyncSession,
        bus: RunBus,
        agent_id: UUID | None,
        policies: ToolSet,
        sandboxes: SandboxAccess,
        wake: WakeSink,
        independent_member: bool = False,
    ) -> None:
        self._sandboxes = sandboxes
        self.db = db
        self._wake = wake
        self._session_id = session_id
        self._caller = caller
        self._target = target
        self._bus = bus
        self._agent_id = agent_id
        self.policies = policies
        self._independent_member = independent_member
        # 已在网关里写过结果行的调用，收尾时不再写第二遍。
        self._written: set[str] = set()

    def wake(self, wakes: Iterable[Any], /) -> None:
        """写入提交之后把待启动运行交给本进程的执行器。"""
        self._wake(tuple(wakes))

    def key_of(self, tool_use_id: str) -> ToolCallKey | None:
        """这次调用在账本里的键；没有根运行时为 None。"""
        if self._caller is None:
            return None
        return self._caller.key(tool_use_id)

    def sandbox(
        self,
        *,
        session_id: UUID,
        workspace_id: UUID | None,
        user_id: UUID | None,
        profile: ToolProfile,
        access: ShellAccess,
        tmp_root: Path | None,
        call: ToolCallKey | None,
    ) -> SessionSandbox:
        """这次调用的会话沙箱门面：命令登记经本执行的检查脚本。"""
        return self._sandboxes.for_call(
            SandboxCallScope(
                session_id=session_id,
                workspace_id=workspace_id,
                user_id=user_id,
                profile=profile,
                access=access,
                tmp_root=None if tmp_root is None else str(tmp_root),
                db=self.db,
                call=call,
                commit_tool_batch=commit_tool_batch,
            )
        )

    def call_for(
        self,
        tool_call: ToolCall,
        *,
        message_id: UUID | None = None,
        agent_id: UUID | None = None,
    ) -> RunCall:
        """调用的落库身份：重放策略按记意图当时的声明快照（§7.1）；agent_id 缺省取本执行的归属。"""
        key = None
        if self._caller is not None:
            key = self._caller.key(tool_call.id)
        ledger = LedgerCall(
            session_id=self._session_id,
            tool_name=tool_call.tool_name,
            key=key,
            replay=self.policies.policy_for(tool_call.tool_name).replay,
            source=self.policies.source_of(tool_call.tool_name),
            agent_id=agent_id if agent_id is not None else self._agent_id,
            message_id=message_id,
        )
        return RunCall(ledger=ledger, tool_call=tool_call, target=self._target)

    def ledger(self, site: CallSite) -> CallLedger:
        if site.tool_use_id is None:
            raise AgentException.message("工具调用缺少 tool_use id，不能记账", {"tool_name": site.tool_name})
        tool_call = ToolCall(
            id=site.tool_use_id, tool_name=site.tool_name, arguments=site.arguments
        )
        # 归属取网关绑定的身份（单次调用的参数不能改它）。
        call = self.call_for(tool_call, message_id=site.message_id, agent_id=site.agent_id)
        return _RunLedger(self, call, site.existing)

    async def _write[T](
        self,
        script: Callable[..., Awaitable[T]],
        /,
        *args: Any,
        **kwargs: Any,
    ) -> T:
        """使用本执行的异步会话完成一次数据库操作。"""
        return await script(self.db, *args, **kwargs)

    async def _write_result(
        self, script: Callable[..., Awaitable[tuple[BusEvent, ...]]], /, *args: Any
    ) -> None:
        """写入结果行后发出操作返回的 tool_result。"""
        stream_offset = await self._bus.reserve() if self._target is not None else None
        try:
            events = await self._write(script, *args, stream_offset=stream_offset)
        except BaseException:
            await self._bus.release(stream_offset)
            raise
        if not events:
            await self._bus.release(stream_offset)
            return
        for event in events:
            event.sequence = stream_offset
            await self._bus.emit(event)

    async def write_events(
        self, script: Callable[..., Awaitable[tuple[BusEvent, ...]]], /, *args: Any
    ) -> None:
        """写入操作后发出它返回的事件（补发决定写下的结果等）。"""
        await self._write_result(script, *args)

    def mark_written(self, tool_use_id: str) -> None:
        self._written.add(tool_use_id)

    async def entries(self, tool_use_ids: Iterable[str]) -> dict[str, LedgerEntry]:
        """这些调用在本运行账本里已有的记录；没有根运行时为空。"""
        ids = tuple(tool_use_ids)
        if self._caller is None or not ids:
            return {}
        return await read_ledger(self.db, self._caller.run_id, self._caller.caller_key, ids)

    async def settle(self, tool_call: ToolCall, output: str, is_error: bool) -> None:
        """这个调用的结果：网关里已随记录写过结果行就什么都不做，没经网关的（被拒、预算耗尽）只写结果行。"""
        if tool_call.id in self._written:
            self._written.discard(tool_call.id)
            return
        if self._target is None:
            return
        await self._write_result(
            record_call_result,
            self.call_for(tool_call),
            ToolOutput(text=output, is_error=is_error),
        )

    async def record_applied(
        self,
        tool_call: ToolCall,
        output: ToolOutput,
        entry: LedgerEntry,
    ) -> None:
        """续跑时对账确认已生效的调用：按执行次数 CAS 收尾那条 running 记录并写结果行，不再执行。"""
        ticket = LedgerTicket(entry.record_id, entry.attempt)
        await self._write_result(finish_call, self.call_for(tool_call), ticket, output)

    async def settle_awaiting(
        self, tool_call: ToolCall, entry: LedgerEntry, output: ToolOutput
    ) -> None:
        """已批准、还在等待中的调用不执行就收尾（审批期间作用域工具已变）：账本 CAS 与结果行一次写。"""
        await self._write_result(
            settle_awaiting_call,
            self.call_for(tool_call),
            entry.record_id,
            output,
        )

    async def settle_recorded(self, tool_call: ToolCall, entry: LedgerEntry) -> ToolOutput:
        """账本里已有终态、历史里却没有结果行（迟到结果）：按记录补结果行，不再执行，返回补上的结果。"""
        await self._write_result(settle_recorded_call, self.call_for(tool_call), entry)
        return entry.to_output()


class _RunLedger:
    """一次调用的 CallLedger：意图、结果各一次写；结果行随记录一起写。"""

    def __init__(self, calls: RunCalls, call: RunCall, existing: LedgerEntry | None) -> None:
        self._calls = calls
        self._call = call
        self._existing = existing
        self._input_args: dict[str, Any] = {}

    async def reject(self, tool_name: str, input_args: dict[str, Any], message: str) -> None:
        await self._calls._write_result(reject_call, self._call, input_args, message)
        self._calls.mark_written(self._call.tool_call.id)

    async def start(self, tool_name: str, input_args: dict[str, Any]) -> object:
        self._input_args = input_args
        ticket = await self._calls._write(start_call, self._call, input_args, self._existing)
        if self._calls._independent_member and self._call.ledger.replay is not ReplayPolicy.SAFE:
            # 成员按整项任务恢复。外部操作一旦开始，即使进程中断也要能查到不可重放的意图。
            try:
                await self._calls.db.commit()
            except BaseException:
                await self._calls.db.rollback()
                raise
        return ticket

    async def fail(self, ref: object, message: str) -> None:
        assert isinstance(ref, LedgerTicket)
        await self._calls._write_result(
            fail_call, self._call, self._input_args, message, ref, None
        )
        self._calls.mark_written(self._call.tool_call.id)

    async def finish(self, ref: object, output: ToolOutput) -> None:
        assert isinstance(ref, LedgerTicket)
        await self._calls._write_result(finish_call, self._call, ref, output)
        self._calls.mark_written(self._call.tool_call.id)


@dataclass(frozen=True)
class DanglingResolution:
    """续跑时第一个缺结果的调用怎么处理（§6.3）：execute 照常执行（existing 非空时沿用账本里那条记录再执行一次），
    settled 已按账本补上结果行，abandon 结果未知且不可重放、运行转需要人工处理。"""

    kind: Literal["execute", "settled", "abandon"]
    existing: LedgerEntry | None = None
    output: ToolOutput | None = None


async def resolve_dangling(
    calls: RunCalls,
    tool: Tool | None,
    tool_call: ToolCall,
    reconcile_context: Callable[[], ToolContext],
) -> DanglingResolution:
    """按账本决定续跑时第一个缺结果的调用（lead 与队友共用；逐个顺序执行，它之后的调用一定没执行过）。

    - 账本里没有意图：意图在执行之前提交，没有就是没执行过，照常执行；
    - 已有终态（执行期间失租留下的迟到结果）：按记录补结果行，不再执行；
    - 仍是 running（结果未知）：效果可能已随工具自己那次事务提交，按记意图当时快照的重放策略处理——safe 再执行
      一次（执行次数加一），reconcile 先对账（已生效补结果、未生效再执行、判断不了转需要人工处理），never 与查不到
      的工具转需要人工处理。对账的上下文带这次调用的账本键（Agent 工具据此找回子运行）。
    """
    entry = (await calls.entries((tool_call.id,))).get(tool_call.id)
    if entry is None:
        return DanglingResolution("execute")
    if entry.status in _SETTLED_STATUSES:
        output = await calls.settle_recorded(tool_call, entry)
        return DanglingResolution("settled", output=output)
    if entry.status != "running" or tool is None:
        return DanglingResolution("abandon")
    replay = ReplayPolicy(entry.replay) if entry.replay else ReplayPolicy.NEVER
    if replay is ReplayPolicy.SAFE:
        return DanglingResolution("execute", entry)
    if replay is ReplayPolicy.RECONCILE and isinstance(tool, Reconcilable):
        base = reconcile_context()
        key = calls.key_of(tool_call.id)
        sandbox = calls.sandbox(
            session_id=base.session_id,
            workspace_id=base.workspace_id,
            user_id=base.user_id,
            profile=base.profile or "lead",
            access=base.shell_access,
            tmp_root=base.shell_tmp_root,
            call=key,
        )
        ctx = replace(base, call=key, sandbox=sandbox)
        # 对账只读外部状态，给一次只读事务拿会话；不提交，块结束即回滚。
        verdict = await tool.reconcile(tool_call.arguments, replace(ctx, db=calls.db))
        if verdict.verdict is ReconcileVerdict.UNKNOWN:
            return DanglingResolution("abandon")
        if verdict.output is not None:
            await calls.record_applied(tool_call, verdict.output, entry)
            return DanglingResolution("settled", output=verdict.output)
        return DanglingResolution("execute", entry)
    return DanglingResolution("abandon")


# 账本里已有结果的状态：迟到结果按记录补结果行。
_SETTLED_STATUSES = frozenset({"succeeded", "failed"})
