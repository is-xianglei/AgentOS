"""一次执行的工具调用落库：工具效果账本与结果行，lead、子代理、队友共用（docs/short-transaction-design.md §7.3）。

RunCalls 既是工具网关的 CallBinding（每个落库动作一个带本运行围栏的工作单元：意图 → 事务外执行 → 结果；
事务型工具的意图、业务写入与结果一次写），也是执行体的结果收尾（没经网关的调用只写结果行）。
差异只在构造参数：发起方（账本键）、结果行去处（lead 写会话消息、队友写成员历史、子代理不写）与围栏。
结果写的围栏失败（执行期间失租）时效果已经发生：改为不带围栏、只按账本 CAS 记一笔迟到结果，再把失租交给调用方。
有结果行的写先在本执行的事件出口为 tool_result 预留 offset：脚本把它记作结果行的落库水位并交回带这个 offset 的事件，
网关提交后发出（调用方被取消也照样发出）；写库失败时释放预留。tool_result 因此只由结果行的写发出，执行者不再另发
（没有结果行的子代理除外，§13.2）。
"""

from collections.abc import Callable, Iterable
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel

from core.errors import AgentException, LeaseLostError
from core.event_bus import RunBus
from harness.app.sandbox_port import SandboxAccess, SandboxCallScope, SessionSandbox
from harness.app.tool_set import ToolSet
from harness.app.uow_port import Outcome, RunFence, UnitOfWork
from harness.domain.messages import ToolCall
from harness.domain.tool import (
    Reconcilable,
    ReconcileVerdict,
    ReplayPolicy,
    ScriptReader,
    ShellAccess,
    Tool,
    ToolCaller,
    ToolCallKey,
    ToolContext,
    ToolOutput,
    ToolProfile,
    TransactionalTool,
)
from runtime.scripts.calls import (
    ResultTarget,
    RunCall,
    apply_call,
    fail_call,
    finish_call,
    read_ledger,
    record_call_result,
    record_late_result,
    reject_call,
    settle_awaiting_call,
    settle_call,
    settle_recorded_call,
    start_call,
)
from tools.actions import CallLedger, CallSite
from tools.service import LedgerCall, LedgerEntry, LedgerTicket


async def write_reserved[T](
    uow: UnitOfWork,
    bus: RunBus,
    fence: RunFence | None,
    script: Callable[..., Outcome[T]],
    *args: Any,
) -> T:
    """落库内容与提交后发出的事件对应同一件事时的写法（§13.2）：先在本执行的事件出口为事件预留 offset，以关键字参数
    offset 交给脚本（记作这条内容的落库水位、给事件带上），网关提交后发出；脚本没交回事件或写库失败时释放预留。"""
    offset = await bus.reserve()
    try:
        return await uow.write(fence, script, *args, offset=offset)
    finally:
        await bus.release(offset)


class RunCalls:
    """一次执行的工具调用落库方式，构造参数全部由运行时按执行给出。

    caller 是账本里的发起方（None 表示没有根运行，记录不带账本键，只在测试里出现）；target 是结果行去处，
    None 表示历史只在内存里；fence 给出本次写的围栏（lead 是本回合的检查点，队友是本激活的，子代理沿用根运行的，
    §13.1）；bus 是本执行的事件出口，为结果行的 tool_result 预留 offset（落库水位）；sandboxes 是组装根注入的
    会话沙箱入口，按调用给出门面，命令登记经本执行的网关与围栏。
    """

    def __init__(
        self,
        uow: UnitOfWork,
        *,
        session_id: int,
        caller: ToolCaller | None,
        target: ResultTarget | None,
        fence: Callable[[], RunFence],
        bus: RunBus,
        agent_id: int | None,
        policies: ToolSet,
        sandboxes: SandboxAccess,
    ) -> None:
        self._uow = uow
        self._sandboxes = sandboxes
        self._session_id = session_id
        self._caller = caller
        self._target = target
        self._fence = fence
        self._bus = bus
        self._agent_id = agent_id
        self._policies = policies
        # 已在网关里写过结果行的调用，收尾时不再写第二遍。
        self._written: set[str] = set()

    @property
    def read(self) -> ScriptReader:
        return self._uow.read

    def key_of(self, tool_use_id: str) -> ToolCallKey | None:
        """这次调用在账本里的键；没有根运行时为 None。"""
        if self._caller is None:
            return None
        return self._caller.key(tool_use_id)

    def sandbox(
        self,
        *,
        session_id: int,
        workspace_id: int | None,
        user_id: int | None,
        profile: ToolProfile,
        access: ShellAccess,
        tmp_root: Path | None,
        call: ToolCallKey | None,
    ) -> SessionSandbox:
        """这次调用的会话沙箱门面：命令登记经本执行的网关、带本执行的围栏。"""
        return self._sandboxes.for_call(
            SandboxCallScope(
                session_id=session_id,
                workspace_id=workspace_id,
                user_id=user_id,
                profile=profile,
                access=access,
                tmp_root=None if tmp_root is None else str(tmp_root),
                uow=self._uow,
                fence=self._fence(),
                call=call,
            )
        )

    def call_for(
        self,
        tool_call: ToolCall,
        *,
        message_id: int | None = None,
        agent_id: int | None = None,
    ) -> RunCall:
        """调用的落库身份：重放策略按记意图当时的声明快照（§7.1）；agent_id 缺省取本执行的归属。"""
        key = None
        if self._caller is not None:
            key = self._caller.key(tool_call.id)
        ledger = LedgerCall(
            session_id=self._session_id,
            tool_name=tool_call.tool_name,
            key=key,
            replay=self._policies.policy_for(tool_call.tool_name).replay,
            source=self._policies.source_of(tool_call.tool_name),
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

    @property
    def uow(self) -> UnitOfWork:
        return self._uow

    def fence(self) -> RunFence:
        """本次写的围栏（本运行的检查点；子代理沿用根运行的）。"""
        return self._fence()

    async def write_result[T](
        self,
        fence: RunFence | None,
        script: Callable[..., Outcome[T]],
        *args: Any,
    ) -> T:
        """写结果行的脚本：先为它的 tool_result 预留 offset，以关键字参数 offset 交给脚本（落库水位）；没有结果行
        （子代理）不预留。网关提交后发出脚本交回的事件；写库失败时释放预留，已发出的释放是空操作。"""
        if self._target is None:
            return await self._uow.write(fence, script, *args, offset=None)
        return await write_reserved(self._uow, self._bus, fence, script, *args)

    def mark_written(self, tool_use_id: str) -> None:
        self._written.add(tool_use_id)

    async def entries(self, tool_use_ids: Iterable[str]) -> dict[str, LedgerEntry]:
        """这些调用在本运行账本里已有的记录（续跑、恢复时据此决定）；没有根运行时为空。"""
        ids = tuple(tool_use_ids)
        if self._caller is None or not ids:
            return {}
        return await self._uow.read(
            read_ledger, self._caller.run_id, self._caller.caller_key, ids
        )

    async def settle(self, tool_call: ToolCall, output: str, is_error: bool) -> None:
        """这个调用的结果：网关里已随记录写过结果行就什么都不做，没经网关的（被拒、预算耗尽）只写结果行。"""
        if tool_call.id in self._written:
            self._written.discard(tool_call.id)
            return
        if self._target is None:
            return
        await self.write_result(
            self._fence(),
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
        await self.write_result(
            self._fence(), finish_call, self.call_for(tool_call), ticket, output
        )

    async def settle_awaiting(
        self, tool_call: ToolCall, entry: LedgerEntry, output: ToolOutput
    ) -> None:
        """已批准、还在等待中的调用不执行就收尾（审批期间作用域工具已变）：账本 CAS 与结果行一次写。"""
        await self.write_result(
            self._fence(),
            settle_awaiting_call,
            self.call_for(tool_call),
            entry.record_id,
            output,
        )

    async def settle_recorded(self, tool_call: ToolCall, entry: LedgerEntry) -> ToolOutput:
        """账本里已有终态、历史里却没有结果行（迟到结果）：按记录补结果行，不再执行，返回补上的结果。"""
        await self.write_result(
            self._fence(), settle_recorded_call, self.call_for(tool_call), entry
        )
        return entry.to_output()


class _RunLedger:
    """一次调用的 CallLedger：意图、结果各一个工作单元，事务型工具一个；结果行随记录一起写。"""

    def __init__(self, calls: RunCalls, call: RunCall, existing: LedgerEntry | None) -> None:
        self._calls = calls
        self._uow = calls.uow
        self._call = call
        self._existing = existing
        self._input_args: dict[str, Any] = {}

    def _written(self) -> None:
        self._calls.mark_written(self._call.tool_call.id)

    async def reject(self, tool_name: str, input_args: dict[str, Any], message: str) -> None:
        await self._calls.write_result(
            self._calls.fence(), reject_call, self._call, input_args, message
        )
        self._written()

    async def start(self, tool_name: str, input_args: dict[str, Any]) -> object:
        self._input_args = input_args
        return await self._uow.write(
            self._calls.fence(), start_call, self._call, input_args, self._existing
        )

    async def fail(self, ref: object, message: str) -> None:
        assert isinstance(ref, LedgerTicket)
        try:
            await self._calls.write_result(
                self._calls.fence(), fail_call, self._call, self._input_args, message, ref, None
            )
        except LeaseLostError:
            await self._late(ref, ToolOutput.error(message))
            raise
        self._written()

    async def finish(self, ref: object, output: ToolOutput) -> None:
        assert isinstance(ref, LedgerTicket)
        try:
            await self._calls.write_result(
                self._calls.fence(), finish_call, self._call, ref, output
            )
        except LeaseLostError:
            await self._late(ref, output)
            raise
        self._written()

    async def _late(self, ticket: LedgerTicket, output: ToolOutput) -> None:
        """结果写的围栏失败：效果已经发生，不带围栏、只按账本 CAS 记一笔迟到结果（§7.3），再把失租交出去。"""
        await self._uow.write(None, record_late_result, ticket, output)

    async def settle(self, tool_name: str, input_args: dict[str, Any], output: ToolOutput) -> None:
        await self._calls.write_result(
            self._calls.fence(), settle_call, self._call, input_args, output
        )
        self._written()

    async def apply(
        self,
        tool: TransactionalTool,
        args: BaseModel,
        ctx: ToolContext,
        tool_name: str,
        input_args: dict[str, Any],
    ) -> ToolOutput:
        try:
            output = await self._calls.write_result(
                self._calls.fence(),
                apply_call,
                self._call,
                input_args,
                self._existing,
                tool,
                args,
                ctx,
            )
        except LeaseLostError:
            raise
        except Exception as exc:
            # 业务写入已随它的工作单元回滚：另记一笔失败的调用与错误结果，再把异常交给调用方。
            await self._calls.write_result(
                self._calls.fence(),
                fail_call,
                self._call,
                input_args,
                str(exc),
                None,
                self._existing,
            )
            self._written()
            raise
        self._written()
        return output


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
    - 仍是 running（结果未知）：事务型工具不会悬空（效果与结果同一次提交），按 safe 处理；I/O 型按记意图当时
      快照的重放策略——safe 再执行一次（执行次数加一），reconcile 先对账（已生效补结果、未生效再执行、判断不了
      转需要人工处理），never 与查不到的工具转需要人工处理。对账的上下文带这次调用的账本键（Agent 工具据此找回子运行）。
    """
    entry = (await calls.entries((tool_call.id,))).get(tool_call.id)
    if entry is None:
        return DanglingResolution("execute")
    if entry.status in _SETTLED_STATUSES:
        output = await calls.settle_recorded(tool_call, entry)
        return DanglingResolution("settled", output=output)
    if entry.status != "running" or tool is None:
        return DanglingResolution("abandon")
    if isinstance(tool, TransactionalTool):
        return DanglingResolution("execute", entry)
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
        verdict = await tool.reconcile(tool_call.arguments, ctx)
        if verdict.verdict is ReconcileVerdict.UNKNOWN:
            return DanglingResolution("abandon")
        if verdict.output is not None:
            await calls.record_applied(tool_call, verdict.output, entry)
            return DanglingResolution("settled", output=verdict.output)
        return DanglingResolution("execute", entry)
    return DanglingResolution("abandon")


# 账本里已有结果的状态：迟到结果按记录补结果行。
_SETTLED_STATUSES = frozenset({"succeeded", "failed"})
