"""工具执行的动作层：执行身份、执行编排与统一工具网关（docs/short-transaction-design.md §3.1、§7.3）。

``ToolSet`` 只表示某个运行时可见的工具集合，``ToolExecutor`` 负责能力检查、Hook 与实际执行，
调用记录写在哪个事务里、事务型工具在哪个工作单元里执行由 ``CallLedger`` 决定：
- ``SessionCallLedger``：调用方持有长事务（lead 第 6 步、子代理第 9 步之前），调用记录随调用方事务经 run_sync
  写入；事务型工具在属于本执行、不带围栏的网关里各自一个短事务提交（过渡形态，见 §18 第 5 步）；
- 队友的工作单元实现在 runtime/teammate.py：调用记录、事务型工具的写入与结果消息同一次提交。
``ToolGateway`` 把 profile、可信身份和这两个对象绑定成一个不可绕过的运行时入口，避免主 Agent、SubAgent 和
Workflow 节点各自拼接执行参数。
"""

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol
from uuid import UUID

from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from core.event_bus import NullStreamBus, RunBus, StreamBus
from core.events import ORCHESTRATOR_ACTOR, Actor, BusEvent
from harness.app.ports import SubAgentLauncher
from harness.app.tool_set import ToolSet
from harness.app.uow_port import UnitOfWork
from harness.domain.review import check_capability
from harness.domain.tool import (
    ScopedGrant,
    ScriptReader,
    ShellAccess,
    ToolContext,
    ToolOutput,
    ToolProfile,
    TransactionalTool,
)
from hooks import HookContext, HookEvent, get_hook_registry
from tools.models import ToolCallRecord
from tools.service import ToolService, apply_tool

logger = logging.getLogger(__name__)

# 按执行的事件出口构造属于该执行的工作单元网关，由组装根提供。
type UnitOfWorkFactory = Callable[[RunBus], UnitOfWork]


class CallLedger(Protocol):
    """一次工具调用的落库方式：调用记录写在哪个事务里，事务型工具在哪个工作单元里执行。

    ToolExecutor 只按调用的阶段调它；记录与结果写到哪张表、几次提交由实现决定。
    """

    async def reject(self, tool_name: str, input_args: dict[str, Any], message: str) -> None:
        """能力拒绝、PreToolUse 拦截：记一条失败的调用，message 原样作为结果回给模型。"""
        ...

    async def start(self, tool_name: str, input_args: dict[str, Any]) -> object:
        """I/O 型工具开始执行前记 running，返回交给 fail / finish 的句柄。"""
        ...

    async def fail(self, ref: object, message: str) -> None:
        """I/O 型工具执行抛错。"""
        ...

    async def finish(self, ref: object, output: ToolOutput) -> None:
        """I/O 型工具执行完毕：按结果收尾。"""
        ...

    async def settle(self, tool_name: str, input_args: dict[str, Any], output: ToolOutput) -> None:
        """事务型工具没走到写入（入参不合法）：记一条已完成的调用。"""
        ...

    async def apply(
        self,
        tool: TransactionalTool,
        args: BaseModel,
        ctx: ToolContext,
        tool_name: str,
        input_args: dict[str, Any],
    ) -> ToolOutput:
        """事务型工具：业务写入在工作单元里执行并提交；抛错时自己记下失败再重抛。"""
        ...


@dataclass(frozen=True)
class CallSite:
    """一次工具调用的落库身份：会话、工具名、要复用的调用记录（审批后恢复）、所属 assistant 消息、
    归属的 Agent、工具来源，以及提交后发事件用的事件总线（没有时事件丢弃）。"""

    session_id: int
    tool_name: str
    record: ToolCallRecord | None
    message_id: int | None
    agent_id: int | None
    source: str | None
    bus: StreamBus | None


class CallBinding(Protocol):
    """工具网关与它所属执行的绑定：调用方的长事务会话（若有）、读库入口与每次调用的落库方式。"""

    @property
    def db(self) -> AsyncSession | None: ...

    @property
    def read(self) -> ScriptReader | None: ...

    def ledger(self, site: CallSite) -> CallLedger: ...


class SessionBinding:
    """调用方持有长事务的执行（lead 第 6 步、子代理第 9 步之前）：记录随长事务，事务型工具与读库经工作单元。

    unit_of_work 是组装根给的「按事件总线构造属于本执行的网关」；None 表示本装配不能执行事务型工具与读库
    （测试里只跑 I/O 型工具的回合配置），调到时抛中文异常，不回落到长事务。
    """

    def __init__(self, db: AsyncSession, unit_of_work: UnitOfWorkFactory | None) -> None:
        self._db = db
        self._unit_of_work = unit_of_work

    @property
    def db(self) -> AsyncSession:
        return self._db

    @property
    def read(self) -> ScriptReader | None:
        if self._unit_of_work is None:
            return None
        # 读脚本不发事件、不失租，事件出口用不上。
        return self._unit_of_work(NullStreamBus()).read

    def ledger(self, site: CallSite) -> CallLedger:
        uow = None
        if self._unit_of_work is not None:
            uow = self._unit_of_work(_run_bus(site.bus))
        return SessionCallLedger(
            self._db,
            uow=uow,
            session_id=site.session_id,
            record=site.record,
            message_id=site.message_id,
            agent_id=site.agent_id,
            source=site.source,
        )


def _run_bus(bus: StreamBus | None) -> RunBus:
    """不带围栏的写不会失租：调用方的事件总线只用来在提交后发事件，没有时事件丢弃。"""
    if bus is None:
        return NullStreamBus()
    return _EmitOnlyBus(bus)


class _EmitOnlyBus:
    """把调用方的事件总线接到不带围栏的网关上：只转发 emit；失租通知不会发生（没有围栏）。"""

    def __init__(self, bus: StreamBus) -> None:
        self._bus = bus

    async def emit(self, event: BusEvent) -> None:
        await self._bus.emit(event)

    def mark_lease_lost(self) -> None:
        return None


class SessionCallLedger:
    """调用方持有长事务时的落库方式：调用记录随调用方事务（run_sync 过渡写法）。

    事务型工具在属于本执行、不带围栏的网关里各自一个短事务提交，写入立即对其他执行可见（队友不必等 lead
    回合结束才收到消息），调用方事务从不持有这些写入的行锁，不会与之互等。过渡期语义：效果已提交而调用记录
    还在长事务里，回合回滚后会出现「有效果、没记录」；第 6 步工具改成意图、执行、结果三段后消除。
    """

    def __init__(
        self,
        db: AsyncSession,
        *,
        uow: UnitOfWork | None,
        session_id: int,
        record: ToolCallRecord | None,
        message_id: int | None,
        agent_id: int | None,
        source: str | None,
    ) -> None:
        self._db = db
        self._uow = uow
        self._session_id = session_id
        self._record = record
        self._message_id = message_id
        self._agent_id = agent_id
        self._source = source

    async def _open(self, tool_name: str, input_args: dict[str, Any]) -> ToolCallRecord:
        """新建 running 调用记录；已有记录（如审批后恢复）则回到 running 并覆盖入参。"""
        return await self._db.run_sync(
            lambda sync_db: ToolService(sync_db).open_call(
                self._record,
                self._session_id,
                tool_name,
                input_args,
                source=self._source,
                message_id=self._message_id,
                agent_id=self._agent_id,
            )
        )

    async def reject(self, tool_name: str, input_args: dict[str, Any], message: str) -> None:
        record = await self._open(tool_name, input_args)
        await self.fail(record, message)

    async def start(self, tool_name: str, input_args: dict[str, Any]) -> object:
        return await self._open(tool_name, input_args)

    async def fail(self, ref: object, message: str) -> None:
        await self._db.run_sync(lambda sync_db: ToolService(sync_db).fail_call(ref, message))

    async def finish(self, ref: object, output: ToolOutput) -> None:
        await self._db.run_sync(lambda sync_db: ToolService(sync_db).finish_call(ref, output))

    async def settle(self, tool_name: str, input_args: dict[str, Any], output: ToolOutput) -> None:
        record = await self._open(tool_name, input_args)
        await self.finish(record, output)

    async def apply(
        self,
        tool: TransactionalTool,
        args: BaseModel,
        ctx: ToolContext,
        tool_name: str,
        input_args: dict[str, Any],
    ) -> ToolOutput:
        if self._uow is None:
            raise AgentException.message("当前执行没有工作单元，不能执行事务型工具", {"tool_name": tool_name})
        record = await self._open(tool_name, input_args)
        try:
            output = await self._uow.write(None, apply_tool, tool, args, ctx)
        except Exception as exc:
            await self.fail(record, str(exc))
            raise
        await self.finish(record, output)
        return output


@dataclass(frozen=True)
class ToolExecutionContext:
    """一次工具网关的不可变执行身份。

    该对象只保存安全边界，不包含数据库连接或事件总线；运行时依赖仍由
    ``ToolExecutor`` 在调用时注入。这样上下文可以安全地在恢复、审计和测试中复用。
    """

    profile: ToolProfile
    principal_name: str
    agent_id: int | None = None
    allowed_skill_names: frozenset[str] | None = None
    shell_access: ShellAccess = ShellAccess.FULL
    shell_tmp_root: Path | None = None

    def __post_init__(self) -> None:
        if not self.principal_name.strip():
            raise ValueError("工具执行主体不能为空")
        if self.allowed_skill_names is not None:
            object.__setattr__(
                self,
                "allowed_skill_names",
                frozenset(self.allowed_skill_names),
            )
        if self.shell_tmp_root is not None:
            object.__setattr__(self, "shell_tmp_root", Path(self.shell_tmp_root))

    def with_turn(self, turn_id: UUID | None = None) -> ToolExecutionContext:
        """保留兼容接口；身份本身不包含 turn，不允许借此变更权限。"""
        del turn_id
        return self


def _profile_from_actor(actor: Actor) -> ToolProfile:
    """兼容旧调用点的 actor -> profile 映射。

    新运行时应显式传入 profile；这里仅为直接使用 ToolExecutor 的旧代码保留
    安全默认值。显示名称永远不参与能力判定。
    """
    role = actor.role.value
    if role == "subagent":
        return "subagent"
    if role == "teammate":
        return "teammate"
    return "lead"


def _principal_from_actor(actor: Actor) -> str:
    return "lead" if actor.role.value == "orchestrator" else actor.name


class ToolExecutor:
    """一次工具执行的编排：能力检查、PreToolUse / PostToolUse Hook、调用工具；落库经调用方给的 CallLedger。

    事务型工具交给 ledger 在工作单元里执行，I/O 型工具在事务之外执行。
    """

    def __init__(self, registry: ToolSet, policy_source: ToolSet):
        """policy_source 是本回合的策略全集，由网关或运行时传入。"""
        self.registry = registry
        # 能力策略按工具名查策略全集，而不是 registry：registry 是裁剪后的
        # 可见集合，被裁掉的工具若按它查会变成 unknown，从而跳过下面的能力检查。
        # 工具来源（tool_calls.source）同样按策略全集查。
        self.policy_source = policy_source

    async def run(
        self,
        session_id: int,
        tool_name: str,
        input_args: dict[str, Any],
        *,
        ledger: CallLedger,
        read: ScriptReader | None,
        db: AsyncSession | None = None,
        bus: StreamBus | None = None,
        actor: Actor | None = None,
        turn_id: UUID | None = None,
        user_id: int | None = None,
        workspace_id: int | None = None,
        shell_access: ShellAccess = ShellAccess.FULL,
        shell_tmp_root: Path | None = None,
        allowed_skill_names: frozenset[str] | None = None,
        profile: ToolProfile | None = None,
        principal_name: str | None = None,
        execution_context: ToolExecutionContext | None = None,
        round_tool_names: frozenset[str] | None = None,
        subagents: SubAgentLauncher | None = None,
        scoped: ScopedGrant | None = None,
    ) -> ToolOutput:
        """执行工具并记录调用状态。

        这里是三类 actor(orchestrator / subagent / teammate)工具执行的唯一交汇点,
        因此把 PreToolUse / PostToolUse 两个 hook 挂在此处,一处覆盖全部产出者。
        ledger 决定调用记录与事务型工具的写入落在哪个事务里；read 是 I/O 型工具的读库入口，db 是调用方
        长事务的会话（只有 lead 专用的 Agent、WritePlan 还在用），两者原样放进工具上下文；
        subagents 是运行时注入的子代理启动器,scoped 是本执行的作用域工具。
        能力拒绝与 Hook 拦截的文本以 ToolOutput.ok 返回,与原先回给模型的结果一致。
        """
        actor = actor or ORCHESTRATOR_ACTOR
        if execution_context is not None:
            # 网关创建时冻结的上下文优先级高于兼容参数，避免调用方借助一次
            # ``run`` 临时替换 profile、主体或资源白名单。
            resolved_profile = execution_context.profile
            resolved_principal = execution_context.principal_name
            allowed_skill_names = execution_context.allowed_skill_names
            shell_access = execution_context.shell_access
            shell_tmp_root = execution_context.shell_tmp_root
        else:
            resolved_profile = profile or _profile_from_actor(actor)
            resolved_principal = principal_name or _principal_from_actor(actor)
        hooks = get_hook_registry()

        # 注册表裁剪只影响模型可见 schema，不能作为最终安全边界。任何旧
        # 配置、直接调用或恢复路径都必须在网关再次经过能力策略。
        policy = self.policy_source.policy_for(tool_name)
        # 未声明策略的自定义工具保留旧的直接 ToolExecutor 兼容路径；一旦
        # 运行时显式携带 profile，则未知工具也必须先登记策略才能调用。
        capability_check_required = profile is not None or policy.category != "unknown"
        denied: str | None = None
        if capability_check_required:
            # 与审核规则共用同一份能力检查（档位 + Skill 白名单），这里是执行层的纵深防御，
            # 不能只依赖工具自身的错误文本或模型可见 schema。跳过时策略必为未知工具策略，
            # 它不要求绑定 skill，所以只跳过档位检查不会漏掉 Skill 白名单检查。
            denied = check_capability(
                tool_name,
                policy,
                resolved_profile,
                input_args,
                allowed_skill_names,
            )
        # 被策略拒绝的调用同样落一条失败记录并触发 PostToolUse，便于审计；
        # 拒绝理由作为工具结果回给模型，不抛异常。
        if denied is not None:
            await ledger.reject(tool_name, input_args, denied)
            await hooks.trigger(
                HookContext(
                    event=HookEvent.POST_TOOL_USE,
                    session_id=session_id,
                    actor=actor,
                    turn_id=turn_id,
                    tool_name=tool_name,
                    tool_input=input_args,
                    tool_output=denied,
                    is_error=True,
                )
            )
            return ToolOutput.ok(denied)

        # PreToolUse:可拦截(block)或改写入参(updated_input)。permission 已在
        # 更高层(orchestrator _execute_tool_calls)裁决过,此处 hook 只能更严,不能提权。
        pre_outcomes = await hooks.trigger(
            HookContext(
                event=HookEvent.PRE_TOOL_USE,
                session_id=session_id,
                actor=actor,
                turn_id=turn_id,
                tool_name=tool_name,
                tool_input=input_args,
            )
        )
        # 多个 hook 的结果按注册顺序合并：updated_input 依次覆盖，block 取第一个。
        blocked: str | None = None
        for outcome in pre_outcomes:
            if outcome.updated_input is not None:
                input_args = outcome.updated_input
            if blocked is None and outcome.block is not None:
                blocked = outcome.block

        if blocked is not None:
            # 被 PreToolUse hook 拦截:不执行工具,留一条失败记录,把拦截理由作为结果回给模型。
            await ledger.reject(tool_name, input_args, blocked)
            return ToolOutput.ok(blocked)

        # 三态日志只记工具名与结果,不记入参:入参可能含敏感路径、命令或密钥。
        logger.info(
            "工具开始执行",
            extra={
                "session_id": session_id,
                "turn_id": str(turn_id),
                "tool_name": tool_name,
            },
        )
        started_at = time.perf_counter()
        ref: object = None
        # ledger 已接手这次调用的记录（事务型的 apply 自己记失败；I/O 型的记录失败时不再重记）。
        recorded = False
        try:
            tool = self.registry.get(tool_name)
            ctx = ToolContext(
                session_id=session_id,
                db=db,
                bus=bus,
                turn_id=turn_id,
                user_id=user_id,
                workspace_id=workspace_id,
                principal_name=resolved_principal,
                profile=resolved_profile,
                allowed_tool_names=self.registry.names,
                round_tool_names=round_tool_names,
                allowed_skill_names=allowed_skill_names,
                shell_access=shell_access,
                shell_tmp_root=shell_tmp_root,
                subagents=subagents,
                scoped=scoped,
                read=read,
            )
            recorded = True
            if isinstance(tool, TransactionalTool):
                output = await self._apply(ledger, tool, ctx, tool_name, input_args)
            else:
                ref = await ledger.start(tool_name, input_args)
                output = await tool.execute(input_args, ctx)
        except Exception as exc:
            # 失败先记日志再落库,避免后续落库或 hook 抛错吞掉现场;不改变原有 raise 时序。
            logger.exception(
                "工具执行失败",
                extra={
                    "session_id": session_id,
                    "turn_id": str(turn_id),
                    "tool_name": tool_name,
                    "duration_ms": round((time.perf_counter() - started_at) * 1000, 2),
                },
            )
            if ref is not None:
                await ledger.fail(ref, str(exc))
            elif not recorded:
                # 还没交给 ledger 就失败了（如工具不在可见集合里）：同样留一条失败记录。
                await ledger.reject(tool_name, input_args, str(exc))
            # 让"工具失败告警" hook 能观测到;触发后原样上抛。
            await hooks.trigger(
                HookContext(
                    event=HookEvent.POST_TOOL_USE,
                    session_id=session_id,
                    actor=actor,
                    turn_id=turn_id,
                    tool_name=tool_name,
                    tool_input=input_args,
                    tool_output=str(exc),
                    is_error=True,
                )
            )
            raise
        if ref is not None:
            # is_error 的结果（如 MCP 的 isError、调用超时）记为失败，失败文本仍原样交给模型；
            # 文本已由工具自己截断（MCP 按 mcp_max_output_chars）。内置工具不会返回 is_error。
            await ledger.finish(ref, output)
        logger.info(
            "工具执行完成",
            extra={
                "session_id": session_id,
                "turn_id": str(turn_id),
                "tool_name": tool_name,
                "status": "error" if output.is_error else "success",
                "duration_ms": round((time.perf_counter() - started_at) * 1000, 2),
            },
        )

        # PostToolUse:观察副作用 / 检查输出(返回值不改写结果,只做观测与副作用)。
        await hooks.trigger(
            HookContext(
                event=HookEvent.POST_TOOL_USE,
                session_id=session_id,
                actor=actor,
                turn_id=turn_id,
                tool_name=tool_name,
                tool_input=input_args,
                tool_output=output.text,
                is_error=output.is_error,
            )
        )
        return output

    @staticmethod
    async def _apply(
        ledger: CallLedger,
        tool: TransactionalTool,
        ctx: ToolContext,
        tool_name: str,
        input_args: dict[str, Any],
    ) -> ToolOutput:
        """事务型工具：入参不合法时不写入，错误文本作为结果回给模型（与 I/O 型一致）。"""
        args = tool.parse_arguments(input_args)
        if isinstance(args, str):
            output = ToolOutput.ok(args)
            await ledger.settle(tool_name, input_args, output)
            return output
        return await ledger.apply(tool, args, ctx, tool_name, input_args)


@dataclass
class ToolGateway:
    """一个执行身份对应的工具网关。

    ``registry`` 是已经按 profile 和父级白名单裁剪后的集合；``run`` 仍然把
    profile 再传给 ``ToolExecutor``，因此即使调用方持有旧的工具名，也会在执行层
    再次经过策略检查。``policies`` 是本回合按名查策略的策略全集（不按可见集裁剪），
    构造期裁剪与执行层兜底都查它。``subagents`` 是运行时注入的子代理启动器，``scoped`` 是本执行的
    作用域工具，两者都随每次执行放进工具上下文，供 Agent 工具交给子执行。``binding`` 决定调用记录与
    事务型工具的写入落在哪个事务里，None 表示网关没有绑定执行（只做裁剪与校验），执行时抛中文异常。
    """

    binding: CallBinding | None
    registry: ToolSet
    profile: ToolProfile
    principal_name: str
    policies: ToolSet
    agent_id: int | None = None
    allowed_skill_names: frozenset[str] | None = None
    shell_access: ShellAccess = ShellAccess.FULL
    shell_tmp_root: Path | None = None
    subagents: SubAgentLauncher | None = None
    scoped: ScopedGrant | None = None
    context: ToolExecutionContext = field(init=False)
    executor: ToolExecutor = field(init=False)

    @staticmethod
    def _ordered_registry_names(registry: ToolSet) -> tuple[str, ...] | None:
        """读取注册表工具名并尽量保留注册顺序。

        ``ToolSet.names`` 是 ``frozenset``，适合做集合判断却不适合直接
        生成发给模型的工具 schema：集合迭代顺序可能变化，进而破坏请求缓存、
        测试快照和不同运行时之间的可重复性。正式注册表优先使用 ``tools``
        的插入顺序；旧扩展点只有 ``names`` 时再按名称排序，保证安全降级也
        具有确定顺序。
        """
        tools = getattr(registry, "tools", None)
        if tools is not None:
            return tuple(tool.name for tool in tools)
        names = getattr(registry, "names", None)
        if names is None:
            return None
        return tuple(sorted(names))

    def __post_init__(self) -> None:
        self.context = ToolExecutionContext(
            profile=self.profile,
            principal_name=self.principal_name,
            agent_id=self.agent_id,
            allowed_skill_names=self.allowed_skill_names,
            shell_access=self.shell_access,
            shell_tmp_root=self.shell_tmp_root,
        )
        # 即使调用方绕过 ``create`` 直接构造网关，也不能把完整注册表暴露给
        # 受限 profile。显式白名单的严格拒绝仍由 ``create`` 负责；这里负责
        # 保证模型可见集合与最终执行策略至少保持一致。
        registry_names = self._ordered_registry_names(self.registry)
        if registry_names is None:
            # 旧扩展点可能传入只实现了部分接口的替身注册表。无法读取工具名时，
            # 安全降级为空注册表，避免把未知对象当成完整能力集合而绕过 profile。
            self.registry = ToolSet()
        else:
            # 能力策略按策略全集查，与原按名查策略表的口径一致。
            allowed_names = self.policies.callable_names(
                registry_names,
                self.profile,
            )
            self.registry = self.registry.only(*allowed_names)
        self.executor = ToolExecutor(self.registry, self.policies)

    @classmethod
    def create(
        cls,
        binding: CallBinding | None,
        profile: ToolProfile,
        *,
        principal_name: str,
        policies: ToolSet,
        requested_names: list[str] | tuple[str, ...] | frozenset[str] | None = None,
        strict: bool = True,
        agent_id: int | None = None,
        allowed_skill_names: frozenset[str] | None = None,
        shell_access: ShellAccess = ShellAccess.FULL,
        shell_tmp_root: Path | None = None,
        subagents: SubAgentLauncher | None = None,
        scoped: ScopedGrant | None = None,
    ) -> ToolGateway:
        """创建网关并在构造期裁剪工具集合。

        ``policies`` 是策略全集，同时作为裁剪的底集。``requested_names`` 表示父 Agent
        或 Agent 配置给出的硬白名单。显式白名单中出现当前 profile 不允许调用的工具时
        直接报错，避免静默丢失配置导致模型以为自己拥有某个工具却在运行时才发现不存在。
        """
        registry = policies
        if requested_names is not None:
            # 显式配置属于“绑定”动作，必须使用 bindable 策略；Skill 工具只能由
            # 运行时根据已绑定 Skill 自动注入，不能把 SkillRun 直接写进用户 Agent 配置。
            names = registry.bindable_names(
                requested_names,
                profile,
                strict=strict,
            )
            unknown = [
                name for name in dict.fromkeys(requested_names) if name not in registry.names
            ]
            if strict and unknown:
                raise ValueError(f"工具不存在或未注册: {', '.join(unknown)}")
        else:
            names = registry.callable_names(registry.names, profile)
        return cls(
            binding,
            registry.only(*names),
            profile,
            principal_name,
            policies,
            agent_id=agent_id,
            allowed_skill_names=allowed_skill_names,
            shell_access=shell_access,
            shell_tmp_root=shell_tmp_root,
            subagents=subagents,
            scoped=scoped,
        )

    @classmethod
    def from_registry(
        cls,
        binding: CallBinding | None,
        registry: ToolSet,
        profile: ToolProfile,
        *,
        principal_name: str,
        policies: ToolSet,
        strict: bool = True,
        agent_id: int | None = None,
        allowed_skill_names: frozenset[str] | None = None,
        shell_access: ShellAccess = ShellAccess.FULL,
        shell_tmp_root: Path | None = None,
        subagents: SubAgentLauncher | None = None,
        scoped: ScopedGrant | None = None,
    ) -> ToolGateway:
        """从已有注册表构造网关，并严格校验其能力边界。

        运行时通常已经根据 Plan Mode、父 Agent 白名单或 Workflow 节点得到一个
        裁剪后的 ``ToolSet``，此方法避免重新创建工具集，同时保证正式入口
        不会静默吞掉 profile 不允许的工具。能力策略按 ``policies`` 查。
        """
        registry_names = cls._ordered_registry_names(registry)
        if registry_names is None:
            # 兼容旧的 _resolve_tools 替身；没有可审计的 names 时不暴露任何工具。
            safe_registry = ToolSet()
        else:
            names = policies.callable_names(
                registry_names,
                profile,
                strict=strict,
            )
            safe_registry = registry.only(*names)
        return cls(
            binding,
            safe_registry,
            profile,
            principal_name,
            policies,
            agent_id=agent_id,
            allowed_skill_names=allowed_skill_names,
            shell_access=shell_access,
            shell_tmp_root=shell_tmp_root,
            subagents=subagents,
            scoped=scoped,
        )

    def validate_input(self, name: str, data: dict[str, Any]) -> dict[str, Any]:
        return self.registry.validate_input(name, data)

    def _require_binding(self) -> CallBinding:
        if self.binding is None:
            raise AgentException.message("工具网关没有绑定执行，不能执行工具")
        return self.binding

    async def start_call(
        self,
        session_id: int,
        tool_name: str,
        input_args: dict[str, Any],
        *,
        message_id: int | None = None,
        agent_id: int | None = None,
    ) -> ToolCallRecord:
        """挂起等待人工交互前先建调用记录（lead 交互流程）；随调用方长事务写入。

        agent_id 是网关绑定的归属；参数保留仅为兼容旧调用点，不能覆盖。工具来源按策略全集查。
        """
        db = self._require_binding().db
        if db is None:
            raise AgentException.message("当前执行没有长事务会话，不能预建调用记录")
        source = self.policies.source_of(tool_name)
        return await db.run_sync(
            lambda sync_db: ToolService(sync_db).start_call(
                session_id,
                tool_name,
                input_args,
                source=source,
                message_id=message_id,
                agent_id=self.agent_id,
            )
        )

    async def run(
        self,
        session_id: int,
        tool_name: str,
        input_args: dict[str, Any],
        *,
        message_id: int | None = None,
        bus: StreamBus | None = None,
        record: ToolCallRecord | None = None,
        actor: Actor | None = None,
        turn_id: UUID | None = None,
        user_id: int | None = None,
        workspace_id: int | None = None,
        shell_access: ShellAccess | None = None,
        shell_tmp_root: Path | None = None,
        agent_id: int | None = None,
        allowed_skill_names: frozenset[str] | None = None,
        round_tool_names: frozenset[str] | None = None,
    ) -> ToolOutput:
        """执行工具，profile、身份和资源边界只能来自网关自身。

        参数中的 ``allowed_skill_names``、``shell_access``、``shell_tmp_root``
        和 ``agent_id`` 仅为迁移期兼容保留，不能用来扩大网关创建时的能力。
        否则持有一个受限网关的内部调用方可以在执行时临时换成更宽权限。
        ``round_tool_names`` 只会进一步收窄委派出去的子 Agent 的工具，不扩大本网关的能力。
        record 非空时复用该调用记录（审批通过后复用之前的 awaiting 记录）。
        """
        binding = self._require_binding()
        ledger = binding.ledger(
            CallSite(
                session_id=session_id,
                tool_name=tool_name,
                record=record,
                message_id=message_id,
                agent_id=self.context.agent_id,
                source=self.policies.source_of(tool_name),
                bus=bus,
            )
        )
        return await self.executor.run(
            session_id,
            tool_name,
            input_args,
            ledger=ledger,
            read=binding.read,
            db=binding.db,
            bus=bus,
            actor=actor,
            turn_id=turn_id,
            user_id=user_id,
            workspace_id=workspace_id,
            # 权限敏感字段永远采用网关快照；调用方只能通过构造新的网关
            # 获得不同边界，不能在单次调用中提权。
            profile=self.context.profile,
            principal_name=self.context.principal_name,
            allowed_skill_names=self.context.allowed_skill_names,
            shell_access=self.context.shell_access,
            shell_tmp_root=self.context.shell_tmp_root,
            execution_context=self.context,
            round_tool_names=round_tool_names,
            subagents=self.subagents,
            scoped=self.scoped,
        )


class ToolCallRecords:
    """工具调用记录的状态流转，与工具边界无关：flush 不提交，随调用方事务生效。

    第 2 步过渡期持有调用方的 AsyncSession，在原事务里经 run_sync 调用同步的 ToolService。
    """

    def __init__(self, db: AsyncSession) -> None:
        self.db = db

    async def get_call(self, tool_call_id: int) -> ToolCallRecord | None:
        """按 ID 读取工具调用记录，不存在时返回 None，不校验会话归属。"""
        return await self.db.run_sync(lambda sync_db: ToolService(sync_db).get_call(tool_call_id))

    async def get_interaction_call_required(
        self,
        tool_call_id: int,
        session_id: int,
    ) -> ToolCallRecord:
        """按可信会话读取人工交互关联的工具调用。"""
        return await self.db.run_sync(
            lambda sync_db: ToolService(sync_db).get_interaction_call_required(
                tool_call_id, session_id
            )
        )

    async def complete_call(self, record: ToolCallRecord, output: Any) -> ToolCallRecord:
        """把调用记录标记为成功并写入输出，用于不经真实执行的合成结果。"""
        return await self.db.run_sync(
            lambda sync_db: ToolService(sync_db).complete_call(record, output)
        )

    async def mark_call_awaiting(self, record: ToolCallRecord) -> ToolCallRecord:
        """把调用记录置为等待人工交互。"""
        return await self.db.run_sync(
            lambda sync_db: ToolService(sync_db).mark_call_awaiting(record)
        )

    async def reject_awaiting_call(self, record: ToolCallRecord, message: str) -> ToolCallRecord:
        """把等待人工交互的调用记录标记为拒绝并写入原因。"""
        return await self.db.run_sync(
            lambda sync_db: ToolService(sync_db).reject_awaiting_call(record, message)
        )
