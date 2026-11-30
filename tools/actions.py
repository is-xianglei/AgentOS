"""工具执行的动作层：执行身份、执行编排与统一工具网关（docs/short-transaction-design.md §3.1、§7.3）。

``ToolSet`` 只表示某个运行时可见的工具集合，``ToolExecutor`` 负责能力检查、Hook 与实际执行，
调用记录与事务型工具的写入落在哪个工作单元里由调用方给的 ``CallBinding`` 决定：lead、子代理、队友共用
runtime/calls.py 的 RunCalls，每个落库动作是一个工作单元——意图、事务外执行、结果三段（工具效果账本）；
事务型工具的意图、业务写入与结果同一次提交。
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

from core.errors import AgentException, LeaseLostError
from core.event_bus import RunBus
from core.events import ORCHESTRATOR_ACTOR, Actor
from harness.app.ports import SubAgentLauncher
from harness.app.sandbox_port import SessionSandbox
from harness.app.tool_set import ToolSet
from harness.app.uow_port import RunFence, UnitOfWork
from harness.domain.review import check_capability
from harness.domain.tool import (
    ScopedGrant,
    ScriptReader,
    ShellAccess,
    ToolCallKey,
    ToolContext,
    ToolOutput,
    ToolProfile,
    TransactionalTool,
)
from hooks import HookContext, HookEvent, get_hook_registry
from tools.service import LedgerEntry

logger = logging.getLogger(__name__)

# 按执行的事件出口构造属于该执行的工作单元网关，由组装根提供。
type UnitOfWorkFactory = Callable[[RunBus], UnitOfWork]


class CallLedger(Protocol):
    """一次工具调用的落库方式：调用记录与结果写在哪些工作单元里，事务型工具在哪个工作单元里执行。

    ToolExecutor 只按调用的阶段调它；记录与结果写到哪张表、几次提交由实现决定。
    """

    async def reject(self, tool_name: str, input_args: dict[str, Any], message: str) -> None:
        """能力拒绝、PreToolUse 拦截：记一条失败的调用，message 原样作为结果回给模型。"""
        ...

    async def start(self, tool_name: str, input_args: dict[str, Any]) -> object:
        """I/O 型工具开始执行前记意图（running），返回交给 fail / finish 的句柄。"""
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
    """一次工具调用的落库身份：会话、工具名、模型侧 tool_use id、审核后的入参（结果行用它）、发起它的
    assistant 消息、账本里已有的记录（审批后执行、safe 重放时非空）、归属的 Agent、工具来源，
    以及提交后发事件用的事件总线（没有时事件丢弃）。"""

    session_id: int
    tool_name: str
    tool_use_id: str | None
    arguments: dict[str, Any]
    message_id: int | None
    existing: LedgerEntry | None
    agent_id: int | None
    source: str | None
    bus: RunBus | None


class CallBinding(Protocol):
    """工具网关与它所属执行的绑定：读库入口、本执行写库的围栏、调用的账本键与每次调用的落库方式。"""

    @property
    def read(self) -> ScriptReader | None: ...

    def fence(self) -> RunFence | None:
        """本执行写库的围栏，放进工具上下文交给子运行（Agent 工具，§13.1）。"""
        ...

    def key_of(self, tool_use_id: str) -> ToolCallKey | None:
        """这次调用在账本里的键；没有根运行时为 None。"""
        ...

    def ledger(self, site: CallSite) -> CallLedger: ...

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
    ) -> SessionSandbox | None:
        """这次调用的会话沙箱门面（命令登记经本执行的网关、带本执行的围栏）；执行没有沙箱入口时为 None。"""
        ...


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
        bus: RunBus | None = None,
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
        fence: RunFence | None = None,
        call: ToolCallKey | None = None,
        sandbox: SessionSandbox | None = None,
    ) -> ToolOutput:
        """执行工具并记录调用状态。

        这里是三类 actor(orchestrator / subagent / teammate)工具执行的唯一交汇点,
        因此把 PreToolUse / PostToolUse 两个 hook 挂在此处,一处覆盖全部产出者。
        ledger 决定调用记录与事务型工具的写入落在哪个工作单元里；read 是 I/O 型工具的读库入口，原样放进工具上下文；
        subagents 是运行时注入的子代理启动器,scoped 是本执行的作用域工具,fence 与 call 是本执行写库的围栏与
        这次调用的账本键(都放进工具上下文,Agent 工具交给子运行);sandbox 是这次调用的会话沙箱门面。
        能力拒绝与 Hook 拦截的文本以 ToolOutput.ok 返回,与原先回给模型的结果一致。
        工具自身抛出失租(子运行的写在根运行的围栏上失败)时不记结果、原样上抛:效果是否完整未知,
        意图保持执行中,由接手者对账或终态脚本收尾。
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
                fence=fence,
                call=call,
                sandbox=sandbox,
            )
            recorded = True
            if isinstance(tool, TransactionalTool):
                output = await self._apply(ledger, tool, ctx, tool_name, input_args)
            else:
                ref = await ledger.start(tool_name, input_args)
                output = await tool.execute(input_args, ctx)
        except LeaseLostError:
            logger.info(
                "执行租约已失效，工具执行中止，不记结果",
                extra={"session_id": session_id, "turn_id": str(turn_id), "tool_name": tool_name},
            )
            raise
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

    async def run(
        self,
        session_id: int,
        tool_name: str,
        input_args: dict[str, Any],
        *,
        tool_use_id: str | None = None,
        message_id: int | None = None,
        existing: LedgerEntry | None = None,
        bus: RunBus | None = None,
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
        tool_use_id 是账本键里的模型侧调用 ID；message_id 是发起它的 assistant 消息（lead 才有）；
        existing 是账本里已有的记录（审批后执行、safe 重放），None 表示新调用。
        """
        binding = self._require_binding()
        call = binding.key_of(tool_use_id) if tool_use_id is not None else None
        ledger = binding.ledger(
            CallSite(
                session_id=session_id,
                tool_name=tool_name,
                tool_use_id=tool_use_id,
                arguments=input_args,
                message_id=message_id,
                existing=existing,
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
            fence=binding.fence(),
            call=call,
            sandbox=binding.sandbox(
                session_id=session_id,
                workspace_id=workspace_id,
                user_id=user_id,
                profile=self.context.profile,
                access=self.context.shell_access,
                tmp_root=self.context.shell_tmp_root,
                call=call,
            ),
        )
