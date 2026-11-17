"""工具执行的动作层：执行身份、执行编排与统一工具网关（docs/short-transaction-design.md §3.1）。

``ToolSet`` 只表示某个运行时可见的工具集合，``ToolExecutor`` 负责能力检查、Hook 与实际执行，
调用记录的落库经同步数据层 ``tools.service.ToolService``。``ToolGateway`` 把 profile、可信身份和
这两个对象绑定成一个不可绕过的运行时入口，避免主 Agent、SubAgent 和 Workflow 节点各自拼接执行参数。
第 2 步过渡期仍持有调用方的 AsyncSession，在原事务里经 run_sync 调用数据层（§18 第 2 步）。
"""

import logging
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.event_bus import StreamBus
from core.events import ORCHESTRATOR_ACTOR, Actor
from harness.app.ports import SubAgentLauncher, TeamMailbox
from harness.app.tool_set import ToolSet
from harness.domain.review import check_capability
from harness.domain.tool import ScopedGrant, ShellAccess, ToolContext, ToolOutput, ToolProfile
from hooks import HookContext, HookEvent, get_hook_registry
from tools.models import ToolCallRecord
from tools.service import ToolService

logger = logging.getLogger(__name__)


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
    """一次工具执行的编排：能力检查、PreToolUse / PostToolUse Hook、调用工具，调用记录经 ToolService 落库。

    db 是调用方的 AsyncSession，调用记录随调用方事务生效；工具经 ToolContext 拿到同一个会话。
    """

    def __init__(self, db: AsyncSession, registry: ToolSet, policy_source: ToolSet):
        """policy_source 是本回合的策略全集，由网关或运行时传入。"""
        self.db = db
        self.registry = registry
        # 能力策略按工具名查策略全集，而不是 registry：registry 是裁剪后的
        # 可见集合，被裁掉的工具若按它查会变成 unknown，从而跳过下面的能力检查。
        # 工具来源（tool_calls.source）同样按策略全集查。
        self.policy_source = policy_source

    async def _open_call(
        self,
        record: ToolCallRecord | None,
        session_id: int,
        tool_name: str,
        input_args: dict[str, Any],
        message_id: int | None,
        agent_id: int | None,
    ) -> ToolCallRecord:
        """新建 running 调用记录；已有记录（如审批后恢复）则回到 running 并覆盖入参。"""
        source = self.policy_source.source_of(tool_name)
        return await self.db.run_sync(
            lambda sync_db: ToolService(sync_db).open_call(
                record,
                session_id,
                tool_name,
                input_args,
                source=source,
                message_id=message_id,
                agent_id=agent_id,
            )
        )

    async def _fail_call(self, record: ToolCallRecord, message: str) -> None:
        await self.db.run_sync(lambda sync_db: ToolService(sync_db).fail_call(record, message))

    async def run(
        self,
        session_id: int,
        tool_name: str,
        input_args: dict[str, Any],
        message_id: int | None = None,
        bus: StreamBus | None = None,
        record: ToolCallRecord | None = None,
        actor: Actor | None = None,
        turn_id: UUID | None = None,
        user_id: int | None = None,
        workspace_id: int | None = None,
        shell_access: ShellAccess = ShellAccess.FULL,
        shell_tmp_root: Path | None = None,
        agent_id: int | None = None,
        allowed_skill_names: frozenset[str] | None = None,
        profile: ToolProfile | None = None,
        principal_name: str | None = None,
        execution_context: ToolExecutionContext | None = None,
        round_tool_names: frozenset[str] | None = None,
        subagents: SubAgentLauncher | None = None,
        scoped: ScopedGrant | None = None,
        team: TeamMailbox | None = None,
    ) -> ToolOutput:
        """执行工具并记录调用状态。

        这里是三类 actor(orchestrator / subagent / teammate)工具执行的唯一交汇点,
        因此把 PreToolUse / PostToolUse 两个 hook 挂在此处,一处覆盖全部产出者。

        record 非空时复用既有记录(如审批通过后复用之前的 awaiting 记录),
        回到 running 并以最新 input_args 覆盖(可能被审批时的 updated_input 修改过);
        否则新建一条 running 记录。subagents 是运行时注入的子代理启动器,scoped 是本执行的作用域工具,
        两者原样放进工具上下文。
        能力拒绝与 Hook 拦截的文本以 ToolOutput.ok 返回,与原先回给模型的结果一致。
        """
        actor = actor or ORCHESTRATOR_ACTOR
        if execution_context is not None:
            # 网关创建时冻结的上下文优先级高于兼容参数，避免调用方借助一次
            # ``run`` 临时替换 profile、主体或资源白名单。
            resolved_profile = execution_context.profile
            resolved_principal = execution_context.principal_name
            agent_id = execution_context.agent_id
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
            record = await self._open_call(
                record, session_id, tool_name, input_args, message_id, agent_id
            )
            await self._fail_call(record, denied)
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

        # 先落库再判断拦截，被拦截的调用也留有记录。
        record = await self._open_call(
            record, session_id, tool_name, input_args, message_id, agent_id
        )

        if blocked is not None:
            # 被 PreToolUse hook 拦截:不执行工具,把拦截理由作为结果回给模型。
            await self._fail_call(record, blocked)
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
        try:
            tool = self.registry.get(tool_name)
            ctx = ToolContext(
                session_id=session_id,
                db=self.db,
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
                team=team,
            )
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
            await self._fail_call(record, str(exc))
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
        # is_error 的结果（如 MCP 的 isError、调用超时）记为失败，失败文本仍原样交给模型；
        # 文本已由工具自己截断（MCP 按 mcp_max_output_chars）。内置工具不会返回 is_error。
        await self.db.run_sync(lambda sync_db: ToolService(sync_db).finish_call(record, output))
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


@dataclass
class ToolGateway:
    """一个执行身份对应的工具网关。

    ``registry`` 是已经按 profile 和父级白名单裁剪后的集合；``run`` 仍然把
    profile 再传给 ``ToolExecutor``，因此即使调用方持有旧的工具名，也会在执行层
    再次经过策略检查。``policies`` 是本回合按名查策略的策略全集（不按可见集裁剪），
    构造期裁剪与执行层兜底都查它。``subagents`` 是运行时注入的子代理启动器，``scoped`` 是本执行的
    作用域工具，两者都随每次执行放进工具上下文，供 Agent 工具交给子执行；``team`` 是团队邮箱，
    同样随每次执行放进工具上下文，供团队写工具使用。
    """

    db: AsyncSession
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
    team: TeamMailbox | None = None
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
        self.executor = ToolExecutor(self.db, self.registry, self.policies)

    @classmethod
    def create(
        cls,
        db: AsyncSession,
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
        team: TeamMailbox | None = None,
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
            db,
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
            team=team,
        )

    @classmethod
    def from_registry(
        cls,
        db: AsyncSession,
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
        team: TeamMailbox | None = None,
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
            db,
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
            team=team,
        )

    def validate_input(self, name: str, data: dict[str, Any]) -> dict[str, Any]:
        return self.registry.validate_input(name, data)

    async def start_call(
        self,
        session_id: int,
        tool_name: str,
        input_args: dict[str, Any],
        *,
        message_id: int | None = None,
        agent_id: int | None = None,
    ) -> ToolCallRecord:
        # agent_id 是网关绑定的归属；参数保留仅为兼容旧调用点，不能覆盖。工具来源按策略全集查。
        source = self.policies.source_of(tool_name)
        return await self.db.run_sync(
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
        """
        return await self.executor.run(
            session_id,
            tool_name,
            input_args,
            message_id=message_id,
            bus=bus,
            record=record,
            actor=actor,
            turn_id=turn_id,
            user_id=user_id,
            workspace_id=workspace_id,
            # 权限敏感字段永远采用网关快照；调用方只能通过构造新的网关
            # 获得不同边界，不能在单次调用中提权。
            profile=self.context.profile,
            principal_name=self.context.principal_name,
            agent_id=self.context.agent_id,
            allowed_skill_names=self.context.allowed_skill_names,
            shell_access=self.context.shell_access,
            shell_tmp_root=self.context.shell_tmp_root,
            execution_context=self.context,
            round_tool_names=round_tool_names,
            subagents=self.subagents,
            scoped=self.scoped,
            team=self.team,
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
