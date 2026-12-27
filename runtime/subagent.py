"""子代理运行器：一次性子代理(Agent 工具、Workflow 成员)的 ReAct 循环，子代理与队友共用的工具审核执行，
以及队友激活开始时的准备（模型、工具边界、继承的记忆，见 prepare_activation）。

普通 Agent 工具复用父运行的 AsyncSession，Workflow 成员使用独立会话。
运行记录、工具调用账本、会话配置、继承记忆与权限判断均经异步 Service 访问。
Team 队友由 Mailbox 投递唤醒，工作周期由 runtime/teammate.py 运行。
"""

import asyncio
import json
import logging
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, replace
from enum import StrEnum
from typing import Any, Protocol
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from core.errors import AgentException
from core.event_bus import RunBus
from core.events import (
    Actor,
    Attribution,
    ErrorInfo,
    StreamEvent,
    SubRun,
    ToolInfo,
    subagent_actor,
    subagent_run_key,
)
from harness.app.loop import (
    LoopExit,
    LoopPolicy,
    LoopRound,
    ModelRequest,
    StepResult,
    run_react_loop,
)
from harness.app.memory_port import MemoryProvider
from harness.app.ports import (
    Effort,
    ModelClient,
    ModelResolver,
    ModelSettings,
    ResolvedModel,
    ToolCallReviewer,
)
from harness.app.sandbox_port import SandboxAccess
from harness.app.tool_set import ToolSet
from harness.domain.budget import ToolCallBudget
from harness.domain.context import messages_from_rows
from harness.domain.memory import TurnRef
from harness.domain.messages import AssistantMessage, ToolCall, ToolResult, UserMessage
from harness.domain.prompts.collaboration import COLLABORATION_RULES
from harness.domain.prompts.subagents import (
    DELEGATE_DENIAL_HEADER,
    VERIFICATION_EXHAUSTED,
    VERIFICATION_TRUNCATED,
)
from harness.domain.review import SOURCE_BUDGET, ReviewRequest
from harness.domain.roles.reports import parse_verdict
from harness.domain.roles.subagent import AgentType, SubAgent, SubAgentSpec
from harness.domain.sandbox import SANDBOX_TMP_ROOT
from harness.domain.tool import ScopedGrant, ToolCaller, ToolCallKey, ToolProfile, WakeSink
from runtime.artifact_context import load_model_artifacts
from runtime.calls import RunCalls
from runtime.operations.subagent import (
    SubAgentRunStart,
    finish_subagent_run,
    open_subagent_run,
    read_session_options,
)
from runtime.step import AgentStep
from runtime.stream_assembler import TurnEventAssembler
from tools.actions import ToolGateway
from tools.service import LedgerEntry

logger = logging.getLogger(__name__)

# 子代理并发闸门。进程级信号量,按配置的并发上限做背压:
# 超额的 Agent 调用在此排队而非直接失败,避免一次派发过多子代理打满上游速率限制。
_concurrency_gate: asyncio.Semaphore | None = None


def _get_concurrency_gate() -> asyncio.Semaphore:
    """惰性创建并发信号量(需在事件循环内构造,故不放模块加载期)。"""
    global _concurrency_gate
    if _concurrency_gate is None:
        _concurrency_gate = asyncio.Semaphore(max(1, settings.subagent_max_concurrency))
    return _concurrency_gate


class SubAgentRunnerFactory(Protocol):
    """按事件出口构造子代理运行器，由组装根提供；运行时据此准备队友激活、运行 Workflow 成员。

    bus 是父执行的事件出口：子运行的事件发到父执行的事件流，根运行失租时经它停止写入。
    """

    def __call__(self, *, bus: RunBus, db: AsyncSession) -> SubAgentRunner: ...


@dataclass(frozen=True)
class TeammateLaunch:
    """队友一次激活的运行边界，激活开始时按所属的负责人回合解析。

    工具边界继承负责人本回合的工具名单与 Skill 白名单，作用域工具按成员规格继承。
    parent_turn_id 用于只读继承父回合冻结的记忆正文。
    """

    spec: SubAgentSpec
    user_id: UUID
    workspace_id: UUID
    parent_turn_id: UUID | None
    parent_allowed_tool_names: frozenset[str]
    allowed_skill_names: frozenset[str] | None
    scoped: ScopedGrant | None


class ActivationEnd(StrEnum):
    """一次激活的结局：转空闲、已关停、周期数用尽交给后继激活、出错、结果未知需要人工处理。"""

    IDLE = "idle"
    SHUTDOWN = "shutdown"
    HANDOVER = "handover"
    FAILED = "failed"
    NEEDS_ATTENTION = "needs_attention"


@dataclass(frozen=True)
class TeammatePlan:
    """激活开始时准备好的执行参数。

    tool_registry 是可见工具，policies 是按名查策略的全集；llm 是解析出的模型客户端（注入替身时即替身），
    model_settings 是每轮调用参数；memory_prefix 是继承的父回合记忆正文，没有时为 None。
    """

    launch: TeammateLaunch
    tool_registry: ToolSet
    policies: ToolSet
    llm: ModelClient
    model_settings: ModelSettings
    memory_prefix: str | None


@dataclass(frozen=True)
class DeniedToolCall:
    """被委派 Agent 一次被权限裁决拒绝的工具调用,用于在结果末尾生成被拒摘要。"""

    tool_name: str
    tool_call_id: str
    # 动态权限层的判定:ask(需审批,无审批通道而坍缩为拒绝)或 deny。
    behavior: str


def _render_denied_summary(denied_calls: list[DeniedToolCall]) -> str:
    """仅转发调用标识和审核结论，避免把参数原文或内部原因带入主会话。"""
    lines = [DELEGATE_DENIAL_HEADER]
    for call in denied_calls:
        entry = {"id": call.tool_call_id, "tool": call.tool_name, "behavior": call.behavior}
        lines.append(json.dumps(entry, ensure_ascii=False))
    return "\n".join(lines)


@dataclass(frozen=True)
class SubAgentLoopRun:
    """一次子代理或队友循环共用的运行参数：内部身份与事件归属、工具、调用参数与工具预算。

    actor 交给工具网关与 Hook；origin 是发出事件的归属（子代理为 SubRun，队友在自己的激活流里是 MAIN）。
    """

    session_id: UUID
    actor: Actor
    origin: Attribution
    spec: SubAgentSpec
    tool_registry: ToolSet
    tool_gateway: ToolGateway
    policies: ToolSet
    model_settings: ModelSettings
    budget: ToolCallBudget
    parent_turn_id: UUID | None
    user_id: UUID | None
    workspace_id: UUID | None
    allowed_skill_names: frozenset[str] | None


class SubAgentLoopPolicy(LoopPolicy[tuple[str, int]]):
    """一次性子代理的循环策略：消息只在内存列表里，工具结果追加回同一列表；返回 (报告, 实际执行轮数)。

    记忆正文由角色拼进请求副本，messages 本身不改动。轮次耗尽不抛异常：调用方（Agent 工具）需要拿到
    已完成的部分结论，返回带注意事项的截断报告。
    """

    def __init__(
        self,
        runner: SubAgentRunner,
        run: SubAgentLoopRun,
        messages: list[dict[str, Any]],
        role: SubAgent,
        *,
        denied_calls: list[DeniedToolCall] | None = None,
        independent_member: bool = False,
    ) -> None:
        self._runner = runner
        self._run = run
        self.messages = messages
        self._role = role
        self._denied_calls = denied_calls
        self._independent_member = independent_member
        # 最近一次非空文本，轮次耗尽时作为截断报告的正文。
        self._last_text = ""

    async def load_context(self, loop_round: LoopRound) -> ModelRequest:
        messages = await load_model_artifacts(
            messages_from_rows(self.messages),
            workspace_id=self._run.workspace_id,
            user_id=self._run.user_id,
        )
        context = self._role.context(
            messages,
            self._run.tool_registry.to_specs(),
        )
        return ModelRequest(context=context, settings=self._run.model_settings)

    async def record_assistant(self, loop_round: LoopRound, reply: StepResult) -> None:
        result = reply.llm_result
        self.messages.append(
            {
                "role": "assistant",
                "content": AssistantMessage.from_turn(
                    result.text, result.tool_calls, result.thinking
                ).to_content(),
            }
        )
        if reply.text:
            self._last_text = reply.text

    async def execute_tools(
        self, loop_round: LoopRound, reply: StepResult
    ) -> LoopExit[tuple[str, int]] | None:
        run = self._run
        await self._runner._execute_tool_calls(
            run.session_id,
            run.actor,
            reply.tool_calls,
            self.messages,
            run.tool_gateway,
            run.spec,
            run.parent_turn_id,
            run.user_id,
            run.workspace_id,
            origin=run.origin,
            allowed_skill_names=run.allowed_skill_names,
            budget=run.budget,
            denied_calls=self._denied_calls,
            policies=run.policies,
            independent_member=self._independent_member,
        )
        return None

    async def flush(self) -> None:
        """独立成员在工具批次结束时提交，普通 Agent 工具的写入仍由根执行提交。"""

    async def on_no_tool_calls(
        self,
        loop_round: LoopRound,
        reply: StepResult,
    ) -> LoopExit[tuple[str, int]] | None:
        spec = self._run.spec
        report = reply.text
        if (
            spec.agent_type is AgentType.VERIFICATION
            and spec.agent_id is None
            and reply.llm_result.stop_reason not in ("stop", "end_turn", "stop_sequence")
            and parse_verdict(report) == "PASS"
        ):
            # 持久化前标记未完整返回的报告，避免恢复时仅凭末行误采信通过结论。
            report = f"{report}\n\n{VERIFICATION_TRUNCATED}"
        return LoopExit((report, loop_round.index + 1))

    async def on_exhausted(self) -> tuple[str, int]:
        # 抛异常会让整轮子代理白跑,截断报告 + 明确标注仍可供主代理判断与补做。
        spec = self._run.spec
        session_id = self._run.session_id
        logger.warning(
            "子代理轮次耗尽,返回截断报告,会话 ID=%s 类型=%s 上限=%s",
            session_id,
            spec.runtime_name,
            spec.max_rounds,
            extra={"session_id": session_id, "agent_type": spec.runtime_name},
        )
        notice = f"[注意] 子代理已达 {spec.max_rounds} 轮工具调用上限,以下为截断的中间结论:"
        rounds = max(1, spec.max_rounds)
        if self._last_text:
            notice = f"{notice}\n\n{self._last_text}"
        if spec.agent_type is AgentType.VERIFICATION and spec.agent_id is None:
            # 中间文本可能含有 PASS，补写结果时仍要知道最后一轮未完成。
            notice = f"{notice}\n\n{VERIFICATION_EXHAUSTED}"
        return notice, rounds


class ToolResultSink(Protocol):
    """工具结果的落库方：结果出来后收尾。队友用它把结果行写进历史（§10.2），tool_result 随结果行的写发出。"""

    async def settle(self, tool_call: ToolCall, output: str, is_error: bool) -> None:
        """这个调用的结果：网关里已经写过就什么都不做，没经网关（被拒、预算耗尽）的在这里写并发出 tool_result。"""
        ...


@dataclass(frozen=True)
class ReviewedCalls:
    """一轮工具调用的审核与执行参数：审核员、事件出口与事件归属、策略全集、工具网关与运行身份。"""

    reviewer: ToolCallReviewer
    emit: Callable[[StreamEvent], Awaitable[None]]
    origin: Attribution
    policies: ToolSet
    gateway: ToolGateway
    spec: SubAgentSpec
    session_id: UUID
    actor: Actor
    parent_turn_id: UUID | None
    user_id: UUID | None
    workspace_id: UUID | None
    allowed_skill_names: frozenset[str] | None


async def execute_reviewed_tool_calls(
    calls: ReviewedCalls,
    tool_calls: list[Any],
    messages: list[dict[str, Any]],
    *,
    budget: ToolCallBudget | None = None,
    denied_calls: list[DeniedToolCall] | None = None,
    results: ToolResultSink | None = None,
    existing: Mapping[str, LedgerEntry] | None = None,
) -> None:
    """裁决并逐个执行一轮 tool_use,把结果追加回 messages；子代理与队友共用。

    子代理没有人工交互挂起通道(无法像主代理那样发布请求后等待用户回包),
    因此 ask 在此坍缩为拒绝,并把原因作为 tool_result 回给模型,让它自行改道;
    不能沿用"未裁决直接执行"的旧行为,否则子代理成为绕过审批的提权路径。
    denied_calls 非空时,每次被权限裁决拒绝的调用都会追加进去,供调用方生成被拒摘要。
    results 非空时结果经它落库（队友），tool_result 随结果行的写发出；为空（子代理，历史只在内存里）时这里发出。
    existing 是续跑时沿用的账本记录（按 tool_use id），这些调用再执行一次而不是新记意图。
    """
    spec = calls.spec
    session_id = calls.session_id
    agent_type = spec.runtime_name
    tool_gateway = calls.gateway
    policies = calls.policies
    if budget is None:
        budget = ToolCallBudget(
            total_limit=max(1, spec.max_rounds * 4),
            per_tool_limit=max(1, spec.max_rounds * 2),
        )
    for tool_call in tool_calls:
        decision = await calls.reviewer.review(
            tool_call,
            ReviewRequest(
                session_id=session_id,
                profile=tool_gateway.context.profile,
                agent_type=agent_type,
                budget=budget,
                workspace_id=calls.workspace_id,
                allowed_skill_names=tool_gateway.context.allowed_skill_names,
                # 与构造本次网关时传入的是同一份策略全集。
                policies=policies,
            ),
        )
        # 审核员改写过入参时（默认规则链不改写），执行与落库都用审核后的入参。
        if decision.arguments is not tool_call.arguments:
            tool_call = replace(tool_call, arguments=decision.arguments)
        if decision.behavior == "allow":
            result = await tool_gateway.run(
                session_id,
                tool_call.tool_name,
                tool_call.arguments,
                tool_use_id=tool_call.id,
                existing=(existing or {}).get(tool_call.id),
                actor=calls.actor,
                turn_id=calls.parent_turn_id,
                user_id=calls.user_id,
                workspace_id=calls.workspace_id,
                allowed_skill_names=calls.allowed_skill_names,
            )
            output = result.text
            is_error = result.is_error
        elif decision.source == SOURCE_BUDGET:
            # 预算耗尽不执行工具，原因作为错误结果回给模型；不算权限裁决，不记被拒摘要。
            output = decision.message
            is_error = True
        else:
            # 子代理没有审批通道，审核员已把挂起合并为拒绝。
            if decision.needs_approval:
                behavior = "ask"
            else:
                behavior = "deny"
            output = decision.message
            is_error = True
            logger.warning(
                "子代理工具调用被权限策略拒绝,会话 ID=%s 类型=%s 工具=%s 判定=%s",
                session_id,
                agent_type,
                tool_call.tool_name,
                behavior,
                extra={"session_id": session_id, "agent_type": agent_type},
            )
            if denied_calls is not None:
                denied_calls.append(
                    DeniedToolCall(
                        tool_name=tool_call.tool_name,
                        tool_call_id=tool_call.id,
                        behavior=behavior,
                    )
                )
        if results is not None:
            # 有结果行（队友）：tool_result 随结果行的写提交并发出，水位覆盖它（§13.2）。
            await results.settle(tool_call, output, is_error)
        else:
            await emit_tool_result(
                calls.emit,
                calls.origin,
                session_id,
                tool_call,
                output,
                is_error=is_error,
                source=policies.source_of(tool_call.tool_name),
            )
        # 中立协议下工具结果是独立的 tool 角色消息,编成各家 wire(Anthropic 的
        # tool_result 块 / OpenAI 的 role="tool" 消息)由客户端出站翻译负责。
        messages.append(
            {
                "role": "tool",
                "content": ToolResult(
                    tool_call_id=tool_call.id,
                    tool_name=tool_call.tool_name,
                    arguments=tool_call.arguments,
                    content=output,
                    is_error=is_error,
                ).to_content(),
            }
        )


async def emit_tool_result(
    emit: Callable[[StreamEvent], Awaitable[None]],
    origin: Attribution,
    session_id: UUID,
    tool_call: ToolCall,
    output: str,
    *,
    is_error: bool = False,
    source: str | None = None,
) -> None:
    """发协议 tool_result 事件(origin 为该产出者的归属);source 为作用域工具的来源,内置工具为 None 不输出。"""
    await emit(
        StreamEvent.tool_result(
            origin,
            session_id,
            ToolInfo(
                id=tool_call.id,
                name=tool_call.tool_name,
                output=output,
                is_error=is_error,
                source=source,
            ),
        )
    )


class SubAgentRunner:
    """子代理事件经父执行的 bus 发出，归属是 SubRun（父键指回发起它的调用）。"""

    def __init__(
        self,
        bus: RunBus,
        db: AsyncSession,
        llm: ModelClient | None = None,
        *,
        reviewer: ToolCallReviewer,
        memory: MemoryProvider,
        models: ModelResolver,
        tools: ToolSet,
        subagent_model: Callable[[SubAgentSpec], str | None],
        sandboxes: SandboxAccess,
        wake: WakeSink,
    ):
        """初始化子代理运行器依赖，具体实现全部由组装根（harness/bootstrap.py）注入。

        bus 是父执行的事件出口；运行记录、工具调用账本与读库共用调用方的会话；
        llm 是注入的模型客户端，注入后不再按会话解析模型；models 是模型解析器；
        tools 是平台工具集，既是裁剪的底集，也是没有作用域工具时网关与审核按名查策略的策略全集；
        subagent_model 按 spec 给出 .env 端点上要覆盖的模型名；sandboxes 是会话沙箱入口（子代理共用父会话的沙箱）。
        """
        self.bus = bus
        self.db = db
        self.sandboxes = sandboxes
        self.wake = wake
        # 客户端持 subagent 默认档模型;Explore 等速度档由 subagent_model
        # 写进每次调用的 ModelSettings.model_id,见 _configure_model。
        self.llm = llm
        self._llm_injected = llm is not None
        self.reviewer = reviewer
        self.memory = memory
        self.models = models
        self.tools = tools
        # 平台工具的策略全集，裁剪只作用于可见集，不作用于它；收到作用域工具时另见 _policies。
        self.policies = tools
        self._subagent_model = subagent_model

    def _policies(self, scoped: ScopedGrant | None) -> ToolSet:
        """本次执行的策略全集：平台工具加上父执行交来的全部作用域工具，不按可见名单裁剪。"""
        if scoped is None:
            return self.policies
        return self.tools.with_tools(*scoped.tools)

    @staticmethod
    def _with_scoped(registry: ToolSet, scoped: ScopedGrant | None) -> ToolSet:
        """在平台工具的裁剪结果后面接上父执行给出的可见作用域工具。

        规格白名单只约束平台工具，作用域工具由父执行按绑定选好，这里不再裁剪。
        """
        if scoped is None:
            return registry
        visible = scoped.visible_tools()
        if not visible:
            return registry
        return ToolSet((*registry.tools, *visible))

    def _resolve_tools(
        self,
        spec: SubAgentSpec,
        parent_allowed_tool_names: frozenset[str] | None,
        profile: ToolProfile = "subagent",
    ) -> ToolSet:
        """先继承父 Agent 工具边界，再叠加子代理自身规则。"""
        registry = self.tools
        if parent_allowed_tool_names is not None:
            registry = registry.only(*parent_allowed_tool_names)
            # 应用主线上的同名工具绑定草稿。子运行按名称查平台工具时不能换成会话沙箱。
            if "application_describe_draft" in parent_allowed_tool_names:
                registry = registry.without("Read", "Glob", "Grep", "Edit", "Write", "Bash")
        registry = spec.resolve_tools(registry)
        names = self.policies.callable_names(registry.names, profile)
        return registry.only(*names)

    async def _configure_model(
        self,
        session_id: UUID,
        spec: SubAgentSpec,
        workspace_id: UUID | None,
        user_id: UUID | None,
    ) -> ModelSettings:
        """按会话模型选项解析客户端，返回子代理每轮调用的参数。

        .env 端点上 spec 声明的模型名（固定模型或速度档）覆盖场景模型；
        数据库端点有自己的模型名，不再用 spec 的 .env 模型名覆盖。
        """
        if self._llm_injected:
            assert self.llm is not None
            return self._override_model(ResolvedModel.from_client(self.llm).settings, spec)
        provider_id = None
        effort = None
        if workspace_id is not None:
            session = await read_session_options(self.db, session_id)
            if session.workspace_id != workspace_id or session.user_id != user_id:
                raise AgentException.message("子智能体会话归属无效")
            provider_id = spec.model_provider_id
            if session.extra.get("model_provider_override"):
                provider_id = session.model_provider_id
            effort = Effort.parse(session.thinking_effort)
        resolved = await self.models.resolve(
            self.db,
            workspace_id,
            user_id,
            spec.model_scenario or "subagent",
            provider_id=provider_id,
            effort=effort,
        )
        self.llm = resolved.client
        if resolved.provider_record_id is not None:
            return resolved.settings
        return self._override_model(resolved.settings, spec)

    def _override_model(self, settings: ModelSettings, spec: SubAgentSpec) -> ModelSettings:
        """spec 声明了模型名（固定模型或速度档）时覆盖场景模型，否则沿用。"""
        model = self._subagent_model(spec)
        if model:
            return replace(settings, model_id=model)
        return settings

    async def run(
        self,
        session_id: UUID,
        prompt: str | UserMessage,
        spec: SubAgentSpec,
        *,
        parent: ToolCallKey,
        user_id: UUID | None = None,
        workspace_id: UUID | None = None,
        parent_allowed_tool_names: frozenset[str] | None = None,
        allowed_skill_names: frozenset[str] | None = None,
        scoped: ScopedGrant | None = None,
        task_summary: str | None = None,
    ) -> str:
        """按规格执行一次 Agent 委派或 Workflow 成员任务，返回最终报告。

        parent 指向父调用，按 parent.run_id 继承记忆，按 parent.tool_use_id 归属事件。
        Workflow 传入 task_summary，使用独立事务，运行记录和进度只展示公开任务摘要。
        普通 Agent 使用调用方事务和原始任务文本。
        """
        user_message = UserMessage(text=prompt) if isinstance(prompt, str) else prompt
        member_run = task_summary is not None
        public_task = user_message.text
        if member_run:
            public_task = task_summary or spec.public_name
            reminder = spec.critical_reminder or ""
            spec = replace(spec, critical_reminder=f"{reminder}\n{COLLABORATION_RULES}".strip())
        parent_turn_id = parent.run_id
        member_name = spec.runtime_name
        # 显示名只算一次：不带运行标识的前缀、不截断，运行记录记下的是运行当时的名字。
        agent_name = spec.public_name
        logger.info(
            "子代理启动",
            extra={
                "session_id": session_id,
                "turn_id": str(parent_turn_id),
                "agent_type": member_name,
            },
        )
        # 工具裁决档位:spec 显式声明的优先(workflow_node / delegate);带 agent_id 但未声明
        # 档位的旧调用按工作流节点处理,保持原行为;内置子代理用 subagent 档位。
        if spec.tool_profile is not None:
            profile: ToolProfile = spec.tool_profile
        elif spec.agent_id is not None:
            profile = "workflow_node"
        else:
            profile = "subagent"
        # 保持旧的二参数调用形态，便于上层替换/测试 _resolve_tools；数据库 Agent
        # 在默认子代理边界基础上再按自身档位做一次能力解析。
        policies = self._policies(scoped)
        tool_registry = self._resolve_tools(spec, parent_allowed_tool_names)
        if profile != "subagent" and hasattr(tool_registry, "names"):
            profile_names = policies.callable_names(
                tool_registry.names,
                profile,
            )
            tool_registry = tool_registry.only(*profile_names)
        tool_registry = self._with_scoped(tool_registry, scoped)
        # 被委派的自建 Agent 没有审批通道:被拒的工具调用由运行时记下,结束时汇总给默认 Agent,
        # 由它在主会话里按正常审批重做。其余档位不收集,输出保持原样。
        denied_calls: list[DeniedToolCall] | None = None
        if profile == "delegate":
            denied_calls = []
        # 并发闸门先于建运行记录：排队期间不建记录，也不占用数据库会话。
        async with _get_concurrency_gate():
            started_at = time.perf_counter()
            # omit_inherited_memory 的 spec(如 Explore)不继承父 Turn 记忆:
            # 它只做代码检索,注入用户偏好等长期记忆既无用又占满上下文预算。
            if spec.omit_inherited_memory:
                rendered_memories = None
            else:
                rendered_memories = await self._load_frozen_memories(
                    self.db,
                    session_id,
                    parent_turn_id,
                    user_id,
                    workspace_id,
                )
            role = SubAgent(spec=spec, memory_prefix=rendered_memories)
            # Workflow 成员先持久化再发进度。普通 Agent 工具由调用方提交。
            run_id = await open_subagent_run(
                self.db,
                SubAgentRunStart(
                    session_id=session_id,
                    member_name=member_name,
                    prompt=public_task,
                    agent_id=spec.agent_id,
                    parent=parent,
                    agent_name=agent_name,
                ),
            )
            if member_run:
                await self.db.commit()
            # 内部身份交给网关与 Hook;事件归属只在这里构造:父键等于主线 tool_use 的 tool.id
            # 或成员卡的 member_id(都是 subagent_runs.tool_use_id),sub_run_id 是刚建的记录。
            actor = subagent_actor(member_name)
            origin = SubRun(parent.tool_use_id, subagent_run_key(run_id), spec.agent_id, agent_name)
            # 子代理的工具调用记在根运行名下，发起方是这次子代理运行；结果只在内存历史里，不写结果行。
            calls = RunCalls(
                db=self.db,
                session_id=session_id,
                caller=ToolCaller.subagent(parent_turn_id, run_id),
                target=None,
                bus=self.bus,
                agent_id=spec.agent_id,
                policies=policies,
                sandboxes=self.sandboxes,
                wake=self.wake,
                independent_member=member_run,
            )
            tool_gateway = ToolGateway.from_registry(
                calls,
                tool_registry,
                profile,
                principal_name=actor.name,
                policies=policies,
                agent_id=spec.agent_id,
                allowed_skill_names=allowed_skill_names,
                shell_access=spec.shell_access,
                shell_tmp_root=spec.shell_tmp_root(SANDBOX_TMP_ROOT),
                scoped=scoped,
            )
            # tool_use 事件按策略全集查来源，作用域工具（如 MCP）带上 source，内置工具不变。
            assembler = TurnEventAssembler(
                origin, session_id, turn_id=parent_turn_id, source_of=policies.source_of
            )
            try:
                await self._emit_event(StreamEvent.turn_start(origin, session_id, task=public_task))
                report, rounds = await self._run_react_loop(
                    session_id,
                    actor,
                    assembler,
                    user_message,
                    role,
                    tool_registry,
                    tool_gateway,
                    spec,
                    parent_turn_id,
                    user_id,
                    workspace_id,
                    origin=origin,
                    run_id=run_id,
                    allowed_skill_names=allowed_skill_names,
                    denied_calls=denied_calls,
                    policies=policies,
                    independent_member=member_run,
                )
                if member_run and not report.strip():
                    raise AgentException.message("成员未返回有效成果")
            except Exception as exc:
                await self._fail(
                    origin, member_name, session_id, parent_turn_id, run_id, exc, started_at,
                    member_run=member_run,
                )
                raise
        if denied_calls:
            report = f"{report}\n\n{_render_denied_summary(denied_calls)}"
        await self.bus.flush()
        stream_offset = await self.bus.reserve()
        try:
            saved = await finish_subagent_run(
                self.db, run_id, report, None, stream_offset=stream_offset
            )
            if member_run:
                if not saved:
                    raise AgentException.message("成员任务已停止，无法提交结果", status_code=409)
                await self.db.commit()
        except asyncio.CancelledError:
            await self.bus.release(stream_offset)
            raise
        except Exception as exc:
            await self.bus.release(stream_offset)
            # 成功写失败按失败收尾：发 error、不发 turn_end。
            if member_run:
                # 不得让失败收尾的提交连带写入上一次未确认的成功结果。
                await self.db.rollback()
            await self._fail(
                origin, member_name, session_id, parent_turn_id, run_id, exc, started_at,
                member_run=member_run,
            )
            raise
        result = assembler.last_result
        event = StreamEvent.turn_end(origin, session_id, result.stop_reason, result.usage)
        event.sequence = stream_offset
        await self._emit_event(event)
        logger.info(
            "子代理运行完成",
            extra={
                "session_id": session_id,
                "turn_id": str(parent_turn_id),
                "agent_type": member_name,
                "rounds": rounds,
                "duration_ms": round((time.perf_counter() - started_at) * 1000, 2),
            },
        )
        return report

    async def _fail(
        self,
        origin: SubRun,
        member_name: str,
        session_id: UUID,
        parent_turn_id: UUID,
        run_id: UUID,
        exc: Exception,
        started_at: float,
        *,
        member_run: bool,
    ) -> None:
        """turn_start 之后的失败收尾：先尽力补写 failed，再无条件发子运行 error；原异常由调用处上抛。

        error 不依赖可失败的写：父卡收尾帧在 run 上抛之后发出，子运行的终止帧必须先于它（D9）。
        结束是只在仍 running 时命中的条件写，成功写提交结果不明时补写 failed 也不会覆盖已提交的 succeeded。
        """
        context = {
            "session_id": session_id,
            "turn_id": str(parent_turn_id),
            "agent_type": member_name,
            "duration_ms": round((time.perf_counter() - started_at) * 1000, 2),
        }
        logger.exception("子代理运行失败", extra=context)
        message = "成员执行失败，请检查任务状态后重试" if member_run else str(exc)
        stream_offset = await self.bus.reserve()
        try:
            if member_run and not self.db.is_active:
                await self.db.rollback()
            await finish_subagent_run(
                self.db, run_id, None, message, stream_offset=stream_offset
            )
            if member_run:
                await self.db.commit()
        except asyncio.CancelledError:
            await self.bus.release(stream_offset)
            raise
        except Exception:
            await self.bus.release(stream_offset)
            # 预留已释放，错误事件须作为实时事件重新分配序号。
            stream_offset = None
            logger.exception(
                "子代理失败收尾写入失败，仍发出子运行 error，子运行记录 ID=%s",
                run_id,
                extra={**context, "subagent_run_id": run_id},
            )
        event = StreamEvent.error_event(
            origin,
            session_id,
            ErrorInfo(code="SUBAGENT_RUN_FAILED", message=message, fatal=True),
        )
        event.sequence = stream_offset
        await self._emit_event(event)

    async def prepare_activation(self, session_id: UUID, launch: TeammateLaunch) -> TeammatePlan:
        """队友激活的准备（阶段 preparing）：继承记忆、工具边界与模型；读库都是读取操作，模型解析在独立短会话里，
        不持有事务，之后的工作周期同样不在任何事务里。
        """
        spec = launch.spec
        memory_prefix = await self._load_frozen_memories(
            self.db,
            session_id,
            launch.parent_turn_id,
            launch.user_id,
            launch.workspace_id,
        )
        # 先继承 lead 的工具名单，再叠加 teammate 规格；通信工具同样不得越过 lead 的边界。
        policies = self._policies(launch.scoped)
        tool_registry = self._with_scoped(
            self._resolve_tools(spec, launch.parent_allowed_tool_names, "teammate"),
            launch.scoped,
        )
        model_settings = await self._configure_model(
            session_id, spec, launch.workspace_id, launch.user_id
        )
        if self.llm is None:
            raise AgentException.message("队友激活没有解析出模型客户端")
        return TeammatePlan(
            launch=launch,
            tool_registry=tool_registry,
            policies=policies,
            llm=self.llm,
            model_settings=model_settings,
            memory_prefix=memory_prefix,
        )

    async def _load_frozen_memories(
        self,
        db: AsyncSession,
        session_id: UUID,
        parent_turn_id: UUID | None,
        user_id: UUID | None,
        workspace_id: UUID | None,
    ) -> str | None:
        """只读继承父 Turn 已冻结正文，缺失可信作用域时不注入。"""
        if parent_turn_id is None or user_id is None or workspace_id is None:
            return None
        recall = await self.memory.inherited(
            db,
            TurnRef(
                workspace_id=workspace_id,
                user_id=user_id,
                session_id=session_id,
                turn_id=parent_turn_id,
            )
        )
        if recall is None:
            return None
        return recall.message_prefix

    async def _emit_event(self, event: StreamEvent) -> None:
        """向父执行的事件流发送协议事件。"""
        await self.bus.emit(event)

    def _model_step(self, assembler: TurnEventAssembler) -> AgentStep:
        """每轮调模型的单步执行器：中立事件经装配器补齐归属与 index 后发到父 bus。"""
        if self.llm is None:
            raise AgentException.message("子代理模型尚未解析")
        return AgentStep(self.llm, assembler, self._emit_event)

    async def _commit_member_batch(self) -> None:
        """独立成员在等待模型前结束配置读取或工具批次，失败时先回滚再交由运行器记错。"""
        if not self.db.in_transaction():
            return
        try:
            await self.db.commit()
        except BaseException:
            await self.db.rollback()
            raise

    async def _execute_tool_calls(
        self,
        session_id: UUID,
        actor: Actor,
        tool_calls: list[Any],
        messages: list[dict[str, Any]],
        tool_gateway: ToolGateway,
        spec: SubAgentSpec,
        parent_turn_id: UUID | None,
        user_id: UUID | None,
        workspace_id: UUID | None,
        *,
        origin: Attribution,
        allowed_skill_names: frozenset[str] | None = None,
        budget: ToolCallBudget | None = None,
        denied_calls: list[DeniedToolCall] | None = None,
        policies: ToolSet | None = None,
        independent_member: bool = False,
    ) -> None:
        """裁决并执行一轮 tool_use,把结果追加回 messages；见 execute_reviewed_tool_calls。"""
        if policies is None:
            policies = self.policies
        pending: list[StreamEvent] = []

        async def emit_result(event: StreamEvent) -> None:
            if independent_member:
                pending.append(event)
            else:
                await self._emit_event(event)

        await execute_reviewed_tool_calls(
            ReviewedCalls(
                reviewer=self.reviewer,
                emit=emit_result,
                origin=origin,
                policies=policies,
                gateway=tool_gateway,
                spec=spec,
                session_id=session_id,
                actor=actor,
                parent_turn_id=parent_turn_id,
                user_id=user_id,
                workspace_id=workspace_id,
                allowed_skill_names=allowed_skill_names,
            ),
            tool_calls,
            messages,
            budget=budget,
            denied_calls=denied_calls,
        )
        if independent_member:
            # 先提交工具账本再发出结果，避免回滚的操作在成员卡里显示为成功。
            await self._commit_member_batch()
            for event in pending:
                await self._emit_event(event)

    async def _run_react_loop(
        self,
        session_id: UUID,
        actor: Actor,
        assembler: TurnEventAssembler,
        prompt: UserMessage,
        role: SubAgent,
        tool_registry: ToolSet,
        tool_gateway: ToolGateway,
        spec: SubAgentSpec,
        parent_turn_id: UUID | None,
        user_id: UUID | None,
        workspace_id: UUID | None,
        *,
        origin: SubRun,
        run_id: UUID,
        allowed_skill_names: frozenset[str] | None = None,
        denied_calls: list[DeniedToolCall] | None = None,
        policies: ToolSet,
        independent_member: bool,
    ) -> tuple[str, int]:
        """执行子代理 ReAct 循环,返回报告与实际执行轮数。系统提示由角色组装,轮次上限取自 spec。

        denied_calls 原样透传给 _execute_tool_calls,用于收集被拒的工具调用;
        policies 是本次执行的策略全集。
        """
        model_settings = await self._configure_model(session_id, spec, workspace_id, user_id)
        model_settings = model_settings.for_usage(
            "subagent",
            session_id=session_id,
            turn_id=parent_turn_id,
            agent_id=spec.agent_id,
            run_id=run_id,
        )
        if independent_member and not self._llm_injected:
            await self._commit_member_batch()
        run = SubAgentLoopRun(
            session_id=session_id,
            actor=actor,
            origin=origin,
            spec=spec,
            tool_registry=tool_registry,
            tool_gateway=tool_gateway,
            policies=policies,
            model_settings=model_settings,
            budget=ToolCallBudget(
                total_limit=max(1, spec.max_rounds * 4),
                per_tool_limit=max(1, spec.max_rounds * 2),
            ),
            parent_turn_id=parent_turn_id,
            user_id=user_id,
            workspace_id=workspace_id,
            allowed_skill_names=allowed_skill_names,
        )
        policy = SubAgentLoopPolicy(
            self,
            run,
            [{"role": "user", "content": prompt.to_content()}],
            role,
            denied_calls=denied_calls,
            independent_member=independent_member,
        )
        step = self._model_step(assembler)
        return await run_react_loop(policy, step, max_rounds=max(1, spec.max_rounds))
