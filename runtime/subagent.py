"""子代理运行器：一次性子代理(Agent 工具)的 ReAct 循环，以及队友一次激活内的工作周期。

队友的激活由 runtime/team.py 认领并作为后台执行启动，事件写在激活自己的事件流里；
每个工作周期排空收件箱、跑 ReAct、写回历史，收尾时由 TeamService 原子判断继续还是转空闲。
"""

import asyncio
import json
import logging
import tempfile
import time
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, replace
from enum import StrEnum
from pathlib import Path
from typing import Any, Protocol
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from core.errors import AgentException, LeaseLostError
from core.event_bus import StreamBus
from core.events import (
    Actor,
    ErrorInfo,
    StreamEvent,
    TeamRef,
    ToolInfo,
    subagent_actor,
    teammate_actor,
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
    TeamMailbox,
    ToolCallReviewer,
)
from harness.app.session_port import SessionOptionsReader
from harness.app.tool_set import ToolSet
from harness.domain.budget import ToolCallBudget
from harness.domain.context import messages_from_rows
from harness.domain.memory import TurnRef
from harness.domain.messages import AssistantMessage, ToolCall, ToolResult, UserMessage
from harness.domain.prompts.team import render_mail
from harness.domain.review import SOURCE_BUDGET, ReviewRequest
from harness.domain.roles.subagent import SubAgent, SubAgentSpec
from harness.domain.roles.teammate import Teammate, is_identity_block
from harness.domain.tool import ScopedGrant, ToolProfile
from runtime.step import AgentStep
from runtime.stream_assembler import TurnEventAssembler
from team.models import LEAD_NAME, TeamMessageRecord
from team.service import CycleOutcome, TeamService
from tools.actions import ToolGateway

logger = logging.getLogger(__name__)

# teammate 每个工作周期的 ReAct 轮次上限。比一次性子代理默认值略放宽,因为 teammate 还要
# 处理收件箱与认领任务;但仍设硬上限以防失控空转。
TEAMMATE_MAX_ROUNDS = 12
# 一次激活最多连续跑几个工作周期;到达后结束这次激活、成员保持 working,
# 由下一次认领接着干,避免单个执行的事件流与租约无限延长。
TEAMMATE_MAX_CYCLES_PER_ACTIVATION = 5

# 被拒摘要里每次调用入参预览的最大字符数:够默认 Agent 认出是哪一步,又不把大段写入内容塞回上下文。
DENIED_INPUT_PREVIEW_MAX_CHARS = 200

# 子代理并发闸门。进程级信号量,按配置的并发上限做背压:
# 超额的 Agent 调用在此排队而非直接失败,避免一次派发过多子代理打满上游速率限制。
_concurrency_gate: asyncio.Semaphore | None = None


def _get_concurrency_gate() -> asyncio.Semaphore:
    """惰性创建并发信号量(需在事件循环内构造,故不放模块加载期)。"""
    global _concurrency_gate
    if _concurrency_gate is None:
        _concurrency_gate = asyncio.Semaphore(max(1, settings.subagent_max_concurrency))
    return _concurrency_gate


# 打开一个独立数据库会话的工厂（如 async_sessionmaker），由组装根注入。
type SessionFactory = Callable[[], AbstractAsyncContextManager[AsyncSession]]


class SubAgentRunnerFactory(Protocol):
    """按数据库会话与事件总线构造子代理运行器，由组装根提供；运行时据此运行队友激活与 Workflow 成员。"""

    def __call__(self, db: AsyncSession, *, bus: StreamBus | None) -> SubAgentRunner: ...


@dataclass(frozen=True)
class TeammateLaunch:
    """队友一次激活的运行边界，激活开始时按会话当前的 lead 回合配置算一次。

    工具边界继承 lead 本回合的工具名单与 Skill 白名单，作用域工具按成员规格继承；
    parent_turn_id 是会话最近一轮 lead 回合，队友只读继承它冻结的记忆正文。
    """

    spec: SubAgentSpec
    user_id: int
    workspace_id: int
    parent_turn_id: UUID | None
    parent_allowed_tool_names: frozenset[str]
    allowed_skill_names: frozenset[str] | None
    scoped: ScopedGrant | None


class ActivationEnd(StrEnum):
    """一次激活的结局：转空闲、已关停、周期数用尽交给下次认领、出错。"""

    IDLE = "idle"
    SHUTDOWN = "shutdown"
    HANDOVER = "handover"
    FAILED = "failed"


class ActivationInbox:
    """一次激活内的收件箱读取：每次排空未读消息，记下本周期是否收到过 lead 的消息。

    在激活的数据库会话里经 run_sync 调用同步的 TeamService，已读标记随本周期的事务提交。
    """

    def __init__(self, db: AsyncSession, session_id: int, name: str) -> None:
        self._db = db
        self._session_id = session_id
        self._name = name
        self.heard_from_lead = False

    def reset(self) -> None:
        self.heard_from_lead = False

    async def drain(self, messages: list[dict[str, Any]]) -> int:
        """取出未读消息逐条追加为 user 消息，返回条数；已读标记随本周期提交。"""
        mails = await self._db.run_sync(
            lambda sync_db: TeamService(sync_db).claim_inbox(self._session_id, self._name)
        )
        for mail in mails:
            if mail.sender == LEAD_NAME:
                self.heard_from_lead = True
            messages.append({"role": "user", "content": _user_content(render_team_mail(mail))})
        return len(mails)


def _user_content(text: str) -> str:
    """user 消息经领域消息进入历史：空字符换成替换字符，内存里的与落库的一致。"""
    return UserMessage(text=text).to_content()


def render_team_mail(mail: TeamMessageRecord) -> str:
    """一条团队消息渲染为注入上下文的文本；队友逐条注入，lead 合并成一条。"""
    request_id = None
    if mail.request_id is not None:
        request_id = str(mail.request_id)
    return render_mail(mail.sender, mail.message_type, mail.content, request_id)


@dataclass(frozen=True)
class DeniedToolCall:
    """被委派 Agent 一次被权限裁决拒绝的工具调用,用于在结果末尾生成被拒摘要。"""

    tool_name: str
    input_args: dict[str, Any]
    # 动态权限层的判定:ask(需审批,无审批通道而坍缩为拒绝)或 deny。
    behavior: str
    reason: str


def _render_denied_summary(denied_calls: list[DeniedToolCall]) -> str:
    """把实际拒绝记录渲染成追加在报告末尾的摘要,不依赖子模型自述。"""
    header = (
        "[运行时附注] 以下工具调用被拒绝,未执行(依据运行时的实际拒绝记录生成)。"
        "如确需这些操作,请在主会话中自行重新调用,按正常流程审批:"
    )
    lines = [header]
    for call in denied_calls:
        preview = json.dumps(call.input_args, ensure_ascii=False, default=str)
        if len(preview) > DENIED_INPUT_PREVIEW_MAX_CHARS:
            preview = preview[:DENIED_INPUT_PREVIEW_MAX_CHARS] + "…(已截断)"
        if call.behavior == "ask":
            reason = "需要用户审批,被委派的 Agent 没有审批通道"
        else:
            reason = call.reason
        lines.append(f"- {call.tool_name} {preview}:{reason}")
    return "\n".join(lines)


@dataclass(frozen=True)
class SubAgentLoopRun:
    """一次子代理或队友循环共用的运行参数：身份、工具、调用参数与工具预算。"""

    session_id: int
    actor: Actor
    spec: SubAgentSpec
    tool_registry: ToolSet
    tool_gateway: ToolGateway
    policies: ToolSet
    model_settings: ModelSettings
    budget: ToolCallBudget
    parent_turn_id: UUID | None
    user_id: int | None
    workspace_id: int | None
    allowed_skill_names: frozenset[str] | None


class _InMemoryLoopPolicy[R](LoopPolicy[R]):
    """子代理与队友共用的循环策略基类：消息只在内存列表里，工具结果追加回同一列表。

    记忆正文由角色拼进请求副本，messages 本身不改动（队友历史会原样落库）。
    """

    def __init__(
        self,
        runner: SubAgentRunner,
        run: SubAgentLoopRun,
        messages: list[dict[str, Any]],
        role: SubAgent | Teammate,
        *,
        denied_calls: list[DeniedToolCall] | None = None,
    ) -> None:
        self._runner = runner
        self._run = run
        self.messages = messages
        self._role = role
        self._denied_calls = denied_calls

    async def load_context(self, loop_round: LoopRound) -> ModelRequest:
        context = self._role.context(
            messages_from_rows(self.messages),
            self._run.tool_registry.to_specs(),
        )
        return ModelRequest(context=context, settings=self._run.model_settings)

    async def record_assistant(self, loop_round: LoopRound, reply: StepResult) -> None:
        # 中立块均为 JSON 原生结构,可直接随 messages 落 team_members.history 并原样 round-trip。
        result = reply.llm_result
        self.messages.append(
            {
                "role": "assistant",
                "content": AssistantMessage.from_turn(
                    result.text, result.tool_calls, result.thinking
                ).to_content(),
            }
        )

    async def execute_tools(self, loop_round: LoopRound, reply: StepResult) -> LoopExit[R] | None:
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
            allowed_skill_names=run.allowed_skill_names,
            budget=run.budget,
            denied_calls=self._denied_calls,
            policies=run.policies,
        )
        return None

    async def flush(self) -> None:
        await self._runner.db.flush()


class SubAgentLoopPolicy(_InMemoryLoopPolicy[tuple[str, int]]):
    """一次性子代理的循环策略：返回 (报告, 实际执行轮数)。

    轮次耗尽不抛异常：调用方（Agent 工具）需要拿到已完成的部分结论，返回带注意事项的截断报告。
    """

    def __init__(
        self,
        runner: SubAgentRunner,
        run: SubAgentLoopRun,
        messages: list[dict[str, Any]],
        role: SubAgent,
        *,
        denied_calls: list[DeniedToolCall] | None = None,
    ) -> None:
        super().__init__(runner, run, messages, role, denied_calls=denied_calls)
        # 最近一次非空文本，轮次耗尽时作为截断报告的正文。
        self._last_text = ""

    async def record_assistant(self, loop_round: LoopRound, reply: StepResult) -> None:
        await super().record_assistant(loop_round, reply)
        if reply.text:
            self._last_text = reply.text

    async def on_no_tool_calls(
        self,
        loop_round: LoopRound,
        reply: StepResult,
    ) -> LoopExit[tuple[str, int]] | None:
        return LoopExit((reply.text, loop_round.index + 1))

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
            return f"{notice}\n\n{self._last_text}", rounds
        return notice, rounds


class TeammateLoopPolicy(_InMemoryLoopPolicy[str]):
    """队友一个工作周期的循环策略：每轮开始认领本会话任务，从第二轮起再排空一次收件箱；
    同意关停后不再调模型，直接结束本周期。

    队友历史全落库，截断后下个周期接着推进，所以轮次耗尽同样不抛异常。
    """

    def __init__(
        self,
        runner: SubAgentRunner,
        run: SubAgentLoopRun,
        messages: list[dict[str, Any]],
        role: Teammate,
        inbox: ActivationInbox,
    ) -> None:
        super().__init__(runner, run, messages, role)
        self._inbox = inbox

    async def before_round(self, loop_round: LoopRound) -> None:
        run = self._run
        # 第一轮之前周期开头已经排空过收件箱。
        if loop_round.index > 0:
            await self._inbox.drain(self.messages)
        # 轮首尝试认领可处理任务(只按 session_id,不加实例隔离)。
        await self._runner._try_claim_tasks(run.session_id, run.actor.name, self.messages)

    async def execute_tools(self, loop_round: LoopRound, reply: StepResult) -> LoopExit[str] | None:
        await super().execute_tools(loop_round, reply)
        # 关停回应经团队邮箱在独立事务里提交，这里读到的是已提交的成员状态。
        status = await self._runner.db.run_sync(
            lambda sync_db: TeamService(sync_db).member_status(
                self._run.session_id, self._run.actor.name
            )
        )
        if status == "shutdown":
            return LoopExit(reply.text or "已同意关停，结束工作。")
        return None

    async def on_no_tool_calls(
        self,
        loop_round: LoopRound,
        reply: StepResult,
    ) -> LoopExit[str] | None:
        return LoopExit(reply.text)

    async def on_exhausted(self) -> str:
        session_id = self._run.session_id
        logger.warning(
            "teammate 轮次耗尽,本周期结束,会话 ID=%s 成员=%s",
            session_id,
            self._run.actor.name,
            extra={"session_id": session_id},
        )
        return (
            f"[注意] 已达 {TEAMMATE_MAX_ROUNDS} 轮工具调用上限,本周期到此结束,收到新消息后会继续。"
        )


class SubAgentRunner:
    """在父轮次内运行子代理；事件经父 bus 发出，actor 标识子代理自身。"""

    def __init__(
        self,
        db: AsyncSession,
        bus: StreamBus | None = None,
        llm: ModelClient | None = None,
        *,
        reviewer: ToolCallReviewer,
        memory: MemoryProvider,
        sessions: SessionOptionsReader,
        models: ModelResolver,
        tools: ToolSet,
        subagent_model: Callable[[SubAgentSpec], str | None],
        team: TeamMailbox | None,
    ):
        """初始化子代理运行器依赖，具体实现全部由组装根（harness/bootstrap.py）注入。

        llm 是注入的模型客户端，注入后不再按会话解析模型；sessions 只用来读取所属会话冻结的模型选项；
        tools 是平台工具集，既是裁剪的底集，也是没有作用域工具时网关与审核按名查策略的策略全集；
        subagent_model 按 spec 给出 .env 端点上要覆盖的模型名；team 是团队邮箱，只交给队友的工具网关，
        None 表示本装配不能写团队。
        """
        self.db = db
        self.bus = bus
        # 客户端持 subagent 默认档模型;Explore 等速度档由 subagent_model
        # 写进每次调用的 ModelSettings.model_id,见 _configure_model。
        self.llm = llm
        self._llm_injected = llm is not None
        self.reviewer = reviewer
        self.memory = memory
        self.sessions = sessions
        self.models = models
        self.tools = tools
        # 平台工具的策略全集，裁剪只作用于可见集，不作用于它；收到作用域工具时另见 _policies。
        self.policies = tools
        self._subagent_model = subagent_model
        self.team = team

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
        registry = spec.resolve_tools(registry)
        names = self.policies.callable_names(registry.names, profile)
        return registry.only(*names)

    async def _configure_model(
        self,
        session_id: int,
        spec: SubAgentSpec,
        workspace_id: int | None,
        user_id: int | None,
    ) -> ModelSettings:
        """按会话模型选项解析客户端，返回子代理每轮调用的参数。

        .env 端点上 spec 声明的模型名（固定模型或速度档）覆盖场景模型；
        数据库端点有自己的模型名，不再用 spec 的 .env 模型名覆盖。
        """
        if self._llm_injected:
            return self._override_model(ResolvedModel.from_client(self.llm).settings, spec)
        provider_id = None
        effort = None
        if workspace_id is not None:
            session = await self.sessions.runtime_model_options(session_id)
            if session.workspace_id != workspace_id or session.user_id != user_id:
                raise AgentException.message("子智能体会话归属无效")
            if getattr(session, "mode_slug", "standard") == "turbo":
                raise AgentException.message("极速模式不能启动子智能体")
            if (session.extra or {}).get("model_provider_override"):
                provider_id = session.model_provider_id
            effort = Effort.parse(getattr(session, "thinking_effort", Effort.FAST))
        resolved = await self.models.resolve(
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
        session_id: int,
        prompt: str,
        spec: SubAgentSpec,
        *,
        parent_turn_id: UUID | None = None,
        user_id: int | None = None,
        workspace_id: int | None = None,
        parent_allowed_tool_names: frozenset[str] | None = None,
        allowed_skill_names: frozenset[str] | None = None,
        scoped: ScopedGrant | None = None,
    ) -> str:
        """无状态执行一次子代理:按 spec 配置跑 ReAct 并返回报告。

        不依赖团队成员或收件箱,prompt 由调用方(Agent 工具)直接给出。
        member_name 复用为 spec 的运行标识(内置即 agent_type 值),兼容运行记录表与前端事件契约。
        scoped 是父执行交来的作用域工具：全部工具进策略全集，visible 内的进可见集；None 表示没有。
        """
        member_name = spec.runtime_name
        started_at = time.perf_counter()
        logger.info(
            "子代理启动",
            extra={
                "session_id": session_id,
                "turn_id": str(parent_turn_id) if parent_turn_id else None,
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
        # omit_inherited_memory 的 spec(如 Explore)不继承父 Turn 记忆:
        # 它只做代码检索,注入用户偏好等长期记忆既无用又占满上下文预算。
        if spec.omit_inherited_memory:
            rendered_memories = None
        else:
            rendered_memories = await self._load_frozen_memories(
                session_id,
                parent_turn_id,
                user_id,
                workspace_id,
            )
        role = SubAgent(spec=spec, memory_prefix=rendered_memories)

        # 子代理运行记录属 team 域，经其 Service 写入。
        run = await self.db.run_sync(
            lambda sync_db: TeamService(sync_db).create_subagent_run(
                session_id, member_name, prompt, agent_id=spec.agent_id
            )
        )
        # 一次性子代理的 actor:role=subagent,name=agent_type,唯一键 run_id,task=prompt;
        # workflow 成员额外带 agent_id,供前端把事件归到工作流图节点。
        actor = subagent_actor(
            member_name, run_id=f"run-{run.id}", task=prompt, agent_id=spec.agent_id
        )
        tool_gateway = ToolGateway.from_registry(
            self.db,
            tool_registry,
            profile,
            principal_name=actor.name,
            policies=policies,
            agent_id=spec.agent_id,
            allowed_skill_names=allowed_skill_names,
            shell_access=spec.shell_access,
            shell_tmp_root=spec.shell_tmp_root(Path(tempfile.gettempdir())),
            scoped=scoped,
        )
        # tool_use 事件按策略全集查来源，作用域工具（如 MCP）带上 source，内置工具不变。
        assembler = TurnEventAssembler(
            actor, session_id, turn_id=parent_turn_id, source_of=policies.source_of
        )
        await self._emit_event(StreamEvent.turn_start(actor, session_id))
        try:
            # 并发闸门只圈住 ReAct 循环本身(LLM + 工具),不含建记录与事件收尾,
            # 避免持锁做无谓的 DB 往返。
            async with _get_concurrency_gate():
                report, rounds = await self._run_react_loop(
                    session_id,
                    actor,
                    assembler,
                    prompt,
                    role,
                    tool_registry,
                    tool_gateway,
                    spec,
                    parent_turn_id,
                    user_id,
                    workspace_id,
                    allowed_skill_names=allowed_skill_names,
                    denied_calls=denied_calls,
                    policies=policies,
                )
            if denied_calls:
                report = f"{report}\n\n{_render_denied_summary(denied_calls)}"
            await self.db.run_sync(
                lambda sync_db: TeamService(sync_db).succeed_subagent_run(run, report)
            )
            await self.db.commit()
            result = assembler.last_result
            await self._emit_event(
                StreamEvent.turn_end(actor, session_id, result.stop_reason, result.usage)
            )
            logger.info(
                "子代理运行完成",
                extra={
                    "session_id": session_id,
                    "turn_id": str(parent_turn_id) if parent_turn_id else None,
                    "agent_type": member_name,
                    "rounds": rounds,
                    "duration_ms": round((time.perf_counter() - started_at) * 1000, 2),
                },
            )
            return report
        except Exception as exc:
            logger.exception(
                "子代理运行失败",
                extra={
                    "session_id": session_id,
                    "turn_id": str(parent_turn_id) if parent_turn_id else None,
                    "agent_type": member_name,
                    "duration_ms": round((time.perf_counter() - started_at) * 1000, 2),
                },
            )
            await self.db.run_sync(
                lambda sync_db: TeamService(sync_db).fail_subagent_run(run, str(exc))
            )
            await self.db.commit()
            await self._emit_event(
                StreamEvent.error_event(
                    actor,
                    session_id,
                    ErrorInfo(code="SUBAGENT_RUN_FAILED", message=str(exc), fatal=True),
                )
            )
            raise

    async def _load_frozen_memories(
        self,
        session_id: int,
        parent_turn_id: UUID | None,
        user_id: int | None,
        workspace_id: int | None,
    ) -> str | None:
        """只读继承父 Turn 已冻结正文，缺失可信作用域时不注入。"""
        if parent_turn_id is None or user_id is None or workspace_id is None:
            return None
        recall = await self.memory.inherited(
            TurnRef(
                workspace_id=workspace_id,
                user_id=user_id,
                session_id=session_id,
                turn_id=parent_turn_id,
            )
        )
        if recall is None:
            return None
        # 子代理只继承正文，父 Turn 的记忆目录不进子代理的系统提示。
        return recall.message_prefix

    async def _emit_event(self, event: StreamEvent) -> None:
        """向事件总线发送协议事件(若总线存在)。"""
        if self.bus is None:
            return
        await self.bus.emit(event)

    def _model_step(self, assembler: TurnEventAssembler) -> AgentStep:
        """每轮调模型的单步执行器：中立事件经装配器补齐 actor/index 后发到父 bus。"""
        return AgentStep(self.llm, assembler, self._emit_event)

    async def _emit_tool_result(
        self,
        actor: Actor,
        session_id: int,
        tool_call: ToolCall,
        output: str,
        *,
        is_error: bool = False,
        source: str | None = None,
    ) -> None:
        """发协议 tool_result 事件(actor 为该产出者自身);source 为作用域工具的来源,内置工具为 None 不输出。"""
        await self._emit_event(
            StreamEvent.tool_result(
                actor,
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

    async def _execute_tool_calls(
        self,
        session_id: int,
        actor: Actor,
        tool_calls: list[Any],
        messages: list[dict[str, Any]],
        tool_gateway: ToolGateway,
        spec: SubAgentSpec,
        parent_turn_id: UUID | None,
        user_id: int | None,
        workspace_id: int | None,
        *,
        allowed_skill_names: frozenset[str] | None = None,
        budget: ToolCallBudget | None = None,
        denied_calls: list[DeniedToolCall] | None = None,
        policies: ToolSet | None = None,
    ) -> None:
        """裁决并执行一轮 tool_use,把结果追加回 messages。

        子代理没有人工交互挂起通道(无法像主代理那样发布请求后等待用户回包),
        因此 ask 在此坍缩为拒绝,并把原因作为 tool_result 回给模型,让它自行改道;
        不能沿用"未裁决直接执行"的旧行为,否则子代理成为绕过审批的提权路径。
        denied_calls 非空时,每次被权限裁决拒绝的调用都会追加进去,供调用方生成被拒摘要。
        policies 是构造本次网关时传入的策略全集；None 表示本次执行没有作用域工具，按平台工具查。
        """
        agent_type = spec.runtime_name
        if policies is None:
            policies = self.policies
        if budget is None:
            budget = ToolCallBudget(
                total_limit=max(1, spec.max_rounds * 4),
                per_tool_limit=max(1, spec.max_rounds * 2),
            )
        for tool_call in tool_calls:
            decision = await self.reviewer.review(
                tool_call,
                ReviewRequest(
                    session_id=session_id,
                    profile=tool_gateway.context.profile,
                    agent_type=agent_type,
                    budget=budget,
                    workspace_id=workspace_id,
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
                    actor=actor,
                    turn_id=parent_turn_id,
                    user_id=user_id,
                    workspace_id=workspace_id,
                    allowed_skill_names=allowed_skill_names,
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
                            input_args=tool_call.arguments,
                            behavior=behavior,
                            reason=decision.reason,
                        )
                    )
            await self._emit_tool_result(
                actor,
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

    async def _run_react_loop(
        self,
        session_id: int,
        actor: Actor,
        assembler: TurnEventAssembler,
        prompt: str,
        role: SubAgent,
        tool_registry: ToolSet,
        tool_gateway: ToolGateway,
        spec: SubAgentSpec,
        parent_turn_id: UUID | None,
        user_id: int | None,
        workspace_id: int | None,
        *,
        allowed_skill_names: frozenset[str] | None = None,
        denied_calls: list[DeniedToolCall] | None = None,
        policies: ToolSet,
    ) -> tuple[str, int]:
        """执行子代理 ReAct 循环,返回报告与实际执行轮数。系统提示由角色组装,轮次上限取自 spec。

        denied_calls 原样透传给 _execute_tool_calls,用于收集被拒的工具调用;
        policies 是本次执行的策略全集。
        """
        model_settings = await self._configure_model(session_id, spec, workspace_id, user_id)
        run = SubAgentLoopRun(
            session_id=session_id,
            actor=actor,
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
            [{"role": "user", "content": _user_content(prompt)}],
            role,
            denied_calls=denied_calls,
        )
        step = self._model_step(assembler)
        return await run_react_loop(policy, step, max_rounds=max(1, spec.max_rounds))

    # ============ 队友激活:作为后台执行运行,事件写在激活自己的事件流 ============

    async def run_activation(
        self,
        session_id: int,
        member_name: str,
        activation_id: UUID,
        owner: str,
        launch: TeammateLaunch,
    ) -> ActivationEnd:
        """运行队友的一次激活：连续若干个工作周期，直到转空闲、关停或周期数用尽。

        每个周期：读历史 → 补身份块 → 排空收件箱 → ReAct → 写回历史，收尾与已读标记同一事务提交，
        崩溃或被中断时回滚，消息重回未读（至少一次）。出错时成员转空闲并通知 lead，不自动重试；
        租约丢失（被回收或接管）时什么都不写。
        """
        logger.info(
            "队友激活开始",
            extra={
                "session_id": session_id,
                "activation_id": str(activation_id),
                "member_name": member_name,
            },
        )
        member = await self.db.run_sync(
            lambda sync_db: TeamService(sync_db).get_member(session_id, member_name)
        )
        if member is None:
            raise AgentException.message("要激活的团队成员不存在", {"name": member_name})
        spec = launch.spec
        rendered_memories = await self._load_frozen_memories(
            session_id,
            launch.parent_turn_id,
            launch.user_id,
            launch.workspace_id,
        )
        # teammate 人格头:在 spec.system_prompt 之上拼接 name/role/team 身份,不改 spec。
        teammate = Teammate(
            spec=spec,
            session_id=session_id,
            name=member.name,
            role=member.role,
            memory_prefix=rendered_memories,
        )
        # 先继承 lead 的工具名单，再叠加 teammate 规格；通信工具同样不得越过 lead 的边界。
        policies = self._policies(launch.scoped)
        tool_registry = self._with_scoped(
            self._resolve_tools(spec, launch.parent_allowed_tool_names, "teammate"),
            launch.scoped,
        )
        tool_gateway = ToolGateway.from_registry(
            self.db,
            tool_registry,
            "teammate",
            principal_name=member.name,
            policies=policies,
            agent_id=spec.agent_id,
            allowed_skill_names=launch.allowed_skill_names,
            shell_access=spec.shell_access,
            shell_tmp_root=spec.shell_tmp_root(Path(tempfile.gettempdir())),
            scoped=launch.scoped,
            team=self.team,
        )
        team_ref: TeamRef | None = None
        if member.team_id is not None:
            team_ref = TeamRef(id=member.team_id)
        # 队友的 actor:role=teammate,唯一键 name,run_id 为激活 ID。
        actor = teammate_actor(
            member.name, run_id=str(activation_id), task=member.prompt, team=team_ref
        )
        assembler = TurnEventAssembler(
            actor, session_id, turn_id=activation_id, source_of=policies.source_of
        )
        model_settings = await self._configure_model(
            session_id, spec, launch.workspace_id, launch.user_id
        )
        run = SubAgentLoopRun(
            session_id=session_id,
            actor=actor,
            spec=spec,
            tool_registry=tool_registry,
            tool_gateway=tool_gateway,
            policies=policies,
            model_settings=model_settings,
            budget=ToolCallBudget(
                total_limit=max(1, TEAMMATE_MAX_ROUNDS * 4),
                per_tool_limit=max(1, TEAMMATE_MAX_ROUNDS * 2),
            ),
            parent_turn_id=launch.parent_turn_id,
            user_id=launch.user_id,
            workspace_id=launch.workspace_id,
            allowed_skill_names=launch.allowed_skill_names,
        )
        inbox = ActivationInbox(self.db, session_id, member.name)
        try:
            for _ in range(TEAMMATE_MAX_CYCLES_PER_ACTIVATION):
                outcome = await self._run_cycle(
                    run, assembler, teammate, inbox, activation_id, owner
                )
                if outcome is CycleOutcome.SHUTDOWN:
                    return ActivationEnd.SHUTDOWN
                if outcome is CycleOutcome.IDLE:
                    return ActivationEnd.IDLE
            await self.db.run_sync(
                lambda sync_db: TeamService(sync_db).end_activation_for_handover(
                    activation_id, owner
                )
            )
            await self.db.commit()
            return ActivationEnd.HANDOVER
        except LeaseLostError, asyncio.CancelledError:
            # 被回收、接管或进程关闭：本周期未提交的写入全部放弃，收尾由执行包装层或清除方负责。
            await self.db.rollback()
            raise
        except Exception as exc:
            # 失败先落日志再回滚:客户端断连时事件送不出去,服务端日志是唯一现场。
            logger.exception(
                "队友激活失败",
                extra={
                    "session_id": session_id,
                    "activation_id": str(activation_id),
                    "member_name": member_name,
                },
            )
            await self.db.rollback()
            await self._fail_activation(run, activation_id, owner, exc)
            return ActivationEnd.FAILED

    async def _run_cycle(
        self,
        run: SubAgentLoopRun,
        assembler: TurnEventAssembler,
        teammate: Teammate,
        inbox: ActivationInbox,
        activation_id: UUID,
        owner: str,
    ) -> CycleOutcome:
        """一个工作周期：排空收件箱后跑 ReAct，写回历史并原子判断去向，与已读标记同一事务提交。"""
        session_id = run.session_id
        name = run.actor.name
        member = await self.db.run_sync(
            lambda sync_db: TeamService(sync_db).get_member(session_id, name)
        )
        if member is None:
            raise AgentException.message("团队成员不存在", {"name": name})
        messages = self._load_history(member)
        self._ensure_identity(messages, teammate)
        inbox.reset()
        await inbox.drain(messages)
        await self._emit_event(StreamEvent.turn_start(run.actor, session_id))
        policy = TeammateLoopPolicy(self, run, messages, teammate, inbox)
        report = await run_react_loop(
            policy, self._model_step(assembler), max_rounds=TEAMMATE_MAX_ROUNDS
        )
        history = json.dumps(messages, ensure_ascii=False)
        outcome = await self.db.run_sync(
            lambda sync_db: TeamService(sync_db).finish_cycle(
                session_id,
                name,
                activation_id,
                owner,
                history=history,
                heard_from_lead=inbox.heard_from_lead,
                report=report,
            )
        )
        await self.db.commit()
        result = assembler.last_result
        await self._emit_event(
            StreamEvent.turn_end(run.actor, session_id, result.stop_reason, result.usage)
        )
        logger.info(
            "队友工作周期结束",
            extra={
                "session_id": session_id,
                "activation_id": str(activation_id),
                "member_name": name,
                "outcome": outcome.value,
            },
        )
        return outcome

    async def _fail_activation(
        self,
        run: SubAgentLoopRun,
        activation_id: UUID,
        owner: str,
        exc: Exception,
    ) -> None:
        """出错收尾：成员转空闲、激活记失败、通知 lead；租约已失效时不写。错误事件照常发出。"""
        try:
            await self.db.run_sync(
                lambda sync_db: TeamService(sync_db).fail_activation(
                    run.session_id, run.actor.name, activation_id, owner, str(exc)
                )
            )
            await self.db.commit()
        except LeaseLostError:
            await self.db.rollback()
        except Exception:
            await self.db.rollback()
            logger.exception(
                "记录队友激活失败状态失败，等待租约过期后回收",
                extra={"session_id": run.session_id, "activation_id": str(activation_id)},
            )
        await self._emit_event(
            StreamEvent.error_event(
                run.actor,
                run.session_id,
                ErrorInfo(code="TEAMMATE_RUN_FAILED", message=str(exc), fatal=True),
            )
        )

    def _load_history(self, member) -> list[dict[str, Any]]:
        """从 member.history(JSON 字符串)反序列化历史 messages。

        history 为空时用 member.prompt 初始化首条 user 消息。历史里的每个元素都是
        中立消息(assistant 块由 to_dict() 产出,tool 结果由 to_content() 产出),
        均为 JSON 原生结构,可直接 round-trip 后继续发给任一 provider。
        Team 名单预建的成员没有初始任务:历史与 prompt 都为空时返回空列表,不生成空 user 消息,
        首个周期只有身份块与收件内容(它只会被 lead 的消息唤醒,收件箱里至少有那条消息)。
        """
        raw = (member.history or "").strip()
        if raw:
            data = json.loads(raw)
            if isinstance(data, list):
                return data
        prompt = member.prompt or ""
        if not prompt.strip():
            return []
        return [{"role": "user", "content": _user_content(prompt)}]

    def _ensure_identity(self, messages: list[dict[str, Any]], teammate: Teammate) -> None:
        """在 messages 最前面注入 identity;若首条已是 identity 则跳过避免重复。"""
        first_text = None
        if messages and isinstance(messages[0], dict):
            first_text = messages[0].get("content")
        if is_identity_block(first_text):
            return
        messages.insert(0, {"role": "user", "content": _user_content(teammate.identity_block())})

    async def _try_claim_tasks(
        self, session_id: int, name: str, messages: list[dict[str, Any]]
    ) -> None:
        """认领本会话可处理任务,认领成功的作为 user 消息注入 messages。

        认领会把任务推进到 in_progress:task 域交回的任务快照经自身 bus 发出,同步刷新前端任务列表。
        """
        claimable = await self.db.run_sync(
            lambda sync_db: TeamService(sync_db).list_claimable_tasks(session_id)
        )
        for task in claimable:
            claim = await self.db.run_sync(
                lambda sync_db: TeamService(sync_db).claim_task(session_id, task.id, name)
            )
            if claim.snapshot is not None and self.bus is not None:
                await self.bus.emit(claim.snapshot)
            if claim.claimed:
                messages.append(
                    {
                        "role": "user",
                        "content": _user_content(
                            f"[认领任务 #{task.id}] {task.subject}\n{task.description or ''}"
                        ),
                    }
                )
