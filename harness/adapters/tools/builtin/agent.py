
import json
import logging
from contextlib import AbstractAsyncContextManager, nullcontext
from dataclasses import asdict, dataclass
from typing import TYPE_CHECKING, Any
from uuid import UUID

from pydantic import BaseModel, Field, ValidationError, model_validator

from core.errors import AgentException
from harness.app.ports import SubAgentLauncher
from harness.app.subagent_catalog import build_agent_spec, get_subagent_spec, routing_catalog
from harness.domain.roles.reports import VerificationReceipt, validate_verification_execution
from harness.domain.roles.subagent import AgentType, SubAgentSpec
from harness.domain.tool import (
    LEAD_ONLY,
    PydanticTool,
    Reconcilable,
    Reconciliation,
    ReplayPolicy,
    ScopedGrant,
    ToolCaller,
    ToolContext,
    ToolOutput,
    tool_policy,
)

if TYPE_CHECKING:
    from team.service import ParentCallState

logger = logging.getLogger(__name__)

# 被委派 Agent 的运行标识前缀:与 Workflow 成员的 wf- 区分;带前缀也避免与内置子代理同名时
# 误命中其定向权限规则(如 verification 的 Bash 放行)。
DELEGATE_DISPLAY_NAME_PREFIX = "delegate-"
# 运行标识会落 subagent_runs.member_name(String(120)),而 Agent 名允许 128 字符,拼前缀后须截断。
DELEGATE_DISPLAY_NAME_MAX_LENGTH = 120


@dataclass(frozen=True)
class SubAgentRunReport:
    """子代理运行结果:成功填 report,失败填 error。

    verdict / verdict_note 仅 verification 类型有值:把机器可读的验收判定与降级原因
    从正文里提出来,主代理不必自行解析报告文本,也无法把 FAIL 读成 PASS。
    """

    agent: str
    report: str | None = None
    error: str | None = None
    verdict: str | None = None
    verdict_note: str | None = None


_AGENT_TYPES = ", ".join(item.value for item in AgentType)


class AgentToolInput(BaseModel):
    # 默认值必须是 None 而不是 general-purpose:运行时校验入参后会按 exclude_none 重新序列化,
    # 若带默认值,只传 agent_id 的调用在执行时会被误判为两者都传了。
    agent_type: AgentType | None = Field(
        default=None,
        description=(
            f"要启动的内置子代理类型,可选: {_AGENT_TYPES};不传时为 general-purpose。"
            "委派自建 Agent 时不传,改传 agent_id"
        ),
    )
    agent_id: UUID | None = Field(
        default=None,
        description=(
            "委派目标:用户自建 Agent 的 agent_id,取自系统提示里的「可委派 Agent 目录」;"
            "与 agent_type 二选一"
        ),
    )
    prompt: str = Field(description="分派给子代理的完整任务描述")
    description: str | None = Field(default=None, description="3-5 个词的任务简述,便于展示与追踪")
    # 以下为 verification 的输入契约:它必须独立复核而不能复用主代理的结论,
    # 所以原始需求、变更清单等要显式传入,不能靠继承上下文。
    original_request: str | None = Field(
        default=None, description="verification 专用:用户的原始需求原文,不要改写"
    )
    changed_files: list[str] | None = Field(
        default=None, description="verification 专用:本次改动涉及的全部文件路径"
    )
    implementation_notes: str | None = Field(
        default=None, description="verification 专用:实现方法与关键取舍"
    )
    known_risks: str | None = Field(
        default=None, description="verification 专用:已知风险、未覆盖点或不确定处"
    )
    plan_path: str | None = Field(
        default=None, description="verification 专用:可选的方案文件路径,供比对是否偏离"
    )

    @model_validator(mode="after")
    def check_single_target(self) -> AgentToolInput:
        """agent_type 指向内置子代理,agent_id 指向自建 Agent,同时给出时无法判断调用意图。"""
        if self.agent_type is not None and self.agent_id is not None:
            raise ValueError("agent_type 与 agent_id 只能二选一:委派自建 Agent 时只传 agent_id")
        return self


class AgentTool(PydanticTool[AgentToolInput], Reconcilable):
    name = "Agent"
    description = (
        "在独立上下文中委派一项任务。写明目标、依据、授权范围和验收条件。"
        "子代理不能继续委派或请求审批。报告供核对，不能替代操作回执。\n"
        + routing_catalog() + "\n"
        "有可委派 Agent 目录时，可只传目录中的 agent_id 并省略 agent_type。"
        "区分没有审批通道和权限明确拒绝。不能通过委派或换用主会话绕过拒绝。"
    )
    input_model = AgentToolInput
    # 控制平面能力，只属于主 Agent/Orchestrator。
    policy = tool_policy(
        "Agent",
        "orchestration",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=LEAD_ONLY,
        # 续跑时按子运行记录对账：子运行指回这次调用。
        replay=ReplayPolicy.RECONCILE,
    )

    async def run(self, args: AgentToolInput, ctx: ToolContext) -> str:
        if args.agent_id is not None:
            return await self._delegate(args.agent_id, args.prompt, ctx)
        agent_type = self._agent_type(args)
        spec = get_subagent_spec(agent_type)
        # 作用域工具（如 MCP）按规格继承：general-purpose 继承父回合本轮可见的，Explore 等有白名单的不给。
        parent_names = ctx.allowed_tool_names
        round_names = self._round_names(ctx)
        dispatch: AbstractAsyncContextManager[
            tuple[SubAgentSpec, ScopedGrant | None, frozenset[str] | None]
        ]
        if (
            agent_type is AgentType.VERIFICATION
            and parent_names is not None
            and "application_describe_draft" in parent_names
        ):
            from harness.adapters.tools.builtin.application_verification import verification_scope

            dispatch = verification_scope(ctx, spec)
        else:
            inherited = spec.inherit_scoped(ctx.scoped, round_names)
            dispatch = nullcontext((spec, inherited, ctx.allowed_skill_names))
        async with dispatch as (spec, scoped, skill_names):
            report = await self._dispatch(
                ctx, self._compose_prompt(args), spec, parent_names, skill_names,
                scoped=scoped,
            )
        receipts: tuple[VerificationReceipt, ...] = ()
        if agent_type is AgentType.VERIFICATION and ctx.call is not None:
            from team.service import read_parent_call

            state = await read_parent_call(ctx.require_db(), ctx.call)
            if state is not None and state.report == report:
                receipts = await self._verification_receipts(ctx, state)
        return self._builtin_result(agent_type, report, receipts)

    async def reconcile(self, arguments: dict[str, Any], ctx: ToolContext) -> Reconciliation:
        """续跑时对账（§7.2 Agent 行）：这次调用的子运行已 succeeded → 取回报告补结果；否则历次子运行的账本里
        没有 safe 以外的已执行效果 → 未生效、重新执行（新的子运行把上一次还在 running 的打断）；有则判断不了。"""
        # 局部导入：team.service → tools.service → 本模块所在的内置工具集，顶层导入成环。
        from team.service import read_parent_call

        if ctx.call is None:
            return Reconciliation.unknown()
        state = await read_parent_call(ctx.require_db(), ctx.call)
        if state is None:
            return Reconciliation.not_applied()
        if state.report is not None:
            try:
                args = AgentToolInput.model_validate(arguments)
            except ValidationError:
                return Reconciliation.unknown()
            if args.agent_id is not None:
                result = SubAgentRunReport(agent=state.member_name, report=state.report)
                text = json.dumps(asdict(result), ensure_ascii=False)
            else:
                agent_type = self._agent_type(args)
                receipts: tuple[VerificationReceipt, ...] = ()
                if agent_type is AgentType.VERIFICATION:
                    receipts = await self._verification_receipts(ctx, state)
                text = self._builtin_result(agent_type, state.report, receipts)
            return Reconciliation.applied(ToolOutput.ok(text))
        if state.unsafe_effects:
            return Reconciliation.unknown()
        return Reconciliation.not_applied()

    @staticmethod
    def _agent_type(args: AgentToolInput) -> AgentType:
        if args.agent_type is None:
            return AgentType.GENERAL_PURPOSE
        return args.agent_type

    @staticmethod
    async def _verification_receipts(
        ctx: ToolContext, state: ParentCallState,
    ) -> tuple[VerificationReceipt, ...]:
        """从父调用所属的最近一次子运行取证，禁止按报告里的命令或 ID 搜索会话历史。"""
        from sandbox.service import SandboxService
        from tools.service import ToolService

        if (
            ctx.call is None
            or state.status != "succeeded"
            or state.subagent_run_id is None
            or state.member_name != AgentType.VERIFICATION.value
        ):
            return ()
        db = ctx.require_db()
        caller = ToolCaller.subagent(ctx.call.run_id, state.subagent_run_id)
        results = await ToolService(db).builtin_results(ctx.session_id, caller, "Bash")
        ids = tuple(result.tool_call_id for result in results)
        commands = await SandboxService(db).call_commands(ctx.session_id, caller, ids)
        receipts = []
        for result in results:
            row = commands.get(result.tool_call_id)
            if row is None:
                receipts.append(VerificationReceipt(result, None))
            else:
                receipts.append(VerificationReceipt(result, row.view(), row.cwd))
        return tuple(receipts)

    @staticmethod
    def _builtin_result(
        agent_type: AgentType, report: str, receipts: tuple[VerificationReceipt, ...] = (),
    ) -> str:
        """保留报告原文。内置验收的机器判定必须同时核实执行回执，对账时同样检查。"""
        verdict: str | None = None
        verdict_note: str | None = None
        if agent_type is AgentType.VERIFICATION:
            verdict, verdict_note = validate_verification_execution(report, receipts)
        result = SubAgentRunReport(
            agent=agent_type.value,
            report=report,
            verdict=verdict,
            verdict_note=verdict_note,
        )
        return json.dumps(asdict(result), ensure_ascii=False)

    async def _delegate(self, agent_id: UUID, prompt: str, ctx: ToolContext) -> str:
        """把任务委派给当前工作区的自建 Agent:先走 agent 域的运行配置校验,再转成 SubAgentSpec 执行。

        目标不可用(不存在、跨工作区、已停用、工具绑定失效)时,把中文原因作为结果交回模型,
        让默认 Agent 自行改道,而不是让整轮对话失败;被委派方运行中的失败与内置子代理一致,照常上抛。
        """
        # 局部导入：agent.service -> tools.service -> builtin_provider -> 本模块，顶层导入成环。
        from agent.service import read_runtime_config

        # 只有默认 Agent 能委派,深度为 1。user_agent 等档位本就调不到 Agent 工具,
        # 这里再显式拦一次,避免将来工具策略放宽时意外打开多级委派。
        if ctx.profile != "lead":
            return self._delegate_error(agent_id, "只有默认 Agent 可以委派自建 Agent")
        if ctx.workspace_id is None:
            return self._delegate_error(agent_id, "缺少可信工作区上下文")
        try:
            # 运行配置由当前执行会话读取。
            config = await read_runtime_config(ctx.require_db(), ctx.workspace_id, agent_id)
        except AgentException as exc:
            logger.warning(
                "委派自建 Agent 失败,目标不可用,会话 ID=%s agent_id=%s 原因=%s",
                ctx.session_id,
                agent_id,
                exc.message,
                extra={"session_id": ctx.session_id, "agent_id": agent_id},
            )
            return self._delegate_error(agent_id, exc.message)

        display_name = f"{DELEGATE_DISPLAY_NAME_PREFIX}{config.name}"
        spec = build_agent_spec(
            config,
            display_name=display_name[:DELEGATE_DISPLAY_NAME_MAX_LENGTH],
            tool_profile="delegate",
        )
        # 父名单取主运行时注入的本轮生效名单(含 Plan Mode 裁剪),与 delegate 档位、
        # Agent 白名单三者取交集;未注入时退回父网关的工具边界。
        parent_tool_names = self._round_names(ctx)
        # 作用域工具同样取交集：被委派 Agent 自己的 server 绑定 ∩ 父回合本轮可见的。
        scoped: ScopedGrant | None = None
        if ctx.scoped is not None:
            scoped = ctx.scoped.bound(config.tool_binding())
            if parent_tool_names is not None:
                scoped = scoped.narrowed(parent_tool_names)
        report = await self._dispatch(
            ctx,
            prompt,
            spec,
            parent_tool_names,
            frozenset(config.skill_names),
            scoped=scoped,
        )
        result = SubAgentRunReport(agent=spec.runtime_name, report=report)
        return json.dumps(asdict(result), ensure_ascii=False)

    @staticmethod
    def _round_names(ctx: ToolContext) -> frozenset[str] | None:
        """父回合本轮生效的工具名单（含 Plan Mode 裁剪）；未注入时退回父网关的工具边界。"""
        if ctx.round_tool_names is not None:
            return ctx.round_tool_names
        return ctx.allowed_tool_names

    @staticmethod
    def _delegate_error(agent_id: UUID, message: str) -> str:
        """委派目标不可用时的结果:沿用 SubAgentRunReport 形状,error 写中文原因。"""
        result = SubAgentRunReport(
            agent=f"agent:{agent_id}",
            error=f"无法委派给 agent_id={agent_id} 的 Agent:{message}",
        )
        return json.dumps(asdict(result), ensure_ascii=False)

    @staticmethod
    def _compose_prompt(args: AgentToolInput) -> str:
        """把 verification 的结构化输入附在任务描述之后;其余类型原样透传。"""
        if args.agent_type is not AgentType.VERIFICATION:
            return args.prompt
        changed_files_text = None
        if args.changed_files:
            changed_files_text = "\n".join(args.changed_files)
        sections = [
            ("原始用户需求", args.original_request),
            ("变更文件清单", changed_files_text),
            ("实现方法", args.implementation_notes),
            ("已知风险", args.known_risks),
            ("方案文件路径", args.plan_path),
        ]
        parts = [args.prompt]
        for title, value in sections:
            # 未提供的项也保留小节标题,并显式标注为未提供。
            if value:
                body = value.strip()
            else:
                body = "(调用方未提供)"
            parts.append(f"## {title}\n{body}")
        return "\n\n".join(parts)

    async def _dispatch(
        self,
        ctx: ToolContext,
        prompt: str,
        spec: SubAgentSpec,
        parent_allowed_tool_names: frozenset[str] | None,
        allowed_skill_names: frozenset[str] | None,
        *,
        scoped: ScopedGrant | None,
    ) -> str:
        """经运行时注入的子代理启动器运行子代理；事件经父 bus 发出，子运行沿用根运行的执行权检查、指回这次调用（§13.1）。

        scoped 是按规格或绑定选好的作用域工具，None 表示父回合没有作用域工具。
        """
        launcher: SubAgentLauncher | None = ctx.subagents
        # 启动器、事件出口、执行权检查与账本键都由运行时经工具网关注入，缺失属装配错误，不回落到任何默认实现。
        if launcher is None:
            raise AgentException.message("Agent 工具缺少子代理启动器，无法启动子代理")
        if ctx.bus is None or ctx.call is None:
            raise AgentException.message("Agent 工具缺少事件出口或调用键，无法启动子代理")
        return await launcher.run(
            ctx.require_db(),
            ctx.session_id,
            prompt,
            spec,
            bus=ctx.bus,
            parent=ctx.call,
            user_id=ctx.user_id,
            workspace_id=ctx.workspace_id,
            parent_allowed_tool_names=parent_allowed_tool_names,
            allowed_skill_names=allowed_skill_names,
            scoped=scoped,
        )
