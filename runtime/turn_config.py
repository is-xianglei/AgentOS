"""回合配置：一次运行按会话绑定解析出的 Agent 绑定、工具边界与模型，解析后不再变化。

configure_turn 负责读配置（读取操作）与解析模型，TurnConfiguration 只是结果；运行时、循环策略、工具执行与人工交互
都读同一份配置，不再各自持有一组可变的 active_* 属性。
"""

from collections.abc import Sequence
from dataclasses import dataclass, replace
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from agent.service import AgentRuntimeConfig, DelegateCatalogEntry
from core.errors import AgentException
from harness.app.ports import (
    ModelClient,
    ModelResolver,
    ModelSettings,
    ResolvedModel,
)
from harness.app.tool_resolver import ResolvedScope
from harness.app.tool_set import ToolSet
from harness.domain.prompts.team import render_team_assignment, render_team_roster
from harness.domain.review import (
    APPLICATION_WORKSPACE_TOOLS,
    PLAN_MODE_CONTEXT_READ_TOOLS,
    PLAN_MODE_DEFAULT_TOOLS,
)
from harness.domain.roles.subagent import SubAgentSpec
from harness.domain.tool import (
    ScopedGrant,
    SubAgentLauncher,
    ToolBinding,
    ToolProfile,
    select_scoped,
)
from runtime.consultation import CONSULTATION_READ_TOOLS
from runtime.operations.activation import TeammateSource
from runtime.operations.config import read_turn_config
from session.contexts import context_only_tool_names, get_context_kind
from session.service import SessionView
from tools.actions import CallBinding, ToolGateway

# Team 会话的成员由名单固定：本回合可见工具去掉建团队与派生队友，按名查策略的全集不裁。
TEAM_SESSION_HIDDEN_TOOLS: tuple[str, ...] = ("TeamCreate", "TeamSpawn")
TEAM_MAILBOX_TOOLS = frozenset({"TeamList", "SendMessage", "ListMessages"})
_SESSION_TASK_TOOLS = frozenset({"TaskCreate", "TaskGet", "TaskUpdate", "TaskList"})


def configure_teammate_spec(
    spec: SubAgentSpec,
    source: TeammateSource,
    context_kind: str | None,
) -> SubAgentSpec:
    """单轮队友只处理邮箱分工，不能跨到会话任务或主线业务工具。"""
    assignment = source.assignment
    if assignment is None or not source.team_name or spec.agent_id != assignment.agent_id:
        raise AgentException.message("团队成员与本轮分工不匹配", status_code=409)
    excluded = context_only_tool_names() | _SESSION_TASK_TOOLS
    if context_kind is not None:
        kind = get_context_kind(context_kind)
        if kind is None:
            raise AgentException.message("成员所属业务上下文已失效", status_code=409)
        excluded = excluded.union(kind.hidden_tools)
    allowed = tuple(name for name in spec.allowed_tools or () if name not in excluded)
    read_only = source.read_only or context_kind is not None or assignment.stage == "review"
    if read_only:
        permitted = CONSULTATION_READ_TOOLS | TEAM_MAILBOX_TOOLS
        allowed = tuple(name for name in allowed if name in permitted)
    reminder = render_team_assignment(source.team_name, assignment, read_only=read_only)
    return replace(spec, allowed_tools=allowed, critical_reminder=reminder)


@dataclass(frozen=True)
class TurnConfiguration:
    """一次运行的回合配置，只经工厂方法构造。

    - agent_id、agent_prompt、agent_model_name、skill_ids：会话绑定的自建 Agent，默认 Agent 时为 None；
    - profile、principal_name：工具档位与执行身份；allowed_skill_names 为 None 表示不限 Skill；
    - delegate_catalog：可委派 Agent 目录，只有默认 Agent 才有；
    - tools、gateway：本回合可见的工具集（平台工具在前，作用域工具按名字排序在后），以及冻结了
      身份与边界的执行网关；网关带着子代理启动器与本回合的作用域工具，Agent 工具经它启动子代理；
    - policies：本回合按名查策略的全集，包含上下文对同名工具的覆盖，不按可见集裁剪：
      被裁掉的工具按可见集查会变成未知工具，从而跳过能力检查；
    - scoped：本回合解析出的作用域工具与故障；请求路径和未解析时为 ResolvedScope.platform_only；
    - model：主模型，注入客户端时取客户端自带的默认参数，按会话配置之前为 None；
    - compact_model：解析出的压缩模型，注入客户端时为 None，沿用压缩服务现值；
    - database_model：模型来自工作区模型配置，此时端点自带模型名，不再用 Agent 或会话上的模型名覆盖；
    - team_roster：Team 会话的成员名单（已渲染），非空时本回合工具去掉 TeamCreate、TeamSpawn，
      只有默认 Agent 的 Team 会话才有。
    """

    agent_id: UUID | None
    profile: ToolProfile
    principal_name: str
    agent_prompt: str | None
    agent_model_name: str | None
    skill_ids: tuple[UUID, ...] | None
    allowed_skill_names: frozenset[str] | None
    delegate_catalog: str | None
    tools: ToolSet
    policies: ToolSet
    scoped: ResolvedScope
    gateway: ToolGateway
    model: ResolvedModel | None
    compact_model: ResolvedModel | None
    database_model: bool
    context_kind: str | None = None
    context_id: UUID | None = None
    context_prompt: str | None = None
    builtin_skill_names: tuple[str, ...] = ()
    team_roster: str | None = None
    plan_context_reads: frozenset[str] = frozenset()

    @classmethod
    def for_lead(
        cls,
        binding: CallBinding | None,
        *,
        tools: ToolSet,
        subagents: SubAgentLauncher | None,
        resolved: ResolvedScope | None = None,
        delegate_catalog: str | None = None,
        model: ResolvedModel | None = None,
        compact_model: ResolvedModel | None = None,
        database_model: bool = False,
        context_kind: str | None = None,
        context_id: UUID | None = None,
        context_state: dict[str, Any] | None = None,
        team_roster: str | None = None,
    ) -> TurnConfiguration:
        """默认 Agent（会话未绑定自建 Agent）：完整工具集，可以委派。

        binding 是本回合工具调用的落库方式（执行体的 RunCalls：账本与结果行经当前异步会话写入），
        None 表示当前路径不能执行工具（请求路径只用配置做校验）；tools 是组装根注入的平台工具集；
        subagents 是 Agent 工具用的子代理启动器，None 表示本回合不能启动子代理（Agent 工具被调用时报错）；
        resolved 为 None 表示只用平台工具；team_roster 非空表示 Team 会话。
        context_kind 非空表示会话有 active 上下文：只把该上下文的工具包放进模型可见集，并注入提示片段。
        """
        return cls._assemble(
            binding,
            tools=tools,
            resolved=resolved,
            subagents=subagents,
            agent=None,
            delegate_catalog=delegate_catalog,
            model=model,
            compact_model=compact_model,
            database_model=database_model,
            context_kind=context_kind,
            context_id=context_id,
            context_state=context_state,
            team_roster=team_roster,
        )

    @classmethod
    def for_agent(
        cls,
        binding: CallBinding | None,
        agent: AgentRuntimeConfig,
        *,
        tools: ToolSet,
        subagents: SubAgentLauncher | None,
        resolved: ResolvedScope | None = None,
        model: ResolvedModel | None = None,
        compact_model: ResolvedModel | None = None,
        database_model: bool = False,
        context_kind: str | None = None,
        context_id: UUID | None = None,
        context_state: dict[str, Any] | None = None,
    ) -> TurnConfiguration:
        """绑定自建 Agent 的会话：工具与 Skill 以 Agent 配置为准，不能再委派（委派深度为 1）。"""
        return cls._assemble(
            binding,
            tools=tools,
            resolved=resolved,
            subagents=subagents,
            agent=agent,
            delegate_catalog=None,
            model=model,
            compact_model=compact_model,
            database_model=database_model,
            context_kind=context_kind,
            context_id=context_id,
            context_state=context_state,
            team_roster=None,
        )

    @classmethod
    def _assemble(
        cls,
        binding: CallBinding | None,
        *,
        tools: ToolSet,
        resolved: ResolvedScope | None,
        subagents: SubAgentLauncher | None,
        agent: AgentRuntimeConfig | None,
        delegate_catalog: str | None,
        model: ResolvedModel | None,
        compact_model: ResolvedModel | None,
        database_model: bool,
        context_kind: str | None = None,
        context_id: UUID | None = None,
        context_state: dict[str, Any] | None = None,
        team_roster: str | None,
    ) -> TurnConfiguration:
        if resolved is None:
            resolved = ResolvedScope.platform_only(tools)
        base_tools = tools
        if agent is None:
            agent_id = None
            profile: ToolProfile = "lead"
            principal_name = "lead"
            agent_prompt = None
            agent_model_name = None
            skill_ids = None
            allowed_skill_names = None
            # 平台工具里只给 lead 能调用的：本体工具这类只绑定到自建 Agent 的工具不进 lead 的默认工具集。
            tools = base_tools.only(
                *base_tools.callable_names([tool.name for tool in base_tools.tools], "lead")
            )
        else:
            runtime_names = base_tools.callable_names(
                (*agent.tool_runtime_names, "read_artifact"),
                "user_agent",
                strict=True,
            )
            agent_id = agent.agent_id
            profile = "user_agent"
            # 稳定主键作为工具身份，避免使用可修改的显示名称或模型输入。
            principal_name = f"agent:{agent.agent_id}"
            agent_prompt = agent.system_prompt
            agent_model_name = agent.model_name
            skill_ids = agent.skill_ids
            allowed_skill_names = frozenset(agent.skill_names)
            tools = base_tools.only(*runtime_names)
        # 上下文专用工具：先统一剔除，再把当前上下文的工具实例注入回合与策略全集。
        context_prompt: str | None = None
        builtin_skill_names: tuple[str, ...] = ()
        plan_context_reads: frozenset[str] = frozenset()
        excluded = context_only_tool_names()
        if context_kind is not None:
            # 业务会话只接受当前上下文显式注入的应用工具，模型和执行网关共用此范围。
            excluded = excluded | APPLICATION_WORKSPACE_TOOLS
        # 只有运行中的 Team 负责人持有分工与等待回调，稍后按冻结名单单独加入工具。
        tools = tools.without(*excluded, "TeamDelegate", "TeamWait")
        context_policies = resolved.policies
        if context_kind is not None:
            kind = get_context_kind(context_kind)
            if kind is not None:
                tools = tools.without(*kind.hidden_tools)
                context_tools = kind.tools_for(tools.names)
                if kind.builtin_skills:
                    # 未经组装根装配时，不能把平台名称授权给普通工作区工具。
                    required = {"Skill", "SkillResource"}
                    if "SkillRun" in tools.names:
                        required.add("SkillRun")
                    if not required.issubset(tool.name for tool in context_tools):
                        raise AgentException.message("当前业务上下文的内置技能工具未完整装配")
                tools = tools.with_tools(*context_tools)
                context_policies = context_policies.with_tools(*kind.tools, *kind.tool_overrides)
                context_prompt = kind.prompt_fragment(context_state or {})
                # 规划权限只取本轮已绑定上下文注入的读取工具。
                if context_id is not None:
                    builtin_skill_names = kind.builtin_skills
                    if allowed_skill_names is not None:
                        allowed_skill_names = allowed_skill_names.union(builtin_skill_names)
                    plan_context_reads = frozenset(
                        tool.name for tool in kind.tools
                        if tool.name in PLAN_MODE_CONTEXT_READ_TOOLS
                        and tool.source is None
                        and tool.policy.category == "read"
                    )
        if team_roster is not None:
            tools = tools.without(*TEAM_SESSION_HIDDEN_TOOLS)
        # 作用域工具接在平台工具裁剪结果之后；Plan Mode 的逐轮裁剪仍由 tools_for_mode 负责。
        visible_scoped = select_scoped(resolved.scoped, _scoped_binding(agent))
        if visible_scoped:
            tools = ToolSet((*tools.tools, *visible_scoped))
        grant: ScopedGrant | None = None
        if resolved.scoped:
            grant = ScopedGrant(
                tools=resolved.scoped,
                visible=frozenset(tool.name for tool in visible_scoped),
            )
        gateway = ToolGateway.from_registry(
            binding,
            tools,
            profile,
            principal_name=principal_name,
            policies=context_policies,
            agent_id=agent_id,
            allowed_skill_names=allowed_skill_names,
            subagents=subagents,
            scoped=grant,
        )
        return cls(
            agent_id=agent_id,
            profile=profile,
            principal_name=principal_name,
            agent_prompt=agent_prompt,
            agent_model_name=agent_model_name,
            skill_ids=skill_ids,
            allowed_skill_names=allowed_skill_names,
            delegate_catalog=delegate_catalog,
            tools=tools,
            policies=context_policies,
            scoped=resolved,
            gateway=gateway,
            model=model,
            compact_model=compact_model,
            database_model=database_model,
            context_kind=context_kind,
            context_id=context_id,
            context_prompt=context_prompt,
            builtin_skill_names=builtin_skill_names,
            team_roster=team_roster,
            plan_context_reads=plan_context_reads,
        )

    @property
    def llm(self) -> ModelClient | None:
        """本回合的模型客户端；按会话配置之前且未注入时为 None。"""
        if self.model is None:
            return None
        return self.model.client

    def require_model(self) -> ResolvedModel:
        """取本回合的模型；运行时总在按会话配置或注入客户端之后才调模型，缺失属编码错误。"""
        if self.model is None:
            raise AgentException.message("回合配置缺少模型")
        return self.model

    def tools_for_mode(self, plan_mode: bool) -> ToolSet:
        """本轮实际生效的工具集：Plan Mode 只留只读白名单，否则去掉两个 Plan 工具。"""
        if plan_mode:
            return self.tools.only(*PLAN_MODE_DEFAULT_TOOLS, *self.plan_context_reads)
        return self.tools.without("ExitPlanMode", "WritePlan")

    def model_override(self, session: SessionView) -> str | None:
        """本次 LLM 调用要覆盖的模型名；None 表示使用解析器给出的场景模型。

        数据库模型服务端点自带模型名，不再用 Agent 或会话上的模型名覆盖。
        """
        if self.database_model:
            return None
        if self.agent_id is not None:
            return self.agent_model_name
        return session.model_name

    def round_settings(self, session: SessionView) -> ModelSettings:
        """本轮调用参数：场景默认参数，叠加 Agent 或会话指定的模型名。"""
        base = self.require_model().settings
        override = self.model_override(session)
        if override:
            return replace(base, model_id=override)
        return base

    def llm_attribution(self, settings: ModelSettings) -> tuple[str | None, str | None]:
        """返回本次 LLM 调用实际生效的 (provider, model)，用于 assistant 消息成本归因。

        provider 由客户端自报（ModelClient.provider 属性），注入的测试替身若未实现
        该属性则留空；model 取本次实际发出的模型名，替身没有模型名时留空。
        """
        provider = getattr(self.llm, "provider", None)
        return provider, settings.model_id or None


async def configure_turn(
    db: AsyncSession,
    session: SessionView,
    *,
    user_id: UUID | None,
    workspace_id: UUID | None,
    models: ModelResolver,
    tools: ToolSet,
    subagents: SubAgentLauncher | None,
    binding: CallBinding | None,
    injected: ModelClient | None = None,
    resolved: ResolvedScope | None = None,
    resolve_compactor: bool = True,
    coordinated_team: bool = False,
    turn_id: UUID | None = None,
) -> TurnConfiguration:
    """按会话绑定解析本次运行的提示词、模型、Tool 与 Skill 边界。

    Agent 绑定、可委派目录与 Team 名单由 runtime/operations/config.py 一次读取；模型配置经 models 解析。
    models、tools、subagents 由运行时转交组装根注入的模型解析器、平台工具集与子代理启动器；
    binding 是执行体的工具调用落库方式，请求路径为 None（网关只做校验，不能执行工具）。
    injected 是构造运行时注入的客户端：此时不解析模型，模型参数取客户端自带的默认值，
    也不改压缩模型，但 Agent 绑定、委派目录与工具边界照常计算。
    resolved 是后台执行体本回合解析出的作用域工具；None 表示只用平台工具（请求路径不解析）。
    """
    if session.agent_id is not None and workspace_id is None:
        raise AgentException.message("缺少可信工作区上下文")
    source = await read_turn_config(
        db,
        session.id,
        workspace_id,
        session.agent_id,
        None if session.temporary or coordinated_team else session.team_definition_id,
    )
    compact_model: ResolvedModel | None = None
    database_model = False
    if injected is not None:
        model = ResolvedModel.from_client(injected)
    else:
        # 临时委派只对本轮生效。成员显式指定的模型始终优先于 Agent 绑定。
        model_session = session
        if (
            source.agent is not None
            and source.agent.model_provider_id is not None
            and not (session.extra or {}).get("model_provider_override")
        ):
            model_session = replace(session, model_provider_id=source.agent.model_provider_id)
        model = await models.for_session(db, model_session, "agent")
        attribution = model.settings.for_usage(
            "agent", session_id=session.id, turn_id=turn_id, agent_id=session.agent_id
        )
        model = replace(model, settings=attribution)
        database_model = model.provider_record_id is not None
        if resolve_compactor:
            compact_model = await models.resolve(db, workspace_id, user_id, "compact")
            compact_settings = compact_model.settings.for_usage(
                "compact", session_id=session.id, turn_id=turn_id, agent_id=session.agent_id
            )
            compact_model = replace(compact_model, settings=compact_settings)
    if coordinated_team:
        # 负责人保留本轮邮箱，成员名单与正式分工由执行快照确定。
        tools = tools.without(*TEAM_SESSION_HIDDEN_TOOLS, "Agent")
    elif session.temporary or session.workflow_id is not None:
        # 临时委派和工作流不能接管常驻名单和信箱。
        tools = tools.without(*TEAM_SESSION_HIDDEN_TOOLS, *TEAM_MAILBOX_TOOLS)
    model_fields: dict[str, Any] = {
        "tools": tools,
        "resolved": resolved,
        "subagents": subagents,
        "model": model,
        "compact_model": compact_model,
        "database_model": database_model,
    }
    if source.agent is None:
        # 只有默认 Agent 能委派,可委派目录只在这个分支加载;Team 会话的 lead 也是默认 Agent。
        team_roster = None
        if source.roster is not None:
            # 本轮临时名单由执行快照提供，使用常驻名单时必须能找到实际成员。
            if binding is not None and not source.roster:
                raise AgentException.message("当前团队没有可执行的成员", status_code=409)
            team_roster = render_team_roster(source.roster)
        return TurnConfiguration.for_lead(
            binding,
            delegate_catalog=(
                None if coordinated_team else render_delegate_catalog(source.delegate_catalog)
            ),
            team_roster=team_roster,
            context_kind=source.context_kind,
            context_id=source.context_id,
            context_state=source.context_state,
            **model_fields,
        )
    return TurnConfiguration.for_agent(
        binding,
        source.agent,
        context_kind=source.context_kind,
        context_id=source.context_id,
        context_state=source.context_state,
        **model_fields,
    )


def _scoped_binding(agent: AgentRuntimeConfig | None) -> ToolBinding:
    """主回合加载哪些作用域工具：默认 Agent 全部加载；自建 Agent 只加载它绑定的 server。"""
    if agent is None:
        return ToolBinding.all()
    return agent.tool_binding()


def render_delegate_catalog(entries: Sequence[DelegateCatalogEntry]) -> str | None:
    """渲染默认 Agent 的可委派 Agent 目录:当前工作区每个已启用的 Agent 占一行。

    没有可信工作区或工作区里没有已启用的 Agent 时返回 None,系统提示不注入该段。
    """
    lines: list[str] = []
    for entry in entries:
        # 描述可能含换行,压成一行,保证目录里一个 Agent 只占一行。
        description = "(无描述)"
        if entry.description and entry.description.strip():
            description = " ".join(entry.description.split())
        tools = "(无)"
        if entry.tool_names:
            tools = "、".join(entry.tool_names)
        lines.append(
            f"- agent_id={entry.agent_id} 名称:{entry.name} 描述:{description} 工具:{tools}"
        )
    if not lines:
        return None
    return "\n".join(lines)
