"""Workflow 编排运行时:把数据库定义的 Workflow 按模式编排成一次流式会话轮次。

与 AgentRuntime 同构(请求阶段准入 + 调度器认领后的后台执行写事件流),成员执行复用 SubAgentRunner,
编排层负责成员顺序、输入拼装、并发与汇总/路由,并以 workflow_progress 事件上报节点状态(成员
running/done/failed 与路由、汇总阶段),供前端实时渲染工作流图。

编排逐步落库、可续跑(docs/short-transaction-design.md §13.1):执行体不持有数据库会话,开头冻结计划(模式与成员),
每个成员是沿用回合围栏的子运行、完成即记录结果,路由决策与汇总输入在模型调用之后各一次写,最终回复与完成同一个
终态脚本;路由与汇总的模型调用都在脚本之外。租约过期的回合由调度器认领续跑:已完成的成员直接取回结果、不重跑,
进行中的成员按 Agent 工具的对账规则处理(账本里没有 safe 以外的已执行效果才重新执行,否则需要人工处理),
路由按已落库的决策继续。Workflow 不挂起。

会话语义(D2):会话一旦锁定 workflow,后续每一轮追问都会重跑整个编排,
成本高于普通 Agent 会话,这是既定取舍。
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field

from agent.service import AgentRuntimeConfig, read_runtime_config
from core.errors import AgentException, DatabaseTimeoutError, LeaseLostError
from core.event_bus import NullStreamBus, RunBus, RunStreamBus
from core.events import (
    MAIN,
    ORCHESTRATOR_ACTOR,
    BlockType,
    ErrorInfo,
    RunEvent,
    RuntimeEvent,
    StreamEvent,
    WorkflowPhase,
    WorkflowProgressInfo,
    WorkflowProgressStatus,
)
from harness.app.agent_service import ExecutionHandle
from harness.app.ports import ModelClient, ModelResolver, ModelSettings, ResolvedModel
from harness.app.subagent_catalog import build_agent_spec
from harness.app.tool_resolver import ResolvedScope, TurnToolResolver
from harness.app.uow_port import RequestUnitOfWork, RunFence, SchedulerHints, UnitOfWork
from harness.domain.context import Context
from harness.domain.messages import AssistantMessage, UserMessage
from harness.domain.tool import ScopedGrant, ToolCaller, ToolCallKey, ToolScope, select_scoped
from runtime.execution import RunLeases, admitted_handle, launch_turn_execution
from runtime.orchestrator import OrchestrationContext, Orchestrator
from runtime.scripts.admission import (
    MessageTarget,
    admit_message,
    preview_message,
    replay_client_input,
)
from runtime.scripts.workflow import (
    WorkflowTurnStart,
    complete_workflow_turn,
    end_workflow_turn,
    freeze_workflow_plan,
    load_workflow_turn,
    record_workflow_merge,
    record_workflow_route,
)
from runtime.step import AgentStep
from runtime.stream_assembler import TurnEventAssembler
from runtime.subagent import SubAgentRunnerFactory
from session.service import AssistantReply, SessionView, TurnClaim
from team.service import ParentCallState
from tools.actions import UnitOfWorkFactory
from workflow.models import WorkflowMode
from workflow.service import WorkflowPlan, WorkflowPlanMember

logger = logging.getLogger(__name__)

# 顺序模式第 N(N>=2)个成员的输入模板(D4):原始提问 + 上一步输出,不累积更早的输出,
# 上下文开销恒定;第 1 个成员只收到原始提问,是同一规则的自然边界。
SEQUENTIAL_HANDOFF_PROMPT_TEMPLATE = (
    "【用户原始提问】\n{user_content}\n\n"
    "【上一步成员「{previous_member}」的输出】\n{previous_output}\n\n"
    "请在上一步输出的基础上继续完成用户的原始提问。"
)

# 并行模式的汇总提示词(D3):由编排层内部调 LLM 合并,而非文本拼接。
PARALLEL_MERGE_SYSTEM_PROMPT = (
    "你是多智能体协作的汇总者。多个成员已针对同一提问各自独立给出结果,"
    "请把它们整合成一份面向用户的最终回答:合并一致的结论,标出彼此矛盾之处并给出判断,"
    "去除重复内容,不要罗列成员名称,不要提及汇总过程。"
)
PARALLEL_MERGE_PROMPT_TEMPLATE = (
    "【用户原始提问】\n{user_content}\n\n【各成员输出】\n{member_outputs}"
)
PARALLEL_MEMBER_OUTPUT_TEMPLATE = "--- 成员「{member_name}」---\n{output}"

# 智能路由的决策提示词(D3):以成员 description 为依据,输出受约束的结构化选择。
LLM_ROUTING_SYSTEM_PROMPT = (
    "你是多智能体系统的路由器。根据用户提问与各候选成员的描述,选出最适合处理该提问的"
    "唯一一个成员。只能从候选列表中选择,并以结构化结果返回其 agent_id。"
)
LLM_ROUTING_PROMPT_TEMPLATE = "【用户提问】\n{user_content}\n\n【候选成员】\n{candidates}"
LLM_ROUTING_CANDIDATE_TEMPLATE = "- agent_id={agent_id} 名称:{name} 描述:{description}"

# 编排者最终文本块的 index:编排者一个回合只发一个文本块,成员事件在各自的子运行里独立编号。
_FINAL_TEXT_BLOCK_INDEX = 0

# 进度事件枚举的短别名,只为缩短编排器里的调用行,不另造字符串常量。
_MEMBER = WorkflowPhase.MEMBER
_ROUTING = WorkflowPhase.ROUTING
_MERGING = WorkflowPhase.MERGING
_RUNNING = WorkflowProgressStatus.RUNNING
_DONE = WorkflowProgressStatus.DONE
_FAILED = WorkflowProgressStatus.FAILED

# 成员运行标识前缀与长度上限:display_name 会落 subagent_runs.member_name(String(120)),
# 而 agents.name 允许 128 字符,拼上前缀后必须截断,否则运行记录写入失败。
MEMBER_DISPLAY_NAME_PREFIX = "wf-"
MEMBER_DISPLAY_NAME_MAX_LENGTH = 120
# 成员步骤在 subagent_runs 里的父调用 ID 前缀:member:{agent_id}(同一 Workflow 的成员 Agent 不重复)。
MEMBER_CALL_PREFIX = "member:"
# 执行中的检查点允许的轮次状态:调度器认领之后轮次一律是 running(Workflow 不挂起)。
_RUNNING_STATUSES = frozenset({"running"})


def build_member_display_name(agent_name: str) -> str:
    """构造成员运行标识 wf-<name>,并截断到运行记录表列宽以内。"""
    return f"{MEMBER_DISPLAY_NAME_PREFIX}{agent_name}"[:MEMBER_DISPLAY_NAME_MAX_LENGTH]


def member_call(turn_id: UUID, agent_id: int) -> ToolCallKey:
    """成员步骤的父调用键:根运行是本回合,发起方是本回合的编排。"""
    return ToolCaller.workflow(turn_id).key(f"{MEMBER_CALL_PREFIX}{agent_id}")


class WorkflowNeedsAttention(Exception):
    """续跑时某个进行中的成员账本里有 safe 以外的已执行效果:结果未知,回合转需要人工处理(§7.2)。"""

    def __init__(self, member: WorkflowPlanMember) -> None:
        super().__init__(member.name)
        self.member = member


class _RoutingChoice(BaseModel):
    """路由决策的受约束输出:只允许返回一个候选成员的 agent_id。"""

    agent_id: int = Field(description="被选中成员的 agent_id，必须来自候选列表")


@dataclass(frozen=True)
class OrchestrationResult:
    """编排产出:最终文本及成本归因。

    只有编排层自己调 LLM 产出的文本(并行汇总)才有 provider/model;
    成员自身产出的文本由 SubAgentRunner 负责其运行记录,这里不重复归因。
    """

    text: str
    provider: str | None = None
    model: str | None = None


class BaseOrchestrator(Orchestrator):
    """三种编排器的公共骨架:成员配置加载、成员执行(或取回已落库的结果)与最终文本推送。

    依赖全部以关键字传入,便于测试注入替身;子类只实现 run()。plan 是本回合冻结的计划与已落库的决策,
    progress 是各成员的子运行现状(按成员步骤的父调用 ID,续跑时据此取回结果);uow 是本执行的工作单元网关,
    成员配置经它的读脚本读取,路由决策与汇总输入经它带 fence(本回合的检查点围栏)写入;runners 按事件出口
    构造子代理运行器,成员子运行沿用同一围栏。resolved 是执行体开头解析出的作用域工具,全部成员共用;
    None 表示只用平台工具。
    """

    def __init__(
        self,
        *,
        uow: UnitOfWork,
        fence: RunFence,
        bus: RunBus,
        user_id: int,
        workspace_id: int,
        session_id: int,
        turn_id: UUID,
        workflow_id: int,
        plan: WorkflowPlan,
        runners: SubAgentRunnerFactory,
        progress: Mapping[str, ParentCallState] | None = None,
        context: OrchestrationContext | None = None,
        resolved: ResolvedScope | None = None,
    ) -> None:
        self.uow = uow
        self.fence = fence
        self.resolved = resolved
        self.bus = bus
        self.runners = runners
        self.user_id = user_id
        self.workspace_id = workspace_id
        self.session_id = session_id
        self.turn_id = turn_id
        self.workflow_id = workflow_id
        self.plan = plan
        self.members = plan.members
        self.progress = dict(progress or {})
        self.context = context or OrchestrationContext(
            run_id=turn_id,
            session_id=session_id,
            turn_id=turn_id,
            actor=ORCHESTRATOR_ACTOR,
            bus=bus,
        )

    async def run(self, user_content: str) -> OrchestrationResult:
        """执行编排并返回最终产出;最终文本由子类负责推送到 bus。"""
        raise NotImplementedError

    def _require_min_members(self, minimum: int, mode_label: str) -> None:
        """运行期模式最小成员数校验(AC6);保存期的「至少 1 个」由 WorkflowService 负责。"""
        if len(self.members) < minimum:
            raise AgentException.message(
                f"{mode_label}至少需要{minimum}个成员Agent",
                {"workflow_id": self.workflow_id, "member_count": len(self.members)},
            )

    def _settled(self, member: WorkflowPlanMember) -> str | None:
        """成员已落库的结果(续跑):已成功的直接取回报告、不重跑;已失败的按成员执行失败处理;
        还没跑过的返回 None;进行中(上次执行没走完)的按 Agent 工具的对账规则——账本里没有 safe 以外的已执行效果
        返回 None 重新执行,有则抛 WorkflowNeedsAttention(§7.2)。"""
        state = self.progress.get(member_call(self.turn_id, member.agent_id).tool_use_id)
        if state is None:
            return None
        if state.status == "succeeded":
            assert state.report is not None
            return state.report
        if state.status == "failed":
            raise AgentException.message(
                "Workflow成员执行失败",
                {"workflow_id": self.workflow_id, "member_name": member.name},
            )
        if state.unsafe_effects:
            raise WorkflowNeedsAttention(member)
        return None

    async def _load_member_config(self, agent_id: int) -> AgentRuntimeConfig:
        """经 agent 域的读脚本取成员运行配置;内部已 require_runnable,停用/软删成员在此抛错(AC7)。

        三个编排器都经此加载配置,故配置期失败的 member/failed 统一在这里发:此时没有
        running 配对、拿不到 Agent 名(软删/不存在根本没有记录),事件只带 agent_id;
        Sequential 的 ordinal/total 也不带——失败节点无需序号,前端按 agent_id 归节点即可。
        取消不是节点失败,不发 failed。
        """
        try:
            return await self.uow.read(read_runtime_config, self.workspace_id, agent_id)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            await self._emit_progress(_MEMBER, _FAILED, agent_id=agent_id)
            if isinstance(exc, AgentException):
                # 补上是哪个成员,agent 域的原始消息本身不带 Workflow 上下文。
                raise AgentException.message(
                    f"Workflow成员不可运行：{exc.message}",
                    {"workflow_id": self.workflow_id, "agent_id": agent_id},
                    status_code=exc.status_code,
                ) from exc
            raise

    async def _execute_member(self, config: AgentRuntimeConfig, prompt: str) -> str:
        """把数据库 Agent 桥接成 SubAgentSpec 交给 SubAgentRunner 执行,返回其最终报告。

        成员是沿用本回合围栏的子运行,运行记录指回本回合的成员步骤,完成即记录结果(续跑时据此取回)。
        运行标识形如 wf-<name>,不会命中内置子代理的权限规则;工具按 workflow_node 档位裁决。
        失败详情由 SubAgentRunner 与上层 logger.exception 记录,这里只抛不含内部细节的中文业务异常;
        根运行失租原样上抛,不当作成员失败。
        """
        spec = build_agent_spec(
            config,
            display_name=build_member_display_name(config.name),
            tool_profile="workflow_node",
        )
        try:
            return await self.runners(bus=self.bus).run(
                self.session_id,
                prompt,
                spec,
                fence=self.fence,
                parent=member_call(self.turn_id, config.agent_id),
                user_id=self.user_id,
                workspace_id=self.workspace_id,
                allowed_skill_names=frozenset(config.skill_names),
                scoped=self._member_scoped(config),
            )
        except (asyncio.CancelledError, LeaseLostError):
            raise
        except Exception as exc:
            raise AgentException.message(
                "Workflow成员执行失败",
                {"workflow_id": self.workflow_id, "member_name": config.name},
            ) from exc

    def _member_scoped(self, config: AgentRuntimeConfig) -> ScopedGrant | None:
        """成员可见的作用域工具只按它自己的 server 绑定选；全部作用域工具仍随之下传，供按名查策略。"""
        if self.resolved is None or not self.resolved.scoped:
            return None
        visible = select_scoped(self.resolved.scoped, config.tool_binding())
        return ScopedGrant(
            tools=self.resolved.scoped,
            visible=frozenset(tool.name for tool in visible),
        )

    async def run_member(
        self,
        agent_id: int,
        prompt: str,
        *,
        ordinal: int | None = None,
        total: int | None = None,
    ) -> tuple[AgentRuntimeConfig, str]:
        """成员执行的公共步骤:取配置 → 带进度执行,返回 (配置, 输出) 供调用方取成员名。

        配置期失败(成员停用/软删/不存在)由 _load_member_config 发 member/failed,
        整体失败仍由 WorkflowRuntime 执行体的 error 事件承担。
        """
        config = await self._load_member_config(agent_id)
        output = await self._run_member_with_progress(
            config, prompt, ordinal=ordinal, total=total
        )
        return config, output

    def _offset(self) -> int | None:
        """编排步骤落库时的落库水位:事件流已折叠到的 offset(续跑时 run_resumed 用)。"""
        return self.bus.folded_offset

    async def _emit_progress(
        self,
        phase: WorkflowPhase,
        status: WorkflowProgressStatus,
        *,
        config: AgentRuntimeConfig | None = None,
        agent_id: int | None = None,
        ordinal: int | None = None,
        total: int | None = None,
    ) -> None:
        """以编排者身份(主线)推送进度事件。

        member 阶段优先从 config 取 agent_id 与 Agent 原名;配置期失败没有 config,
        改用显式 agent_id,member_name 留空。member 阶段另带 member_id(成员步骤的父调用 ID),
        与成员子运行的 parent_id 同源,前端据此把子运行挂到成员卡。
        """
        # 编排上下文统一记录最近一个可观察游标和节点状态。
        cursor = f"{phase.value}:{status.value}"
        state_updates: dict[str, Any] = {}
        if config is not None:
            state_updates["last_member"] = {
                "agent_id": config.agent_id,
                "name": config.name,
                "phase": phase.value,
                "status": status.value,
            }
        self.context.update(cursor=cursor, state_updates=state_updates)

        if config is not None:
            event_agent_id = config.agent_id
            member_name = config.name
        else:
            event_agent_id = agent_id
            member_name = None
        member_id = None
        if phase is _MEMBER and event_agent_id is not None:
            member_id = member_call(self.turn_id, event_agent_id).tool_use_id
        await self.bus.emit(
            StreamEvent.workflow_progress(
                MAIN,
                self.session_id,
                WorkflowProgressInfo(
                    phase=phase,
                    status=status,
                    agent_id=event_agent_id,
                    member_name=member_name,
                    ordinal=ordinal,
                    total=total,
                    member_id=member_id,
                ),
            )
        )

    async def _run_member_with_progress(
        self,
        config: AgentRuntimeConfig,
        prompt: str,
        *,
        ordinal: int | None = None,
        total: int | None = None,
    ) -> str:
        """成员执行外包一层 running/done/failed 进度;取消与失租不发 failed,保持既有取消语义。

        运行期 failed 与已发出的 running 配对;配置期 failed 由 _load_member_config 单独发出。
        """
        await self._emit_progress(_MEMBER, _RUNNING, config=config, ordinal=ordinal, total=total)
        try:
            output = await self._execute_member(config, prompt)
        except (asyncio.CancelledError, LeaseLostError):
            raise
        except Exception:
            await self._emit_progress(_MEMBER, _FAILED, config=config, ordinal=ordinal, total=total)
            raise
        await self._emit_progress(_MEMBER, _DONE, config=config, ordinal=ordinal, total=total)
        return output

    async def _emit_final_text(self, text: str) -> None:
        """把最终文本作为编排者的一个文本块推给前端;成员过程事件已由 SubAgentRunner 自发。"""
        await self.bus.emit(
            StreamEvent.block_start(
                MAIN,
                self.session_id,
                _FINAL_TEXT_BLOCK_INDEX,
                BlockType.TEXT,
            )
        )
        await self.bus.emit(
            StreamEvent.text_delta(
                MAIN,
                self.session_id,
                _FINAL_TEXT_BLOCK_INDEX,
                text,
            )
        )
        await self.bus.emit(StreamEvent.block_stop(MAIN, self.session_id, _FINAL_TEXT_BLOCK_INDEX))


class SequentialOrchestrator(BaseOrchestrator):
    """顺序编排:成员按冻结计划的顺序依次执行,任一成员失败即中止后续(D5)。

    每个成员是自己的子运行、完成即记录结果,不复用回合会话(修 F5);续跑时已完成的成员取回报告、不重跑。
    不调 LLM,故不创建客户端。交接提示里的上一步成员名取冻结计划里的名称。
    """

    async def run(self, user_content: str) -> OrchestrationResult:
        previous_member: str | None = None
        previous_output: str | None = None
        total = len(self.members)
        for ordinal, member in enumerate(self.members, start=1):
            if previous_output is None:
                prompt = user_content
            else:
                prompt = SEQUENTIAL_HANDOFF_PROMPT_TEMPLATE.format(
                    user_content=user_content,
                    previous_member=previous_member,
                    previous_output=previous_output,
                )
            try:
                output = self._settled(member)
                if output is None:
                    _, output = await self.run_member(
                        member.agent_id, prompt, ordinal=ordinal, total=total
                    )
            except AgentException as exc:
                # 下游拿不到输入,继续执行无意义;抛错即中止,后续成员不再执行。
                raise AgentException.message(
                    f"顺序编排已中止：{exc.message}",
                    {**exc.details, "workflow_id": self.workflow_id},
                    status_code=exc.status_code,
                ) from exc
            previous_member = member.name
            previous_output = output
        if previous_output is None:
            # 保存期已强制至少 1 个成员,这里兜住成员被物理清空等异常数据,不返回空结果冒充成功。
            raise AgentException.message(
                "顺序编排没有可执行的成员Agent",
                {"workflow_id": self.workflow_id},
            )
        await self._emit_final_text(previous_output)
        return OrchestrationResult(text=previous_output)


def _workflow_model(
    llm: ModelClient,
    model_settings: ModelSettings | None,
) -> tuple[ModelClient, ModelSettings]:
    """编排器的客户端与调用参数。

    运行时按会话解析出的客户端连同其调用参数一起传入；只注入客户端（测试替身）时，
    参数取客户端自带的默认模型名，思考配置沿用端点默认。
    """
    resolved = ResolvedModel.from_client(llm)
    return resolved.client, model_settings or resolved.settings


class ParallelOrchestrator(BaseOrchestrator):
    """并行编排:全部成员并发执行同一提问,成功结果由 LLM 汇总。

    失败语义(D5)分两段:配置期(成员停用/软删/不存在)任一失败即整体失败(AC7),
    此时尚未派发任何成员,只有该成员一条 member/failed;运行期(SubAgentRunner 执行失败)
    部分容忍,只对成功结果汇总。汇总输入(参与汇总的成员)在调汇总模型之前落库,续跑时据此直接汇总;
    还没汇总时已完成的成员取回结果(已失败的照旧不参与汇总),只派发没跑完的成员。
    """

    def __init__(
        self,
        *,
        llm: ModelClient,
        model_settings: ModelSettings | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.llm, self.model_settings = _workflow_model(llm, model_settings)

    async def run(self, user_content: str) -> OrchestrationResult:
        self._require_min_members(2, "并行编排")
        if self.plan.merge_agent_ids is None:
            succeeded = await self._run_members(user_content)
            await self.uow.write(
                self.fence,
                record_workflow_merge,
                self.turn_id,
                tuple(member.agent_id for member, _ in succeeded),
                self._offset(),
            )
        else:
            succeeded = [
                (member, self._merged_output(member))
                for member in map(self.plan.member, self.plan.merge_agent_ids)
            ]
        await self._emit_progress(_MERGING, _RUNNING)
        try:
            result = await self._merge(
                user_content, [(member.name, output) for member, output in succeeded]
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            await self._emit_progress(_MERGING, _FAILED)
            raise
        await self._emit_progress(_MERGING, _DONE)
        return result

    def _merged_output(self, member: WorkflowPlanMember) -> str:
        """已落库的汇总输入里的成员:它的子运行已成功,报告取自运行记录。"""
        output = self._settled(member)
        if output is None:
            raise AgentException.message(
                "Workflow汇总输入里的成员没有成功的运行记录",
                {"workflow_id": self.workflow_id, "agent_id": member.agent_id},
            )
        return output

    async def _run_members(self, user_content: str) -> list[tuple[WorkflowPlanMember, str]]:
        """派发还没跑完的成员,连同已完成的按计划顺序返回成功的 (成员, 输出);全败时整体失败。"""
        outputs: dict[int, str] = {}
        pending: list[WorkflowPlanMember] = []
        for member in self.members:
            try:
                settled = self._settled(member)
            except WorkflowNeedsAttention:
                raise
            except AgentException:
                # 已失败的成员照旧不参与汇总(运行期部分容忍)。
                continue
            if settled is None:
                pending.append(member)
            else:
                outputs[member.agent_id] = settled
        # 配置期串行加载要派发的成员(读脚本):不可运行的成员在派发前就整体抛错,
        # 若放进成员协程里静默跳过,bus 上零事件,前端无从得知该成员被略过。
        configs: list[AgentRuntimeConfig] = []
        for member in pending:
            configs.append(await self._load_member_config(member.agent_id))
        # 派发前对全部成员发 running:前端一次性点亮所有节点,而不是随各协程调度顺序零散出现。
        for config in configs:
            await self._emit_progress(_MEMBER, _RUNNING, config=config)
        results = await asyncio.gather(
            *(self._run_member_isolated(config, user_content) for config in configs),
            return_exceptions=True,
        )
        for config, outcome in zip(configs, results, strict=True):
            if isinstance(outcome, asyncio.CancelledError | LeaseLostError):
                raise outcome
            if isinstance(outcome, BaseException):
                # 失败成员已在 _run_member_isolated 记录服务端日志并发 failed 进度,这里只统计不再上抛。
                continue
            outputs[config.agent_id] = outcome
        succeeded = [
            (member, outputs[member.agent_id])
            for member in self.members
            if member.agent_id in outputs
        ]
        if not succeeded:
            # 全败不进入汇总阶段,也不发 merging 事件,与实际执行路径一致。
            raise AgentException.message(
                "并行编排的全部成员均执行失败",
                {"workflow_id": self.workflow_id, "member_count": len(self.members)},
            )
        return succeeded

    async def _run_member_isolated(self, config: AgentRuntimeConfig, prompt: str) -> str:
        """执行单个已加载配置的成员,返回输出;每个成员是自己的子运行、各走自己的写,只共享 self.bus,
        让各成员增量流到同一条 SSE。running 进度已由 run() 在派发前统一发出,这里只负责终态 done / failed。
        """
        try:
            output = await self._execute_member(config, prompt)
        except (asyncio.CancelledError, LeaseLostError):
            raise
        except Exception:
            # 运行期部分失败不中止其余成员;异常详情只进日志,不拼进汇总提示词、不透出响应。
            logger.exception(
                "并行编排成员执行失败，已隔离该成员并继续汇总其余结果",
                extra={
                    "workflow_id": self.workflow_id,
                    "session_id": self.session_id,
                    "turn_id": str(self.turn_id),
                    "agent_id": config.agent_id,
                    "member_name": config.name,
                },
            )
            await self._emit_progress(_MEMBER, _FAILED, config=config)
            raise
        await self._emit_progress(_MEMBER, _DONE, config=config)
        return output

    async def _merge(
        self,
        user_content: str,
        succeeded: Sequence[tuple[str, str]],
    ) -> OrchestrationResult:
        """调 LLM 把各成功成员的输出合并成单一回答,并以编排者身份流式推送到前端。"""
        member_outputs = "\n\n".join(
            PARALLEL_MEMBER_OUTPUT_TEMPLATE.format(member_name=name, output=output)
            for name, output in succeeded
        )
        prompt = PARALLEL_MERGE_PROMPT_TEMPLATE.format(
            user_content=user_content,
            member_outputs=member_outputs,
        )
        # 汇总文本就是本轮最终回答,统一经 AgentStep 走既有 block/text_delta 事件，
        # 让 Workflow 汇总与主 Agent/SubAgent 使用同一个单步 LLM 原语。
        assembler = TurnEventAssembler(MAIN, self.session_id, turn_id=self.turn_id)
        step = AgentStep(self.llm, assembler, self.bus.emit)
        step_result = await step.run(
            Context(
                instruction=PARALLEL_MERGE_SYSTEM_PROMPT,
                messages=(UserMessage(text=prompt),),
            ),
            self.model_settings,
        )
        text = step_result.text
        if not text:
            raise AgentException.message(
                "并行编排汇总失败：LLM 未产出汇总文本",
                {"workflow_id": self.workflow_id},
            )
        # 注入的测试替身可能不带 provider/model 属性,归因留空,与 AgentRuntime 的处理一致。
        return OrchestrationResult(
            text=text,
            provider=getattr(self.llm, "provider", None),
            model=self.model_settings.model_id or None,
        )


class LlmRoutingOrchestrator(BaseOrchestrator):
    """智能路由:LLM 依据成员 description 选出唯一成员执行;决策或执行失败均为整体失败(D5)。

    路由的模型调用在脚本之外,决策随后一次写落库;续跑时按已落库的决策继续,不重新路由。选中的成员是自己的
    子运行,不复用回合会话(修 F5)。
    """

    def __init__(
        self,
        *,
        llm: ModelClient,
        model_settings: ModelSettings | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.llm, self.model_settings = _workflow_model(llm, model_settings)

    async def run(self, user_content: str) -> OrchestrationResult:
        self._require_min_members(2, "智能路由编排")
        chosen: AgentRuntimeConfig | None = None
        if self.plan.routed_agent_id is None:
            chosen = await self._decide(user_content)
            member = self.plan.member(chosen.agent_id)
        else:
            member = self.plan.member(self.plan.routed_agent_id)
        output = self._settled(member)
        if output is None:
            if chosen is None:
                chosen = await self._load_member_config(member.agent_id)
            output = await self._run_member_with_progress(chosen, user_content)
        await self._emit_final_text(output)
        return OrchestrationResult(text=output)

    async def _decide(self, user_content: str) -> AgentRuntimeConfig:
        """路由决策:加载全部成员配置,在脚本之外调路由模型,决策落库之后才发 routing/done。"""
        # 路由依据是各成员的 description,需先加载全部成员配置;顺带完成 AC7 的可运行校验。
        configs: list[AgentRuntimeConfig] = []
        for member in self.members:
            configs.append(await self._load_member_config(member.agent_id))
        await self._emit_progress(_ROUTING, _RUNNING)
        try:
            chosen = await self._route(user_content, configs)
        except asyncio.CancelledError:
            raise
        except Exception:
            # _route 内部已把 LLM 异常与「不在成员列表」都转成 AgentException,这里只补节点状态。
            await self._emit_progress(_ROUTING, _FAILED)
            raise
        await self.uow.write(
            self.fence, record_workflow_route, self.turn_id, chosen.agent_id, self._offset()
        )
        await self._emit_progress(_ROUTING, _DONE, config=chosen)
        return chosen

    async def _route(
        self,
        user_content: str,
        configs: Sequence[AgentRuntimeConfig],
    ) -> AgentRuntimeConfig:
        """让 LLM 在候选成员中选出恰好一个;定位不到直接抛错,不回落第一个成员。"""
        candidates = "\n".join(
            LLM_ROUTING_CANDIDATE_TEMPLATE.format(
                agent_id=config.agent_id,
                name=config.name,
                description=config.description or "（无描述）",
            )
            for config in configs
        )
        prompt = LLM_ROUTING_PROMPT_TEMPLATE.format(
            user_content=user_content, candidates=candidates
        )
        try:
            # 结构化输出只有一个整数字段,沿用接口默认的 max_tokens 即可。
            # 超时不在此处单独设置:客户端构造时已带 SDK 层超时
            # ({provider}_timeout_seconds,留空则由 SDK 自动计算),此处再叠一层需新增配置项,超出本次范围。
            choice = await self.llm.complete_structured(
                Context(
                    instruction=LLM_ROUTING_SYSTEM_PROMPT,
                    messages=(UserMessage(text=prompt),),
                    output_type=_RoutingChoice,
                ),
                self.model_settings,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            raise AgentException.message(
                "智能路由决策失败",
                {"workflow_id": self.workflow_id},
            ) from exc
        chosen: AgentRuntimeConfig | None = None
        for config in configs:
            if config.agent_id == choice.agent_id:
                chosen = config
                break
        if chosen is None:
            raise AgentException.message(
                "智能路由选出的Agent不在Workflow成员列表中",
                {"workflow_id": self.workflow_id, "chosen_agent_id": choice.agent_id},
            )
        logger.info(
            "智能路由已选定成员",
            extra={
                "workflow_id": self.workflow_id,
                "session_id": self.session_id,
                "turn_id": str(self.turn_id),
                "agent_id": chosen.agent_id,
            },
        )
        return chosen


# 模式 → 编排器;新增模式时在此登记,未登记的模式由运行时抛中文异常而非静默回落。
ORCHESTRATOR_CLASSES: dict[WorkflowMode, type[BaseOrchestrator]] = {
    WorkflowMode.SEQUENTIAL: SequentialOrchestrator,
    WorkflowMode.PARALLEL: ParallelOrchestrator,
    WorkflowMode.LLM_ROUTING: LlmRoutingOrchestrator,
}


@dataclass(frozen=True)
class WorkflowRun:
    """Workflow 一次执行的身份：会话、轮次、租约持有者、可信的用户与工作区，以及会话锁定的 Workflow。"""

    session_id: int
    turn_id: UUID
    owner: str
    user_id: int
    workspace_id: int
    workflow_id: int

    def checkpoint(self) -> RunFence:
        """检查点：只改轮次行的普通列；成员子运行的写也沿用它。"""
        return RunFence("turn", self.turn_id, self.owner, allow=_RUNNING_STATUSES)

    def terminal(self) -> RunFence:
        """终态：改轮次状态与完成消息，取 FOR UPDATE。"""
        return RunFence(
            "turn", self.turn_id, self.owner, lock="terminal", allow=_RUNNING_STATUSES
        )


class WorkflowRuntime:
    """Workflow 会话运行时:一次发消息 = 一次完整编排,产出与 AgentRuntime 同形的事件流。"""

    def __init__(
        self,
        user_id: int | None = None,
        workspace_id: int | None = None,
        llm: ModelClient | None = None,
        *,
        models: ModelResolver,
        runners: SubAgentRunnerFactory,
        tool_resolver: TurnToolResolver,
        unit_of_work: UnitOfWorkFactory,
        requests: RequestUnitOfWork,
        hints: SchedulerHints,
        leases: RunLeases,
    ):
        """初始化运行时依赖,具体实现全部由组装根(harness/bootstrap.py)注入;运行时不持有数据库会话。

        llm 仅供需要汇总/路由的编排器使用,顺序模式不创建客户端;未注入时按会话经 models(读脚本取工作区模型配置)解析。
        runners 为成员构造子代理运行器,tool_resolver 在执行体开头解析一次作用域工具,全部成员共用;
        unit_of_work 按事件出口构造属于本执行的工作单元网关,执行体的读写都经它;
        requests 是请求路径上的读写入口(准入),唤醒提示提交后交给调度器;hints 是本进程调度器的提示口(执行包装层
        在收尾建出后继回合时用);leases 是回合的租约存储。
        """
        self.user_id = user_id
        self.workspace_id = workspace_id
        self.llm = llm
        # 按会话解析出的调用参数;注入替身时为 None,由编排器取替身自带的模型名。
        self.model_settings: ModelSettings | None = None
        self.models = models
        self._runners = runners
        self.tool_resolver = tool_resolver
        self.unit_of_work = unit_of_work
        self.requests = requests
        self.hints = hints
        self.leases = leases
        # 执行之外没有订阅方,事件直接丢弃;执行内由 bind_execution 替换。
        self.bus: RunBus = NullStreamBus()
        self.lease_owner: str | None = None
        self.uow: UnitOfWork | None = None

    def bind_execution(self, bus: RunStreamBus, lease_owner: str) -> None:
        """把运行时绑定到一次后台执行的事件流与租约：工作单元网关属于这次执行。"""
        self.bus = bus
        self.lease_owner = lease_owner
        self.uow = self.unit_of_work(bus)

    async def start(
        self,
        session_id: int | None,
        user_content: str,
        *,
        workflow_id: int,
        model_options: dict[str, Any] | None = None,
        client_input_id: str | None = None,
    ) -> ExecutionHandle:
        """请求阶段准入:读脚本校验目标与模型选项 → 事务之外校验模型配置 → 写脚本取/建会话、用户发言入队(运行中的
        回合结束后由后继回合认领,或建 queued 回合),网关提交后把唤醒提示交给调度器,由它认领并启动后台编排。

        每一步一个工作单元,请求不持有会话;Workflow 会话的 UserPromptSubmit 不执行(与之前一致)。
        带客户端发言ID时先读一次,已经入队就按已入队的那条返回(§8.5);并发的重复提交入队撞唯一索引,新会话随
        SAVEPOINT 撤回,同样按先入队的那条返回。
        """
        if self.user_id is None or self.workspace_id is None:
            raise AgentException.message("缺少可信用户或工作区上下文")
        target = MessageTarget(
            session_id=session_id,
            user_id=self.user_id,
            workspace_id=self.workspace_id,
            workflow_id=workflow_id,
            model_options=model_options or None,
            client_input_id=client_input_id,
        )
        if client_input_id is not None:
            replay = await self.requests.read(replay_client_input, target, user_content)
            if replay is not None:
                return admitted_handle(replay)
        preview = await self.requests.read(preview_message, target)
        if self.llm is None:
            # 准入只验证配置，不将工作区客户端当作测试注入冻结给后台任务。
            await self.models.for_session(preview.options, "workflow")
        admitted = await self.requests.write(None, admit_message, target, user_content, None)
        return admitted_handle(admitted)

    async def launch_turn(self, claim: TurnClaim) -> ExecutionHandle:
        """调度器认领了 Workflow 回合(租约已提交):本运行时绑定这次执行、启动后台编排(按认领现建,不持有会话)。

        待认领的新回合从头编排;租约过期的回合续跑(先发 run_resumed,按冻结的计划与已落库的结果继续)。
        Workflow 不挂起,认领到人工交互已决定的回合属数据错误。
        """
        if claim.workflow_id is None:
            raise AgentException.message("回合不属于 Workflow 会话", {"turn_id": str(claim.turn_id)})
        if claim.interaction:
            raise AgentException.message(
                "Workflow 回合不会挂起等待人工交互", {"turn_id": str(claim.turn_id)}
            )

        async def body(bus: RunStreamBus) -> None:
            self.bind_execution(bus, claim.owner)
            await self._produce(claim)

        return await launch_turn_execution(
            turn_id=claim.turn_id,
            session_id=claim.session_id,
            owner=claim.owner,
            start_offset=claim.start_offset,
            body=body,
            leases=self.leases,
            hints=self.hints,
        )

    def _require_uow(self) -> UnitOfWork:
        if self.uow is None:
            raise AgentException.message("运行时没有绑定执行，不能运行Workflow回合")
        return self.uow

    def _workflow_run(self, claim: TurnClaim) -> WorkflowRun:
        if self.lease_owner is None:
            raise AgentException.message("运行时没有绑定执行，不能运行Workflow回合")
        if self.user_id is None or self.workspace_id is None:
            raise AgentException.message("缺少可信用户或工作区上下文")
        assert claim.workflow_id is not None
        return WorkflowRun(
            session_id=claim.session_id,
            turn_id=claim.turn_id,
            owner=self.lease_owner,
            user_id=self.user_id,
            workspace_id=self.workspace_id,
            workflow_id=claim.workflow_id,
        )

    async def _produce(self, claim: TurnClaim) -> None:
        """后台执行体:读现场 → 冻结计划 → 编排 → 最终回复与完成一次写;所有事件 emit 到 bus,收尾由执行包装层负责。"""
        run = self._workflow_run(claim)
        uow = self._require_uow()
        try:
            start = await uow.read(load_workflow_turn, run.session_id, run.turn_id)
            session = start.session
            # 会话级控制事件:前端据此拿 session 元信息建立 UI。
            await self.bus.emit(
                RuntimeEvent.session_ready(session.id, session.title, session.status)
            )
            if not claim.fresh:
                await self._announce_resume(run, claim, start)
            # 每回合解析一次作用域工具，全部成员共用；成员各按自己的 server 绑定选可见集。
            resolved = await self._resolve_scope()
            await self._configure_model(session)
            plan = start.plan
            if plan is None:
                plan = await uow.write(
                    run.checkpoint(),
                    freeze_workflow_plan,
                    run.session_id,
                    run.turn_id,
                    run.workflow_id,
                    run.workspace_id,
                )
            orchestrator = self._build_orchestrator(run, plan, start, resolved)
            await self.bus.emit(StreamEvent.turn_start(MAIN, session.id))
            # 与主 Agent 回合一致：有来源不可用时紧随 turn_start 通知前端，没有故障不发。
            if resolved.faults:
                await self.bus.emit(
                    RuntimeEvent.tool_sources(
                        session.id, [fault.to_dict() for fault in resolved.faults]
                    )
                )
            result = await orchestrator.run(start.question)
            await self.bus.emit(StreamEvent.turn_end(MAIN, session.id, "end_turn", None))
            # 落库中立块:库中不存任何 provider wire 形状。最终回复与完成同一个终态脚本。
            final = AssistantReply(
                content=AssistantMessage.from_turn(result.text, []).to_content(),
                provider=result.provider,
                model=result.model,
                stream_offset=self.bus.folded_offset,
            )
            await uow.write(
                run.terminal(), complete_workflow_turn, run.session_id, run.turn_id, final
            )
            logger.debug(
                "Workflow回合完成状态已提交",
                extra={"session_id": str(run.session_id), "turn_id": str(run.turn_id)},
            )
        except WorkflowNeedsAttention as exc:
            await self._abandon(run, exc.member)
        except LeaseLostError:
            logger.info(
                "执行租约已失效，Workflow本次执行停止写入",
                extra={"session_id": run.session_id, "turn_id": str(run.turn_id)},
            )
        except asyncio.CancelledError:
            logger.warning(
                "Workflow会话处理被取消",
                extra={
                    "session_id": run.session_id,
                    "turn_id": str(run.turn_id),
                    "workflow_id": run.workflow_id,
                },
            )
            # 已落库的步骤保留;汇总等编排层半截输出由执行包装层收尾时补写,其下还在跑的成员随终态打断。
            raise
        except Exception as exc:
            # 异常详情只进服务端日志;推给客户端的只有业务消息,内部错误一律用统一文案。
            logger.exception(
                "处理Workflow会话消息失败",
                extra={
                    "session_id": run.session_id,
                    "turn_id": str(run.turn_id),
                    "workflow_id": run.workflow_id,
                },
            )
            if not await self._end(run, "failed"):
                return
            if isinstance(exc, (AgentException, DatabaseTimeoutError)):
                message = exc.message
            else:
                message = "Workflow执行失败。"
            await self.bus.emit(
                StreamEvent.error_event(
                    MAIN,
                    run.session_id,
                    ErrorInfo(code="WORKFLOW_RUN_FAILED", message=message, fatal=True),
                )
            )

    async def _announce_resume(
        self, run: WorkflowRun, claim: TurnClaim, start: WorkflowTurnStart
    ) -> None:
        """续跑先发 run_resumed:前端丢弃落库水位之后、本次执行之前流出的内容(P3);并行成员交错写事件流,
        各成员子运行按自己的水位丢弃(sub_run_watermarks,键为 sub_run_id)。"""
        await self.bus.emit(
            RunEvent.run_resumed(
                str(run.turn_id),
                attempt=claim.attempt,
                watermark=start.watermark,
                sub_run_watermarks=start.lanes,
            )
        )
        logger.warning(
            "续跑租约过期的 Workflow 回合",
            extra={
                "session_id": run.session_id,
                "turn_id": str(run.turn_id),
                "attempt": claim.attempt,
                "planned": start.plan is not None,
            },
        )

    async def _configure_model(self, session: SessionView) -> None:
        """按会话解析汇总/路由用的模型(注入替身时不解析);模型解析器经读脚本取配置,编排在事务之外。"""
        if self.llm is not None:
            return
        resolved = await self.models.for_session(session, "workflow")
        self.llm, self.model_settings = resolved.client, resolved.settings

    async def _end(self, run: WorkflowRun, end_reason: str) -> bool:
        """终态脚本:回合失败或转需要人工处理;返回终态是否归本次执行(租约已失效时为 False,不再报告)。"""
        try:
            await self._require_uow().write(
                run.terminal(), end_workflow_turn, run.session_id, run.turn_id, end_reason
            )
        except LeaseLostError:
            logger.info(
                "执行租约已失效，Workflow终态由清除租约的一方负责",
                extra={"session_id": run.session_id, "turn_id": str(run.turn_id)},
            )
            return False
        except Exception:
            logger.exception(
                "持久化Workflow轮次终态失败",
                extra={"session_id": run.session_id, "turn_id": str(run.turn_id)},
            )
        return True

    async def _abandon(self, run: WorkflowRun, member: WorkflowPlanMember) -> None:
        """续跑遇到结果未知的成员:回合转需要人工处理(§6.3、P2),补发 error 事件。"""
        logger.warning(
            "Workflow 回合续跑遇到结果未知的成员，转需要人工处理，成员=%s",
            member.name,
            extra={"session_id": run.session_id, "turn_id": str(run.turn_id)},
        )
        if not await self._end(run, "needs_attention"):
            return
        await self.bus.emit(
            StreamEvent.error_event(
                MAIN,
                run.session_id,
                ErrorInfo(
                    code="TURN_NEEDS_ATTENTION",
                    message=f"Workflow成员「{member.name}」执行中断，结果未知，未自动重试",
                    fatal=True,
                ),
            )
        )

    async def _resolve_scope(self) -> ResolvedScope:
        """按运行时可信的用户与工作区解析本回合的作用域工具；请求路径（start）不调用。"""
        if self.user_id is None or self.workspace_id is None:
            raise AgentException.message("缺少可信用户或工作区上下文")
        scope = ToolScope(workspace_id=self.workspace_id, user_id=self.user_id)
        return await self.tool_resolver.resolve(scope)

    def _build_orchestrator(
        self,
        run: WorkflowRun,
        plan: WorkflowPlan,
        start: WorkflowTurnStart,
        resolved: ResolvedScope,
    ) -> BaseOrchestrator:
        """按冻结计划的模式装配编排器;成员序列与已落库的决策来自计划,各成员的子运行现状来自现场。

        resolved 是执行体开头解析出的作用域工具，交给编排器按成员绑定分发。
        """
        orchestrator_cls = ORCHESTRATOR_CLASSES.get(plan.mode)
        if orchestrator_cls is None:
            raise AgentException.message(
                "Workflow编排模式尚未实现",
                {"workflow_id": run.workflow_id, "mode": plan.mode.value},
            )
        dependencies: dict[str, Any] = {
            "uow": self._require_uow(),
            "fence": run.checkpoint(),
            "bus": self.bus,
            "user_id": run.user_id,
            "workspace_id": run.workspace_id,
            "session_id": run.session_id,
            "turn_id": run.turn_id,
            "workflow_id": run.workflow_id,
            "plan": plan,
            "progress": start.members,
            "runners": self._runners,
            "resolved": resolved,
        }
        # 只有并行汇总和智能路由要调 LLM，顺序编排不接收客户端。
        if issubclass(orchestrator_cls, ParallelOrchestrator | LlmRoutingOrchestrator):
            if self.llm is None:
                raise AgentException.message("Workflow运行时没有解析出模型客户端")
            return orchestrator_cls(
                llm=self.llm, model_settings=self.model_settings, **dependencies
            )
        return orchestrator_cls(**dependencies)
