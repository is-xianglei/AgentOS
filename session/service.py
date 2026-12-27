import builtins
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from copy import deepcopy
from dataclasses import dataclass, replace
from datetime import datetime
from typing import TYPE_CHECKING, Any
from uuid import UUID

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from artifact.service import ArtifactService, ArtifactView
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.config import settings
from core.context_usage import restore_context_window
from core.errors import AgentException
from core.events import BusEvent, RuntimeEvent, subagent_run_key
from core.wake import WakeHint
from database.integrity import violated_constraint
from department.service import DepartmentService
from group.service import GroupService
from harness.domain.collaboration import Collaboration
from harness.domain.execution import ExecutionRouting, ExecutionTarget
from harness.domain.messages import (
    ArtifactReference,
    ToolResult,
    UserMessage,
    dangling_tool_calls,
)
from harness.domain.prompts.runs import (
    CANCELLED_TOOL_OUTPUT,
    INTERRUPTED_TOOL_RESULT,
    UNEXECUTED_TOOL_RESULT,
    UNFINISHED_TURN_NOTICES,
)
from harness.domain.prompts.team import render_lead_inbox
from harness.domain.tool import ToolCaller
from sandbox.schemas import CommandNotice
from sandbox.service import LEAD_RECIPIENT, SandboxService
from session.models import (
    APPLICATION_DEVELOPMENT_KIND,
    APPLICATION_RUNTIME_KIND,
    APPLICATION_TARGET_KIND,
    CLIENT_INPUT_INDEX,
    DEFAULT_SESSION_TITLE,
    TURN_ACTIVE_STATUSES,
    SessionContextRecord,
    SessionInputRecord,
    SessionMessage,
    SessionRecord,
    SessionSnapshot,
    SessionTurnRecord,
)
from session.repository import SessionRepository
from session.schemas import (
    ApplicationPageContext,
    ContextWindowResponse,
    PendingInputResponse,
    SessionMessageResponse,
    SessionResponse,
    SessionSendMessageRequest,
    SessionShareRequest,
    SessionShareResponse,
    TurnSummaryResponse,
    UnknownToolCallResponse,
)
from tools.service import ToolService, UnknownCall, summarize_input
from workspace.service import WorkspaceService

if TYPE_CHECKING:
    from team.service import LeadMail
    from team_definition.service import TeamLaunchRoster

# 每个轮次边界（或建回合时）至多认领的输入条数与正文字数（§8.2）：保护性上限，超出的留给下一个边界。
INPUT_CLAIM_LIMIT = 20
INPUT_CLAIM_MAX_CHARS = 20_000
# 后继回合的确定性 ID 命名空间：终态操作重跑或被接手者再收尾时收敛到同一行（§8.3）。
# 写者槽（每会话至多一个活跃轮次）的部分唯一索引名，入队撞它时回到握手第 2 步。
_WRITER_SLOT_INDEX = "uq_session_turns_active_session"
# 入队握手至多重试几次：每次落空都说明别人刚建了回合，下一次一定锁得到它。
ENQUEUE_ATTEMPTS = 3
# 最近一轮以这些原因结束时会话显示为失败（可继续发言）；完成、用户停止、交互取消回到空闲（§6.1）。
_FAILED_END_REASONS = frozenset({"failed", "needs_attention"})
# 阶段记录上线前结束的轮次没有终态原因，按轮次状态判断。
_FAILED_TURN_STATUSES = frozenset({"failed", "needs_attention"})


def derive_session_status(lifecycle: str, turn_status: str | None, end_reason: str | None) -> str:
    """接口的会话状态（§6.1、P4，取值与改派生之前一致）：会话表只存生命周期，运行态由最近一轮派生。

    已归档 → archived；没有轮次 → idle；最近一轮待认领或执行中 → running，等待人工交互 → awaiting_interaction；
    以失败、反复崩溃或需要人工处理结束 → failed；其余结束（完成、用户停止、交互取消）→ idle。
    """
    if lifecycle == "archived":
        return "archived"
    if turn_status in {"queued", "running"}:
        return "running"
    if turn_status == "awaiting_interaction":
        return "awaiting_interaction"
    if end_reason in _FAILED_END_REASONS:
        return "failed"
    if end_reason is None and turn_status in _FAILED_TURN_STATUSES:
        return "failed"
    return "idle"


@dataclass(frozen=True)
class TurnExecutionState:
    """轮次的业务状态与进程内执行状态。"""

    turn_id: UUID
    session_id: UUID
    status: str
    executing: bool
    last_event_offset: int = 0
    context_window: ContextWindowResponse | None = None
    context_compacted: bool = False

    @property
    def live(self) -> bool:
        """执行中或等待本进程启动；跟随方据此继续等，不合成 run_end。"""
        return self.executing or self.status in {"queued", "running"}


@dataclass(frozen=True)
class TurnTermination:
    """轮次收尾结果；session_status 是收尾之后派生的会话运行态（取消接口原样返回）。
    successor_turn_id 是同一事务建出的后继回合(有未消费输入时,
    §8.3;取消接口原样返回),requeued 表示本轮次已回到待启动状态；两者派生出提交
    之后交给运行时的启动提示(wake),提示与对外返回的后继回合出自同一个值。closing 是执行之外收尾时要在 run_end
    之前按序补写的事件(等人的回合被中断时的会话快照与 turn_end)。"""

    turn_id: UUID
    session_id: UUID
    status: str
    session_status: str
    successor_turn_id: UUID | None = None
    closing: tuple[BusEvent, ...] = ()
    requeued: bool = False

    @property
    def wake(self) -> tuple[WakeHint, ...]:
        hints = [WakeHint("turn", self.turn_id)] if self.requeued else []
        hints.extend(successor_wake(self.successor_turn_id))
        return tuple(hints)


def successor_wake(successor: UUID | None) -> tuple[WakeHint, ...]:
    """终态操作建出后继回合时交给运行时的启动提示；没有后继时为空。"""
    return () if successor is None else (WakeHint("turn", successor),)


@dataclass(frozen=True)
class SessionView:
    """执行体与准入读到的会话（值对象）：回合配置与模型解析只认这些字段（满足 SessionModelOptions）。"""

    id: UUID
    title: str
    status: str
    user_id: UUID
    workspace_id: UUID
    agent_id: UUID | None
    team_definition_id: UUID | None
    workflow_id: UUID | None
    model_name: str | None
    model_provider_id: UUID | None
    thinking_effort: str
    extra: dict[str, Any] | None
    system_prompt: str | None
    temporary: bool = False

    def with_execution(self, target: ExecutionTarget | None, *, temporary: bool) -> SessionView:
        """切换本轮执行身份，沿用会话的业务上下文和显式选择的模型。"""
        provider_id = self.model_provider_id
        # Workflow 的自动选型只适用于编排，不能替代临时 Agent 或业务主线的模型。
        if self.workflow_id is not None and not (self.extra or {}).get("model_provider_override"):
            provider_id = None
        return replace(
            self,
            agent_id=target.id if target and target.type == "agent" else None,
            workflow_id=target.id if target and target.type == "workflow" else None,
            team_definition_id=target.id if target and target.type == "team" else None,
            model_provider_id=provider_id,
            temporary=temporary,
        )


@dataclass(frozen=True)
class SessionContextView:
    """会话上下文的不可变视图，供上下文领域服务协作。"""

    id: UUID
    session_id: UUID
    kind: str
    target_kind: str
    target_id: UUID
    state: dict[str, Any]
    state_version: int
    status: str

    @classmethod
    def of(cls, context: SessionContextRecord) -> SessionContextView:
        if context.target_id is None:
            raise AgentException.message("会话上下文缺少关联目标", status_code=409)
        return cls(
            id=context.id,
            session_id=context.session_id,
            kind=context.kind,
            target_kind=context.target_kind,
            target_id=context.target_id,
            state=dict(context.state or {}),
            state_version=context.state_version,
            status=context.status,
        )


@dataclass(frozen=True)
class ApplicationInputView:
    """本轮已认领的单条用户输入，使用客户端发言 ID 定位页面命令。"""

    input_id: UUID
    source_input_id: str
    content: str
    page: ApplicationPageContext | None
    # 仅正式会话固定发布版，缺少页面时仍可按本轮绑定核对本体清单。
    production_version_id: UUID | None = None


@dataclass(frozen=True)
class ModelOptionsView:
    """会话冻结的模型选项（值对象）：子代理与队友据此解析自己的模型，满足 SessionModelOptions。"""

    workspace_id: UUID
    user_id: UUID
    thinking_effort: str
    model_provider_id: UUID | None
    extra: dict[str, Any]

    @classmethod
    def of(cls, session: SessionRecord) -> ModelOptionsView:
        user_id, workspace_id = require_session_owner(session)
        return cls(
            workspace_id=workspace_id,
            user_id=user_id,
            thinking_effort=session.thinking_effort,
            model_provider_id=session.model_provider_id,
            extra=dict(session.extra or {}),
        )


@dataclass(frozen=True)
class ModelOptionValues:
    """一次模型选项校验通过后要写入会话的值；provider_override 为 None 表示请求没提交 model_provider_id，extra 不变。"""

    model_provider_id: UUID | None
    thinking_effort: str
    provider_override: bool | None


@dataclass(frozen=True)
class MessagePreview:
    """发言提交前的读：已有会话应用本次模型选项之后的视图（新会话为 None），与本次发言生效的模型选项。"""

    session: SessionView | None
    options: ModelOptionsView


@dataclass(frozen=True)
class TurnView:
    """执行体读到的轮次（值对象）。"""

    id: UUID
    session_id: UUID
    user_id: UUID
    workspace_id: UUID
    status: str
    origin: str
    started_message_id: UUID
    collaboration: Collaboration | None = None


@dataclass(frozen=True)
class TurnMessage:
    """本回合已落库的一条消息。"""

    id: UUID
    role: str
    content: Any


@dataclass(frozen=True)
class TurnStart:
    """lead 执行体开始或恢复交互时读到的会话、轮次阶段和消息。"""

    session: SessionView
    turn: TurnView
    phase: str | None
    messages: tuple[TurnMessage, ...]

    def rows(self) -> list[dict[str, Any]]:
        return [{"role": message.role, "content": message.content} for message in self.messages]


@dataclass(frozen=True)
class TurnContext:
    """本轮上下文包含已压缩及新增历史、本轮消息、新增历史的末条消息 ID 和最新快照基线。"""

    history: list[dict[str, Any]]
    current: list[dict[str, Any]]
    through_message_id: UUID | None
    snapshot_id: UUID | None


@dataclass(frozen=True)
class SessionCompactionSource:
    """手动压缩时读到的历史与快照基线，水位为空表示已有快照覆盖全部历史。"""

    history: list[dict[str, Any]]
    snapshot_id: UUID | None
    through_message_id: UUID | None


@dataclass(frozen=True)
class ManualCompaction:
    """手动压缩提交后，预览只能写回同一会话、轮次和历史快照。"""

    session: SessionView
    turn_id: UUID | None
    snapshot_id: UUID


@dataclass(frozen=True)
class TurnLaunch:
    """已提交并由当前进程启动的回合。"""

    turn_id: UUID
    session_id: UUID
    user_id: UUID
    workspace_id: UUID
    fresh: bool
    interaction: bool
    origin: str = "user"
    workflow_id: UUID | None = None
    context_id: UUID | None = None
    delegated_team: TeamLaunchRoster | None = None


@dataclass(frozen=True)
class AssistantReply:
    """一条要落库的最终助手回复：中立块数组与成本归因（模型产出时才有）。"""

    content: Any
    provider: str | None
    model: str | None


@dataclass(frozen=True)
class Admission:
    """一次发消息的准入结果：会话（同一事务内交给运行时校验配置）与负责这条发言的回合。

    input_id 为空表示发言成了新建回合的起始消息；非空表示注入了已有的活跃回合（排队中，P1、P3）。
    wake 是新建回合的唤醒提示，调用方提交之后交给调度器。
    """

    session: SessionRecord
    turn_id: UUID
    input_id: UUID | None
    wake: tuple[WakeHint, ...]


@dataclass(frozen=True)
class ClaimedInputs:
    """一次认领到的输入：用户发言、发给 lead 的队友消息、后台命令的完成通知，与渲染好的 user 消息正文。"""

    inputs: tuple[SessionInputRecord, ...]
    mails: tuple[LeadMail, ...]
    text: str
    artifacts: tuple[ArtifactReference, ...] = ()
    notices: tuple[CommandNotice, ...] = ()

    @property
    def origin(self) -> str:
        """认领到的输入里有用户发言 → user，否则 team（§8.4）：只有队友消息或完成通知的回合计入自动回合上限。"""
        return "user" if self.inputs else "team"


@dataclass(frozen=True)
class RoundInputs:
    """轮次边界认领入史的输入：条数，入史的 user 消息（没有认领时为 None）与其中用户发言的输入 ID（按到达先后），
    client_input_ids 与 input_ids 平行（客户端没有提供时为 None）。"""

    user_inputs: int
    team_mails: int
    message_id: UUID | None = None
    input_ids: tuple[UUID, ...] = ()
    client_input_ids: tuple[str | None, ...] = ()


@dataclass(frozen=True)
class TurnSummary:
    """会话里的一个回合（含历史回合）：状态原样暴露（P4），带耗时和未知调用。"""

    turn_id: UUID
    status: str
    started_message_id: UUID
    created_at: datetime
    duration_ms: int | None
    unknown_calls: tuple[UnknownCall, ...]
    execution_target: ExecutionTarget | None = None
    collaboration: Collaboration | None = None


@dataclass(frozen=True)
class PendingInput:
    """排队中、还没被认领的用户发言；turn_id 是负责它的回合（会话的活跃回合，它或它的后继必然认领，I6）。"""

    input_id: UUID
    client_input_id: str | None
    session_id: UUID
    turn_id: UUID | None
    content: str
    artifact_ids: tuple[UUID, ...]
    created_at: datetime


@dataclass(frozen=True)
class ClientInputReplay:
    """同一客户端发言ID的重复提交：不建第二条输入，按已入队的那条返回（§8.5）。turn_id 是负责它的回合（已认领的
    是认领它的回合，还没认领的是会话的活跃回合）；started 表示它是该回合的起始消息（按订阅语义跟随这个回合），
    否则与注入时同形（先告知排队、再按这条输入跟随）。"""

    input_id: UUID
    client_input_id: str
    session_id: UUID
    turn_id: UUID
    started: bool


def _writer_slot_taken(exc: IntegrityError) -> bool:
    diag = getattr(exc.orig, "diag", None)
    return getattr(diag, "constraint_name", None) == _WRITER_SLOT_INDEX


def _accepts_team_mail(session: SessionRecord) -> bool:
    """Workflow 会话没有团队，不收队友消息（§8.3 第 3 步）。"""
    return session.workflow_id is None


def _render_inputs(items: Sequence[SessionInputRecord | LeadMail | CommandNotice]) -> str:
    """按到达先后渲染：用户发言原文，完成通知是自带标签的一段，相邻的队友消息合成一个 <team-inbox> 块，段间空一行。"""
    segments: list[str] = []
    mails: list[str] = []
    for item in items:
        if isinstance(item, (SessionInputRecord, CommandNotice)):
            if mails:
                segments.append(render_lead_inbox(mails))
                mails = []
            segments.append(item.content)
        else:
            mails.append(item.text)
    if mails:
        segments.append(render_lead_inbox(mails))
    return "\n\n".join(segments)


def require_session_owner(session: SessionRecord) -> tuple[UUID, UUID]:
    """后台回合只能使用会话自身的用户和工作区归属。"""
    if session.user_id is None or session.workspace_id is None:
        raise AgentException.message("会话缺少用户或工作区归属", status_code=409)
    return session.user_id, session.workspace_id


def session_view(session: SessionRecord, status: str) -> SessionView:
    """status 是派生的运行态（SessionService.status_of），会话表上没有这一列。"""
    user_id, workspace_id = require_session_owner(session)
    return SessionView(
        id=session.id,
        title=session.title,
        status=status,
        user_id=user_id,
        workspace_id=workspace_id,
        agent_id=session.agent_id,
        team_definition_id=session.team_definition_id,
        workflow_id=session.workflow_id,
        model_name=session.model_name,
        model_provider_id=session.model_provider_id,
        thinking_effort=session.thinking_effort,
        extra=dict(session.extra or {}),
        system_prompt=session.system_prompt,
    )


def turn_view(turn: SessionTurnRecord) -> TurnView:
    return TurnView(
        id=turn.id,
        session_id=turn.session_id,
        user_id=turn.user_id,
        workspace_id=turn.workspace_id,
        status=turn.status,
        origin=turn.origin,
        started_message_id=turn.started_message_id,
        collaboration=(
            Collaboration.model_validate(turn.collaboration) if turn.collaboration else None
        ),
    )


class SessionService:
    def __init__(self, db: AsyncSession):
        """初始化会话服务依赖。"""
        self.db = db
        self.repo = SessionRepository(db)

    async def create(
        self,
        title: str | None = None,
        model_name: str | None = None,
        system_prompt: str | None = None,
        metadata: dict[str, Any] | None = None,
        user_id: UUID | None = None,
        workspace_id: UUID | None = None,
        agent_id: UUID | None = None,
    ) -> SessionRecord:
        """创建会话，由调用方提交当前异步会话。"""
        return await self.repo.create(
            title=title or DEFAULT_SESSION_TITLE,
            model_name=model_name,
            system_prompt=system_prompt,
            metadata=metadata or {},
            user_id=user_id,
            workspace_id=workspace_id,
            agent_id=agent_id,
        )

    async def create_from_first_message(
        self,
        content: str,
        user_id: UUID | None = None,
        workspace_id: UUID | None = None,
        agent_id: UUID | None = None,
        workflow_id: UUID | None = None,
        team_definition_id: UUID | None = None,
    ) -> SessionRecord:
        """根据首条用户消息创建会话。"""
        title = self._summarize_title(content)
        return await self.repo.create(
            title=title,
            model_name=None,
            system_prompt=None,
            metadata={},
            user_id=user_id,
            workspace_id=workspace_id,
            agent_id=agent_id,
            workflow_id=workflow_id,
            team_definition_id=team_definition_id,
        )

    async def list(self) -> builtins.list[SessionRecord]:
        """查询全部会话列表。"""
        return await self.repo.list()

    async def list_by_user(self, user_id: UUID) -> builtins.list[SessionRecord]:
        """查询指定用户的会话列表。"""
        return await self.repo.list_by_user(user_id)

    async def list_by_user_and_workspace(
        self,
        user_id: UUID,
        workspace_id: UUID,
    ) -> builtins.list[SessionRecord]:
        """查询当前工作区内的用户会话。"""
        return await self.repo.list_by_user_and_workspace(user_id, workspace_id)

    async def status_of(self, session: SessionRecord) -> str:
        """会话的运行态：由生命周期与最近一轮派生（§6.1），同一事务里刚写的轮次也看得到。"""
        latest = await self.repo.latest_turn_state(session.id)
        turn_status, end_reason = latest if latest is not None else (None, None)
        return derive_session_status(session.lifecycle, turn_status, end_reason)

    async def view(self, session: SessionRecord) -> SessionView:
        """执行体与准入读到的会话值对象，带派生的运行态。"""
        return session_view(session, await self.status_of(session))

    async def turn_session_view(
        self, session: SessionRecord, turn: SessionTurnRecord
    ) -> SessionView:
        """执行和恢复都按快照重新校验权限，避免使用后来修改的会话默认值。"""
        target = await self._require_turn_execution(session, turn)
        view = await self.view(session)
        temporary = bool((turn.execution_target or {}).get("temporary"))
        return view.with_execution(target, temporary=temporary)

    async def _require_turn_execution(
        self, session: SessionRecord, turn: SessionTurnRecord
    ) -> ExecutionTarget | None:
        """所有执行对象都需要有效的工作区成员身份和会话写权限，包括系统默认 Agent。"""
        user_id, workspace_id = require_session_owner(session)
        await AuthorizationService(self.db).require(workspace_id, user_id, Permission.SESSION_WRITE)
        target = ExecutionTarget.from_dict(turn.execution_target)
        if target is not None:
            data = turn.execution_target or {}
            # 用户发起的 Team 任务一律使用本轮名单。自动收件仍由会话的负责人处理。
            delegated = target.type == "team" and turn.origin == "user"
            await self._require_target(
                target,
                workspace_id,
                user_id,
                session,
                delegated_team=data if delegated else None,
            )
        return target

    async def response(
        self, session: SessionRecord, user_id: UUID, workspace_id: UUID
    ) -> SessionResponse:
        response = SessionResponse.of(session, await self.status_of(session))
        await self.populate_application_versions([response], user_id, workspace_id)
        return response

    async def populate_application_versions(
        self, responses: builtins.list[SessionResponse], user_id: UUID, workspace_id: UUID
    ) -> None:
        """版本号在发布时才确定，展示时批量补全，避免会话存储过期的版本号。"""
        from application.service import ApplicationService

        targets: dict[UUID, list[SessionResponse]] = {}
        for response in responses:
            value = response.metadata.get("application_version_id")
            if not isinstance(value, str):
                continue
            try:
                version_id = UUID(value)
            except ValueError:
                continue
            targets.setdefault(version_id, []).append(response)
        if not targets:
            return
        numbers = await ApplicationService(self.db).session_version_numbers(
            workspace_id, user_id, set(targets)
        )
        for version_id, number in numbers.items():
            for response in targets[version_id]:
                response.metadata["application_version_number"] = number

    async def list_accessible(
        self,
        user_id: UUID,
        workspace_id: UUID,
    ) -> builtins.list[tuple[SessionRecord, str]]:
        """查询当前工作区可读的普通会话，连同派生的运行态。"""
        department_scope_ids, group_ids = await self._sharing_scope(user_id, workspace_id)
        rows = await self.repo.list_accessible(
            user_id,
            workspace_id,
            department_scope_ids=department_scope_ids,
            group_ids=group_ids,
        )
        return [
            (session, derive_session_status(session.lifecycle, turn_status, end_reason))
            for session, turn_status, end_reason in rows
        ]

    async def list_application_sessions(
        self,
        user_id: UUID,
        workspace_id: UUID,
        *,
        target_ids: Collection[UUID],
        context_kind: str | None = None,
        development_target_ids: Collection[UUID] | None = None,
    ) -> builtins.list[SessionResponse]:
        """在调用方已授权的应用版本内，按会话读权限查询应用会话。"""
        if not target_ids:
            return []
        department_scope_ids, group_ids = await self._sharing_scope(user_id, workspace_id)
        rows = await self.repo.list_application_sessions(
            user_id,
            workspace_id,
            application_version_ids=target_ids,
            context_kind=context_kind,
            development_target_ids=development_target_ids,
            department_scope_ids=department_scope_ids,
            group_ids=group_ids,
        )
        responses: list[SessionResponse] = []
        for session, turn_status, end_reason, version_id, kind in rows:
            status = derive_session_status(session.lifecycle, turn_status, end_reason)
            response = SessionResponse.of(session, status)
            response.metadata["application_version_id"] = str(version_id)
            response.metadata.pop("application_version_number", None)
            mode = "production" if kind == APPLICATION_RUNTIME_KIND else "development"
            response.metadata["mode"] = mode
            responses.append(response)
        await self.populate_application_versions(responses, user_id, workspace_id)
        return responses

    async def _sharing_scope(
        self,
        user_id: UUID,
        workspace_id: UUID,
    ) -> tuple[builtins.list[UUID], builtins.list[UUID]]:
        """解析会话共享使用的部门和群组范围，并校验当前工作区成员资格。"""
        membership = await WorkspaceService(self.db).require_active_membership(
            workspace_id,
            user_id,
        )

        department_scope_ids = await DepartmentService(self.db).get_department_scope_ids(
            workspace_id,
            membership.department_id,
        )
        groups = await GroupService(self.db).list_groups_for_active_member(
            workspace_id,
            user_id,
        )
        return department_scope_ids, [group.id for group in groups]

    async def check_access(
        self,
        session: SessionRecord,
        user_id: UUID,
        workspace_id: UUID,
    ) -> bool:
        """检查用户是否有权读取某个会话。

        访问规则：
        1. 会话的创建者
        2. 会话在 shared_with 列表中的用户
        3. 会话可见性为 workspace 且用户是该工作区成员
        4. 会话可见性为 public
        5. 用户直属部门或任一有效祖先在部门共享范围内
        6. 用户是任一有效共享群组的正式成员
        无可信用户或工作区归属的历史会话默认拒绝，避免跨租户自动认领。
        """
        if session.workspace_id != workspace_id or session.user_id is None:
            return False

        try:
            membership = await WorkspaceService(self.db).require_active_membership(
                workspace_id,
                user_id,
            )
        except AgentException:
            return False

        if session.user_id == user_id:
            return True
        if str(user_id) in session.shared_with:
            return True
        if session.visibility == "public":
            return True
        if session.visibility == "workspace":
            return True

        # 部门与群组判断需要额外查询，放在最后，且共享列表为空时直接跳过。
        if session.shared_with_departments:
            in_shared_department = await DepartmentService(self.db).is_department_in_shared_departments(
                workspace_id,
                membership.department_id,
                [UUID(item) for item in session.shared_with_departments],
            )
            if in_shared_department:
                return True

        if not session.shared_with_groups:
            return False
        return await GroupService(self.db).is_user_in_groups(
            workspace_id,
            user_id,
            [UUID(item) for item in session.shared_with_groups],
        )

    async def check_write_access(
        self,
        session: SessionRecord,
        user_id: UUID,
        workspace_id: UUID,
    ) -> bool:
        """共享仅授予读取权；写入、删除和恢复运行只允许会话创建者。"""
        if session.workspace_id != workspace_id or session.user_id != user_id:
            return False
        return await WorkspaceService(self.db).is_active_member(workspace_id, user_id)

    async def require_read_access(
        self,
        session_id: UUID,
        user_id: UUID,
        workspace_id: UUID,
    ) -> SessionRecord:
        """返回当前用户可读的会话，否则拒绝访问。"""
        session = await self.get_required(session_id)
        if not await self.check_access(session, user_id, workspace_id):
            raise AgentException.message("无权限访问该会话", status_code=403)
        return session

    async def require_write_access(
        self,
        session_id: UUID,
        user_id: UUID,
        workspace_id: UUID,
    ) -> SessionRecord:
        """返回当前用户拥有的会话，共享读取者不能修改。"""
        session = await self.get_required(session_id)
        if not await self.check_write_access(session, user_id, workspace_id):
            raise AgentException.message("只有会话创建者可以执行该操作", status_code=403)
        return session

    async def require_active_context(
        self, session_id: UUID, user_id: UUID, workspace_id: UUID
    ) -> SessionContextView:
        """会话所有者可在当前工作区使用活跃的领域上下文。"""
        from session.contexts import active_context

        session = await self.require_write_access(session_id, user_id, workspace_id)
        if session.lifecycle == "archived":
            raise AgentException.message("会话已归档", status_code=409, error_code="session_archived")
        context = await active_context(self.db, session_id)
        if context is None:
            raise AgentException.message("会话未绑定活跃上下文", status_code=409)
        return SessionContextView.of(context)

    async def application_id_for_turn(self, turn: SessionTurnRecord) -> UUID | None:
        """仅认轮次冻结的绑定，延迟提取时允许原绑定已挂起，不跟随会话切换。"""
        from application.service import ApplicationService

        if turn.context_id is None:
            return None
        context = await self.repo.get_context_by_id(turn.session_id, turn.context_id, lock=False)
        if (
            context is None
            or context.kind not in {APPLICATION_DEVELOPMENT_KIND, APPLICATION_RUNTIME_KIND}
            or context.target_kind != APPLICATION_TARGET_KIND
            or context.target_id is None
        ):
            return None
        return await ApplicationService(self.db).application_id_for_session_version(
            turn.workspace_id,
            turn.user_id,
            context.target_id,
            development=context.kind == APPLICATION_DEVELOPMENT_KIND,
        )

    async def application_inputs(
        self, session_id: UUID, turn_id: UUID, user_id: UUID, workspace_id: UUID
    ) -> builtins.list[ApplicationInputView]:
        """限定本轮草稿或正式版本，防止工具从其他页面、其他轮次取到发言。"""
        context = await self.require_active_context(session_id, user_id, workspace_id)
        turn = await self.get_turn_required(turn_id)
        if (
            context.kind not in {APPLICATION_RUNTIME_KIND, APPLICATION_DEVELOPMENT_KIND}
            or context.target_kind != APPLICATION_TARGET_KIND
            or turn.context_id != context.id
            or turn.session_id != session_id
            or turn.user_id != user_id
            or turn.workspace_id != workspace_id
            or turn.status not in TURN_ACTIVE_STATUSES
        ):
            raise AgentException.message("当前轮次的应用上下文已失效", status_code=409)
        inputs = await self.repo.claimed_turn_inputs(session_id, turn_id, user_id)
        production_version_id = None
        if context.kind == APPLICATION_RUNTIME_KIND:
            production_version_id = context.target_id
        result = []
        for item in inputs:
            page = None
            if item.application_context is not None:
                page = ApplicationPageContext.model_validate(item.application_context)
            result.append(
                ApplicationInputView(
                    input_id=item.id,
                    source_input_id=item.client_input_id or str(item.id),
                    content=item.content,
                    page=page,
                    production_version_id=production_version_id,
                )
            )
        return result

    async def _lock_context_switch(
        self, session_id: UUID, user_id: UUID, workspace_id: UUID
    ) -> SessionRecord:
        """切换上下文只锁会话，不反向等待持有轮次锁的终态事务。"""
        session = await self.repo.get_for_update(session_id)
        if session is None:
            raise AgentException.message("会话不存在", status_code=404)
        if not await self.check_write_access(session, user_id, workspace_id):
            raise AgentException.message("只有会话创建者可以执行该操作", status_code=403)
        if session.lifecycle == "archived":
            raise AgentException.message("会话已归档", status_code=409, error_code="session_archived")
        if (
            await self.repo.active_turn_id(session_id) is not None
            or await self.repo.has_pending_input(session_id)
        ):
            raise AgentException.message(
                "请等待当前轮次和排队发言处理完成后再切换上下文",
                status_code=409,
                error_code="session_busy",
            )
        return session

    async def _suspend_other_contexts(
        self, session_id: UUID, context: SessionContextRecord | None
    ) -> None:
        """先释放每个会话唯一的活跃位置，再激活指定上下文。"""
        active_contexts = await self.repo.list_active_contexts_for_update(session_id)
        for active in active_contexts:
            if context is not None and active.id == context.id:
                continue
            active.status = "suspended"
        await self.db.flush()

    async def activate_context(
        self,
        session_id: UUID,
        user_id: UUID,
        workspace_id: UUID,
        context_id: UUID,
        *,
        validate_target: Callable[[SessionContextRecord], Awaitable[None]],
    ) -> bool:
        """由领域在锁内复核目标，再恢复已有上下文，保留其工作态、版本和修订号。"""
        await self._lock_context_switch(session_id, user_id, workspace_id)
        context = await self.repo.get_context_by_id(session_id, context_id, lock=True)
        if context is None:
            return False
        await validate_target(context)
        await self._suspend_other_contexts(session_id, context)
        context.status = "active"
        await self.db.flush()
        return True

    async def bind_context(
        self,
        session_id: UUID,
        user_id: UUID,
        workspace_id: UUID,
        *,
        kind: str,
        target_kind: str,
        target_id: UUID,
        state: dict[str, Any],
        state_version: int = 1,
        metadata: dict[str, Any] | None = None,
    ) -> SessionContextView:
        """复用或创建目标上下文，并在同一事务内挂起旧上下文、激活目标。"""
        session = await self._lock_context_switch(session_id, user_id, workspace_id)
        context = await self.repo.get_context_for_update(
            session_id, kind, target_kind, target_id
        )
        await self._suspend_other_contexts(session_id, context)
        if context is None:
            context = SessionContextRecord(
                session_id=session_id,
                kind=kind,
                target_kind=target_kind,
                target_id=target_id,
                state=state,
                state_version=state_version,
                status="active",
                created_by=user_id,
            )
            self.db.add(context)
        else:
            context.state = state
            context.state_version = state_version
            context.status = "active"
        if metadata:
            session.extra = {**session.extra, **metadata}
        await self.db.flush()
        if metadata:
            await self.db.refresh(session, attribute_names=["updated_at"])
        return SessionContextView.of(context)

    async def require_turn_context_id(
        self,
        session_id: UUID,
        turn_id: UUID,
        user_id: UUID,
        workspace_id: UUID,
        *,
        lock: bool = False,
    ) -> UUID:
        """校验轮次归属并返回冻结的上下文 ID，领域工具另行检查业务权限。"""
        if lock:
            turn = await self.repo.get_turn_for_update(turn_id, key_share=True)
        else:
            turn = await self.repo.get_turn(turn_id)
        if (
            turn is None
            or turn.session_id != session_id
            or turn.user_id != user_id
            or turn.workspace_id != workspace_id
            or turn.status not in TURN_ACTIVE_STATUSES
            or turn.context_id is None
        ):
            raise AgentException.message(
                "当前工具只能在绑定业务上下文的活跃轮次中调用",
                status_code=409,
                error_code="application_context_stale",
            )
        return turn.context_id

    async def _require_turn_context_record(
        self,
        session_id: UUID,
        turn_id: UUID,
        user_id: UUID,
        workspace_id: UUID,
        context_kind: str,
        expected_context_id: UUID | None = None,
        *,
        lock: bool = True,
    ) -> SessionContextRecord:
        """校验本轮冻结的上下文仍为当前上下文，写入时锁定轮次和上下文。"""
        session = await self.require_write_access(session_id, user_id, workspace_id)
        context_id = await self.require_turn_context_id(
            session_id, turn_id, user_id, workspace_id, lock=lock
        )
        if expected_context_id is not None and context_id != expected_context_id:
            raise AgentException.message(
                "当前轮次的应用上下文已变化，请在新轮次中继续",
                status_code=409,
                error_code="application_context_stale",
            )
        if lock:
            contexts = await self.repo.list_active_contexts_for_update(session_id)
            context = next((item for item in contexts if item.id == context_id), None)
        else:
            from session.contexts import active_context

            context = await active_context(self.db, session_id)
        if context is None or context.id != context_id or context.kind != context_kind:
            raise AgentException.message(
                "当前应用上下文已暂停，请在新轮次中继续",
                status_code=409,
                error_code="application_context_stale",
            )
        if session.lifecycle == "archived":
            raise AgentException.message("会话已归档", status_code=409, error_code="session_archived")
        return context

    async def require_turn_context(
        self,
        session_id: UUID,
        turn_id: UUID,
        user_id: UUID,
        workspace_id: UUID,
        context_kind: str,
        *,
        lock: bool = True,
    ) -> SessionContextView:
        """取得本轮开始时绑定的活跃上下文，并验证其仍可用于本次调用。"""
        context = await self._require_turn_context_record(
            session_id, turn_id, user_id, workspace_id, context_kind, lock=lock
        )
        return SessionContextView.of(context)

    async def update_turn_context_state(
        self,
        session_id: UUID,
        turn_id: UUID,
        user_id: UUID,
        workspace_id: UUID,
        context_id: UUID,
        context_kind: str,
        state: dict[str, Any],
    ) -> SessionContextView:
        """在校验轮次和上下文绑定后更新本会话的领域工作态。"""
        context = await self._require_turn_context_record(
            session_id,
            turn_id,
            user_id,
            workspace_id,
            context_kind,
            expected_context_id=context_id,
        )
        context.state = state
        await self.db.flush()
        return SessionContextView.of(context)

    async def share(
        self,
        session_id: UUID,
        actor_user_id: UUID,
        workspace_id: UUID,
        *,
        visibility: str,
        user_ids: builtins.list[UUID],
        department_ids: builtins.list[UUID],
        group_ids: builtins.list[UUID],
    ) -> SessionRecord:
        """校验并覆盖会话共享范围，部门范围在读取时动态包含子部门。"""
        session = await self.require_write_access(session_id, actor_user_id, workspace_id)
        if visibility not in {"private", "workspace", "public"}:
            raise AgentException.message("会话可见性无效")

        # dict.fromkeys 按首次出现的顺序去重；创建者本人本就可读，不写入共享用户列表。
        users = [item for item in dict.fromkeys(user_ids) if item != actor_user_id]
        departments = list(dict.fromkeys(department_ids))
        groups = list(dict.fromkeys(group_ids))

        await WorkspaceService(self.db).require_active_user_ids(workspace_id, users)
        await DepartmentService(self.db).require_department_ids(
            workspace_id,
            departments,
        )
        await GroupService(self.db).require_active_group_ids(workspace_id, groups)
        return await self.repo.update_sharing(
            session,
            visibility=visibility,
            user_ids=users,
            department_ids=departments,
            group_ids=groups,
        )

    async def get(self, session_id: UUID) -> SessionRecord | None:
        """查询会话，不存在时返回 None；需要报错时用 get_required。"""
        return await self.repo.get(session_id)

    async def get_required(self, session_id: UUID) -> SessionRecord:
        """查询会话，不存在时抛出业务错误。"""
        session = await self.repo.get(session_id)
        if session is None:
            raise AgentException.message("会话不存在")
        return session

    async def archive(
        self,
        session_id: UUID,
        actor_user_id: UUID,
        workspace_id: UUID,
    ) -> SessionRecord:
        """归档指定会话，由调用方提交当前异步会话。"""
        session = await self.require_write_access(session_id, actor_user_id, workspace_id)
        session.lifecycle = "archived"
        await self.repo.touch(session)
        return session

    async def rename(
        self,
        session_id: UUID,
        title: str,
        actor_user_id: UUID,
        workspace_id: UUID,
    ) -> SessionRecord:
        """重命名会话标题，由调用方提交当前异步会话。"""
        session = await self.require_write_access(session_id, actor_user_id, workspace_id)
        session.title = title
        await self.db.flush()
        await self.db.refresh(session)
        return session

    async def update_options(
        self,
        session_id: UUID,
        actor_user_id: UUID,
        workspace_id: UUID,
        changes: dict[str, Any],
    ) -> SessionRecord:
        """标题随时可改，模型和默认执行对象只能在空闲时修改。"""
        await self.require_write_access(session_id, actor_user_id, workspace_id)
        # 加行锁后再判断状态，避免与并发的模型选项修改互相覆盖；只锁会话行，不碰轮次。
        session = await self.repo.get_for_update(session_id)
        if session is None:
            raise AgentException.message("会话不存在")
        options = {
            key: value
            for key, value in changes.items()
            if key in {"model_provider_id", "thinking_effort"}
        }
        switch = "default_execution_target" in changes
        if (switch or options) and await self.status_of(session) not in {"idle", "failed"}:
            raise AgentException.message("请等待当前任务或审批结束后再修改会话设置", status_code=409)
        if switch:
            if await self.repo.has_pending_input(session.id):
                raise AgentException.message("请等待排队发言处理完成后再切换", status_code=409)
            target = ExecutionTarget.from_dict(changes["default_execution_target"])
            roster = None
            if target is not None:
                roster = await self._require_target(target, workspace_id, actor_user_id, session)
            await self._set_default_target(session, target, actor_user_id, roster=roster)

        if "title" in changes:
            session.title = changes["title"]
        if options:
            await self.apply_model_options(session, actor_user_id, workspace_id, options)
        await self.db.flush()
        await self.db.refresh(session)
        return session

    async def _set_default_target(
        self,
        session: SessionRecord,
        target: ExecutionTarget | None,
        user_id: UUID,
        *,
        roster: TeamLaunchRoster | None,
    ) -> None:
        """持会话行锁切换已校验的对象和名单，保留原会话、上下文和历史。"""
        from team.service import TeamService

        current = ExecutionTarget.from_ids(
            session.agent_id, session.workflow_id, session.team_definition_id
        )
        if current != target:
            # 已完成但尚未触发自动回合的通知只归入历史，不能交给新对象当作新任务。
            sandbox = SandboxService(self.db)
            notices = await sandbox.notices_for_lead_switch(session.id)
            if notices:
                for notice in notices:
                    await self.add_message(session.id, "user", notice.content)
                await sandbox.consume_notices([notice.command_id for notice in notices], None)
        team_id = target.id if target and target.type == "team" else None
        teams = TeamService(self.db)
        if session.team_definition_id != team_id:
            await teams.replace_roster(session.id, roster, str(user_id))
        else:
            await teams.require_idle_for_switch(session.id)
        workflow_id = target.id if target and target.type == "workflow" else None
        workflow_changed = (session.workflow_id is None) != (workflow_id is None)
        if workflow_changed and not (session.extra or {}).get("model_provider_override"):
            session.model_provider_id = None
        session.team_definition_id = team_id
        session.agent_id = target.id if target and target.type == "agent" else None
        session.workflow_id = workflow_id

    async def _require_target(
        self,
        target: ExecutionTarget,
        workspace_id: UUID,
        user_id: UUID,
        session: SessionRecord | None = None,
        *,
        delegated_team: dict[str, Any] | None = None,
    ) -> TeamLaunchRoster | None:
        """只通过资源所属域按工作区与唯一 ID 解析，错误直接返回调用方。"""
        from agent.service import AgentDefinitionService
        from team.service import TeamService
        from team_definition.service import TeamDefinitionService, TeamLaunchRoster
        from workflow.service import WorkflowService

        permissions = {
            "agent": Permission.AGENT_READ,
            "team": Permission.TEAM_DEFINITION_READ,
            "workflow": Permission.WORKFLOW_READ,
        }
        await AuthorizationService(self.db).require(workspace_id, user_id, permissions[target.type])
        if target.type == "team":
            snapshot = None
            if delegated_team is not None:
                frozen = TeamLaunchRoster.read_snapshot(target.id, delegated_team)
                if frozen is None:
                    raise AgentException.message("本轮团队名单快照无效", status_code=409)
                snapshot = frozen.members
            elif session is not None and target.id == session.team_definition_id:
                resident = await TeamService(self.db).roster_snapshot(session.id, target.id)
                if resident is None:
                    raise AgentException.message("会话团队名单为空或成员关联已失效", status_code=409)
                snapshot = resident.members
            roster = await TeamDefinitionService(self.db).require_launch_roster(
                target.id, workspace_id, snapshot=snapshot
            )
            if not roster.members:
                raise AgentException.message("所选团队没有可执行的成员", status_code=409)
            return roster
        if target.type == "agent":
            await AgentDefinitionService(self.db).require_runnable(target.id, workspace_id)
        else:
            await WorkflowService(self.db).require_runnable(target.id, workspace_id)
        return None

    async def model_option_values(
        self,
        session: SessionRecord | None,
        user_id: UUID,
        workspace_id: UUID,
        options: dict[str, Any],
        *,
        workflow_id: UUID | None = None,
    ) -> ModelOptionValues:
        """校验模型选项并算出要写入会话的值，不改会话。

        session 为 None 表示准入时才建的新会话：按新会话的默认值（fast、没有供应商）与请求带的
        Workflow（决定模型场景）校验。options 中未出现的项沿用会话当前值。
        """
        from model_service.policy import normalize_effort
        from model_service.service import ModelService

        if session is None:
            current_effort, current_provider = "fast", None
        else:
            current_effort = session.thinking_effort or "fast"
            current_provider = session.model_provider_id
            # 工作流编排独立选型，临时跨场景时只有用户明确指定的供应商可以沿用。
            uses_workflow = workflow_id is not None or session.workflow_id is not None
            if uses_workflow and not (session.extra or {}).get("model_provider_override"):
                current_provider = None
        effort = options.get("thinking_effort", current_effort)
        provider_id = options.get("model_provider_id", current_provider)

        if workflow_id is not None:
            scenario = "workflow"
        else:
            scenario = "agent"
        # provider 为 None 表示工作区没有可用的模型服务配置，回落到 .env 的全局 provider。
        provider = await ModelService(self.db).select_provider(
            workspace_id,
            user_id,
            provider_id,
            scenario,
        )

        # 记录用户是否显式指定了供应商；显式传 null 表示恢复默认。没提交时不改。
        override = None
        if "model_provider_id" in options:
            override = provider_id is not None
        if provider is not None:
            resolved_provider: UUID | None = provider.provider_id
            provider_config = provider.extra_config
        else:
            resolved_provider = None
            provider_config = {}
        return ModelOptionValues(
            model_provider_id=resolved_provider,
            thinking_effort=normalize_effort(provider_config, effort),
            provider_override=override,
        )

    async def apply_model_options(
        self,
        session: SessionRecord,
        user_id: UUID,
        workspace_id: UUID,
        options: dict[str, Any],
    ) -> None:
        """校验并写入会话的模型供应商和思考强度。

        所有校验都在改写 session 之前完成，任一校验失败时会话保持原样。
        options 中未出现的项沿用会话当前值。
        """
        values = await self.model_option_values(
            session, user_id, workspace_id, options, workflow_id=session.workflow_id
        )
        # 校验全部通过，开始写入会话。
        if values.provider_override is not None:
            extra = dict(session.extra or {})
            extra["model_provider_override"] = values.provider_override
            session.extra = extra
        session.model_provider_id = values.model_provider_id
        session.thinking_effort = values.thinking_effort
        await self.db.flush()

    async def runtime_model_options(self, session_id: UUID) -> SessionRecord:
        """供子代理读取所属会话冻结的模型策略。"""
        return await self.get_required(session_id)

    async def delete_many(
        self,
        ids: builtins.list[UUID],
        actor_user_id: UUID,
        workspace_id: UUID,
    ) -> int:
        """释放沙箱并级联软删除会话，返回实际删除数量。沙箱销毁任务在提交后派发。"""
        normalized_ids = list(dict.fromkeys(ids))
        # 先逐个校验写权限，任一无权限即整批失败，不会出现只删掉一部分的情况。
        for session_id in normalized_ids:
            await self.require_write_access(session_id, actor_user_id, workspace_id)
        return await self._delete_with_sandboxes(normalized_ids)

    async def delete_application_development_sessions(
        self, workspace_id: UUID, version_id: UUID
    ) -> int:
        """发布草稿时释放并软删除仍归属该草稿的开发会话。"""
        session_ids = await self.repo.list_application_development_session_ids(
            workspace_id, version_id
        )
        return await self._delete_with_sandboxes(session_ids)

    async def _delete_with_sandboxes(self, session_ids: builtins.list[UUID]) -> int:
        if not session_ids:
            return 0
        sandboxes = SandboxService(self.db)
        for session_id in session_ids:
            await sandboxes.release_session(session_id)
        return await self.repo.delete_by_ids(session_ids)

    async def lock_interaction_turn(
        self,
        turn_id: UUID,
        session_id: UUID,
        user_id: UUID,
        workspace_id: UUID,
        *,
        terminal: bool,
        cancel: bool = False,
    ) -> SessionTurnRecord:
        """人工交互的决定与取消的第一把锁（§11.2、§11.3）：锁住暂停点所属的轮次行，再由调用方锁暂停点、请求，
        最后写会话行，加锁顺序与入队握手、终态操作一致（轮次行在会话行之前），不再靠会话行互斥。

        只改轮次状态的决定取 FOR NO KEY UPDATE（与入队的 KEY SHARE、外键检查兼容）；要写终态的取消取 FOR UPDATE，
        一开始就取，不在事务里升级。轮次不属于该会话时按不存在处理，不是轮次所有者时 403（cancel 区分取消与
        恢复的文案）。
        """
        turn = await self.repo.get_turn_for_update(turn_id, key_share=not terminal)
        if turn is None or turn.session_id != session_id:
            raise AgentException.message("人工交互对应的轮次不属于指定会话")
        if turn.user_id != user_id or turn.workspace_id != workspace_id:
            action = "取消" if cancel else "恢复"
            raise AgentException.message(f"无权限{action}该交互轮次", status_code=403)
        return turn

    async def queue_decided_turn(self, turn: SessionTurnRecord) -> tuple[WakeHint, ...]:
        """人工交互已决定（§11.2）：轮次转为 queued（阶段保留 awaiting_interaction），会话随之派生为执行中，
        返回提交后启动该回合的提示。调用方已锁住轮次行。"""
        if turn.status != "awaiting_interaction":
            raise AgentException.message(
                "人工交互对应的轮次不可恢复", {"turn_status": turn.status}
            )
        await self.repo.update_turn_status(turn, "queued")
        session = await self.get_required(turn.session_id)
        if session.lifecycle != "archived":
            await self.repo.touch(session)
        return (WakeHint("turn", turn.id),)

    async def latest_turn_id(self, session_id: UUID) -> UUID | None:
        """会话最新一轮 lead 回合;尚无轮次时返回 None。"""
        turn = await self.repo.get_latest_turn(session_id)
        return None if turn is None else turn.id

    # ---- 发消息的准入与运行输入队列 ----

    async def resolve_message_routing(
        self,
        payload: SessionSendMessageRequest,
        user_id: UUID,
        workspace_id: UUID,
    ) -> ExecutionRouting:
        """按唯一 ID 分发。发言入队时再校验会话默认值，避免切换期间执行错误对象。"""
        legacy = ExecutionTarget.from_ids(
            payload.agent_id, payload.workflow_id, payload.team_definition_id
        )
        selected = None
        if payload.execution_target is not None:
            selected = ExecutionTarget(payload.execution_target.type, payload.execution_target.id)
        explicit = "default_execution_target" in payload.model_fields_set
        if payload.session_id is None:
            default = legacy
            if explicit:
                chosen = payload.default_execution_target
                default = ExecutionTarget(chosen.type, chosen.id) if chosen else None
            return ExecutionRouting(
                default=default,
                target=selected or default,
                explicit_default=explicit,
                mentioned=selected is not None,
                legacy=legacy is not None,
            )

        session = await self.require_write_access(payload.session_id, user_id, workspace_id)
        default = ExecutionTarget.from_ids(
            session.agent_id, session.workflow_id, session.team_definition_id
        )
        if legacy is not None and legacy != default:
            raise AgentException.message("请使用会话设置切换默认对象，或用 @ 临时委派", status_code=409)
        return ExecutionRouting(
            default=default,
            target=selected or default,
            mentioned=selected is not None,
            legacy=legacy is not None,
        )

    async def admit_message(
        self,
        session_id: UUID | None,
        content: str,
        user_id: UUID,
        workspace_id: UUID,
        agent_id: UUID | None = None,
        workflow_id: UUID | None = None,
        model_options: dict[str, Any] | None = None,
        team_definition_id: UUID | None = None,
        additional_context: str | None = None,
        *,
        client_input_id: str | None = None,
        artifact_ids: builtins.list[UUID] | None = None,
        artifact_references: tuple[ArtifactView, ...] | None = None,
        new_session: bool = False,
        application_context: dict[str, Any] | None = None,
        routing: ExecutionRouting | None = None,
    ) -> Admission | ClientInputReplay:
        """发消息的准入：取或建会话并校验，用户发言入队，按入队握手（§8.3）落到活跃回合或新建的 queued 回合。

        会话有活跃回合时，同 Agent 的普通发言可在轮次边界认领。显式委派、Team、Workflow 和错过边界的发言
        由后继回合认领。没有活跃回合时建 queued 回合并在提交后启动。模型选项在握手之后才写：会话行一律在
        轮次行之后加锁，与终态操作的加锁顺序一致；运行中改的选项只影响之后的回合。
        additional_context 是动作层在入队之前执行 UserPromptSubmit 得到的附加上下文，作为这条输入的数据落库（§8.1）。
        附件引用由调用方在外部 Hook 前校验并随值对象传入；直接调用本方法时由附件域完成校验。
        client_input_id 是客户端发言ID（幂等键，§8.5）：同一发起用户的同一 ID 已经入队（并发的重复提交在插入时撞唯一
        索引，等先到的一方提交后才报出）时不建第二条输入，取或建的会话随 SAVEPOINT 撤回，交回 ClientInputReplay；
        new_session 表示 session_id 是本次请求为 Hook 先建的会话，重复时一并撤回。
        """
        text = UserMessage(text=content).text
        referenced_artifact_ids = list(artifact_ids or [])
        if referenced_artifact_ids or artifact_references is not None:
            await ArtifactService(self.db).require_submission_references(
                referenced_artifact_ids,
                workspace_id,
                user_id,
                references=artifact_references,
            )
        try:
            async with self.db.begin_nested():
                session, routing, roster = await self._session_for_message(
                    session_id,
                    content,
                    user_id,
                    workspace_id,
                    agent_id,
                    workflow_id,
                    team_definition_id,
                    routing,
                )
                snapshot = routing.snapshot()
                if roster is not None:
                    assert snapshot is not None
                    snapshot.update(roster.to_snapshot())
                received = await self.repo.add_input(
                    session.id,
                    user_id,
                    text,
                    referenced_artifact_ids,
                    additional_context,
                    client_input_id,
                    application_context=application_context,
                    execution_target=snapshot,
                )
                if application_context is not None:
                    from application.runtime_service import ApplicationRuntimeService

                    page = ApplicationPageContext.model_validate(application_context)
                    await ApplicationRuntimeService(self.db).validate_application_context(
                        workspace_id, user_id, session.id, page
                    )
        except IntegrityError as exc:
            if client_input_id is None or violated_constraint(exc) != CLIENT_INPUT_INDEX:
                raise
            return await self._duplicate_client_input(
                user_id,
                workspace_id,
                client_input_id,
                session_id,
                content,
                referenced_artifact_ids,
                new_session=new_session,
                routing=routing,
                application_context=application_context,
            )
        turn_id, wake = await self._ensure_lead_turn(session)
        if turn_id is None:
            raise AgentException.message(
                "会话当前不可执行", {"status": await self.status_of(session)}, status_code=409
            )
        # 顺序固定为轮次、会话。重新读取默认值，防止 Hook 执行期间的切换被旧请求覆盖。
        locked = await self.repo.get_for_update(session.id)
        if locked is None or locked.lifecycle == "archived":
            raise AgentException.message("会话当前不可执行", status_code=409)
        session = locked
        current = ExecutionTarget.from_ids(
            session.agent_id, session.workflow_id, session.team_definition_id
        )
        if current != routing.default:
            raise AgentException.message("会话默认执行对象已变更，请刷新后重试", status_code=409)
        refreshed = await self.repo.get_input(received.id)
        assert refreshed is not None
        received = refreshed
        # 临时委派不改默认对象的模型偏好。显式提交的模型选项仍按会话设置保存。
        if not routing.temporary or model_options:
            await self.apply_model_options(session, user_id, workspace_id, model_options or {})
        return Admission(
            session=session,
            turn_id=turn_id,
            input_id=None if received.consumed_at is not None else received.id,
            wake=wake,
        )

    async def _duplicate_client_input(
        self,
        user_id: UUID,
        workspace_id: UUID,
        client_input_id: str,
        session_id: UUID | None,
        content: str,
        artifact_ids: builtins.list[UUID],
        *,
        new_session: bool,
        application_context: dict[str, Any] | None = None,
        routing: ExecutionRouting | None = None,
    ) -> ClientInputReplay:
        """并发的重复提交在插入时撞上客户端发言ID的唯一索引：先到的那条已经提交，按它返回。本次请求先建的新会话
        还没有输入与回合、也没有交给客户端，软删除它。"""
        requested = session_id
        if new_session:
            assert session_id is not None
            await self._discard_opened_session(session_id)
            requested = None
        replay = await self.client_input_replay(
            user_id,
            workspace_id,
            client_input_id,
            requested,
            content,
            artifact_ids,
            application_context=application_context,
            routing=routing,
        )
        if replay is None:
            raise AgentException.message(
                "客户端发言ID冲突，请稍后重试", {"client_input_id": client_input_id}, status_code=409
            )
        return replay

    async def _discard_opened_session(self, session_id: UUID) -> None:
        """撤销本次请求先建的空会话（与删除会话同一写法，级联软删预建的团队名单）；已有回合或输入的不动。"""
        session = await self.get_required(session_id)
        if await self.latest_turn_id(session_id) is None and not await self.repo.has_pending_input(session_id):
            await self.repo.delete(session)

    async def client_input_replay(
        self,
        user_id: UUID,
        workspace_id: UUID,
        client_input_id: str,
        session_id: UUID | None,
        content: str,
        artifact_ids: builtins.list[UUID] | None = None,
        application_context: dict[str, Any] | None = None,
        routing: ExecutionRouting | None = None,
    ) -> ClientInputReplay | None:
        """同一发起用户的这个客户端发言ID已经入队时，核对是同一条发言并交回负责它的回合；还没有时为 None。

        session_id 是请求里的会话；新会话的请求为 None，会话由第一次提交建出，不比对。会话、正文或工作区与已入队的
        那条不一致，是另一条发言误用了同一个 ID：409，什么都不改。那条输入随会话删除了按会话不存在处理；还没被认领而
        会话已没有活跃回合（已归档）时与准入一样 409。
        """
        record = await self.repo.get_client_input(user_id, client_input_id)
        if record is None:
            return None
        if record.is_deleted:
            raise AgentException.message("会话不存在")
        session = await self.get_required(record.session_id)
        same = (
            session.workspace_id == workspace_id
            and (session_id is None or session_id == record.session_id)
            and record.content == UserMessage(text=content).text
            and record.artifact_ids == [str(item) for item in artifact_ids or ()]
            and record.application_context == application_context
            and (routing is None or routing.matches_input(record.execution_target))
        )
        if not same:
            raise AgentException.message(
                "客户端发言ID已用于另一条发言", {"client_input_id": client_input_id}, status_code=409
            )
        turn_id = await self.input_turn(record.id)
        if turn_id is None:
            raise AgentException.message(
                "会话当前不可执行", {"status": await self.status_of(session)}, status_code=409
            )
        turn = await self.get_turn_required(turn_id)
        started = (
            record.consumed_message_id is not None
            and record.consumed_message_id == turn.started_message_id
        )
        return ClientInputReplay(
            input_id=record.id,
            client_input_id=client_input_id,
            session_id=record.session_id,
            turn_id=turn_id,
            started=started,
        )

    async def open_for_message(
        self,
        content: str,
        user_id: UUID,
        workspace_id: UUID,
        *,
        agent_id: UUID | None = None,
        team_definition_id: UUID | None = None,
        routing: ExecutionRouting | None = None,
    ) -> SessionRecord:
        """首条发言前按默认执行对象建会话，Hook 始终使用真实的会话 ID。"""
        session, _, _ = await self._session_for_message(
            None, content, user_id, workspace_id, agent_id, None, team_definition_id, routing
        )
        return session

    async def preview_message(
        self,
        session_id: UUID | None,
        user_id: UUID,
        workspace_id: UUID,
        agent_id: UUID | None = None,
        workflow_id: UUID | None = None,
        team_definition_id: UUID | None = None,
        model_options: dict[str, Any] | None = None,
        *,
        routing: ExecutionRouting | None = None,
    ) -> MessagePreview:
        """用实际执行对象校验模型及运行配置，不改会话的默认对象。"""
        session, routing, _ = await self._message_target(
            session_id, user_id, workspace_id, agent_id, workflow_id, team_definition_id, routing
        )
        target = routing.target
        values = await self.model_option_values(
            session,
            user_id,
            workspace_id,
            model_options or {},
            workflow_id=target.id if target and target.type == "workflow" else None,
        )
        view = None
        extra = dict(session.extra or {}) if session else {}
        if values.provider_override is not None:
            extra["model_provider_override"] = values.provider_override
        if session is not None:
            current = await self.view(session)
            view = replace(
                current.with_execution(target, temporary=routing.temporary),
                thinking_effort=values.thinking_effort,
                model_provider_id=values.model_provider_id,
                extra=extra,
            )
        options = ModelOptionsView(
            workspace_id=workspace_id,
            user_id=user_id,
            thinking_effort=values.thinking_effort,
            model_provider_id=values.model_provider_id,
            extra=dict(extra),
        )
        return MessagePreview(session=view, options=options)

    async def _session_for_message(
        self,
        session_id: UUID | None,
        content: str,
        user_id: UUID,
        workspace_id: UUID,
        agent_id: UUID | None,
        workflow_id: UUID | None,
        team_definition_id: UUID | None,
        routing: ExecutionRouting | None,
    ) -> tuple[SessionRecord, ExecutionRouting, TeamLaunchRoster | None]:
        """在同一事务中新建会话和常驻名单。首条临时委派只影响本轮。"""
        from team.service import TeamService

        session, routing, roster = await self._message_target(
            session_id, user_id, workspace_id, agent_id, workflow_id, team_definition_id, routing
        )
        if session is not None:
            return session, routing, roster
        default = routing.default
        permanent = roster
        if default is not None and default != routing.target:
            permanent = await self._require_target(default, workspace_id, user_id)
        session = await self.create_from_first_message(
            content,
            user_id,
            workspace_id,
            agent_id=default.id if default and default.type == "agent" else None,
            workflow_id=default.id if default and default.type == "workflow" else None,
            team_definition_id=default.id if default and default.type == "team" else None,
        )
        if default and default.type == "team":
            assert permanent is not None
            await TeamService(self.db).seed_roster(
                session.id,
                team_name=permanent.name,
                members=permanent.members,
                creator_id=str(user_id),
            )
        return session, routing, roster

    async def _message_target(
        self,
        session_id: UUID | None,
        user_id: UUID,
        workspace_id: UUID,
        agent_id: UUID | None,
        workflow_id: UUID | None,
        team_definition_id: UUID | None,
        routing: ExecutionRouting | None,
    ) -> tuple[SessionRecord | None, ExecutionRouting, TeamLaunchRoster | None]:
        """校验工作区、归属和实际选定的资源。旧接口的 ID 只允许沿用会话默认值。"""
        requested = ExecutionTarget.from_ids(agent_id, workflow_id, team_definition_id)
        session = None
        default = requested
        if session_id is not None:
            session = await self.require_write_access(session_id, user_id, workspace_id)
            if session.lifecycle == "archived":
                raise AgentException.message("会话当前不可执行", status_code=409)
            default = ExecutionTarget.from_ids(
                session.agent_id, session.workflow_id, session.team_definition_id
            )
            if routing is not None and routing.default != default:
                raise AgentException.message("会话默认执行对象已变更，请刷新后重试", status_code=409)
        if routing is None:
            if requested is not None and requested != default:
                raise AgentException.message("请通过会话设置切换默认对象", status_code=409)
            routing = ExecutionRouting(default, default, legacy=requested is not None)
        elif requested is not None and requested != routing.target:
            raise AgentException.message("发言执行对象不一致", status_code=409)
        roster = None
        if routing.target is not None:
            roster = await self._require_target(routing.target, workspace_id, user_id, session)
        return session, routing, roster

    async def ensure_lead_turn(self, session_id: UUID) -> tuple[WakeHint, ...]:
        """发给 lead 的队友消息（含空闲通知、关停回应）已写入：按入队握手交给活跃回合，或建 queued 回合（§8.3）。

        团队域在写入消息的同一事务里调用；返回新建回合的唤醒提示，由调用方随回执交回。
        """
        _, wake = await self._ensure_lead_turn(await self.get_required(session_id))
        return wake

    async def _ensure_lead_turn(self, session: SessionRecord) -> tuple[UUID | None, tuple[WakeHint, ...]]:
        """入队握手的第 2～4 步：活跃回合取 KEY SHARE，有则由它认领；没有则在 SAVEPOINT 里认领输入建 queued
        回合，撞写者槽（另一个入队或终态刚建了回合）回滚到 SAVEPOINT 再看活跃回合。返回 (负责的回合, 提示)；
        纯队友输入被停放时回合为 None。"""
        for _ in range(ENQUEUE_ATTEMPTS):
            active = await self.repo.lock_active_turn(session.id)
            if active is not None:
                return active, ()
            try:
                async with self.db.begin_nested():
                    opened = await self._open_turn(session)
            except IntegrityError as exc:
                if not _writer_slot_taken(exc):
                    raise
                continue
            if opened is None:
                return None, ()
            return opened, (WakeHint("turn", opened),)
        raise AgentException.message(
            "会话回合准入冲突，请稍后重试", {"session_id": session.id}, status_code=409
        )

    async def _open_turn(
        self, session: SessionRecord, *, predecessor_id: UUID | None = None
    ) -> UUID | None:
        """认领未消费输入作起始消息，建 queued 回合（会话随之派生为 running）；没有可认领的输入时返回 None。

        纯队友输入在会话不收队友消息（Workflow）、已归档或自动回合数到上限时停放（§8.4），
        等用户下次发言建的回合一并认领。同会话已有活跃回合时插入撞写者槽，抛 IntegrityError。
        """
        if session.lifecycle == "archived":
            return None
        team = _accepts_team_mail(session) and (
            await self.repo.has_pending_input(session.id)
            or await self.repo.team_turns_since_user(session.id) < settings.team_max_auto_turns
        )
        claimed = await self._claim_inputs(
            session.id,
            team=team,
            workspace_id=session.workspace_id,
        )
        if claimed is None:
            return None
        user_message = UserMessage(text=claimed.text, artifacts=claimed.artifacts)
        message = await self.add_message(session.id, "user", user_message.to_content())
        if claimed.inputs:
            snapshot = dict(claimed.inputs[0].execution_target or {})
            snapshot.pop("default", None)
            snapshot.pop("legacy", None)
        else:
            default = ExecutionTarget.from_ids(
                session.agent_id, session.workflow_id, session.team_definition_id
            )
            snapshot = default.to_dict() if default else {}
        turn = await self.repo.insert_queued_turn(
            session,
            message.id,
            claimed.origin,
            predecessor_id=predecessor_id,
            execution_target=snapshot or None,
        )
        await self.repo.bind_message_to_turn(message, turn.id)
        await self._consume(session, claimed, turn.id, message.id)
        await self.repo.touch(session)
        return turn.id

    async def input_turn(self, input_id: UUID) -> UUID | None:
        """负责这条输入的回合（发言接口的流按它跟随）：已认领的是认领它的回合；还没认领的是会话的活跃回合，
        它或它的后继必然认领这条输入（I6）；没有活跃回合（会话已归档，或输入不存在）时为 None。"""
        record = await self.repo.get_input(input_id)
        if record is None:
            return None
        if record.consumed_at is not None:
            return record.consumed_turn_id
        return await self.repo.active_turn_id(record.session_id)

    async def _open_successor(self, session: SessionRecord, turn_id: UUID) -> UUID | None:
        """持有前驱行锁时复用已有后继，或认领未消费输入并建立后继。

        写者槽已被其他活跃回合占用时，由该回合认领输入。
        """
        successor = await self.repo.get_successor_turn_id(turn_id)
        if successor is not None:
            return successor
        try:
            async with self.db.begin_nested():
                return await self._open_turn(session, predecessor_id=turn_id)
        except IntegrityError as exc:
            if not _writer_slot_taken(exc):
                raise
            return None

    async def _claim_inputs(
        self,
        session_id: UUID,
        *,
        team: bool,
        workspace_id: UUID | None,
        active: SessionTurnRecord | None = None,
    ) -> ClaimedInputs | None:
        """按到达先后合并两类未消费输入（用户发言、发给 lead 的队友消息），FOR UPDATE SKIP LOCKED 取前
        INPUT_CLAIM_LIMIT 条，按正文累计 INPUT_CLAIM_MAX_CHARS 字截断（首条总取）。
        带附件的发言单独入史，以保留该发言正文与附件的对应关系。"""
        # 局部导入：team.service 顶层导入了本模块，改顶层会成环。
        from team.service import TeamService

        pending: list[SessionInputRecord | LeadMail | CommandNotice] = []
        # Team 每条发言单独交给负责人判断。默认团队仍能收取常驻邮箱和后台通知。
        current = active.execution_target if active else None
        if current and (current.get("temporary") or current["type"] == "workflow"):
            return None
        if not current or (current["type"] != "team" and not current.get("mentioned")):
            inputs = await self.repo.lock_pending_inputs(session_id, INPUT_CLAIM_LIMIT)
            expected = ExecutionTarget.from_dict(current)
            for pending_input in inputs:
                data = pending_input.execution_target or {}
                isolated = (
                    data.get("mentioned")
                    or data.get("temporary")
                    or data.get("type") in {"team", "workflow"}
                )
                if isolated:
                    if active is None and not pending:
                        pending.append(pending_input)
                        team = False
                    break
                target = ExecutionTarget.from_dict(data) if "type" in data else None
                if active is None and not pending:
                    expected = target
                if target != expected:
                    break
                pending.append(pending_input)
        if team:
            lead_mail = await TeamService(self.db).lock_lead_mail(
                session_id, INPUT_CLAIM_LIMIT
            )
            pending.extend(lead_mail)
            # 后台命令的完成通知是第三种输入（docs/sandbox-design.md 9.2 节），与队友消息同受自动回合上限约束。
            notices = await SandboxService(self.db).lock_notices(
                session_id, LEAD_RECIPIENT, INPUT_CLAIM_LIMIT
            )
            pending.extend(notices)
        # 同一时间的输入保留来源优先级及各自的数据库顺序，UUID 不参与排序。
        pending.sort(key=lambda item: item.created_at)
        chosen: list[SessionInputRecord | LeadMail | CommandNotice] = []
        total = 0
        for item in pending[:INPUT_CLAIM_LIMIT]:
            total += len(item.content)
            if chosen and total > INPUT_CLAIM_MAX_CHARS:
                break
            if isinstance(item, SessionInputRecord) and item.artifact_ids:
                if chosen:
                    break
                chosen.append(item)
                break
            chosen.append(item)
        if not chosen:
            return None
        artifacts: list[ArtifactReference] = []
        for item in chosen:
            if not isinstance(item, SessionInputRecord) or not item.artifact_ids:
                continue
            if workspace_id is None:
                raise AgentException.message("附件发言缺少工作区上下文")
            references = await ArtifactService(self.db).require_message_references(
                [UUID(artifact_id) for artifact_id in item.artifact_ids],
                workspace_id,
                item.user_id,
            )
            artifacts.extend(
                ArtifactReference(
                    artifact_id=reference.id,
                    filename=reference.filename,
                    content_type=reference.content_type,
                )
                for reference in references
            )
        return ClaimedInputs(
            inputs=tuple(item for item in chosen if isinstance(item, SessionInputRecord)),
            mails=tuple(
                item for item in chosen if not isinstance(item, (SessionInputRecord, CommandNotice))
            ),
            text=_render_inputs(chosen),
            artifacts=tuple(artifacts),
            notices=tuple(item for item in chosen if isinstance(item, CommandNotice)),
        )

    async def _consume(
        self, session: SessionRecord, claimed: ClaimedInputs, turn_id: UUID, message_id: UUID
    ) -> None:
        """认领即入史：输入记下入史的轮次与消息，队友消息标已读，与入史的消息同一次提交。"""
        from team.service import TeamService

        if claimed.inputs:
            await self.repo.mark_inputs_consumed(list(claimed.inputs), turn_id, message_id)
        if claimed.mails:
            await TeamService(self.db).mark_lead_mail_read([mail.id for mail in claimed.mails])
        if claimed.notices:
            await SandboxService(self.db).consume_notices(
                [notice.command_id for notice in claimed.notices], turn_id
            )
        # 一条入史消息可能合并多条发言和通知，标题只取第一条用户发言的原文。
        if claimed.inputs and session.title == DEFAULT_SESSION_TITLE:
            title = self._summarize_title(claimed.inputs[0].content)
            if title != DEFAULT_SESSION_TITLE:
                await self.repo.set_first_application_title(session.id, message_id, title)

    async def claim_round_inputs(
        self,
        session_id: UUID,
        turn_id: UUID,
        stream_offset: int | None = None,
    ) -> RoundInputs:
        """轮次边界（§8.2）：认领未消费输入合并成一条 user 消息入史，阶段 → model，同一次提交；
        超出限额的留给下一个边界或终态操作。"""
        session = await self.get_required(session_id)
        turn = await self.get_turn_required(turn_id)
        if turn.session_id != session_id:
            raise AgentException.message("交互轮次不存在", status_code=404)
        claimed = await self._claim_inputs(
            session_id,
            team=_accepts_team_mail(session),
            workspace_id=session.workspace_id,
            active=turn,
        )
        if claimed is None:
            await self.repo.set_turn_phase(turn_id, "model")
            return RoundInputs(user_inputs=0, team_mails=0)
        # 本轮启动后也可能撤权。新认领的输入在写入历史和交给模型之前复查。
        await self._require_turn_execution(session, turn)
        message_id = await self.append_turn_message(
            session_id,
            turn_id,
            "user",
            UserMessage(text=claimed.text, artifacts=claimed.artifacts).to_content(),
            phase="model",
            stream_offset=stream_offset,
        )
        await self._consume(session, claimed, turn_id, message_id)
        return RoundInputs(
            user_inputs=len(claimed.inputs),
            team_mails=len(claimed.mails),
            message_id=message_id,
            input_ids=tuple(item.id for item in claimed.inputs),
            client_input_ids=tuple(item.client_input_id for item in claimed.inputs),
        )

    async def pending_inputs(self, session_id: UUID) -> builtins.list[PendingInput]:
        """排队中、还没被认领的用户发言（P3 的「排队中」），按到达先后；带负责它们的回合。"""
        records = await self.repo.list_pending_inputs(session_id)
        if not records:
            return []
        turn_id = await self.repo.active_turn_id(session_id)
        return [
            PendingInput(
                input_id=record.id,
                client_input_id=record.client_input_id,
                session_id=record.session_id,
                turn_id=turn_id,
                content=record.content,
                artifact_ids=tuple(UUID(item) for item in record.artifact_ids),
                created_at=record.created_at,
            )
            for record in records
        ]

    async def _turn_collaborations(
        self, session_id: UUID, turns: Sequence[SessionTurnRecord],
    ) -> dict[UUID, Collaboration]:
        """Team 只读本轮协作快照。缺少快照的 Workflow 按成员步骤还原。"""
        from team.service import TeamService

        collaborations: dict[UUID, Collaboration] = {}
        workflows: dict[UUID, SessionTurnRecord] = {}
        for turn in turns:
            target = turn.execution_target or {}
            if target.get("type") not in ("team", "workflow"):
                continue
            if turn.collaboration and turn.collaboration.get("phase") != "lead_only":
                collaborations[turn.id] = Collaboration.model_validate(turn.collaboration)
            elif target.get("type") == "workflow":
                workflows[turn.id] = turn
        if not workflows:
            return collaborations
        history = await TeamService(self.db).workflow_member_history(session_id, list(workflows))
        for turn_id, members in history.items():
            turn = workflows[turn_id]
            target = turn.execution_target or {}
            item = Collaboration(
                team_name=target.get("name") or "Workflow",
                phase="completed" if turn.status == "completed" else "working",
                note="根据本轮成员运行记录还原",
                members=members,
            )
            if turn.status in _FAILED_TURN_STATUSES or turn.status == "interrupted":
                item = item.interrupted("本轮未正常完成")
            collaborations[turn_id] = item
        return collaborations

    async def previous_collaboration(
        self, session_id: UUID, turn_id: UUID,
    ) -> Collaboration | None:
        """查询同一上下文最近任务的协作实绩，未实际派发时不沿用更早的结果。"""
        previous = await self.repo.previous_user_task(session_id, turn_id)
        if previous is None:
            return None
        records = await self._turn_collaborations(session_id, (previous,))
        progress = records.get(previous.id)
        if progress is None:
            return None
        if not any(member.attempts for member in (*progress.members, *progress.history)):
            return None
        return progress

    async def turn_summaries(self, session_id: UUID) -> builtins.list[TurnSummary]:
        """按轮次汇总结果未知的工具调用，包括本轮 Team 成员独立的激活账本。"""
        from team.service import TeamService

        turns = await self.repo.list_session_turns(session_id)
        team_turns = [
            turn.id for turn in turns if (turn.execution_target or {}).get("type") == "team"
        ]
        parents = await TeamService(self.db).activation_turn_ids(session_id, team_turns)
        unknown = await ToolService(self.db).unknown_calls(
            [turn.id for turn in turns], activation_turns=parents,
        )
        collaborations = await self._turn_collaborations(session_id, turns)
        return [
            TurnSummary(
                turn_id=turn.id,
                status=turn.status,
                started_message_id=turn.started_message_id,
                created_at=turn.created_at,
                duration_ms=(
                    round((turn.completed_at - turn.started_at).total_seconds() * 1000)
                    if turn.completed_at is not None
                    else None
                ),
                unknown_calls=tuple(unknown.get(turn.id, ())),
                execution_target=ExecutionTarget.from_dict(turn.execution_target),
                collaboration=collaborations.get(turn.id),
            )
            for turn in turns
        ]

    async def message_inputs(
        self, message_ids: builtins.list[UUID]
    ) -> dict[UUID, builtins.list[tuple[UUID, str | None]]]:
        """这些消息认领入史的用户发言：消息 ID → (输入 ID, 客户端发言ID)（按到达先后）；没有认领输入的消息不在其中。"""
        return await self.repo.inputs_by_message(message_ids)

    async def get_turn(self, turn_id: UUID) -> SessionTurnRecord | None:
        """查询交互轮次，不存在时返回 None；需要报错时用 get_turn_required。"""
        return await self.repo.get_turn(turn_id)

    async def started_message(self, turn_id: UUID) -> UserMessage:
        """回合起始用户消息（Workflow 编排的输入）。"""
        turn = await self.get_turn_required(turn_id)
        message = await self.repo.get_message(turn.started_message_id)
        if message is None or message.role != "user":
            raise AgentException.message("交互轮次缺少起始用户消息", {"turn_id": str(turn_id)})
        return UserMessage.from_content(message.content)

    async def get_turn_required(self, turn_id: UUID) -> SessionTurnRecord:
        """查询交互轮次，不存在时抛出业务错误。"""
        turn = await self.repo.get_turn(turn_id)
        if turn is None:
            raise AgentException.message("交互轮次不存在")
        return turn

    async def start_queued_turn(self, turn_id: UUID) -> TurnLaunch | None:
        """把待启动回合转为运行中，并返回当前进程需要的运行参数。"""
        turn = await self.repo.get_turn_for_update(turn_id)
        if turn is None or turn.status != "queued":
            return None
        interaction = turn.phase == "awaiting_interaction"
        turn.status = "running"
        if not interaction:
            turn.phase = "preparing"
        target = ExecutionTarget.from_dict(turn.execution_target)
        delegated_team = None
        data = turn.execution_target or {}
        if target and target.type == "team" and turn.origin == "user":
            from team.service import TeamService
            from team_definition.service import TeamLaunchRoster

            # 旧默认 Team 轮次只保存了 ID。持轮次锁时补齐原会话名单，不能借用新定义或其他团队。
            if not data.get("temporary") and "members" not in data and "name" not in data:
                session = await self.repo.get(turn.session_id)
                if session is not None and session.team_definition_id == target.id:
                    delegated_team = await TeamService(self.db).roster_snapshot(
                        session.id, target.id
                    )
                    if delegated_team is not None:
                        turn.execution_target = {**data, **delegated_team.to_snapshot()}
            else:
                delegated_team = TeamLaunchRoster.read_snapshot(target.id, data)
        await self.db.flush()
        return TurnLaunch(
            turn_id=turn.id,
            session_id=turn.session_id,
            user_id=turn.user_id,
            workspace_id=turn.workspace_id,
            fresh=not interaction,
            interaction=interaction,
            origin=turn.origin,
            workflow_id=target.id if target and target.type == "workflow" else None,
            context_id=turn.context_id,
            delegated_team=delegated_team,
        )

    async def mailbox_context(
        self, session_id: UUID, turn_id: UUID, *, lock: bool = False,
    ) -> tuple[Collaboration, bool] | None:
        """按真实运行定位团队分工。普通会话和自动收件继续使用常驻邮箱。"""
        turn = await self._lock_turn(turn_id) if lock else await self.get_turn_required(turn_id)
        if turn.session_id != session_id or turn.status != "running":
            raise AgentException.message("团队通信所属轮次已失效", status_code=409)
        target = turn.execution_target or {}
        if turn.origin != "user" or target.get("type") != "team":
            return None
        if not turn.collaboration:
            raise AgentException.message("本轮没有团队分工", status_code=409)
        state = Collaboration.model_validate(turn.collaboration)
        if state.phase not in ("working", "reviewing", "integrating"):
            raise AgentException.message("本轮不接受新的团队消息", status_code=409)
        return state, bool(target.get("temporary"))

    async def record_lead_reply(self, turn_id: UUID, team_name: str) -> None:
        """独答随轮次终态提交，仅用于查询上一次实际任务，不生成协作事件。"""
        turn = await self._lock_turn(turn_id)
        if (
            turn.status != "running" or turn.origin != "user"
            or (turn.execution_target or {}).get("type") != "team" or turn.collaboration
        ):
            raise AgentException.message("当前轮次不能标记为负责人独答", status_code=409)
        reply = Collaboration(
            team_name=team_name, phase="lead_only", note="负责人独立答复", members=(),
        )
        turn.collaboration = reply.model_dump(mode="json")
        await self.db.flush()

    async def save_collaboration(
        self, turn_id: UUID, progress: Collaboration,
    ) -> RuntimeEvent:
        """同一回合先提交分工和验收记录，再向前端发出全量进度。"""
        turn = await self._lock_turn(turn_id)
        if turn.status != "running" or (turn.execution_target or {}).get("type") != "team":
            raise AgentException.message("本轮团队协作已停止", status_code=409)
        data = progress.model_dump(mode="json")
        turn.collaboration = data
        await self.db.flush()
        return RuntimeEvent(type="collaboration_progress", data=data)

    async def attach_execution_report(self, turn_id: UUID, report: str) -> None:
        """报告随起始输入只进入本轮模型上下文，审批恢复可重读，原始消息和后续历史不变。"""
        turn = await self._lock_turn(turn_id)
        if turn.status != "running":
            raise AgentException.message("当前轮次已停止，无法接收协作结果", status_code=409)
        records = await self.repo.claimed_turn_inputs(turn.session_id, turn_id, turn.user_id)
        if not records or records[0].consumed_message_id != turn.started_message_id:
            raise AgentException.message("轮次缺少起始发言", status_code=409)
        record = records[0]
        if record.additional_context:
            report = record.additional_context + "\n\n" + report
        record.additional_context = report
        await self.db.flush()

    async def add_message(
        self,
        session_id: UUID,
        role: str,
        content: Any,
        turn_id: UUID | None = None,
        provider: str | None = None,
        model: str | None = None,
        stream_offset: int | None = None,
    ) -> SessionMessage:
        """保存会话消息并估算 token 数。

        provider/model 是成本归因元数据，仅 LLM 产出的 assistant 消息由调用方
        显式传入（实际生效的模型 ID，非场景档位名）；user/tool 消息保持默认 None。
        """
        token_estimate = len(str(content)) // 4
        return await self.repo.add_message(
            session_id,
            role,
            content,
            token_estimate,
            turn_id=turn_id,
            provider=provider,
            model=model,
            stream_offset=stream_offset,
        )

    async def list_messages(self, session_id: UUID) -> builtins.list[SessionMessage]:
        """查询指定会话的消息历史。"""
        await self.get_required(session_id)
        return await self.repo.list_messages(session_id)

    async def list_messages_in_flight(
        self, session_id: UUID
    ) -> builtins.list[tuple[SessionMessage, bool]]:
        """会话消息历史，每条带上是否属于执行中的运行（§13.4、P3）。

        执行中状态按所属轮次的当前状态判断；终结后的消息作为会话历史读取。
        """
        messages = await self.list_messages(session_id)
        states = await self.repo.turn_states(
            {message.turn_id for message in messages if message.turn_id is not None}
        )
        result = []
        for message in messages:
            turn_id = message.turn_id
            in_flight = turn_id is not None and turn_id in states and states[turn_id][1]
            result.append((message, in_flight))
        return result

    async def list_messages_for_extraction(
        self,
        session_id: UUID,
        *,
        context_id: UUID | None,
        through_message_id: UUID,
        required_message_ids: tuple[UUID, UUID],
        limit: int,
    ) -> builtins.list[SessionMessage]:
        """读取同一上下文内的记忆提取窗口，固定保留本轮起止消息。

        供 memory 域的提取任务跨域读取；会话与轮次的存在性和归属由调用方先行确认，这里不重复查询。
        """
        return await self.repo.list_messages_for_extraction(
            session_id,
            context_id=context_id,
            through_message_id=through_message_id,
            required_message_ids=required_message_ids,
            limit=limit,
        )

    async def extraction_user_inputs(
        self,
        session_id: UUID,
        user_id: UUID,
        message_ids: tuple[UUID, ...],
    ) -> dict[UUID, tuple[str, ...]]:
        """按提取窗口的消息 ID 返回用户发言原文，无可核对输入的消息不返回。"""
        return await self.repo.extraction_user_inputs(session_id, user_id, message_ids)

    async def load_context(self, session_id: UUID) -> builtins.list[dict[str, Any]]:
        """按“有效快照 + 水位后消息”加载可恢复的会话上下文。"""
        await self.get_required(session_id)
        snapshot = await self.repo.latest_snapshot(session_id)
        context: list[dict[str, Any]] = []
        snapshot_through_id: UUID | None = None
        if snapshot is not None:
            context.extend(deepcopy(snapshot.messages))
            snapshot_through_id = snapshot.through_message_id

        # 快照已覆盖到 snapshot_through_id，之后的消息逐条追加。
        messages = await self.repo.list_messages_range(
            session_id,
            after_message_id=snapshot_through_id,
        )
        context.extend(self._messages_to_context(messages))
        return context

    async def _context_for_turn(
        self,
        turn: SessionTurnRecord,
        snapshot: SessionSnapshot | None,
        rendered_memories: str | None,
    ) -> tuple[builtins.list[dict[str, Any]], builtins.list[dict[str, Any]], UUID | None]:
        """分别加载可压缩历史和必须原样保留的本轮上下文，返回 (history, current, through_message_id)。

        through_message_id 只标记快照之后新增的历史，空值表示本轮没有新的压缩范围。
        """
        # 1. 历史 = 最新有效快照 + 快照水位之后、本轮起始消息之前的消息。
        history: list[dict[str, Any]] = []
        snapshot_through_id: UUID | None = None
        if snapshot is not None:
            history = deepcopy(snapshot.messages)
            snapshot_through_id = snapshot.through_message_id

        history_messages = await self.repo.list_messages_range(
            turn.session_id,
            after_message_id=snapshot_through_id,
            before_message_id=turn.started_message_id,
        )
        history.extend(await self._history_context(history_messages))

        # 2. 当前轮次的全部消息：记忆只拼到本轮起始的用户消息上；本轮认领的输入带的 UserPromptSubmit 附加上下文
        #    拼到各自入史的那条消息之后（§8.1），只进本回合的请求，之后的回合把它们当历史、不再拼。
        current_messages = await self.repo.list_messages_range(
            turn.session_id,
            turn_id=turn.id,
        )
        current = self._messages_to_context(
            current_messages,
            additional_contexts=await self.repo.input_contexts(
                [message.id for message in current_messages if message.role == "user"]
            ),
            rendered_memories_message_id=turn.started_message_id,
            rendered_memories=rendered_memories,
        )
        # 同一轮内可能多次调用模型，已被快照覆盖的历史不再重复生成摘要。
        through_message_id = history_messages[-1].id if history_messages else None
        return history, current, through_message_id

    async def _history_context(
        self, messages: builtins.list[SessionMessage]
    ) -> builtins.list[dict[str, Any]]:
        """历史消息转成上下文：跳过其他执行中运行的消息（写者槽保证正常不会命中，纵深防御，§13.4）；
        没有正常完成的回合在它已落库的内容之后加一句未完成标记，只进请求不落库（§13.3）。"""
        states = await self.repo.turn_states(
            {message.turn_id for message in messages if message.turn_id is not None}
        )

        def status_of(message: SessionMessage) -> str | None:
            if message.turn_id is None or message.turn_id not in states:
                return None
            return states[message.turn_id][0]

        kept = [message for message in messages if status_of(message) not in TURN_ACTIVE_STATUSES]
        context: list[dict[str, Any]] = []
        for index, message in enumerate(kept):
            context.extend(self._messages_to_context([message]))
            following = kept[index + 1].turn_id if index + 1 < len(kept) else None
            if message.turn_id is None or following == message.turn_id:
                continue
            notice = UNFINISHED_TURN_NOTICES.get(status_of(message) or "")
            if notice is not None:
                context.append({"role": "user", "content": UserMessage(text=notice).to_content()})
        return context

    async def save_compact_snapshot(
        self,
        session_id: UUID,
        messages: builtins.list[dict[str, Any]],
        summary: str,
        through_message_id: UUID,
    ) -> SessionSnapshot:
        """写入一份压缩快照：此后加载上下文时以它替换 through_message_id 及之前的消息。

        messages 是压缩后的中立消息，summary 是摘要正文；只 flush 不提交，随调用方事务生效。
        """
        return await self.repo.add_snapshot(
            session_id,
            messages,
            summary,
            through_message_id=through_message_id,
        )

    def _messages_to_context(
        self,
        messages: builtins.list[SessionMessage],
        *,
        additional_contexts: Mapping[UUID, builtins.list[str]] | None = None,
        rendered_memories_message_id: UUID | None = None,
        rendered_memories: str | None = None,
    ) -> builtins.list[dict[str, Any]]:
        """把持久化消息转换为中立上下文，可对指定消息创建临时请求副本。

        additional_contexts 按消息 ID 给出要追加在正文之后的附加上下文（多条按到达先后，段间空一行）。

        三类角色均原样透出库中的中立形状（user 文本或附件块数组、assistant 中立块数组、
        tool 为 ToolResult dict），不做任何 provider wire 编码——
        编码（含 Anthropic 的连续工具结果合并）由各 LLM Client 的出站翻译私有完成。
        deepcopy 隔离 ORM 可变字段：下游压缩会原地改写上下文，不得写回落库对象。
        """
        context: list[dict[str, Any]] = []
        for message in messages:
            if message.role not in {"user", "assistant", "tool"}:
                continue
            content = deepcopy(message.content)
            extras = (additional_contexts or {}).get(message.id)
            memory_prefix = (
                rendered_memories
                if message.id == rendered_memories_message_id and rendered_memories
                else None
            )
            if message.role == "user" and (memory_prefix or extras):
                user_message = UserMessage.from_content(content)
                text_parts = [part for part in (memory_prefix, user_message.text) if part]
                if extras:
                    text_parts.extend(extras)
                content = UserMessage(
                    text="\n\n".join(text_parts),
                    artifacts=user_message.artifacts,
                ).to_content()
            context.append({"role": message.role, "content": content})
        return context

    def _summarize_title(self, content: str) -> str:
        """从首条消息生成一个简短会话标题。"""
        normalized = " ".join(content.strip().split())
        if not normalized:
            return DEFAULT_SESSION_TITLE
        if len(normalized) <= 24:
            return normalized
        return f"{normalized[:24].rstrip()}..."

    async def lock_turn_for_cancel(
        self,
        session_id: UUID,
        turn_id: UUID,
    ) -> tuple[SessionRecord, SessionTurnRecord]:
        """用户取消的前半段:锁住轮次行(FOR UPDATE)并校验可取消,返回会话与锁住的轮次。

        停止按钮对任何未终结的轮次都有效：queued、running 与 awaiting_interaction。已结束的轮次返回 409。
        运行中的后台任务在请求提交后取消；已完成数据库收尾的轮次不再重复改写业务状态。
        调用方在同一事务里持锁读取半截回答后收尾:等人的轮次与暂停点取消同一条收尾(runtime/operations/interaction.py),
        其余调 finish_turn_cancel。
        """
        turn = await self.repo.get_turn_for_update(turn_id)
        # 轮次不属于该会话时同样按不存在处理，不暴露其他会话的轮次。
        if turn is None or turn.session_id != session_id:
            raise AgentException.message("交互轮次不存在", status_code=404)
        if turn.status in TURN_ACTIVE_STATUSES:
            return await self.get_required(session_id), turn
        raise AgentException.message("该轮次没有执行中的任务", status_code=409)

    async def finish_turn_cancel(
        self,
        session: SessionRecord,
        turn: SessionTurnRecord,
    ) -> TurnTermination:
        """用户取消的后半段:写入轮次终态。

        running → 悬空的 tool_use 补「已取消」结果、
        turn=interrupted(终态原因 user_cancelled,会话派生为 idle),与前半段同一事务;还没被认领的
        queued 轮次直接 interrupted;停止不停放队列:
        有未消费输入时同一事务建后继回合(P1)。已 completed 但仍在收尾等情况只停止执行,不改业务状态。
        后台任务随后收到取消信号，不重复写入终态。
        等人的轮次不走这里:暂停点与请求要一并取消,由交互域的收尾脚本处理。
        """
        if turn.status == "awaiting_interaction":
            raise AgentException.message(
                "等待人工交互的轮次须连同暂停点一起停止", {"turn_id": str(turn.id)}
            )
        if turn.status in {"running", "queued"}:
            # 已决定、待认领的回合也有悬空的 tool_use（挂起时那一批），同样补「已取消」配对。
            await self._pair_dangling(turn, cancelled=True)
        successor: UUID | None = None
        if turn.status in {"running", "queued"}:
            successor = await self._close_turn(session, turn, "interrupted", "user_cancelled")
        return await self.release_turn_for_detached_end(
            session, turn, successor_turn_id=successor,
        )

    async def complete_workflow_turn(
        self,
        session_id: UUID,
        turn_id: UUID,
        final: AssistantReply,
        *,
        stream_offset: int | None = None,
    ) -> tuple[WakeHint, ...]:
        """Workflow 回合完成（终态操作，调用方带 terminal 围栏）：最终回复落库、写终态并建后继。"""
        message_id = await self.append_turn_message(
            session_id,
            turn_id,
            "assistant",
            final.content,
            phase=None,
            provider=final.provider,
            model=final.model,
            stream_offset=stream_offset,
        )
        turn = await self._lock_turn(turn_id)
        return successor_wake(
            await self._close_turn(
                await self.get_required(session_id), turn, "completed", "completed", message_id
            )
        )

    async def end_workflow_turn(
        self, session_id: UUID, turn_id: UUID, end_reason: str
    ) -> tuple[WakeHint, ...]:
        """Workflow 回合失败（failed）或成员结果未知、需要人工处理（needs_attention）：终态操作，调用方带 terminal
        围栏。Workflow 回合的历史里没有 tool_use，成员子运行账本里仍在执行中的意图改 unknown（§6.3）。"""
        turn = await self._lock_turn(turn_id)
        await ToolService(self.db).close_run(turn.id, INTERRUPTED_TOOL_RESULT)
        status = "needs_attention" if end_reason == "needs_attention" else "failed"
        return successor_wake(
            await self._close_turn(await self.get_required(session_id), turn, status, end_reason)
        )

    async def cancel_interaction_turn(self, turn_id: UUID, end_reason: str) -> UUID | None:
        """等人的回合被中断（取消暂停点、取消提问、停止按钮）：本批里其余悬空的 tool_use 补「已取消」配对（I8，
        目标调用已由调用方写了结果），轮次 interrupted（终态原因由入口给出：交互取消 interaction_cancelled，
        停止按钮 user_cancelled；会话都派生为 idle）；有未消费输入（等待审批期间排队的发言）时建后继回合。
        返回后继回合（没建时为 None）。"""
        turn = await self.repo.get_turn_for_update(turn_id)
        if turn is None:
            raise AgentException.message("交互轮次不存在")
        await self._pair_dangling(turn, cancelled=True)
        return await self._close_turn(
            await self.get_required(turn.session_id), turn, "interrupted", end_reason
        )

    async def release_turn_for_detached_end(
        self,
        session: SessionRecord,
        turn: SessionTurnRecord,
        *,
        successor_turn_id: UUID | None,
        closing: tuple[BusEvent, ...] = (),
    ) -> TurnTermination:
        """封装请求路径已经写好的轮次终态与待补发事件。"""
        if turn.collaboration:
            progress = RuntimeEvent(type="collaboration_progress", data=dict(turn.collaboration))
            closing = (progress, *closing)
        return TurnTermination(
            turn.id,
            session.id,
            turn.status,
            await self.status_of(session),
            successor_turn_id=successor_turn_id,
            closing=closing,
        )

    async def _close_turn(
        self,
        session: SessionRecord,
        turn: SessionTurnRecord,
        status: str,
        end_reason: str,
        completed_message_id: UUID | None = None,
    ) -> UUID | None:
        """轮次走到终态的唯一写法：先锁轮次行（FOR UPDATE，与入队握手的 KEY SHARE 冲突，§8.3），写终态（会话的
        运行态随之派生）、刷新会话的最后活跃时间，再在同一事务里认领未消费输入建后继回合，返回它（没建时为 None）。
        终态原因不影响后继判断（停止不停放队列，P1）。"""
        # 局部导入：interaction.service、team.service 顶层导入了本模块，改顶层会成环。
        from interaction.service import InteractionService
        from team.service import TeamService

        await self.repo.get_turn_for_update(turn.id)
        if status == "completed":
            await self.repo.update_turn_status(turn, "completed", completed_message_id)
            turn.end_reason = end_reason
        else:
            await self.repo.end_turn(turn, status, end_reason)
            if turn.collaboration:
                progress = Collaboration.model_validate(turn.collaboration)
                if progress.phase != "blocked":
                    note = "已停止协作" if status == "interrupted" else "本轮未正常完成"
                    turn.collaboration = progress.interrupted(note).model_dump(mode="json")
        # 已决定、还没执行完的暂停点随轮次终结（失败、需要人工处理、被停止），续跑状态不会再被执行。
        await InteractionService(self.db).end_turn_suspensions(turn.id)
        # 其下还在 running 的子运行（一次性子代理、Workflow 成员）随根运行终结（§13.1）。
        team = TeamService(self.db)
        await team.interrupt_subagent_runs(turn.id)
        if (
            turn.collaboration and turn.collaboration.get("phase") != "lead_only"
            and (turn.execution_target or {}).get("type") == "team"
        ):
            await team.interrupt_turn_activations(turn.id)
            mailbox = await team.mailbox_progress(turn.id)
            turn.collaboration = {
                **turn.collaboration,
                "mailbox": [mail.model_dump(mode="json") for mail in mailbox],
            }
        if session.lifecycle != "archived":
            await self.repo.touch(session)
        return await self._open_successor(session, turn.id)

    # ---- lead 回合的执行状态与消息 ----

    async def turn_start(self, session_id: UUID, turn_id: UUID) -> TurnStart:
        """执行体开始或续跑时的现场；轮次不属于该会话时按不存在处理。"""
        session = await self.get_required(session_id)
        turn = await self.get_turn_required(turn_id)
        if turn.session_id != session.id:
            raise AgentException.message("交互轮次不存在", status_code=404)
        turn_messages = await self.repo.list_turn_messages(turn.id)
        messages = tuple(
            TurnMessage(message.id, message.role, deepcopy(message.content))
            for message in turn_messages
        )
        return TurnStart(
            session=await self.turn_session_view(session, turn),
            turn=turn_view(turn),
            phase=turn.phase,
            messages=messages,
        )

    async def append_turn_message(
        self,
        session_id: UUID,
        turn_id: UUID,
        role: str,
        content: Any,
        *,
        phase: str | None,
        provider: str | None = None,
        model: str | None = None,
        stream_offset: int | None = None,
        context_window: dict[str, Any] | None = None,
    ) -> UUID:
        """追加消息并同步推进阶段，主模型成功完成的窗口与助手消息同事务提交。"""
        message = await self.add_message(
            session_id,
            role,
            content,
            turn_id=turn_id,
            provider=provider,
            model=model,
            stream_offset=stream_offset,
        )
        if role == "assistant" and context_window is not None:
            usage = {"window": context_window, "compacted": False}
            await self.repo.set_turn_phase(turn_id, phase, context_usage=usage)
        elif phase is not None:
            await self.repo.set_turn_phase(turn_id, phase)
        return message.id

    async def set_turn_phase(self, turn_id: UUID, phase: str) -> None:
        await self.repo.set_turn_phase(turn_id, phase)

    async def stamp_turn_result(
        self,
        turn_id: UUID,
        tool_use_id: str,
        stream_offset: int | None = None,
    ) -> ToolResult:
        """执行体在事件流里补发本回合已有的结果行（人工交互的决定写下的），返回这条结果。"""
        for message in reversed(await self.repo.list_turn_messages(turn_id)):
            if message.role != "tool":
                continue
            result = ToolResult.from_content(message.content)
            if result.tool_call_id != tool_use_id:
                continue
            if stream_offset is not None:
                message.stream_offset = stream_offset
                await self.db.flush()
            return result
        raise AgentException.message(
            "本回合缺少该工具调用的结果", {"turn_id": str(turn_id), "tool_use_id": tool_use_id}
        )

    async def turn_stream_watermark(self, turn_id: UUID) -> int:
        """本回合已持久化消息对应的最大事件序号。"""
        return await self.repo.turn_stream_watermark(turn_id)

    async def turn_context(self, turn_id: UUID, rendered_memories: str | None) -> TurnContext:
        """一轮的上下文与读到的最新快照：压缩在事务外调模型，写回以这份快照为基线（§12）。"""
        turn = await self.get_turn_required(turn_id)
        snapshot = await self.repo.latest_snapshot(turn.session_id)
        history, current, through_message_id = await self._context_for_turn(
            turn, snapshot, rendered_memories
        )
        return TurnContext(
            history=history,
            current=current,
            through_message_id=through_message_id,
            snapshot_id=snapshot.id if snapshot is not None else None,
        )

    async def prepare_manual_compaction(
        self, session_id: UUID, user_id: UUID, workspace_id: UUID,
    ) -> SessionCompactionSource:
        """短事务内读取历史，模型调用前由调用方释放会话锁。"""
        await self._lock_session_for_compaction(session_id, user_id, workspace_id)
        snapshot = await self.repo.latest_snapshot(session_id)
        watermark = snapshot.through_message_id if snapshot is not None else None
        messages = await self.repo.list_messages_range(session_id, after_message_id=watermark)
        history = deepcopy(snapshot.messages) if snapshot is not None else []
        history.extend(await self._history_context(messages))
        return SessionCompactionSource(
            history=history,
            snapshot_id=snapshot.id if snapshot is not None else None,
            through_message_id=messages[-1].id if messages else None,
        )

    async def finish_manual_compaction(
        self,
        session_id: UUID,
        user_id: UUID,
        workspace_id: UUID,
        *,
        base_snapshot_id: UUID | None,
        through_message_id: UUID,
        messages: builtins.list[dict[str, Any]],
        summary: str,
    ) -> ManualCompaction:
        """重读历史水位和快照基线，防止覆盖生成摘要期间发生的更新。"""
        # 与轮次收尾、会话删除保持一致，先锁轮次再锁会话。
        turn = await self.repo.get_latest_turn(session_id, for_update=True)
        session = await self._lock_session_for_compaction(session_id, user_id, workspace_id)
        snapshot_id = None
        if await self.repo.latest_message_id(session_id) == through_message_id:
            snapshot_id = await self.save_compact_snapshot_if_current(
                session_id, base_snapshot_id, messages, summary, through_message_id,
            )
        if snapshot_id is None:
            raise AgentException.message(
                "会话上下文已更新，请重试压缩",
                status_code=409,
                error_code="session_compaction_stale",
            )
        if turn is not None:
            # 预览在提交后单独估算，即使估算失败也不能再展示压缩前的窗口。
            turn.context_usage = {"window": None, "compacted": True}
            await self.db.flush()
        return ManualCompaction(
            session=await self.view(session),
            turn_id=turn.id if turn is not None else None,
            snapshot_id=snapshot_id,
        )

    async def save_compaction_preview(
        self, result: ManualCompaction, preview: ContextWindowResponse,
    ) -> bool:
        """只补写仍对应最新历史的预览，期间出现新消息、轮次或快照时丢弃。"""
        session_id = result.session.id
        turn = None
        if result.turn_id is not None:
            turn = await self.repo.get_turn_for_update(result.turn_id, key_share=True)
            if turn is None or turn.session_id != session_id or turn.status in TURN_ACTIVE_STATUSES:
                return False
            if turn.context_usage != {"window": None, "compacted": True}:
                return False
        session = await self.repo.get_for_update(session_id)
        if session is None or session.lifecycle == "archived":
            return False
        if await self.latest_turn_id(session_id) != result.turn_id:
            return False
        snapshot = await self.repo.latest_snapshot(session_id)
        if snapshot is None or snapshot.id != result.snapshot_id:
            return False
        if await self.repo.latest_message_id(session_id) != snapshot.through_message_id:
            return False
        # 旧会话可能只有历史消息，没有可持久化用量的轮次，此时只返回预览。
        if turn is not None:
            turn.context_usage = {"window": preview.model_dump(mode="json"), "compacted": True}
            await self.db.flush()
        return True

    async def _lock_session_for_compaction(
        self, session_id: UUID, user_id: UUID, workspace_id: UUID,
    ) -> SessionRecord:
        """与开启轮次时刷新会话的事务串行，活跃轮次检查只读其状态。"""
        session = await self.repo.get_for_update(session_id)
        if session is None:
            raise AgentException.message("会话不存在", status_code=404)
        if not await self.check_write_access(session, user_id, workspace_id):
            raise AgentException.message("只有会话创建者可以执行该操作", status_code=403)
        if session.lifecycle == "archived":
            raise AgentException.message(
                "会话已归档", status_code=409, error_code="session_archived",
            )
        if session.workflow_id is not None:
            raise AgentException.message(
                "工作流会话不支持压缩历史上下文",
                status_code=409,
                error_code="session_compaction_unsupported",
            )
        if await self.repo.active_turn_id(session_id) is not None:
            raise AgentException.message(
                "请等待当前轮次结束后再压缩",
                status_code=409,
                error_code="session_busy",
            )
        return session

    async def save_compact_snapshot_if_current(
        self,
        session_id: UUID,
        base_snapshot_id: UUID | None,
        messages: builtins.list[dict[str, Any]],
        summary: str,
        through_message_id: UUID,
    ) -> UUID | None:
        """仅在会话最新快照仍为读取基线时写入，返回新快照 ID，基线过期时返回空。"""
        latest = await self.repo.latest_snapshot(session_id)
        current_id = latest.id if latest is not None else None
        if current_id != base_snapshot_id:
            return None
        snapshot = await self.save_compact_snapshot(
            session_id, messages, summary, through_message_id,
        )
        return snapshot.id

    async def suspend_turn(self, session_id: UUID, turn_id: UUID) -> SessionRecord:
        """挂起等人：轮次进入 awaiting_interaction（会话随之派生为同值），阶段同值；返回会话。
        """
        session = await self.get_required(session_id)
        turn = await self.get_turn_required(turn_id)
        await self.repo.touch(session)
        await self.repo.update_turn_status(turn, "awaiting_interaction")
        await self.repo.set_turn_phase(turn_id, "awaiting_interaction")
        await self.db.flush()
        return session

    async def finish_interaction_batch(self, turn_id: UUID) -> None:
        """决定之后的执行把挂起时那一批工具处理完：阶段推进到 tools（下一个轮次边界推进到 model）。
        轮次已由请求路径推进到 running，会话随决定回到执行中，这里不再改状态。"""
        await self.repo.set_turn_phase(turn_id, "tools")

    async def complete_turn(
        self,
        session_id: UUID,
        turn_id: UUID,
        completed_message_id: UUID,
    ) -> tuple[WakeHint, ...]:
        """回合完成：轮次 completed（带最终助手消息）、终态原因 completed，会话回到 idle；
        越过最后一个轮次边界才到的输入由后继回合认领（§8.3），返回它的唤醒提示。"""
        turn = await self._lock_turn(turn_id)
        return successor_wake(
            await self._close_turn(
                await self.get_required(session_id), turn, "completed", "completed", completed_message_id
            )
        )

    async def fail_turn(self, session_id: UUID, turn_id: UUID) -> tuple[WakeHint, ...] | None:
        """失败时补齐悬空工具结果并建后继。停止等其他路径已收尾时返回 None。"""
        turn = await self._lock_turn(turn_id)
        if turn.session_id != session_id or turn.status != "running":
            return None
        await self._pair_dangling(turn)
        return successor_wake(
            await self._close_turn(await self.get_required(session_id), turn, "failed", "failed")
        )

    async def abandon_turn(
        self, session_id: UUID, turn_id: UUID, uncertain_tool_use_id: str
    ) -> tuple[WakeHint, ...]:
        """续跑遇到结果未知且不可重放的调用：转需要人工处理（§6.3、P2）。

        这个调用配对「结果未知，未自动重试」，同一条消息里其后的配对「未执行」；needs_attention 不占写者槽，
        会话按失败处理，用户可以接着发言。
        """
        turn = await self._lock_turn(turn_id)
        await self._pair_dangling(turn, uncertain_tool_use_id=uncertain_tool_use_id)
        return successor_wake(
            await self._close_turn(
                await self.get_required(session_id), turn, "needs_attention", "needs_attention"
            )
        )

    async def _lock_turn(self, turn_id: UUID) -> SessionTurnRecord:
        turn = await self.repo.get_turn_for_update(turn_id)
        if turn is None:
            raise AgentException.message("交互轮次不存在")
        return turn

    async def _pair_dangling(
        self,
        turn: SessionTurnRecord,
        *,
        cancelled: bool = False,
        uncertain_tool_use_id: str | None = None,
    ) -> None:
        """终态补齐本回合最后一条 assistant 消息里悬空的 tool_use（I8），再把账本里本运行的悬空记录收尾。

        用户取消时一律配对「已取消，结果未知」；否则结果未知的（uncertain 那个、账本里仍在执行中的）配对
        「执行中断，结果未知，未自动重试」，还没轮到执行的配对「未执行」。
        """
        rows = [
            {"role": message.role, "content": message.content}
            for message in await self.repo.list_turn_messages(turn.id)
        ]
        _, dangling = dangling_tool_calls(rows)
        caller = ToolCaller.lead(turn.id)
        tools = ToolService(self.db)
        entries = await tools.ledger_entries(
            caller.run_id, caller.caller_key, [call.id for call in dangling]
        )
        for call in dangling:
            entry = entries.get(call.id)
            if cancelled:
                text = CANCELLED_TOOL_OUTPUT
            elif call.id == uncertain_tool_use_id or (
                entry is not None and entry.status == "running"
            ):
                text = INTERRUPTED_TOOL_RESULT
            else:
                text = UNEXECUTED_TOOL_RESULT
            result = ToolResult(
                tool_call_id=call.id,
                tool_name=call.tool_name,
                arguments=call.arguments,
                content=text,
                is_error=True,
            )
            await self.add_message(turn.session_id, "tool", result.to_content(), turn_id=turn.id)
        message = CANCELLED_TOOL_OUTPUT if cancelled else INTERRUPTED_TOOL_RESULT
        await tools.close_run(turn.id, message)

    async def get_turn_execution(self, turn_id: UUID) -> TurnExecutionState | None:
        """读取轮次的业务状态与执行状态;轮次不存在时返回 None。"""
        turn = await self.repo.get_turn(turn_id)
        if turn is None:
            return None
        return self._execution_state(turn, turn.status == "running")

    async def get_session_turn_execution(
        self,
        session_id: UUID,
        turn_id: UUID,
    ) -> TurnExecutionState:
        """读取属于指定会话的轮次执行状态,不属于时按不存在处理。"""
        state = await self.get_turn_execution(turn_id)
        if state is None or state.session_id != session_id:
            raise AgentException.message("交互轮次不存在", status_code=404)
        return state

    async def get_active_turn(self, session_id: UUID) -> TurnExecutionState | None:
        """会话最新一轮的状态与是否有执行中的任务;尚无轮次时返回 None。"""
        turn = await self.repo.get_latest_turn(session_id)
        if turn is None:
            return None
        state = self._execution_state(turn, turn.status == "running")
        if turn.context_usage is None:
            return state
        window = restore_context_window(turn.context_usage.get("window"))
        return replace(
            state,
            context_window=ContextWindowResponse.model_validate(window) if window else None,
            context_compacted=turn.context_usage.get("compacted", False),
        )

    @staticmethod
    def _execution_state(turn: SessionTurnRecord, executing: bool) -> TurnExecutionState:
        return TurnExecutionState(
            turn_id=turn.id,
            session_id=turn.session_id,
            status=turn.status,
            executing=executing,
            last_event_offset=turn.last_event_offset,
        )


# ---------- HTTP 与运行时调用的异步数据库操作 ----------


async def list_sessions(db: AsyncSession, user_id: UUID, workspace_id: UUID) -> list[SessionResponse]:
    """当前工作区内由所有权、可见性或共享范围授予读取权的普通会话。"""
    service = SessionService(db)
    sessions = await service.list_accessible(user_id, workspace_id)
    return [SessionResponse.of(session, status) for session, status in sessions]


async def check_read_access(db: AsyncSession, session_id: UUID, user_id: UUID, workspace_id: UUID) -> None:
    await SessionService(db).require_read_access(session_id, user_id, workspace_id)


async def check_write_access(db: AsyncSession, session_id: UUID, user_id: UUID, workspace_id: UUID) -> None:
    await SessionService(db).require_write_access(session_id, user_id, workspace_id)


async def read_active_turn(
    db: AsyncSession,
    session_id: UUID,
    user_id: UUID,
    workspace_id: UUID,
) -> TurnExecutionState | None:
    """可读会话最新一轮的状态与是否有执行中的任务；尚无轮次时为 None。"""
    service = SessionService(db)
    await service.require_read_access(session_id, user_id, workspace_id)
    return await service.get_active_turn(session_id)


async def check_turn_subscription(
    db: AsyncSession,
    session_id: UUID,
    turn_id: UUID,
    user_id: UUID,
    workspace_id: UUID,
) -> None:
    """订阅轮次事件流之前：会话可读，轮次属于该会话。"""
    service = SessionService(db)
    await service.require_read_access(session_id, user_id, workspace_id)
    await service.get_session_turn_execution(session_id, turn_id)


async def list_session_messages(
    db: AsyncSession,
    session_id: UUID,
    user_id: UUID,
    workspace_id: UUID,
) -> list[SessionMessageResponse]:
    """可读会话的消息历史，每条带上是否属于执行中的回合。"""
    service = SessionService(db)
    await service.require_read_access(session_id, user_id, workspace_id)
    listed = await service.list_messages_in_flight(session_id)
    inputs = await service.message_inputs([message.id for message, _ in listed])
    return [
        SessionMessageResponse.model_validate(message).model_copy(
            update={
                "in_flight": in_flight,
                "input_ids": [input_id for input_id, _ in inputs.get(message.id, [])],
                "client_input_ids": [client_id for _, client_id in inputs.get(message.id, [])],
            }
        )
        for message, in_flight in listed
    ]


async def list_session_turns(
    db: AsyncSession,
    session_id: UUID,
    user_id: UUID,
    workspace_id: UUID,
) -> list[TurnSummaryResponse]:
    """可读会话的回合（含历史回合）与各自结果未知的工具调用（P2 提示卡）；子运行的调用带它在事件里的 sub_run_id。"""
    service = SessionService(db)
    await service.require_read_access(session_id, user_id, workspace_id)
    return [
        TurnSummaryResponse(
            turn_id=turn.turn_id,
            status=turn.status,
            started_message_id=turn.started_message_id,
            created_at=turn.created_at,
            duration_ms=turn.duration_ms,
            execution_target=turn.execution_target,
            collaboration=turn.collaboration,
            unknown_tool_calls=[
                UnknownToolCallResponse(
                    tool_use_id=call.tool_use_id,
                    tool_name=call.tool_name,
                    source=call.source,
                    status="unknown",
                    input_summary=(
                        "团队邮件正文已隐藏" if call.tool_name == "SendMessage"
                        else summarize_input(call.input_args)
                    ),
                    started_at=call.started_at,
                    sub_run_id=_sub_run_id(call.caller_key),
                    activation_id=call.run_id if call.run_id != turn.turn_id else None,
                )
                for call in turn.unknown_calls
            ],
        )
        for turn in await service.turn_summaries(session_id)
    ]


def _sub_run_id(caller_key: str | None) -> str | None:
    """子代理、Workflow 成员的调用在事件里的 sub_run_id（run-{子运行ID}）；lead 自己的调用为空。"""
    run_id = ToolCaller.subagent_run_of(caller_key)
    if run_id is None:
        return None
    return subagent_run_key(run_id)


async def list_pending_inputs(
    db: AsyncSession,
    session_id: UUID,
    user_id: UUID,
    workspace_id: UUID,
) -> list[PendingInputResponse]:
    """可读会话里排队中、还没被认领的用户发言（P3），认领之后不再列出、改由消息列表的 input_ids 对应。"""
    service = SessionService(db)
    await service.require_read_access(session_id, user_id, workspace_id)
    return [
        PendingInputResponse(
            input_id=item.input_id,
            client_input_id=item.client_input_id,
            session_id=item.session_id,
            turn_id=item.turn_id,
            content=item.content,
            artifact_ids=list(item.artifact_ids),
            created_at=item.created_at,
        )
        for item in await service.pending_inputs(session_id)
    ]


async def archive_session(
    db: AsyncSession,
    session_id: UUID,
    user_id: UUID,
    workspace_id: UUID,
) -> SessionResponse:
    service = SessionService(db)
    session = await service.archive(session_id, user_id, workspace_id)
    return await service.response(session, user_id, workspace_id)


async def update_session(
    db: AsyncSession,
    session_id: UUID,
    user_id: UUID,
    workspace_id: UUID,
    changes: dict[str, Any],
) -> SessionResponse:
    """只更新显式提交的标题、模型选项和默认执行对象。"""
    service = SessionService(db)
    session = await service.update_options(session_id, user_id, workspace_id, changes)
    return await service.response(session, user_id, workspace_id)


async def delete_sessions(
    db: AsyncSession,
    ids: list[UUID],
    user_id: UUID,
    workspace_id: UUID,
) -> int:
    """删除一个或多个会话，任一会话无写权限则整批失败。"""
    return await SessionService(db).delete_many(ids, user_id, workspace_id)


async def share_session(
    db: AsyncSession,
    session_id: UUID,
    user_id: UUID,
    workspace_id: UUID,
    request: SessionShareRequest,
) -> SessionShareResponse:
    """覆盖会话的完整共享范围。"""
    session = await SessionService(db).share(
        session_id,
        user_id,
        workspace_id,
        visibility=request.visibility,
        user_ids=request.share_with.users,
        department_ids=request.share_with.departments,
        group_ids=request.share_with.groups,
    )
    return SessionShareResponse(
        session_id=session.id,
        visibility=session.visibility,
        users=[UUID(item) for item in session.shared_with],
        departments=[UUID(item) for item in session.shared_with_departments],
        groups=[UUID(item) for item in session.shared_with_groups],
    )
