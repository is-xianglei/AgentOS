from collections.abc import Mapping, Sequence
from copy import deepcopy
from dataclasses import dataclass, replace
from datetime import datetime
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4, uuid5

from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from core.config import settings
from core.errors import AgentException, LeaseLostError
from core.events import BusEvent, subagent_run_key
from core.wake import WakeHint
from database.integrity import violated_constraint
from department.service import DepartmentService
from group.service import GroupService
from harness.app.uow_port import RunFence, script_limits
from harness.domain.messages import ToolResult, UserMessage, dangling_tool_calls
from harness.domain.prompts.runs import (
    CANCELLED_TOOL_OUTPUT,
    INTERRUPTED_TOOL_RESULT,
    UNEXECUTED_TOOL_RESULT,
    UNFINISHED_TURN_NOTICES,
)
from harness.domain.prompts.team import render_lead_inbox
from harness.domain.tool import ToolCaller
from session.models import (
    CLIENT_INPUT_INDEX,
    TURN_ACTIVE_STATUSES,
    SessionInputRecord,
    SessionMessage,
    SessionRecord,
    SessionSnapshot,
    SessionTurnRecord,
)
from session.repository import SessionRepository
from session.schemas import (
    PendingInputResponse,
    SessionMessageResponse,
    SessionResponse,
    SessionShareRequest,
    SessionShareResponse,
    TurnSummaryResponse,
    UnknownToolCallResponse,
)
from tools.service import ToolService, UnknownCall, summarize_input
from workspace.service import WorkspaceService

if TYPE_CHECKING:
    from team.service import LeadMail

# 每个轮次边界（或建回合时）至多认领的输入条数与正文字数（§8.2）：保护性上限，超出的留给下一个边界。
INPUT_CLAIM_LIMIT = 20
INPUT_CLAIM_MAX_CHARS = 20_000
# 后继回合的确定性 ID 命名空间：终态脚本重跑或被接手者再收尾时收敛到同一行（§8.3）。
TURN_SUCCESSOR_NAMESPACE = UUID("3b0f6c1e-7d52-4a8e-9c14-5e2a8f61d907")
# 写者槽（每会话至多一个活跃轮次）的部分唯一索引名，入队撞它时回到握手第 2 步。
_WRITER_SLOT_INDEX = "uq_session_turns_active_session"
# 入队握手至多重试几次：每次落空都说明别人刚建了回合，下一次一定锁得到它。
ENQUEUE_ATTEMPTS = 3
# 最近一轮以这些原因结束时会话显示为失败（可继续发言）；完成、用户停止、交互取消回到空闲（§6.1）。
_FAILED_END_REASONS = frozenset({"failed", "crash_loop", "needs_attention"})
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
    """轮次的业务状态与执行状态;executing 表示租约有效、有执行中的任务。"""

    turn_id: UUID
    session_id: int
    status: str
    executing: bool
    last_event_offset: int

    @property
    def live(self) -> bool:
        """还会有事件与 run_end:执行中,或待调度器认领(queued),或执行中断、租约过期待接手(running 而没有
        有效租约,调度器会续跑或就地收尾并补写 run_end)。跟随方据此继续等,不合成 run_end。"""
        return self.executing or self.status in {"queued", "running"}


@dataclass(frozen=True)
class TurnTermination:
    """清除租约后的收尾结果;session_status 是收尾之后派生的会话运行态(取消接口原样返回),offset 是为 run_end
    分配的 offset。successor_turn_id 是同一事务建出的后继回合(有未消费输入时,docs/short-transaction-design.md
    §8.3;取消接口原样返回),requeued 表示本轮次已回到待认领(挂起那次执行收尾时决定已先提交);两者派生出提交
    之后交给调度器的唤醒提示(wake),提示与对外返回的后继回合出自同一个值。closing 是执行之外收尾时要在 run_end
    之前按序补写的事件(等人的回合被中断时的会话快照与 turn_end),它们的 offset 与 run_end 的同一条语句分配、
    紧排在 offset 之前。"""

    turn_id: UUID
    session_id: int
    status: str
    session_status: str
    offset: int
    successor_turn_id: UUID | None = None
    closing: tuple[BusEvent, ...] = ()
    requeued: bool = False

    @property
    def wake(self) -> tuple[WakeHint, ...]:
        hints = [WakeHint("turn", self.turn_id)] if self.requeued else []
        hints.extend(successor_wake(self.successor_turn_id))
        return tuple(hints)


@dataclass(frozen=True)
class MessageDraft:
    """取消收尾时补写的一条中立形状消息(assistant 中立块数组或 tool 结果 dict)。

    offset 是它所属那次模型调用最早的建块 offset：收尾脚本在锁内读落库水位，不大于水位的已经落库，丢弃。
    """

    role: str
    content: Any
    offset: int | None = None


def drafts_after(drafts: list[MessageDraft], watermark: int) -> list[MessageDraft]:
    """在途的草稿:所属模型调用的建块 offset 大于落库水位的(不大于的已经落库);没有 offset 的无从判断,丢弃。"""
    return [draft for draft in drafts if draft.offset is not None and draft.offset > watermark]


def successor_turn_id(turn_id: UUID) -> UUID:
    """回合的后继回合 ID：由当前回合确定性派生。"""
    return uuid5(TURN_SUCCESSOR_NAMESPACE, f"{turn_id}:next")


def successor_wake(successor: UUID | None) -> tuple[WakeHint, ...]:
    """终态脚本建出后继回合时交给调度器的唤醒提示；没有后继时为空。"""
    return () if successor is None else (WakeHint("turn", successor),)


def fence_turn(db: Session, fence: RunFence) -> None:
    """轮次的围栏：锁住轮次行，在锁内校验租约（docs/short-transaction-design.md §5.2 第 3 步）。

    由组装根注册到工作单元网关，在每次带 turn 围栏的写脚本之前执行；失租抛 LeaseLostError。
    """
    fence.verify(SessionRepository(db).lock_turn_lease(fence.run_id, exclusive=fence.exclusive))


@dataclass(frozen=True)
class SessionView:
    """执行体与准入读到的会话（值对象）：回合配置与模型解析只认这些字段（满足 SessionModelOptions）。"""

    id: int
    title: str
    status: str
    user_id: int
    workspace_id: int
    mode_slug: str
    agent_id: int | None
    team_definition_id: int | None
    workflow_id: int | None
    model_name: str | None
    model_provider_id: str | None
    thinking_effort: str
    extra: dict[str, Any] | None
    system_prompt: str | None


@dataclass(frozen=True)
class ModelOptionsView:
    """会话冻结的模型选项（值对象）：子代理与队友据此解析自己的模型，满足 SessionModelOptions。"""

    workspace_id: int
    user_id: int
    mode_slug: str
    thinking_effort: str
    model_provider_id: str | None
    extra: dict[str, Any]

    @classmethod
    def of(cls, session: SessionRecord) -> ModelOptionsView:
        return cls(
            workspace_id=session.workspace_id,
            user_id=session.user_id,
            mode_slug=session.mode_slug,
            thinking_effort=session.thinking_effort,
            model_provider_id=session.model_provider_id,
            extra=dict(session.extra or {}),
        )


@dataclass(frozen=True)
class ModelOptionValues:
    """一次模型选项校验通过后要写入会话的值；provider_override 为 None 表示请求没提交 model_provider_id，extra 不变。"""

    model_provider_id: str | None
    mode_slug: str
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
    session_id: int
    user_id: int
    workspace_id: int
    status: str
    origin: str
    started_message_id: int


@dataclass(frozen=True)
class TurnMessage:
    """本回合已落库的一条消息。"""

    id: int
    role: str
    content: Any


@dataclass(frozen=True)
class TurnStart:
    """lead 执行体开始或续跑时读到的现场：会话、轮次、最后提交的阶段与尝试次数、本回合的消息与落库水位。"""

    session: SessionView
    turn: TurnView
    phase: str | None
    attempt: int
    messages: tuple[TurnMessage, ...]
    watermark: int

    def rows(self) -> list[dict[str, Any]]:
        return [{"role": message.role, "content": message.content} for message in self.messages]


@dataclass(frozen=True)
class TurnContext:
    """一轮的上下文：可压缩的历史、本轮消息、历史覆盖到的最后一条消息，以及读到的最新快照（压缩条件写回的基线）。"""

    history: list[dict[str, Any]]
    current: list[dict[str, Any]]
    through_message_id: int | None
    snapshot_id: int | None


@dataclass(frozen=True)
class TurnClaim:
    """调度器认领到的一个回合：fresh 表示待认领的新回合（从头跑）；interaction 表示人工交互已决定的回合
    （接着执行挂起时那一批工具，§11.3）；两者都不是即租约过期的续跑。workflow_id 非空表示 Workflow 会话的回合，
    由 Workflow 运行时执行。"""

    turn_id: UUID
    session_id: int
    user_id: int
    workspace_id: int
    owner: str
    attempt: int
    start_offset: int
    fresh: bool = False
    interaction: bool = False
    origin: str = "user"
    workflow_id: int | None = None


@dataclass(frozen=True)
class AssistantReply:
    """一条要落库的最终助手回复：中立块数组、成本归因（模型产出时才有）与写入时的落库水位。"""

    content: Any
    provider: str | None
    model: str | None
    stream_offset: int | None


@dataclass(frozen=True)
class TurnClaims:
    """一次认领的结果：认领到的回合，与已在认领脚本里收尾的回合（调用方补写 run_end，交出后继的提示）。"""

    claims: tuple[TurnClaim, ...]
    terminations: tuple[TurnTermination, ...] = ()


@dataclass(frozen=True)
class Admission:
    """一次发消息的准入结果：会话（同一事务内交给运行时校验配置）、负责这条发言的回合与它已分配到的 offset。

    input_id 为空表示发言成了新建回合的起始消息；非空表示注入了已有的活跃回合（排队中，P1、P3）。
    wake 是新建回合的唤醒提示，调用方提交之后交给调度器。
    """

    session: SessionRecord
    turn_id: UUID
    start_offset: int
    input_id: int | None
    wake: tuple[WakeHint, ...]


@dataclass(frozen=True)
class ClaimedInputs:
    """一次认领到的输入：用户发言、发给 lead 的队友消息，与渲染好的 user 消息正文。"""

    inputs: tuple[SessionInputRecord, ...]
    mails: tuple["LeadMail", ...]
    text: str

    @property
    def origin(self) -> str:
        """认领到的输入里有用户发言 → user，否则 team（§8.4）。"""
        return "user" if self.inputs else "team"


@dataclass(frozen=True)
class RoundInputs:
    """轮次边界认领入史的输入：条数，入史的 user 消息（没有认领时为 None）与其中用户发言的输入 ID（按到达先后），
    client_input_ids 与 input_ids 平行（客户端没有提供时为 None）。"""

    user_inputs: int
    team_mails: int
    message_id: int | None = None
    input_ids: tuple[int, ...] = ()
    client_input_ids: tuple[str | None, ...] = ()


@dataclass(frozen=True)
class TurnSummary:
    """会话里的一个回合（含历史回合）：状态原样暴露（P4），带账本里结果未知的调用（P2 提示卡）。"""

    turn_id: UUID
    status: str
    started_message_id: int
    created_at: datetime
    unknown_calls: tuple[UnknownCall, ...]


@dataclass(frozen=True)
class PendingInput:
    """排队中、还没被认领的用户发言；turn_id 是负责它的回合（会话的活跃回合，它或它的后继必然认领，I6）。"""

    input_id: int
    client_input_id: str | None
    session_id: int
    turn_id: UUID | None
    content: str
    created_at: datetime


@dataclass(frozen=True)
class ClientInputReplay:
    """同一客户端发言ID的重复提交：不建第二条输入，按已入队的那条返回（§8.5）。turn_id 是负责它的回合（已认领的
    是认领它的回合，还没认领的是会话的活跃回合）；started 表示它是该回合的起始消息（按订阅语义跟随这个回合），
    否则与注入时同形（先告知排队、再按这条输入跟随）。"""

    input_id: int
    client_input_id: str
    session_id: int
    turn_id: UUID
    started: bool


def _writer_slot_taken(exc: IntegrityError) -> bool:
    diag = getattr(exc.orig, "diag", None)
    return getattr(diag, "constraint_name", None) == _WRITER_SLOT_INDEX


def _accepts_team_mail(session: SessionRecord) -> bool:
    """Workflow 会话没有团队，极速模式不收队友消息（§8.3 第 3 步）。"""
    return session.workflow_id is None and session.mode_slug != "turbo"


def _render_inputs(items: Sequence["SessionInputRecord | LeadMail"]) -> str:
    """按到达先后渲染：用户发言原文，相邻的队友消息合成一个 <team-inbox> 块，段间空一行。"""
    segments: list[str] = []
    mails: list[str] = []
    for item in items:
        if isinstance(item, SessionInputRecord):
            if mails:
                segments.append(render_lead_inbox(mails))
                mails = []
            segments.append(item.content)
        else:
            mails.append(item.text)
    if mails:
        segments.append(render_lead_inbox(mails))
    return "\n\n".join(segments)


def session_view(session: SessionRecord, status: str) -> SessionView:
    """status 是派生的运行态（SessionService.status_of），会话表上没有这一列。"""
    return SessionView(
        id=session.id,
        title=session.title,
        status=status,
        user_id=session.user_id,
        workspace_id=session.workspace_id,
        mode_slug=session.mode_slug,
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
    )


class SessionService:
    def __init__(self, db: Session):
        """初始化会话服务依赖。"""
        self.db = db
        self.repo = SessionRepository(db)

    def create(
        self,
        title: str | None = None,
        model_name: str | None = None,
        system_prompt: str | None = None,
        metadata: dict[str, Any] | None = None,
        user_id: int | None = None,
        workspace_id: int | None = None,
        agent_id: int | None = None,
    ) -> SessionRecord:
        """创建会话。提交交给工作单元网关统一处理。"""
        return self.repo.create(
            title=title or "新会话",
            model_name=model_name,
            system_prompt=system_prompt,
            metadata=metadata or {},
            user_id=user_id,
            workspace_id=workspace_id,
            agent_id=agent_id,
        )

    def create_from_first_message(
        self,
        content: str,
        user_id: int | None = None,
        workspace_id: int | None = None,
        agent_id: int | None = None,
        workflow_id: int | None = None,
        team_definition_id: int | None = None,
    ) -> SessionRecord:
        """根据首条用户消息创建会话。"""
        title = self._summarize_title(content)
        return self.repo.create(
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

    def list(self) -> list[SessionRecord]:
        """查询全部会话列表。"""
        return self.repo.list()

    def list_by_user(self, user_id: int) -> list[SessionRecord]:
        """查询指定用户的会话列表。"""
        return self.repo.list_by_user(user_id)

    def list_by_user_and_workspace(
        self,
        user_id: int,
        workspace_id: int,
    ) -> list[SessionRecord]:
        """查询当前工作区内的用户会话。"""
        return self.repo.list_by_user_and_workspace(user_id, workspace_id)

    def status_of(self, session: SessionRecord) -> str:
        """会话的运行态：由生命周期与最近一轮派生（§6.1），同一事务里刚写的轮次也看得到。"""
        latest = self.repo.latest_turn_state(session.id)
        turn_status, end_reason = latest if latest is not None else (None, None)
        return derive_session_status(session.lifecycle, turn_status, end_reason)

    def view(self, session: SessionRecord) -> SessionView:
        """执行体与准入读到的会话值对象，带派生的运行态。"""
        return session_view(session, self.status_of(session))

    def list_accessible(
        self,
        user_id: int,
        workspace_id: int,
    ) -> list[tuple[SessionRecord, str]]:
        """查询当前工作区内由所有权、可见性或共享范围授予读取权的会话，连同派生的运行态。"""
        membership = WorkspaceService(self.db).require_active_membership(
            workspace_id,
            user_id,
        )

        department_scope_ids = DepartmentService(self.db).get_department_scope_ids(
            workspace_id,
            membership.department_id,
        )
        groups = GroupService(self.db).list_groups_for_active_member(
            workspace_id,
            user_id,
        )
        rows = self.repo.list_accessible(
            user_id,
            workspace_id,
            department_scope_ids=department_scope_ids,
            group_ids=[group.id for group in groups],
        )
        return [
            (session, derive_session_status(session.lifecycle, turn_status, end_reason))
            for session, turn_status, end_reason in rows
        ]

    def check_access(
        self,
        session: SessionRecord,
        user_id: int,
        workspace_id: int,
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
            membership = WorkspaceService(self.db).require_active_membership(
                workspace_id,
                user_id,
            )
        except AgentException:
            return False

        if session.user_id == user_id:
            return True
        if user_id in session.shared_with:
            return True
        if session.visibility == "public":
            return True
        if session.visibility == "workspace":
            return True

        # 部门与群组判断需要额外查询，放在最后，且共享列表为空时直接跳过。
        if session.shared_with_departments:
            in_shared_department = DepartmentService(self.db).is_department_in_shared_departments(
                workspace_id,
                membership.department_id,
                session.shared_with_departments,
            )
            if in_shared_department:
                return True

        if not session.shared_with_groups:
            return False
        return GroupService(self.db).is_user_in_groups(
            workspace_id,
            user_id,
            session.shared_with_groups,
        )

    def check_write_access(
        self,
        session: SessionRecord,
        user_id: int,
        workspace_id: int,
    ) -> bool:
        """共享仅授予读取权；写入、删除和恢复运行只允许会话创建者。"""
        if session.workspace_id != workspace_id or session.user_id != user_id:
            return False
        return WorkspaceService(self.db).is_active_member(workspace_id, user_id)

    def require_read_access(
        self,
        session_id: int,
        user_id: int,
        workspace_id: int,
    ) -> SessionRecord:
        """返回当前用户可读的会话，否则拒绝访问。"""
        session = self.get_required(session_id)
        if not self.check_access(session, user_id, workspace_id):
            raise AgentException.message("无权限访问该会话", status_code=403)
        return session

    def require_write_access(
        self,
        session_id: int,
        user_id: int,
        workspace_id: int,
    ) -> SessionRecord:
        """返回当前用户拥有的会话，共享读取者不能修改。"""
        session = self.get_required(session_id)
        if not self.check_write_access(session, user_id, workspace_id):
            raise AgentException.message("只有会话创建者可以执行该操作", status_code=403)
        return session

    def share(
        self,
        session_id: int,
        actor_user_id: int,
        workspace_id: int,
        *,
        visibility: str,
        user_ids: list[int],
        department_ids: list[int],
        group_ids: list[int],
    ) -> SessionRecord:
        """校验并覆盖会话共享范围，部门范围在读取时动态包含子部门。"""
        session = self.require_write_access(session_id, actor_user_id, workspace_id)
        if visibility not in {"private", "workspace", "public"}:
            raise AgentException.message("会话可见性无效")

        # dict.fromkeys 按首次出现的顺序去重；创建者本人本就可读，不写入共享用户列表。
        users = [item for item in dict.fromkeys(user_ids) if item != actor_user_id]
        departments = list(dict.fromkeys(department_ids))
        groups = list(dict.fromkeys(group_ids))

        WorkspaceService(self.db).require_active_user_ids(workspace_id, users)
        DepartmentService(self.db).require_department_ids(
            workspace_id,
            departments,
        )
        GroupService(self.db).require_active_group_ids(workspace_id, groups)
        return self.repo.update_sharing(
            session,
            visibility=visibility,
            user_ids=users,
            department_ids=departments,
            group_ids=groups,
        )

    def get(self, session_id: int) -> SessionRecord | None:
        """查询会话，不存在时返回 None；需要报错时用 get_required。"""
        return self.repo.get(session_id)

    def get_required(self, session_id: int) -> SessionRecord:
        """查询会话，不存在时抛出业务错误。"""
        session = self.repo.get(session_id)
        if session is None:
            raise AgentException.message("会话不存在")
        return session

    def archive(
        self,
        session_id: int,
        actor_user_id: int,
        workspace_id: int,
    ) -> SessionRecord:
        """归档指定会话。提交交给工作单元网关统一处理。"""
        session = self.require_write_access(session_id, actor_user_id, workspace_id)
        session.lifecycle = "archived"
        self.repo.touch(session)
        return session

    def rename(
        self,
        session_id: int,
        title: str,
        actor_user_id: int,
        workspace_id: int,
    ) -> SessionRecord:
        """重命名会话标题。提交交给工作单元网关统一处理。"""
        session = self.require_write_access(session_id, actor_user_id, workspace_id)
        session.title = title
        self.db.flush()
        self.db.refresh(session)
        return session

    def update_options(
        self,
        session_id: int,
        actor_user_id: int,
        workspace_id: int,
        changes: dict[str, Any],
    ) -> SessionRecord:
        """PATCH 会话：标题随时可改，模型选项只能在会话空闲时修改。"""
        self.require_write_access(session_id, actor_user_id, workspace_id)
        # 加行锁后再判断状态，避免与并发的模型选项修改互相覆盖；只锁会话行，不碰轮次。
        session = self.repo.get_for_update(session_id)
        if session is None:
            raise AgentException.message("会话不存在")
        options = {key: value for key, value in changes.items() if key != "title"}
        if options and self.status_of(session) not in {"idle", "failed"}:
            raise AgentException.message("会话执行或等待交互期间不能修改模型选项", status_code=409)

        if "title" in changes:
            session.title = changes["title"]
        if options:
            self.apply_model_options(session, actor_user_id, workspace_id, options)
        self.db.flush()
        self.db.refresh(session)
        return session

    def model_option_values(
        self,
        session: SessionRecord | None,
        user_id: int,
        workspace_id: int,
        options: dict[str, Any],
        *,
        workflow_id: int | None = None,
        team_definition_id: int | None = None,
    ) -> ModelOptionValues:
        """校验模型选项并算出要写入会话的值，不改会话。

        session 为 None 表示准入时才建的新会话：按新会话的默认值（标准模式、fast、没有供应商）与请求带的
        Workflow / Team 校验。options 中未出现的项沿用会话当前值。
        """
        from model_service.policy import fast_capabilities, normalize_effort
        from model_service.service import ModelService

        if session is None:
            current_mode, current_effort, current_provider = "standard", "fast", None
        else:
            current_mode = getattr(session, "mode_slug", None) or "standard"
            current_effort = getattr(session, "thinking_effort", None) or "fast"
            current_provider = getattr(session, "model_provider_id", None)
            workflow_id = session.workflow_id
            team_definition_id = getattr(session, "team_definition_id", None)
        mode = options.get("mode_slug", current_mode)
        effort = options.get("thinking_effort", current_effort)
        provider_id = options.get("model_provider_id", current_provider)

        if workflow_id is not None and mode == "turbo":
            raise AgentException.message("工作流包含多智能体执行，请使用标准模式", status_code=400)
        # 队友激活在极速模式下解析失败，Team 会话只能用标准模式。
        if team_definition_id is not None and mode == "turbo":
            raise AgentException.message(
                "Team会话包含多智能体协作，请使用标准模式", status_code=400
            )

        if workflow_id is not None:
            scenario = "workflow"
        else:
            scenario = "agent"
        # provider 为 None 表示工作区没有可用的模型服务配置，回落到 .env 的全局 provider。
        provider = ModelService(self.db).select_provider(
            workspace_id,
            user_id,
            provider_id,
            scenario,
        )

        if mode == "turbo":
            from core.config import settings

            if provider is not None:
                capabilities = fast_capabilities(provider.provider, provider.extra_config or {})
                turbo_supported = capabilities["turbo_supported"]
            else:
                turbo_supported = settings.llm_provider == "anthropic"
            if not turbo_supported:
                raise AgentException.message(
                    "当前模型未配置关闭思考能力，请在模型服务配置后使用极速模式",
                    status_code=400,
                )

        # 记录用户是否显式指定了供应商；显式传 null 表示恢复默认。没提交时不改。
        override = None
        if "model_provider_id" in options:
            override = provider_id is not None
        if provider is not None:
            resolved_provider: str | None = provider.provider_id
            provider_config = provider.extra_config
        else:
            resolved_provider = None
            provider_config = {}
        return ModelOptionValues(
            model_provider_id=resolved_provider,
            mode_slug=mode,
            thinking_effort=normalize_effort(provider_config, effort, mode),
            provider_override=override,
        )

    def apply_model_options(
        self,
        session: SessionRecord,
        user_id: int,
        workspace_id: int,
        options: dict[str, Any],
    ) -> None:
        """校验并写入会话的模型供应商、对话模式和思考强度。

        所有校验都在改写 session 之前完成，任一校验失败时会话保持原样。
        options 中未出现的项沿用会话当前值。
        """
        values = self.model_option_values(session, user_id, workspace_id, options)
        # 校验全部通过，开始写入会话。
        if values.provider_override is not None:
            extra = dict(session.extra or {})
            extra["model_provider_override"] = values.provider_override
            session.extra = extra
        session.model_provider_id = values.model_provider_id
        session.mode_slug = values.mode_slug
        session.thinking_effort = values.thinking_effort
        self.db.flush()

    def runtime_model_options(self, session_id: int) -> SessionRecord:
        """供子代理读取所属会话冻结的模型策略。"""
        return self.get_required(session_id)

    def delete(
        self,
        session_id: int,
        actor_user_id: int,
        workspace_id: int,
    ) -> None:
        """软删除单个会话(级联标记消息/快照/任务等子表)。提交交给工作单元网关统一处理。"""
        session = self.require_write_access(session_id, actor_user_id, workspace_id)
        self.repo.delete(session)

    def delete_many(
        self,
        ids: list[int],
        actor_user_id: int,
        workspace_id: int,
    ) -> int:
        """批量软删除会话,返回实际标记数量。级联同上。提交交给工作单元网关统一处理。"""
        normalized_ids = list(dict.fromkeys(ids))
        # 先逐个校验写权限，任一无权限即整批失败，不会出现只删掉一部分的情况。
        for session_id in normalized_ids:
            self.require_write_access(session_id, actor_user_id, workspace_id)
        return self.repo.delete_by_ids(normalized_ids)

    def lock_interaction_turn(
        self,
        turn_id: UUID,
        session_id: int,
        user_id: int,
        workspace_id: int,
        *,
        terminal: bool,
        cancel: bool = False,
    ) -> SessionTurnRecord:
        """人工交互的决定与取消的第一把锁（§11.2、§11.3）：锁住暂停点所属的轮次行，再由调用方锁暂停点、请求，
        最后写会话行，加锁顺序与入队握手、终态脚本一致（轮次行在会话行之前），不再靠会话行互斥。

        只改轮次状态的决定取 FOR NO KEY UPDATE（与入队的 KEY SHARE、外键检查兼容）；要写终态的取消取 FOR UPDATE，
        一开始就取，不在事务里升级。轮次不属于该会话时按不存在处理，不是轮次所有者时 403（cancel 区分取消与
        恢复的文案）。
        """
        turn = self.repo.get_turn_for_update(turn_id, key_share=not terminal)
        if turn is None or turn.session_id != session_id:
            raise AgentException.message("人工交互对应的轮次不属于指定会话")
        if turn.user_id != user_id or turn.workspace_id != workspace_id:
            action = "取消" if cancel else "恢复"
            raise AgentException.message(f"无权限{action}该交互轮次", status_code=403)
        return turn

    def queue_decided_turn(self, turn: SessionTurnRecord) -> tuple[WakeHint, ...]:
        """人工交互已决定（§11.2）：轮次回到待认领（status queued，阶段保留 awaiting_interaction），会话随之派生为
        执行中，返回它的唤醒提示；调度器认领后由执行体在锁外接着执行本批工具。调用方已锁住轮次行。"""
        if turn.status != "awaiting_interaction":
            raise AgentException.message(
                "人工交互对应的轮次不可恢复", {"turn_status": turn.status}
            )
        self.repo.update_turn_status(turn, "queued")
        session = self.get_required(turn.session_id)
        if session.lifecycle != "archived":
            self.repo.touch(session)
        return (WakeHint("turn", turn.id),)

    def latest_turn_id(self, session_id: int) -> UUID | None:
        """会话最新一轮 lead 回合;尚无轮次时返回 None。"""
        found = self.repo.get_latest_turn_lease_state(session_id)
        if found is None:
            return None
        return found[0].id

    # ---- 发消息的准入与运行输入队列（docs/short-transaction-design.md §8） ----

    def admit_message(
        self,
        session_id: int | None,
        content: str,
        user_id: int,
        workspace_id: int,
        agent_id: int | None = None,
        workflow_id: int | None = None,
        model_options: dict[str, Any] | None = None,
        team_definition_id: int | None = None,
        additional_context: str | None = None,
        *,
        client_input_id: str | None = None,
        new_session: bool = False,
    ) -> Admission | ClientInputReplay:
        """发消息的准入：取或建会话并校验，用户发言入队，按入队握手（§8.3）落到活跃回合或新建的 queued 回合。

        会话有活跃回合（执行中、等待审批或待认领）时发言注入它：在下一个轮次边界认领入史，越过最后一个边界的
        由后继回合认领（P1）；没有时建 queued 回合，由调度器认领执行。模型选项在握手之后才写：会话行一律在
        轮次行之后加锁，与终态脚本的加锁顺序一致；运行中改的选项只影响之后的回合。
        additional_context 是动作层在入队之前执行 UserPromptSubmit 得到的附加上下文，作为这条输入的数据落库（§8.1）。
        client_input_id 是客户端发言ID（幂等键，§8.5）：同一发起用户的同一 ID 已经入队（并发的重复提交在插入时撞唯一
        索引，等先到的一方提交后才报出）时不建第二条输入，取或建的会话随 SAVEPOINT 撤回，交回 ClientInputReplay；
        new_session 表示 session_id 是本次请求先建的新会话（open_session 已提交），重复时一并软删除，不留下空会话。
        """
        text = UserMessage(text=content).text
        try:
            with self.db.begin_nested():
                session = self._session_for_message(
                    session_id,
                    content,
                    user_id,
                    workspace_id,
                    agent_id,
                    workflow_id,
                    team_definition_id,
                )
                received = self.repo.add_input(
                    session.id, user_id, text, additional_context, client_input_id
                )
        except IntegrityError as exc:
            if client_input_id is None or violated_constraint(exc) != CLIENT_INPUT_INDEX:
                raise
            return self._duplicate_client_input(
                user_id, workspace_id, client_input_id, session_id, content, new_session=new_session
            )
        turn_id, wake = self._ensure_lead_turn(session)
        if turn_id is None:
            raise AgentException.message(
                "会话当前不可执行", {"status": self.status_of(session)}, status_code=409
            )
        # 没提交的选项沿用会话当前值，照旧每次按工作区重新解析供应商并校验（与入队之前的准入一致）。
        self.apply_model_options(session, user_id, workspace_id, model_options or {})
        turn = self.get_turn_required(turn_id)
        # 新建的回合把这条发言认领成了起始消息；否则它排在负责的回合里（注入），等轮次边界或后继回合认领。
        received = self.repo.get_input(received.id)
        assert received is not None
        return Admission(
            session=session,
            turn_id=turn_id,
            start_offset=turn.last_event_offset,
            input_id=None if received.consumed_at is not None else received.id,
            wake=wake,
        )

    def _duplicate_client_input(
        self,
        user_id: int,
        workspace_id: int,
        client_input_id: str,
        session_id: int | None,
        content: str,
        *,
        new_session: bool,
    ) -> ClientInputReplay:
        """并发的重复提交在插入时撞上客户端发言ID的唯一索引：先到的那条已经提交，按它返回。本次请求先建的新会话
        还没有输入与回合、也没有交给客户端，软删除它。"""
        requested = session_id
        if new_session:
            assert session_id is not None
            self._discard_opened_session(session_id)
            requested = None
        replay = self.client_input_replay(
            user_id, workspace_id, client_input_id, requested, content
        )
        if replay is None:
            raise AgentException.message(
                "客户端发言ID冲突，请稍后重试", {"client_input_id": client_input_id}, status_code=409
            )
        return replay

    def _discard_opened_session(self, session_id: int) -> None:
        """撤销本次请求先建的空会话（与删除会话同一写法，级联软删预建的团队名单）；已有回合或输入的不动。"""
        session = self.get_required(session_id)
        if self.latest_turn_id(session_id) is None and not self.repo.has_pending_input(session_id):
            self.repo.delete(session)

    def client_input_replay(
        self,
        user_id: int,
        workspace_id: int,
        client_input_id: str,
        session_id: int | None,
        content: str,
    ) -> ClientInputReplay | None:
        """同一发起用户的这个客户端发言ID已经入队时，核对是同一条发言并交回负责它的回合；还没有时为 None。

        session_id 是请求里的会话；新会话的请求为 None，会话由第一次提交建出，不比对。会话、正文或工作区与已入队的
        那条不一致，是另一条发言误用了同一个 ID：409，什么都不改。那条输入随会话删除了按会话不存在处理；还没被认领而
        会话已没有活跃回合（已归档）时与准入一样 409。
        """
        record = self.repo.get_client_input(user_id, client_input_id)
        if record is None:
            return None
        if record.is_deleted:
            raise AgentException.message("会话不存在")
        session = self.get_required(record.session_id)
        same = (
            session.workspace_id == workspace_id
            and (session_id is None or session_id == record.session_id)
            and record.content == UserMessage(text=content).text
        )
        if not same:
            raise AgentException.message(
                "客户端发言ID已用于另一条发言", {"client_input_id": client_input_id}, status_code=409
            )
        turn_id = self.input_turn(record.id)
        if turn_id is None:
            raise AgentException.message(
                "会话当前不可执行", {"status": self.status_of(session)}, status_code=409
            )
        turn = self.get_turn_required(turn_id)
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

    def open_for_message(
        self,
        content: str,
        user_id: int,
        workspace_id: int,
        *,
        agent_id: int | None = None,
        team_definition_id: int | None = None,
    ) -> SessionRecord:
        """新会话的首条发言之前先建会话（还没有输入与回合）：按准入同样的规则校验目标，标题取自发言。"""
        return self._session_for_message(
            None, content, user_id, workspace_id, agent_id, None, team_definition_id
        )

    def preview_message(
        self,
        session_id: int | None,
        user_id: int,
        workspace_id: int,
        agent_id: int | None = None,
        workflow_id: int | None = None,
        team_definition_id: int | None = None,
        model_options: dict[str, Any] | None = None,
    ) -> MessagePreview:
        """发言提交前的读（§8.1）：按准入同样的规则校验目标会话与模型选项，算出本次发言生效的模型选项，不写库。

        动作层据此在事务之外校验模型配置、决定是否执行 UserPromptSubmit（极速模式不执行）；随后的准入写按同样的
        规则复检并写入。session_id 为空表示准入时才建的新会话（Workflow）；Agent 与 Team 的新会话已由
        open_for_message 先建好。
        """
        session = self._message_target(
            session_id, user_id, workspace_id, agent_id, workflow_id, team_definition_id
        )
        values = self.model_option_values(
            session,
            user_id,
            workspace_id,
            model_options or {},
            workflow_id=workflow_id,
            team_definition_id=team_definition_id,
        )
        view = None
        extra: dict[str, Any] = {}
        if session is not None:
            view = self.view(session)
            extra = dict(view.extra or {})
        if values.provider_override is not None:
            extra["model_provider_override"] = values.provider_override
        if view is not None:
            view = replace(
                view,
                mode_slug=values.mode_slug,
                thinking_effort=values.thinking_effort,
                model_provider_id=values.model_provider_id,
                extra=extra,
            )
        options = ModelOptionsView(
            workspace_id=workspace_id,
            user_id=user_id,
            mode_slug=values.mode_slug,
            thinking_effort=values.thinking_effort,
            model_provider_id=values.model_provider_id,
            extra=dict(extra),
        )
        return MessagePreview(session=view, options=options)

    def _session_for_message(
        self,
        session_id: int | None,
        content: str,
        user_id: int,
        workspace_id: int,
        agent_id: int | None,
        workflow_id: int | None,
        team_definition_id: int | None,
    ) -> SessionRecord:
        """取或建本次消息所属会话并校验，不加会话行锁、不改状态。"""
        session = self._message_target(
            session_id, user_id, workspace_id, agent_id, workflow_id, team_definition_id
        )
        if session is not None:
            return session
        return self.create_from_first_message(
            content,
            user_id,
            workspace_id,
            agent_id,
            workflow_id,
            team_definition_id,
        )

    def _message_target(
        self,
        session_id: int | None,
        user_id: int,
        workspace_id: int,
        agent_id: int | None,
        workflow_id: int | None,
        team_definition_id: int | None,
    ) -> SessionRecord | None:
        """校验本次消息的目标：已有会话返回它，新会话（session_id 为空）返回 None。

        workflow_id 与 agent_id 语义互斥；会话一旦锁定 Workflow，后续每轮都复检其可运行性，
        且不允许切换（与 Agent 的锁定规则同构）。team_definition_id 与另两者互斥，新会话只写入该列，
        不能切换：Team 名单的校验与预建由运行时在同一事务里完成（这里引用 team_definition 域会成环）。
        已归档的会话不能再发消息。
        """
        # 局部导入：真实双向 Service 依赖，改顶层仍成环
        # agent.service -> tools.service -> harness.adapters.tools.builtin_provider
        # -> harness.adapters.tools.builtin.task
        # -> task.service -> session.service（workflow.service 经 agent.service 同样成环），
        # 待依赖倒置任务处理。
        from agent.service import AgentDefinitionService
        from workflow.service import WorkflowService

        if agent_id is not None and workflow_id is not None:
            raise AgentException.message("同一次请求不能同时指定Agent和Workflow", status_code=400)
        if team_definition_id is not None and (agent_id is not None or workflow_id is not None):
            raise AgentException.message(
                "同一次请求不能同时指定Team和Agent或Workflow",
                status_code=400,
            )
        if session_id is None:
            if agent_id is not None:
                AgentDefinitionService(self.db).require_runnable(agent_id, workspace_id)
            if workflow_id is not None:
                WorkflowService(self.db).require_runnable(workflow_id, workspace_id)
            return None
        session = self.get_required(session_id)
        if session.user_id != user_id or session.workspace_id != workspace_id:
            raise AgentException.message("会话不属于当前用户或工作区")
        if session.lifecycle == "archived":
            # 准入在推流前完成,冲突需以 HTTP 409 返回给客户端。
            raise AgentException.message(
                "会话当前不可执行",
                {"status": "archived"},
                status_code=409,
            )
        if agent_id is not None and agent_id != session.agent_id:
            raise AgentException.message("已有会话不能切换Agent", status_code=409)
        if workflow_id is not None and workflow_id != session.workflow_id:
            raise AgentException.message("已有会话不能切换Workflow", status_code=409)
        if team_definition_id is not None and team_definition_id != session.team_definition_id:
            raise AgentException.message("已有会话不能切换Team", status_code=409)
        if session.agent_id is not None:
            AgentDefinitionService(self.db).require_runnable(session.agent_id, workspace_id)
        if session.workflow_id is not None:
            WorkflowService(self.db).require_runnable(session.workflow_id, workspace_id)
        return session

    def ensure_lead_turn(self, session_id: int) -> tuple[WakeHint, ...]:
        """发给 lead 的队友消息（含空闲通知、关停回应）已写入：按入队握手交给活跃回合，或建 queued 回合（§8.3）。

        团队域在写入消息的同一事务里调用；返回新建回合的唤醒提示，由调用方随 Outcome 交回。
        """
        _, wake = self._ensure_lead_turn(self.get_required(session_id))
        return wake

    def _ensure_lead_turn(self, session: SessionRecord) -> tuple[UUID | None, tuple[WakeHint, ...]]:
        """入队握手的第 2～4 步：活跃回合取 KEY SHARE，有则由它认领；没有则在 SAVEPOINT 里认领输入建 queued
        回合，撞写者槽（另一个入队或终态刚建了回合）回滚到 SAVEPOINT 再看活跃回合。返回 (负责的回合, 提示)；
        纯队友输入被停放时回合为 None。"""
        for _ in range(ENQUEUE_ATTEMPTS):
            active = self.repo.lock_active_turn(session.id)
            if active is not None:
                return active, ()
            try:
                with self.db.begin_nested():
                    opened = self._open_turn(session, uuid4())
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

    def _open_turn(self, session: SessionRecord, turn_id: UUID) -> UUID | None:
        """认领未消费输入作起始消息，建 queued 回合（会话随之派生为 running）；没有可认领的输入时返回 None。

        纯队友输入在会话不收队友消息（Workflow、极速模式）、已归档或自动回合数到上限时停放（§8.4），
        等用户下次发言建的回合一并认领。同会话已有活跃回合时插入撞写者槽，抛 IntegrityError。
        """
        if session.lifecycle == "archived":
            return None
        team = _accepts_team_mail(session) and (
            self.repo.has_pending_input(session.id)
            or self.repo.team_turns_since_user(session.id) < settings.team_max_auto_turns
        )
        claimed = self._claim_inputs(session.id, team=team)
        if claimed is None:
            return None
        message = self.add_message(session.id, "user", UserMessage(text=claimed.text).to_content())
        turn = self.repo.insert_queued_turn(turn_id, session, message.id, claimed.origin)
        self.repo.bind_message_to_turn(message, turn.id)
        self._consume(claimed, turn.id, message.id)
        self.repo.touch(session)
        return turn.id

    def input_turn(self, input_id: int) -> UUID | None:
        """负责这条输入的回合（发言接口的流按它跟随）：已认领的是认领它的回合；还没认领的是会话的活跃回合，
        它或它的后继必然认领这条输入（I6）；没有活跃回合（会话已归档，或输入不存在）时为 None。"""
        record = self.repo.get_input(input_id)
        if record is None:
            return None
        if record.consumed_at is not None:
            return record.consumed_turn_id
        return self.repo.active_turn_id(record.session_id)

    def _open_successor(self, session: SessionRecord, turn_id: UUID) -> UUID | None:
        """终态脚本的后半段（§8.3）：同一事务认领未消费输入，有则建后继回合（确定性 ID），返回它；没建时为 None。

        重跑的终态收敛到同一个后继；写者槽已被占（另有活跃回合，它会认领这些输入）时不建。
        """
        successor = successor_turn_id(turn_id)
        if self.repo.get_turn(successor) is not None:
            return None
        try:
            with self.db.begin_nested():
                return self._open_turn(session, successor)
        except IntegrityError as exc:
            if not _writer_slot_taken(exc):
                raise
            return None

    def _claim_inputs(self, session_id: int, *, team: bool) -> ClaimedInputs | None:
        """按到达先后合并两类未消费输入（用户发言、发给 lead 的队友消息），FOR UPDATE SKIP LOCKED 取前
        INPUT_CLAIM_LIMIT 条，按正文累计 INPUT_CLAIM_MAX_CHARS 字截断（首条总取），渲染成一条 user 消息的正文：
        队友消息合成 <team-inbox> 块，用户发言原文（§8.2）。team 为 False 时只取用户发言。"""
        # 局部导入：team.service 顶层导入了本模块，改顶层会成环。
        from team.service import TeamService

        pending: list[tuple[Any, int, int, SessionInputRecord | LeadMail]] = [
            (item.created_at, 0, item.id, item)
            for item in self.repo.lock_pending_inputs(session_id, INPUT_CLAIM_LIMIT)
        ]
        if team:
            pending.extend(
                (mail.created_at, 1, mail.id, mail)
                for mail in TeamService(self.db).lock_lead_mail(session_id, INPUT_CLAIM_LIMIT)
            )
        pending.sort(key=lambda entry: entry[:3])
        chosen: list[SessionInputRecord | LeadMail] = []
        total = 0
        for *_, item in pending[:INPUT_CLAIM_LIMIT]:
            total += len(item.content)
            if chosen and total > INPUT_CLAIM_MAX_CHARS:
                break
            chosen.append(item)
        if not chosen:
            return None
        return ClaimedInputs(
            inputs=tuple(item for item in chosen if isinstance(item, SessionInputRecord)),
            mails=tuple(item for item in chosen if not isinstance(item, SessionInputRecord)),
            text=_render_inputs(chosen),
        )

    def _consume(self, claimed: ClaimedInputs, turn_id: UUID, message_id: int) -> None:
        """认领即入史：输入记下入史的轮次与消息，队友消息标已读，与入史的消息同一次提交。"""
        from team.service import TeamService

        if claimed.inputs:
            self.repo.mark_inputs_consumed(list(claimed.inputs), turn_id, message_id)
        if claimed.mails:
            TeamService(self.db).mark_lead_mail_read([mail.id for mail in claimed.mails])

    def claim_round_inputs(
        self,
        session_id: int,
        turn_id: UUID,
        *,
        team: bool,
        stream_offset: int | None,
    ) -> RoundInputs:
        """轮次边界（§8.2）：认领未消费输入合并成一条 user 消息入史，阶段 → model，同一次提交；
        超出限额的留给下一个边界或终态脚本。team 为 False（极速模式）时只认领用户发言。"""
        claimed = self._claim_inputs(session_id, team=team)
        if claimed is None:
            self.repo.set_turn_phase(turn_id, "model")
            return RoundInputs(user_inputs=0, team_mails=0)
        message_id = self.append_turn_message(
            session_id,
            turn_id,
            "user",
            UserMessage(text=claimed.text).to_content(),
            phase="model",
            stream_offset=stream_offset,
        )
        self._consume(claimed, turn_id, message_id)
        return RoundInputs(
            user_inputs=len(claimed.inputs),
            team_mails=len(claimed.mails),
            message_id=message_id,
            input_ids=tuple(item.id for item in claimed.inputs),
            client_input_ids=tuple(item.client_input_id for item in claimed.inputs),
        )

    def pending_inputs(self, session_id: int) -> list[PendingInput]:
        """排队中、还没被认领的用户发言（P3 的「排队中」），按到达先后；带负责它们的回合。"""
        records = self.repo.list_pending_inputs(session_id)
        if not records:
            return []
        turn_id = self.repo.active_turn_id(session_id)
        return [
            PendingInput(
                input_id=record.id,
                client_input_id=record.client_input_id,
                session_id=record.session_id,
                turn_id=turn_id,
                content=record.content,
                created_at=record.created_at,
            )
            for record in records
        ]

    def turn_summaries(self, session_id: int) -> list[TurnSummary]:
        """会话的回合按起始消息先后，带各自账本里结果未知的调用（含其下子代理、Workflow 成员的，P2）。"""
        turns = self.repo.list_session_turns(session_id)
        unknown = ToolService(self.db).unknown_calls([turn.id for turn in turns])
        return [
            TurnSummary(
                turn_id=turn.id,
                status=turn.status,
                started_message_id=turn.started_message_id,
                created_at=turn.created_at,
                unknown_calls=tuple(unknown.get(turn.id, ())),
            )
            for turn in turns
        ]

    def message_inputs(self, message_ids: list[int]) -> dict[int, list[tuple[int, str | None]]]:
        """这些消息认领入史的用户发言：消息 ID → (输入 ID, 客户端发言ID)（按到达先后）；没有认领输入的消息不在其中。"""
        return self.repo.inputs_by_message(message_ids)

    @staticmethod
    def resolve_effective_workflow_id(
        requested_workflow_id: int | None,
        session: SessionRecord | None,
    ) -> int | None:
        """本次消息实际生效的 Workflow：请求体的 workflow_id 或会话已锁定的 workflow_id。

        会话锁定 Workflow 后前端不再带 workflow_id，只看请求体会让第二轮静默退回普通 Agent
        路径且不报错；发消息入口必须以本方法的结果作为分发判据。
        """
        if requested_workflow_id is not None:
            return requested_workflow_id
        if session is None:
            return None
        return session.workflow_id

    def get_turn(self, turn_id: UUID) -> SessionTurnRecord | None:
        """查询交互轮次，不存在时返回 None；需要报错时用 get_turn_required。"""
        return self.repo.get_turn(turn_id)

    def started_text(self, turn_id: UUID) -> str:
        """回合起始用户消息的正文（Workflow 编排的输入）。"""
        turn = self.get_turn_required(turn_id)
        message = self.repo.get_message(turn.started_message_id)
        if message is None or not isinstance(message.content, str):
            raise AgentException.message("交互轮次缺少起始用户消息", {"turn_id": str(turn_id)})
        return message.content

    def get_turn_required(self, turn_id: UUID) -> SessionTurnRecord:
        """查询交互轮次，不存在时抛出业务错误。"""
        turn = self.repo.get_turn(turn_id)
        if turn is None:
            raise AgentException.message("交互轮次不存在")
        return turn

    def add_message(
        self,
        session_id: int,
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
        stream_offset 是执行体写入时事件流已折叠到的 offset（落库水位，§13.2），执行之外写入时为空。
        """
        token_estimate = len(str(content)) // 4
        return self.repo.add_message(
            session_id,
            role,
            content,
            token_estimate,
            turn_id=turn_id,
            provider=provider,
            model=model,
            stream_offset=stream_offset,
        )

    def list_messages(self, session_id: int) -> list[SessionMessage]:
        """查询指定会话的消息历史。"""
        self.get_required(session_id)
        return self.repo.list_messages(session_id)

    def list_messages_in_flight(self, session_id: int) -> list[tuple[SessionMessage, bool]]:
        """会话消息历史，每条带上是否属于执行中的运行（§13.4、P3）。

        执行中按所属轮次的租约现算（数据库时钟），不落库；死掉的运行租约已过期，它留下的消息读作终稿。
        """
        messages = self.list_messages(session_id)
        states = self.repo.turn_states(
            {message.turn_id for message in messages if message.turn_id is not None}
        )
        return [
            (message, message.turn_id in states and states[message.turn_id][1])
            for message in messages
        ]

    def list_messages_for_extraction(
        self,
        session_id: int,
        *,
        through_message_id: int,
        required_message_ids: tuple[int, int],
        limit: int,
    ) -> list[SessionMessage]:
        """读取记忆提取窗口：水位之前最近的消息，固定保留本轮起止消息。

        供 memory 域的提取任务跨域读取；会话与轮次的存在性和归属由调用方先行确认，这里不重复查询。
        """
        return self.repo.list_messages_for_extraction(
            session_id,
            through_message_id=through_message_id,
            required_message_ids=required_message_ids,
            limit=limit,
        )

    def load_context(self, session_id: int) -> list[dict[str, Any]]:
        """按“有效快照 + 水位后消息”加载可恢复的会话上下文。"""
        self.get_required(session_id)
        snapshot = self.repo.latest_snapshot(session_id)
        context: list[dict[str, Any]] = []
        snapshot_through_id: int | None = None
        if snapshot is not None:
            context.extend(deepcopy(snapshot.messages))
            snapshot_through_id = snapshot.through_message_id

        # 快照已覆盖到 snapshot_through_id，之后的消息逐条追加。
        messages = self.repo.list_messages_range(
            session_id,
            after_message_id=snapshot_through_id,
        )
        context.extend(self._messages_to_context(messages))
        return context

    def _context_for_turn(
        self,
        turn: SessionTurnRecord,
        snapshot: SessionSnapshot | None,
        rendered_memories: str | None,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int | None]:
        """分别加载可压缩历史和必须原样保留的本轮上下文，返回 (history, current, through_message_id)。

        through_message_id 是 history 覆盖到的最后一条消息 ID，供压缩写快照作水位；既无快照也无历史消息时为 None。
        """
        # 1. 历史 = 最新有效快照 + 快照水位之后、本轮起始消息之前的消息。
        history: list[dict[str, Any]] = []
        snapshot_through_id: int | None = None
        if snapshot is not None:
            history = deepcopy(snapshot.messages)
            snapshot_through_id = snapshot.through_message_id

        history_messages = self.repo.list_messages_range(
            turn.session_id,
            after_message_id=snapshot_through_id,
            before_message_id=turn.started_message_id,
        )
        history.extend(self._history_context(history_messages))

        # 2. 当前轮次的全部消息：记忆只拼到本轮起始的用户消息上；本轮认领的输入带的 UserPromptSubmit 附加上下文
        #    拼到各自入史的那条消息之后（§8.1），只进本回合的请求，之后的回合把它们当历史、不再拼。
        current_messages = self.repo.list_messages_range(
            turn.session_id,
            turn_id=turn.id,
        )
        current = self._messages_to_context(
            current_messages,
            additional_contexts=self.repo.input_contexts(
                [message.id for message in current_messages if message.role == "user"]
            ),
            rendered_memories_message_id=turn.started_message_id,
            rendered_memories=rendered_memories,
        )
        # 3. 历史水位：有快照后的消息取最后一条，否则沿用快照自身的水位。
        if history_messages:
            through_message_id = history_messages[-1].id
        else:
            through_message_id = snapshot_through_id
        return history, current, through_message_id

    def _history_context(self, messages: list[SessionMessage]) -> list[dict[str, Any]]:
        """历史消息转成上下文：跳过其他执行中运行的消息（写者槽保证正常不会命中，纵深防御，§13.4）；
        没有正常完成的回合在它已落库的内容之后加一句未完成标记，只进请求不落库（§13.3）。"""
        states = self.repo.turn_states(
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

    def save_compact_snapshot(
        self,
        session_id: int,
        messages: list[dict[str, Any]],
        summary: str,
        through_message_id: int,
    ) -> SessionSnapshot:
        """写入一份压缩快照：此后加载上下文时以它替换 through_message_id 及之前的消息。

        messages 是压缩后的中立消息，summary 是摘要正文；只 flush 不提交，随调用方事务生效。
        """
        return self.repo.add_snapshot(
            session_id,
            messages,
            summary,
            through_message_id=through_message_id,
        )

    def _messages_to_context(
        self,
        messages: list[SessionMessage],
        *,
        additional_contexts: Mapping[int, list[str]] | None = None,
        rendered_memories_message_id: int | None = None,
        rendered_memories: str | None = None,
    ) -> list[dict[str, Any]]:
        """把持久化消息转换为中立上下文，可对指定消息创建临时请求副本。

        additional_contexts 按消息 ID 给出要追加在正文之后的附加上下文（多条按到达先后，段间空一行）。

        三类角色均原样透出库中的中立形状（user 纯文本、assistant 中立块数组、
        tool 为 ToolResult dict），不做任何 provider wire 编码——
        编码（含 Anthropic 的连续工具结果合并）由各 LLM Client 的出站翻译私有完成。
        deepcopy 隔离 ORM 可变字段：下游压缩会原地改写上下文，不得写回落库对象。
        """
        context: list[dict[str, Any]] = []
        for message in messages:
            if message.role not in {"user", "assistant", "tool"}:
                continue
            content = deepcopy(message.content)
            if (
                message.id == rendered_memories_message_id
                and rendered_memories
                and isinstance(content, str)
            ):
                content = f"{rendered_memories}\n\n{content}"
            extras = (additional_contexts or {}).get(message.id)
            if extras and isinstance(content, str):
                joined = "\n\n".join(extras)
                content = f"{content}\n\n{joined}"
            context.append({"role": message.role, "content": content})
        return context

    def _summarize_title(self, content: str) -> str:
        """从首条消息生成一个简短会话标题。"""
        normalized = " ".join(content.strip().split())
        if not normalized:
            return "新会话"
        if len(normalized) <= 24:
            return normalized
        return f"{normalized[:24].rstrip()}..."

    # ---- 执行租约(run 即 turn):事务由调用方提交,本层只做校验与写入 ----

    def renew_turn_lease(self, turn_id: UUID, owner: str, lease_seconds: float) -> bool:
        """心跳续约;返回 False 表示租约已不属于 owner。"""
        return self.repo.renew_turn_lease(turn_id, owner, lease_seconds)

    def reserve_turn_offsets(self, turn_id: UUID, owner: str, count: int) -> int:
        """在租约内预留连续 offset,返回首个;租约丢失时抛 LeaseLostError。"""
        first = self.repo.reserve_turn_offsets(turn_id, owner, count)
        if first is None:
            raise LeaseLostError("执行租约已失效", {"turn_id": str(turn_id)})
        return first

    def verify_turn_lease(self, turn_id: UUID, owner: str) -> None:
        """只读校验租约归属,供高频的取消可见性检查使用。"""
        if self.repo.get_turn_lease_owner(turn_id) != owner:
            raise LeaseLostError("执行租约已失效", {"turn_id": str(turn_id)})

    def lock_owned_turn(
        self,
        session_id: int,
        turn_id: UUID,
        owner: str,
    ) -> tuple[SessionRecord, SessionTurnRecord]:
        """锁住轮次行（FOR UPDATE）并确认租约仍属于 owner,供执行方提交终态前隔离。

        只锁轮次行、不锁会话行：所有终态都先锁轮次、再刷新会话的最后活跃时间，与终态脚本、取消、调度器认领的
        加锁顺序一致。
        """
        turn = self.repo.get_turn_for_update(turn_id)
        if turn is None or turn.session_id != session_id or turn.lease_owner != owner:
            raise LeaseLostError("执行租约已失效", {"turn_id": str(turn_id)})
        return self.get_required(session_id), turn

    def finish_turn_execution(
        self,
        session_id: int,
        turn_id: UUID,
        owner: str,
        *,
        partial: list[MessageDraft] | None = None,
        cancelled: bool = False,
        hand_back: bool = False,
    ) -> TurnTermination | None:
        """持有者收尾:为 run_end 分配 offset;仍是 running 时按中断收尾,或交还租约。

        hand_back(进程关闭)且仍是 running:只把租约到期时间置为当前,返回 None,不写终态与 run_end;
        其他进程的调度器随即按最后提交的阶段续跑(§6.3)。
        其余仍是 running 说明执行被取消或中途退出:执行体按步落库,同一事务里只补写落库水位之后的在途内容(partial),
        再给悬空的 tool_use 补配对结果、账本里执行中的记录改 unknown,轮次 interrupted
        (cancelled 即用户取消,终态原因 user_cancelled,会话派生为 idle;其余终态原因 failed,会话派生为 failed),
        有未消费输入时建后继回合。
        租约在 run_end 写入 Stream 之后才由 release_turn_lease 清除,
        保证下一次执行的事件一定排在本次 run_end 之后。
        """
        session, turn = self.lock_owned_turn(session_id, turn_id, owner)
        if hand_back and turn.status == "running":
            self.repo.hand_back_turn_lease(turn_id, owner)
            return None
        successor: UUID | None = None
        status = turn.status
        if turn.status == "running":
            self._save_partial(turn, partial or [])
            self._pair_dangling(turn, cancelled=cancelled)
            reason = "user_cancelled" if cancelled else "failed"
            successor = self._close_turn(session, turn, "interrupted", reason)
            status = turn.status
        # 本次执行以挂起结束，用户的决定已先于收尾提交（轮次已回到待认领，§11.2）：run_end 仍按挂起写，
        # 租约清除之后提示调度器认领，由下一次执行接着跑。
        requeued = turn.status == "queued"
        if requeued:
            status = "awaiting_interaction"
        offset = self.reserve_turn_offsets(turn_id, owner, 1)
        return TurnTermination(
            turn.id,
            session.id,
            status,
            self.status_of(session),
            offset,
            successor_turn_id=successor,
            requeued=requeued,
        )

    def _save_partial(self, turn: SessionTurnRecord, drafts: list[MessageDraft]) -> None:
        """按顺序补写取消时在途的消息:在锁内读落库水位,不大于水位的已经落库,丢弃(§13.2)。

        provider/model 未知,成本归因留空。
        """
        for draft in drafts_after(drafts, self.repo.turn_watermark(turn.id)):
            self.add_message(turn.session_id, draft.role, draft.content, turn_id=turn.id)

    def release_turn_lease(self, turn_id: UUID, owner: str) -> None:
        """清除 owner 自己的租约;已被他人清除时为空操作。"""
        self.repo.clear_turn_lease(turn_id, owner=owner)

    def lock_turn_for_cancel(
        self,
        session_id: int,
        turn_id: UUID,
    ) -> tuple[SessionRecord, SessionTurnRecord]:
        """用户取消的前半段:锁住轮次行(FOR UPDATE)并校验可取消,返回会话与锁住的轮次。

        停止按钮对任何未终结的轮次都有效(P1,2026-11-20 拍板):待调度器认领的(queued,含人工交互已决定、待认领的)、
        running 的(不论租约是否有效——租约过期、等调度器续跑的同样停止,锁内收尾之后调度器不再认领它,残留的持有者
        之后的写在围栏处失租)与等人的(awaiting_interaction)。已结束的轮次 409。
        租约有效但轮次已走到终态(持有者收尾还没清租约)时只停止执行,不改业务状态(finish_turn_cancel)。
        调用方在同一事务里持锁读取半截回答后收尾:等人的轮次与暂停点取消同一条收尾(runtime/scripts/interaction.py),
        其余调 finish_turn_cancel。
        """
        found = self.repo.get_turn_lease_state(turn_id, for_update=True)
        # 轮次不属于该会话时同样按不存在处理，不暴露其他会话的轮次。
        if found is None or found[0].session_id != session_id:
            raise AgentException.message("交互轮次不存在", status_code=404)
        turn, executing = found
        if turn.status in TURN_ACTIVE_STATUSES or executing:
            return self.get_required(session_id), turn
        raise AgentException.message("该轮次没有执行中的任务", status_code=409)

    def finish_turn_cancel(
        self,
        session: SessionRecord,
        turn: SessionTurnRecord,
        partial: list[MessageDraft],
    ) -> TurnTermination:
        """用户取消的后半段:清除租约并为 run_end 分配 offset。

        running(执行中,或租约已过期、等调度器续跑) → 补写落库水位之后的 partial(在途内容)、悬空的 tool_use
        补「已取消」结果、turn=interrupted(终态原因 user_cancelled,会话派生为 idle),与前半段同一事务;还没被认领的
        queued 轮次直接 interrupted;停止不停放队列:
        有未消费输入时同一事务建后继回合(P1)。已 completed 但仍在收尾等情况只停止执行,不改业务状态,
        partial 不写。持有者此后提交终态时会在 lock_owned_turn 处被隔离,不会重复写入。
        等人的轮次不走这里:暂停点与请求要一并取消,由交互域的收尾脚本处理。
        """
        if turn.status == "awaiting_interaction":
            raise AgentException.message(
                "等待人工交互的轮次须连同暂停点一起停止", {"turn_id": str(turn.id)}
            )
        if turn.status == "running":
            self._save_partial(turn, partial)
        if turn.status in {"running", "queued"}:
            # 已决定、待认领的回合也有悬空的 tool_use（挂起时那一批），同样补「已取消」配对。
            self._pair_dangling(turn, cancelled=True)
        offset = self.repo.clear_turn_lease(turn.id, reserve_offset=True)
        if offset is None:
            raise AgentException.message("交互轮次不存在", status_code=404)
        successor: UUID | None = None
        if turn.status in {"running", "queued"}:
            successor = self._close_turn(session, turn, "interrupted", "user_cancelled")
        return TurnTermination(
            turn.id,
            session.id,
            turn.status,
            self.status_of(session),
            offset,
            successor_turn_id=successor,
        )

    def complete_workflow_turn(
        self,
        session_id: int,
        turn_id: UUID,
        final: AssistantReply,
    ) -> tuple[WakeHint, ...]:
        """Workflow 回合完成（终态脚本，调用方带 terminal 围栏）：最终回复落库、写终态并建后继。"""
        message_id = self.append_turn_message(
            session_id,
            turn_id,
            "assistant",
            final.content,
            phase=None,
            provider=final.provider,
            model=final.model,
            stream_offset=final.stream_offset,
        )
        turn = self._lock_turn(turn_id)
        return successor_wake(
            self._close_turn(
                self.get_required(session_id), turn, "completed", "completed", message_id
            )
        )

    def end_workflow_turn(
        self, session_id: int, turn_id: UUID, end_reason: str
    ) -> tuple[WakeHint, ...]:
        """Workflow 回合失败（failed）或成员结果未知、需要人工处理（needs_attention）：终态脚本，调用方带 terminal
        围栏。Workflow 回合的历史里没有 tool_use，成员子运行账本里仍在执行中的意图改 unknown（§6.3）。"""
        turn = self._lock_turn(turn_id)
        ToolService(self.db).close_run(turn.id, INTERRUPTED_TOOL_RESULT)
        status = "needs_attention" if end_reason == "needs_attention" else "failed"
        return successor_wake(
            self._close_turn(self.get_required(session_id), turn, status, end_reason)
        )

    def cancel_interaction_turn(self, turn_id: UUID, end_reason: str) -> UUID | None:
        """等人的回合被中断（取消暂停点、取消提问、停止按钮）：本批里其余悬空的 tool_use 补「已取消」配对（I8，
        目标调用已由调用方写了结果），轮次 interrupted（终态原因由入口给出：交互取消 interaction_cancelled，
        停止按钮 user_cancelled；会话都派生为 idle）；有未消费输入（等待审批期间排队的发言）时建后继回合。
        返回后继回合（没建时为 None）。"""
        turn = self.repo.get_turn_for_update(turn_id)
        if turn is None:
            raise AgentException.message("交互轮次不存在")
        self._pair_dangling(turn, cancelled=True)
        return self._close_turn(
            self.get_required(turn.session_id), turn, "interrupted", end_reason
        )

    def release_turn_for_detached_end(
        self,
        session: SessionRecord,
        turn: SessionTurnRecord,
        *,
        successor_turn_id: UUID | None,
        closing: tuple[BusEvent, ...] = (),
    ) -> TurnTermination:
        """执行之外改了轮次终态(如交互取消)时,清除残留租约并为补写的 run_end 分配 offset;successor_turn_id 是写
        终态的同一事务建出的后继回合(必填,随终态交回);closing 是请求路径在 run_end 之前补写的收尾事件,它们的
        offset 紧排在 run_end 之前(TurnTermination.offset 减去条数起),随终态一并交回,条数与事件不会对不上。

        调用方须已锁住轮次并写好终态。offset 由与租约预留同一行的原子 UPDATE 分配,不与任何写入者重复;
        残留的持有者(挂起后正在收尾的执行)随后在 offset 校验或 lock_owned_turn 处被隔离,不再写入。
        """
        offset = self.repo.clear_turn_lease(turn.id, reserve_offset=True, closing=len(closing))
        if offset is None:
            raise AgentException.message("交互轮次不存在", status_code=404)
        return TurnTermination(
            turn.id,
            session.id,
            turn.status,
            self.status_of(session),
            offset,
            successor_turn_id=successor_turn_id,
            closing=closing,
        )

    def _close_turn(
        self,
        session: SessionRecord,
        turn: SessionTurnRecord,
        status: str,
        end_reason: str,
        completed_message_id: int | None = None,
    ) -> UUID | None:
        """轮次走到终态的唯一写法：先锁轮次行（FOR UPDATE，与入队握手的 KEY SHARE 冲突，§8.3），写终态（会话的
        运行态随之派生）、刷新会话的最后活跃时间，再在同一事务里认领未消费输入建后继回合，返回它（没建时为 None）。
        终态原因不影响后继判断（停止不停放队列，P1）。"""
        # 局部导入：interaction.service、team.service 顶层导入了本模块，改顶层会成环。
        from interaction.service import InteractionService
        from team.service import TeamService

        self.repo.get_turn_for_update(turn.id)
        if status == "completed":
            self.repo.update_turn_status(turn, "completed", completed_message_id)
            turn.end_reason = end_reason
        else:
            self.repo.end_turn(turn, status, end_reason)
        # 已决定、还没执行完的暂停点随轮次终结（失败、需要人工处理、被停止），续跑状态不会再被执行。
        InteractionService(self.db).end_turn_suspensions(turn.id)
        # 其下还在 running 的子运行（一次性子代理、Workflow 成员）随根运行终结（§13.1）。
        TeamService(self.db).interrupt_subagent_runs(turn.id)
        if session.lifecycle != "archived":
            self.repo.touch(session)
        return self._open_successor(session, turn.id)

    # ---- lead 回合的执行体（docs/short-transaction-design.md §6.2）：经 runtime/scripts/turn.py 的事务脚本 ----

    def turn_start(self, session_id: int, turn_id: UUID) -> TurnStart:
        """执行体开始或续跑时的现场；轮次不属于该会话时按不存在处理。"""
        session = self.get_required(session_id)
        turn = self.get_turn_required(turn_id)
        if turn.session_id != session.id:
            raise AgentException.message("交互轮次不存在", status_code=404)
        messages = tuple(
            TurnMessage(message.id, message.role, deepcopy(message.content))
            for message in self.repo.list_turn_messages(turn.id)
        )
        return TurnStart(
            session=self.view(session),
            turn=turn_view(turn),
            phase=turn.phase,
            attempt=turn.attempt,
            messages=messages,
            watermark=self.repo.turn_watermark(turn.id),
        )

    def append_turn_message(
        self,
        session_id: int,
        turn_id: UUID,
        role: str,
        content: Any,
        *,
        phase: str | None,
        provider: str | None = None,
        model: str | None = None,
        stream_offset: int | None = None,
    ) -> int:
        """往本回合追加一条消息，phase 非空时同一次写推进阶段，返回消息 ID。"""
        message = self.add_message(
            session_id,
            role,
            content,
            turn_id=turn_id,
            provider=provider,
            model=model,
            stream_offset=stream_offset,
        )
        if phase is not None:
            self.repo.set_turn_phase(turn_id, phase)
        return message.id

    def set_turn_phase(self, turn_id: UUID, phase: str) -> None:
        self.repo.set_turn_phase(turn_id, phase)

    def stamp_turn_result(self, turn_id: UUID, tool_use_id: str, offset: int | None) -> ToolResult:
        """执行体在事件流里补发本回合已有的结果行（人工交互的决定写下的）：结果行记下补发事件的 offset 作为
        落库水位（§13.2），返回这条结果；没有事件流时 offset 为空，不改。"""
        for message in reversed(self.repo.list_turn_messages(turn_id)):
            if message.role != "tool":
                continue
            result = ToolResult.from_content(message.content)
            if result.tool_call_id != tool_use_id:
                continue
            if offset is not None:
                message.stream_offset = offset
                self.db.flush()
            return result
        raise AgentException.message(
            "本回合缺少该工具调用的结果", {"turn_id": str(turn_id), "tool_use_id": tool_use_id}
        )

    def turn_context(self, turn_id: UUID, rendered_memories: str | None) -> TurnContext:
        """一轮的上下文与读到的最新快照：压缩在事务外调模型，写回以这份快照为基线（§12）。"""
        turn = self.get_turn_required(turn_id)
        snapshot = self.repo.latest_snapshot(turn.session_id)
        history, current, through_message_id = self._context_for_turn(
            turn, snapshot, rendered_memories
        )
        return TurnContext(
            history=history,
            current=current,
            through_message_id=through_message_id,
            snapshot_id=snapshot.id if snapshot is not None else None,
        )

    def save_compact_snapshot_if_current(
        self,
        session_id: int,
        base_snapshot_id: int | None,
        messages: list[dict[str, Any]],
        summary: str,
        through_message_id: int,
    ) -> bool:
        """条件写回压缩快照：会话最新快照仍是读上下文时的基线才写，否则丢弃本次结果（另一处已压缩过）。"""
        latest = self.repo.latest_snapshot(session_id)
        current_id = latest.id if latest is not None else None
        if current_id != base_snapshot_id:
            return False
        self.save_compact_snapshot(session_id, messages, summary, through_message_id)
        return True

    def suspend_turn(self, session_id: int, turn_id: UUID) -> SessionRecord:
        """挂起等人：轮次进入 awaiting_interaction（会话随之派生为同值），阶段同值；返回会话。

        挂起是一次干净的停顿（状态已提交、租约随后交还），执行尝试次数清零：恢复后的认领从头计数，
        审批多的回合不会因累计的认领次数被误判为反复崩溃（crash_loop）。
        """
        session = self.get_required(session_id)
        turn = self.get_turn_required(turn_id)
        self.repo.touch(session)
        self.repo.update_turn_status(turn, "awaiting_interaction")
        self.repo.set_turn_phase(turn_id, "awaiting_interaction")
        turn.attempt = 0
        self.db.flush()
        return session

    def finish_interaction_batch(self, turn_id: UUID) -> None:
        """决定之后的执行把挂起时那一批工具处理完：阶段推进到 tools（下一个轮次边界推进到 model）。
        轮次已由调度器认领进入 running，会话随决定回到执行中，这里不再改状态。"""
        self.repo.set_turn_phase(turn_id, "tools")

    def complete_turn(
        self,
        session_id: int,
        turn_id: UUID,
        completed_message_id: int,
    ) -> tuple[WakeHint, ...]:
        """回合完成：轮次 completed（带最终助手消息）、终态原因 completed，会话回到 idle；
        越过最后一个轮次边界才到的输入由后继回合认领（§8.3），返回它的唤醒提示。"""
        turn = self._lock_turn(turn_id)
        return successor_wake(
            self._close_turn(
                self.get_required(session_id), turn, "completed", "completed", completed_message_id
            )
        )

    def fail_turn(self, session_id: int, turn_id: UUID) -> tuple[WakeHint, ...]:
        """回合失败：已落库的部分保留，悬空的工具调用补配对结果，轮次 failed，会话 failed（可再发言）。"""
        turn = self._lock_turn(turn_id)
        self._pair_dangling(turn)
        return successor_wake(
            self._close_turn(self.get_required(session_id), turn, "failed", "failed")
        )

    def abandon_turn(
        self, session_id: int, turn_id: UUID, uncertain_tool_use_id: str
    ) -> tuple[WakeHint, ...]:
        """续跑遇到结果未知且不可重放的调用：转需要人工处理（§6.3、P2）。

        这个调用配对「结果未知，未自动重试」，同一条消息里其后的配对「未执行」；needs_attention 不占写者槽，
        会话按失败处理，用户可以接着发言。
        """
        turn = self._lock_turn(turn_id)
        self._pair_dangling(turn, uncertain_tool_use_id=uncertain_tool_use_id)
        return successor_wake(
            self._close_turn(
                self.get_required(session_id), turn, "needs_attention", "needs_attention"
            )
        )

    def _lock_turn(self, turn_id: UUID) -> SessionTurnRecord:
        turn = self.repo.get_turn_for_update(turn_id)
        if turn is None:
            raise AgentException.message("交互轮次不存在")
        return turn

    def _pair_dangling(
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
            for message in self.repo.list_turn_messages(turn.id)
        ]
        _, dangling = dangling_tool_calls(rows)
        caller = ToolCaller.lead(turn.id)
        tools = ToolService(self.db)
        entries = tools.ledger_entries(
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
            self.add_message(turn.session_id, "tool", result.to_content(), turn_id=turn.id)
        message = CANCELLED_TOOL_OUTPUT if cancelled else INTERRUPTED_TOOL_RESULT
        tools.close_run(turn.id, message)

    def claim_turns(
        self,
        owners: Sequence[str],
        lease_seconds: float,
        max_attempts: int,
    ) -> TurnClaims:
        """调度器认领（§9）：待认领的回合就地认领（进入 running、阶段 preparing）交给执行体从头跑；租约过期的
        执行中回合（持有者崩溃、失联或进程关闭交还）就地认领，由执行体按最后提交的阶段续跑（§6.3）。

        人工交互已决定的回合（queued、阶段 awaiting_interaction）认领后由执行体接着执行挂起时那一批工具
        （TurnClaim.interaction，§11.3）；它的执行中途失联同样按租约过期续跑，执行体看到暂停点仍在 resuming 就从
        本批接着执行，账本保证已批准的工具至多一次。
        Workflow 回合同样按租约过期续跑（编排逐步落库：已完成的成员取回结果、路由按已落库的决策，§13.1）。
        不在这里续跑而就地收尾的（run_end 由调用方补写）：执行尝试到上限的按 crash_loop 失败；没有持有者的遗留
        running 回合按中断收尾；挂起已提交、写出 run_end 之前失联（awaiting_interaction 而租约过期）的只清租约、
        补写 run_end，等用户决定。
        收尾时有未消费输入同样建后继回合，提示随终态交回。
        """
        claims: list[TurnClaim] = []
        terminations: list[TurnTermination] = []
        available = iter(owners)
        for turn, workflow_id in self.repo.lock_claimable_turns(len(owners)):
            if turn.status == "awaiting_interaction":
                terminations.append(self._release_stale_interaction(turn))
                continue
            interaction = turn.status == "queued" and turn.phase == "awaiting_interaction"
            fresh = turn.status == "queued" and not interaction
            if turn.status == "running" and turn.lease_owner is None:
                terminations.append(self._stop(turn, "interrupted", "failed"))
                continue
            if turn.attempt >= max_attempts:
                terminations.append(self._stop(turn, "failed", "crash_loop"))
                continue
            owner = next(available)
            offset = self.repo.claim_turn_lease(turn.id, owner, lease_seconds)
            if offset is None:
                continue
            claims.append(
                TurnClaim(
                    turn_id=turn.id,
                    session_id=turn.session_id,
                    user_id=turn.user_id,
                    workspace_id=turn.workspace_id,
                    owner=owner,
                    attempt=turn.attempt + 1,
                    start_offset=offset,
                    fresh=fresh,
                    interaction=interaction,
                    origin=turn.origin,
                    workflow_id=workflow_id,
                )
            )
        return TurnClaims(tuple(claims), tuple(terminations))

    def _stop(self, turn: SessionTurnRecord, status: str, end_reason: str) -> TurnTermination:
        """调度器就地收尾：补齐悬空调用的配对结果，写终态并建后继，清租约并为补写的 run_end 分配 offset。"""
        session = self.get_required(turn.session_id)
        self._pair_dangling(turn)
        successor = self._close_turn(session, turn, status, end_reason)
        offset = self.repo.clear_turn_lease(turn.id, reserve_offset=True)
        assert offset is not None
        return TurnTermination(
            turn.id,
            session.id,
            turn.status,
            self.status_of(session),
            offset,
            successor_turn_id=successor,
        )

    def _release_stale_interaction(self, turn: SessionTurnRecord) -> TurnTermination:
        """挂起已提交、持有者写出 run_end 之前失联：挂起本来就不该持租约，清掉它并为补写的 run_end 分配 offset。"""
        session = self.get_required(turn.session_id)
        offset = self.repo.clear_turn_lease(turn.id, reserve_offset=True)
        assert offset is not None
        return TurnTermination(turn.id, session.id, turn.status, self.status_of(session), offset)

    def get_turn_execution(self, turn_id: UUID) -> TurnExecutionState | None:
        """读取轮次的业务状态与执行状态;轮次不存在时返回 None。"""
        found = self.repo.get_turn_lease_state(turn_id)
        if found is None:
            return None
        turn, executing = found
        return self._execution_state(turn, executing)

    def get_session_turn_execution(
        self,
        session_id: int,
        turn_id: UUID,
    ) -> TurnExecutionState:
        """读取属于指定会话的轮次执行状态,不属于时按不存在处理。"""
        state = self.get_turn_execution(turn_id)
        if state is None or state.session_id != session_id:
            raise AgentException.message("交互轮次不存在", status_code=404)
        return state

    def get_active_turn(self, session_id: int) -> TurnExecutionState | None:
        """会话最新一轮的状态与是否有执行中的任务;尚无轮次时返回 None。"""
        found = self.repo.get_latest_turn_lease_state(session_id)
        if found is None:
            return None
        turn, executing = found
        return self._execution_state(turn, executing)

    @staticmethod
    def _execution_state(turn: SessionTurnRecord, executing: bool) -> TurnExecutionState:
        return TurnExecutionState(
            turn_id=turn.id,
            session_id=turn.session_id,
            status=turn.status,
            executing=executing,
            last_event_offset=turn.last_event_offset,
        )


# ---------- 事务脚本：HTTP 接口与 SSE 跟随经工作单元网关执行，交回值对象 ----------


@dataclass(frozen=True)
class MessageRequest:
    """发言接口的前置校验输入：session_id 为空表示新会话。"""

    session_id: int | None
    user_id: int
    workspace_id: int
    agent_id: int | None
    workflow_id: int | None
    team_definition_id: int | None


def check_message_target(db: Session, request: MessageRequest) -> int | None:
    """发言准入之前的读校验，返回本次实际生效的 Workflow（分发判据）。

    已有会话：只有创建者能继续发消息，且不能借本次请求切换已绑定的 Agent / Workflow / Team。新会话带 Workflow：
    前置校验它可运行，让 404 / 409 走普通 JSON 错误响应，而不是进入流式生产者后只留日志；准入里还会再校验一次。
    """
    session = None
    if request.session_id:
        session = SessionService(db).require_write_access(
            request.session_id, request.user_id, request.workspace_id
        )
        if request.agent_id is not None and request.agent_id != session.agent_id:
            raise AgentException.message("已有会话不能切换Agent", status_code=409)
        # 与 Agent 的规则同构；会话已锁定 Agent 时再带 workflow_id 同样视为切换。
        if request.workflow_id is not None and request.workflow_id != session.workflow_id:
            raise AgentException.message("已有会话不能切换Workflow", status_code=409)
        # 只在请求带了 Team 时才读会话上的 Team：会话建立后不能再绑定或切换 Team。
        if (
            request.team_definition_id is not None
            and request.team_definition_id != session.team_definition_id
        ):
            raise AgentException.message("已有会话不能切换Team", status_code=409)
    elif request.workflow_id is not None:
        # 局部导入：workflow.service 经 agent.service 回到本模块，模块级导入成环。
        from workflow.service import WorkflowService

        WorkflowService(db).require_runnable(request.workflow_id, request.workspace_id)
    return SessionService.resolve_effective_workflow_id(request.workflow_id, session)


def list_sessions(db: Session, user_id: int, workspace_id: int) -> list[SessionResponse]:
    """当前工作区内由所有权、可见性或共享范围授予读取权的会话。"""
    sessions = SessionService(db).list_accessible(user_id, workspace_id)
    return [SessionResponse.of(session, status) for session, status in sessions]


def check_read_access(db: Session, session_id: int, user_id: int, workspace_id: int) -> None:
    SessionService(db).require_read_access(session_id, user_id, workspace_id)


def check_write_access(db: Session, session_id: int, user_id: int, workspace_id: int) -> None:
    SessionService(db).require_write_access(session_id, user_id, workspace_id)


def read_active_turn(
    db: Session,
    session_id: int,
    user_id: int,
    workspace_id: int,
) -> TurnExecutionState | None:
    """可读会话最新一轮的状态与是否有执行中的任务；尚无轮次时为 None。"""
    service = SessionService(db)
    service.require_read_access(session_id, user_id, workspace_id)
    return service.get_active_turn(session_id)


def check_turn_subscription(
    db: Session,
    session_id: int,
    turn_id: UUID,
    user_id: int,
    workspace_id: int,
) -> None:
    """订阅轮次事件流之前：会话可读，轮次属于该会话。"""
    service = SessionService(db)
    service.require_read_access(session_id, user_id, workspace_id)
    service.get_session_turn_execution(session_id, turn_id)


def list_session_messages(
    db: Session,
    session_id: int,
    user_id: int,
    workspace_id: int,
) -> list[SessionMessageResponse]:
    """可读会话的消息历史，每条带上是否属于执行中的运行（按租约现算）。"""
    service = SessionService(db)
    service.require_read_access(session_id, user_id, workspace_id)
    listed = service.list_messages_in_flight(session_id)
    inputs = service.message_inputs([message.id for message, _ in listed])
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


def list_session_turns(
    db: Session,
    session_id: int,
    user_id: int,
    workspace_id: int,
) -> list[TurnSummaryResponse]:
    """可读会话的回合（含历史回合）与各自结果未知的工具调用（P2 提示卡）；子运行的调用带它在事件里的 actor.run_id。"""
    service = SessionService(db)
    service.require_read_access(session_id, user_id, workspace_id)
    return [
        TurnSummaryResponse(
            turn_id=turn.turn_id,
            status=turn.status,
            started_message_id=turn.started_message_id,
            created_at=turn.created_at,
            unknown_tool_calls=[
                UnknownToolCallResponse(
                    tool_use_id=call.tool_use_id,
                    tool_name=call.tool_name,
                    source=call.source,
                    status="unknown",
                    input_summary=summarize_input(call.input_args),
                    started_at=call.started_at,
                    actor_run_id=_actor_run_id(call.caller_key),
                )
                for call in turn.unknown_calls
            ],
        )
        for turn in service.turn_summaries(session_id)
    ]


def _actor_run_id(caller_key: str | None) -> str | None:
    """子代理、Workflow 成员的调用在事件里的 actor.run_id（run-{子运行ID}）；lead 自己的调用为空。"""
    run_id = ToolCaller.subagent_run_of(caller_key)
    if run_id is None:
        return None
    return subagent_run_key(run_id)


def list_pending_inputs(
    db: Session,
    session_id: int,
    user_id: int,
    workspace_id: int,
) -> list[PendingInputResponse]:
    """可读会话里排队中、还没被认领的用户发言（P3），认领之后不再列出、改由消息列表的 input_ids 对应。"""
    service = SessionService(db)
    service.require_read_access(session_id, user_id, workspace_id)
    return [
        PendingInputResponse(
            input_id=item.input_id,
            client_input_id=item.client_input_id,
            session_id=item.session_id,
            turn_id=item.turn_id,
            content=item.content,
            created_at=item.created_at,
        )
        for item in service.pending_inputs(session_id)
    ]


def archive_session(
    db: Session,
    session_id: int,
    user_id: int,
    workspace_id: int,
) -> SessionResponse:
    service = SessionService(db)
    session = service.archive(session_id, user_id, workspace_id)
    return SessionResponse.of(session, service.status_of(session))


def update_session(
    db: Session,
    session_id: int,
    user_id: int,
    workspace_id: int,
    changes: dict[str, Any],
) -> SessionResponse:
    """改标题或模型选项；changes 只含客户端显式提交的字段。"""
    service = SessionService(db)
    session = service.update_options(session_id, user_id, workspace_id, changes)
    return SessionResponse.of(session, service.status_of(session))


def delete_session(db: Session, session_id: int, user_id: int, workspace_id: int) -> None:
    SessionService(db).delete(session_id, user_id, workspace_id)


# 批量删除的会话个数不设上限，级联软删各子表的 UPDATE 随所选会话的数据量增长（docs/short-transaction-design.md §14）：
# 全局时限按毫秒级的事务脚本定，这里显式放宽。单个会话的删除（delete_session）沿用全局时限。
@script_limits(statement_seconds=120, transaction_seconds=180)
def delete_sessions(db: Session, ids: list[int], user_id: int, workspace_id: int) -> int:
    """批量软删除，任一无写权限即整批失败；返回实际标记数量。"""
    return SessionService(db).delete_many(ids, user_id, workspace_id)


def share_session(
    db: Session,
    session_id: int,
    user_id: int,
    workspace_id: int,
    request: SessionShareRequest,
) -> SessionShareResponse:
    """覆盖会话的完整共享范围。"""
    session = SessionService(db).share(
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
        users=session.shared_with,
        departments=session.shared_with_departments,
        groups=session.shared_with_groups,
    )
