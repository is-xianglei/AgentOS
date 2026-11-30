"""团队域服务：团队与成员、只追加的收件箱、队友激活的生命周期与历史、关停握手、子代理运行记录。

成员表只存生命周期（active / shutdown），工作中或空闲由最近一次激活派生（§6.1）：有活跃激活即工作中。
并发约定：投递、周期收尾、激活终态、关停都先锁收件人或本人的成员行，彼此串行，「转空闲」与「投递」
不会互相错过：投递在成员没有活跃激活时建 queued 激活，终态在锁内检查未读决定是否建后继激活（§8.3）。
加锁顺序固定为「激活行（围栏）→ 成员行」；投递只锁成员行、不锁激活行，与之不成环。
本服务是同步数据层，只 flush 不提交，经 runtime/scripts 的事务脚本由工作单元网关提交；
不持有事件总线，任务快照随返回值交回，唤醒提示（建出的激活、给 lead 建出的回合）随返回值交回。
发给 lead 的消息经会话域的入队握手（SessionService.ensure_lead_turn，§8.3）：有活跃回合由它认领，没有则建 queued 回合。
"""

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Protocol
from uuid import UUID, uuid4, uuid5

from sqlalchemy.orm import Session

from core.errors import AgentException, LeaseLostError
from core.events import BusEvent
from core.wake import WakeHint
from harness.app.uow_port import RunFence
from harness.domain.messages import ToolResult, UserMessage, dangling_tool_calls
from harness.domain.prompts.runs import INTERRUPTED_TOOL_RESULT
from harness.domain.prompts.team import render_mail
from harness.domain.tool import ToolCaller, ToolCallKey
from sandbox.service import TEAMMATE_RECIPIENT_PREFIX, SandboxService
from session.service import SessionService, TurnExecutionState
from task.service import TaskService
from team.models import (
    ACTIVATION_ACTIVE_STATUSES,
    LEAD_NAME,
    SubAgentRunRecord,
    TeamActivationRecord,
    TeamMemberRecord,
    TeamMessageRecord,
    TeamRecord,
)
from team.repository import TeamRepository
from team.schemas import (
    SubAgentRunResponse,
    TeamActivationResponse,
    TeamMemberResponse,
    TeamMessageResponse,
)
from team.subagent_run_repository import SubAgentRunRepository
from tools.service import ToolService

logger = logging.getLogger(__name__)

# 没有收到 lead 消息时最多连续完成的工作周期数；到达后只转空闲，队友之间的消息不再唤醒它，
# 防止队友互相对话无限循环，等 lead 发话后清零。
TEAMMATE_MAX_AUTONOMOUS_CYCLES = 8
# 广播的收件人写法。
BROADCAST_RECIPIENT = "*"
# 运行时团队名的最大长度（teams.team_name）。
TEAM_NAME_MAX_LENGTH = 120
# 工具可以发送的消息类型；idle_notification 只由系统在队友转空闲时发出。
SENDABLE_TYPES = frozenset(
    {"message", "shutdown_request", "shutdown_response", "plan_approval_response"}
)
# 每个轮次边界至多认领的收件条数与正文字数（§8.2）：保护性上限，超出的留给下一个边界。
INBOX_CLAIM_LIMIT = 20
INBOX_CLAIM_MAX_CHARS = 20_000
# 后继激活的确定性 ID 命名空间：终态脚本重跑时收敛到同一行（§8.3）。
ACTIVATION_SUCCESSOR_NAMESPACE = UUID("6f1d3c2a-9b47-4e0e-8a51-2f6d7c9e4b13")
# 终态补齐悬空 tool_use 的配对结果（I8、§6.3）：可能执行到一半的那一个结果未知，其后的确定没有执行
# （队友逐个顺序执行工具）。
# 激活结束时还没轮到执行的调用（与 lead 的「本轮已结束」区分）。
UNEXECUTED_TOOL_RESULT = "未执行：本次激活已结束"


def derive_member_status(lifecycle: str, latest_activation_status: str | None) -> str:
    """接口的成员状态（§6.1，取值与改派生之前一致）：已关停 → shutdown；最近一次激活待认领或执行中 → working；
    否则 idle。活跃激活由写者槽保证至多一个，且一定是最近的一次。"""
    if lifecycle == "shutdown":
        return "shutdown"
    if latest_activation_status in ACTIVATION_ACTIVE_STATUSES:
        return "working"
    return "idle"


def fence_activation(db: Session, fence: RunFence) -> None:
    """激活的围栏：锁住激活行，在锁内校验租约（docs/short-transaction-design.md §5.2 第 3 步）。

    由组装根注册到工作单元网关，在每次带 activation 围栏的写脚本之前执行；失租抛 LeaseLostError。
    """
    fence.verify(TeamRepository(db).lock_activation_lease(fence.run_id, exclusive=fence.exclusive))


def successor_activation_id(activation_id: UUID) -> UUID:
    """激活交接的后继激活 ID：由当前激活确定性派生。"""
    return uuid5(ACTIVATION_SUCCESSOR_NAMESPACE, f"{activation_id}:next")


@dataclass(frozen=True)
class ParentCallState:
    """一次父调用（Agent 工具调用或 Workflow 成员步骤）的子运行现状（§7.2 Agent 行的对账依据）。

    status 是最近一次运行的状态（running / succeeded / failed / interrupted）；report 只在 succeeded 时有值；
    unsafe_effects 表示历次子运行的账本里有 safe 以外、已开始执行的调用（重新执行可能重复副作用）；
    stream_offset 是最近一次运行结束时的落库水位。
    """

    status: str
    report: str | None
    member_name: str
    unsafe_effects: bool
    stream_offset: int | None = None


def read_parent_call(db: Session, key: ToolCallKey) -> ParentCallState | None:
    """读脚本：一次父调用的子运行现状，还没有子运行时为 None（Agent 工具续跑时对账用）。"""
    return TeamService(db).parent_call_states(key.run_id, key.caller_key, (key.tool_use_id,)).get(
        key.tool_use_id
    )


class CycleOutcome(StrEnum):
    """一个工作周期收尾后的去向：同一激活继续、转空闲、已关停、交给后继激活。"""

    CONTINUE = "continue"
    IDLE = "idle"
    SHUTDOWN = "shutdown"
    HANDOVER = "handover"


class RosterEntry(Protocol):
    """Team 名单里的一名成员；team_definition 域的 TeamRosterMember 天然满足。"""

    @property
    def name(self) -> str: ...

    @property
    def role(self) -> str: ...

    @property
    def agent_id(self) -> int: ...


@dataclass(frozen=True)
class ActivationClaim:
    """调度器认领到的一次激活：提交后据此启动后台执行。

    agent_id 非空表示 Team 名单里的自建 Agent，此时 agent_type 为空；否则按内置类型 agent_type 运行。
    attempt 是本次执行的尝试序号（续跑大于 1），start_offset 是事件流已分配到的 offset。
    """

    activation_id: UUID
    session_id: int
    member_id: int
    member_name: str
    agent_type: str | None
    owner: str
    agent_id: int | None = None
    attempt: int = 1
    start_offset: int = 0


@dataclass(frozen=True)
class ActivationClaims:
    """一次认领的结果；terminations 是因执行尝试到上限在认领脚本里收尾的激活（调用方补写 run_end）；wake 是它们
    给 lead 留了通知后建出的 lead 回合的唤醒提示。"""

    claims: tuple[ActivationClaim, ...]
    wake: tuple[WakeHint, ...] = ()
    terminations: tuple[ActivationTermination, ...] = ()


@dataclass(frozen=True)
class ActivationTermination:
    """激活执行收尾的结果；offset 是为 run_end 分配的 offset，None 表示执行没走到终态、租约已交还。"""

    activation_id: UUID
    session_id: int
    status: str
    offset: int | None
    # 激活的收尾不建 lead 回合（给 lead 的通知在激活终态脚本里已入队）。
    wake: tuple[WakeHint, ...] = ()


@dataclass(frozen=True)
class Delivery:
    """一次投递：落库的消息，以及提交后交给调度器的唤醒提示（新建的激活、收到消息的 lead）。"""

    messages: tuple[TeamMessageRecord, ...]
    wake: tuple[WakeHint, ...]


@dataclass(frozen=True)
class LeadMail:
    """发给 lead 的一条未读消息（值对象）：到达时间、正文（按它计限额）与渲染后注入上下文的文本。"""

    id: int
    created_at: datetime
    content: str
    text: str


@dataclass(frozen=True)
class MemberView:
    """执行体用的成员快照（值对象，不随会话关闭失效）。"""

    id: int
    session_id: int
    name: str
    role: str


@dataclass(frozen=True)
class ActivationState:
    """激活开始或续跑时读到的现场：成员、按写入顺序的历史 (role, content)、最后提交的阶段与尝试序号，
    以及本次激活的落库水位（已落库消息的最大 stream_offset，续跑时随 run_resumed 发给订阅方）。"""

    member: MemberView
    history: tuple[tuple[str, Any], ...]
    phase: str | None
    attempt: int
    watermark: int = 0


@dataclass(frozen=True)
class RoundStart:
    """一个轮次边界写入历史的 user 消息（身份块、初始任务、收件、认领的任务），与任务快照事件。"""

    rows: tuple[tuple[str, Any], ...]
    task_events: tuple[BusEvent, ...] = ()


@dataclass(frozen=True)
class CycleEnd:
    """周期收尾的去向与提交后要交出的唤醒提示。"""

    outcome: CycleOutcome
    wake: tuple[WakeHint, ...] = ()


def _member_view(member: TeamMemberRecord) -> MemberView:
    return MemberView(
        id=member.id,
        session_id=member.session_id,
        name=member.name,
        role=member.role,
    )


def _user_row(text: str) -> tuple[str, Any]:
    """user 消息经领域消息进入历史，空字符换成替换字符。"""
    return "user", UserMessage(text=text).to_content()


def render_team_mail(mail: TeamMessageRecord) -> str:
    """一条团队消息渲染为注入上下文的文本；队友逐条注入，lead 合并成一条。"""
    request_id = None
    if mail.request_id is not None:
        request_id = str(mail.request_id)
    return render_mail(mail.sender, mail.message_type, mail.content, request_id)


class TeamService:
    def __init__(self, db: Session):
        self.db = db
        self.repo = TeamRepository(db)
        self.run_repo = SubAgentRunRepository(db)

    # ----- 只读查询 -----

    def list_members(self, session_id: int) -> list[TeamMemberRecord]:
        SessionService(self.db).get_required(session_id)
        return self.repo.list_members(session_id)

    def list_members_for_user(
        self,
        session_id: int,
        user_id: int,
        workspace_id: int,
    ) -> list[TeamMemberResponse]:
        """可读会话的团队成员（接口形状）。"""
        SessionService(self.db).require_read_access(
            session_id,
            user_id,
            workspace_id,
        )
        return self.member_responses(self.repo.list_members(session_id))

    def member_responses(self, members: Sequence[TeamMemberRecord]) -> list[TeamMemberResponse]:
        """成员的接口形状：状态与最近一次激活由激活表派生（成员表只存生命周期，§6.1）。"""
        latest = self.repo.latest_activations([member.id for member in members])
        responses: list[TeamMemberResponse] = []
        for member in members:
            activation_id, activation_status = latest.get(member.id, (None, None))
            responses.append(
                TeamMemberResponse.of(
                    member,
                    status=derive_member_status(member.lifecycle, activation_status),
                    activation_id=activation_id,
                )
            )
        return responses

    def list_messages(self, session_id: int) -> list[TeamMessageRecord]:
        SessionService(self.db).get_required(session_id)
        return self.repo.list_messages(session_id)

    def list_messages_for_user(
        self,
        session_id: int,
        user_id: int,
        workspace_id: int,
    ) -> list[TeamMessageRecord]:
        SessionService(self.db).require_read_access(
            session_id,
            user_id,
            workspace_id,
        )
        return self.repo.list_messages(session_id)

    def require_read_access(self, session_id: int, user_id: int, workspace_id: int) -> None:
        """会话读取权限，团队通知流订阅前校验。"""
        SessionService(self.db).require_read_access(
            session_id,
            user_id,
            workspace_id,
        )

    def list_activations_for_user(
        self,
        session_id: int,
        user_id: int,
        workspace_id: int,
        *,
        limit: int,
    ) -> list[TeamActivationRecord]:
        """按会话读取权限列出最近的激活，前端据此订阅各激活的事件流。"""
        SessionService(self.db).require_read_access(
            session_id,
            user_id,
            workspace_id,
        )
        return self.repo.list_activations(session_id, limit)

    def require_activation_access(
        self,
        session_id: int,
        activation_id: UUID,
        user_id: int,
        workspace_id: int,
    ) -> TurnExecutionState:
        """校验会话读取权限与激活归属，返回激活的执行状态；不属于该会话时按不存在处理。"""
        SessionService(self.db).require_read_access(
            session_id,
            user_id,
            workspace_id,
        )
        state = self.get_activation_execution(activation_id)
        if state is None or state.session_id != session_id:
            raise AgentException.message("团队成员激活不存在", status_code=404)
        return state

    def get_activation_execution(self, activation_id: UUID) -> TurnExecutionState | None:
        """激活的业务状态与是否仍在执行，形状与轮次一致，供事件流跟随复用。

        待认领与执行中（含租约过期、等调度器续跑）的激活都算仍在执行：系统一定会接着跑它或把它收尾，
        跟随方不必按「没有执行中的任务」合成 run_end（§6.3）。
        """
        activation = self.repo.get_activation(activation_id)
        if activation is None:
            return None
        return TurnExecutionState(
            turn_id=activation.id,
            session_id=activation.session_id,
            status=activation.status,
            executing=activation.status in ACTIVATION_ACTIVE_STATUSES,
            last_event_offset=activation.last_event_offset,
        )

    def session_owner(self, session_id: int) -> tuple[int, int]:
        """会话所有者的用户与工作区：队友激活与 lead 自动回合以会话所有者的身份运行。"""
        session = SessionService(self.db).get_required(session_id)
        return session.user_id, session.workspace_id

    # ----- 团队与成员 -----

    def get_or_create_team(
        self,
        session_id: int,
        *,
        team_name: str,
        creator_type: str,
        creator_id: str | None,
    ) -> TeamRecord:
        SessionService(self.db).get_required(session_id)
        team = self.repo.get_team(session_id)
        if team is not None:
            return team
        return self.repo.create_team(session_id, team_name, creator_type, creator_id)

    def spawn_member(
        self,
        session_id: int,
        *,
        name: str,
        role: str,
        prompt: str,
        agent_type: str,
        creator_type: str,
        creator_id: str | None,
    ) -> tuple[TeamMemberRecord, Delivery]:
        """派生队友并建待认领的激活（成员随之派生为 working）。

        新成员的初始任务由首个轮次边界写进历史；已空闲或已关停的同名成员复活，保留历史，
        新任务作为 lead 的消息投递；仍在工作的同名成员拒绝重复派生，应改用 SendMessage 追加任务。
        Team 会话的成员由名单固定，一律拒绝（回合工具已去掉 TeamSpawn，这里是第二道防线）。
        """
        session = SessionService(self.db).get_required(session_id)
        if session.team_definition_id is not None:
            raise AgentException.message(
                "本会话的成员由 Team 名单固定，不能派生新队友；请用 SendMessage 给名单成员分派任务",
                {"name": name},
                status_code=409,
            )
        self._validate_member_input(name, role, prompt)
        team = self.get_or_create_team(
            session_id,
            team_name="default",
            creator_type=creator_type,
            creator_id=creator_id,
        )
        member = self.repo.lock_member(session_id, name)
        if member is None:
            member = self.repo.create_member(
                session_id,
                team.id,
                name=name,
                role=role,
                agent_type=agent_type,
                prompt=prompt,
            )
            return member, Delivery(messages=(), wake=self._wake_member(member))
        working = self.repo.get_active_activation(member.id) is not None
        if member.lifecycle != "shutdown" and working:
            raise AgentException.message(
                "该队友正在工作，请用 SendMessage 给它追加任务",
                {"name": name},
            )
        member.role = role
        member.agent_type = agent_type
        member.prompt = prompt
        member.team_id = team.id
        member.lifecycle = "active"
        member.autonomous_cycles = 0
        message = self.repo.add_message(
            session_id,
            sender=LEAD_NAME,
            recipient=name,
            content=prompt,
            message_type="message",
        )
        return member, Delivery(messages=(message,), wake=self._wake_member(member))

    def seed_roster(
        self,
        session_id: int,
        *,
        team_name: str,
        members: Sequence[RosterEntry],
        creator_id: str | None,
    ) -> TeamRecord:
        """新建 Team 会话时预建运行时团队与名单成员，与建会话同一事务，提交由调用方负责。

        成员带 agent_id、没有子代理类型与初始任务，也没有激活（派生为 idle）；lead 用 SendMessage 分派后才激活。
        会话刚由同一事务建出，不再复查存在性。
        """
        # teams.team_name 是 String(120)，Team 定义名最长 128，超出部分截掉，只作展示。
        team = self.repo.create_team(
            session_id, team_name[:TEAM_NAME_MAX_LENGTH], "user", creator_id
        )
        for member in members:
            self.repo.create_member(
                session_id,
                team.id,
                name=member.name,
                role=member.role,
                agent_type=None,
                prompt=None,
                agent_id=member.agent_id,
            )
        return team

    def list_roster(self, session_id: int) -> list[TeamMemberRecord]:
        """Team 会话的名单成员（按预建顺序），供 lead 系统提示渲染；会话存在性由调用方保证。"""
        members = self.repo.list_members(session_id)
        return [member for member in members if member.agent_id is not None]

    def _validate_member_input(self, name: str, role: str, prompt: str) -> None:
        if not name.strip():
            raise AgentException.message("成员名称不能为空")
        if name in {LEAD_NAME, BROADCAST_RECIPIENT}:
            raise AgentException.message("成员名称不能是 lead 或 *", {"name": name})
        if not role.strip():
            raise AgentException.message("成员角色不能为空")
        if not prompt.strip():
            raise AgentException.message("成员初始任务不能为空")

    def _wake_member(self, member: TeamMemberRecord) -> tuple[WakeHint, ...]:
        """未关停且没有活跃激活的成员建 queued 激活（随之派生为 working），返回它的唤醒提示；调用方持成员行锁。

        与激活终态在同一把成员行锁上串行：终态先提交时这里看得到激活已结束、自己建；
        这里先提交时终态锁后看得到未读、建后继激活（§8.3）。
        """
        if member.lifecycle == "shutdown" or self.repo.get_active_activation(member.id) is not None:
            return ()
        activation_id = uuid4()
        self.repo.insert_queued_activation(member, activation_id)
        self.repo.flush()
        return (WakeHint("activation", activation_id),)

    def wake_member_for_notice(self, session_id: int, name: str) -> tuple[WakeHint, ...]:
        """后台命令的完成通知已写给该队友（docs/sandbox-design.md 9.2 节）：按收到队友消息的同一规则唤醒。

        锁成员行后判断，与激活终态在同一把锁上串行；已关停或自主周期用尽的成员不唤醒，通知留到它下次工作时认领。
        """
        member = self.repo.lock_member(session_id, name)
        if member is None or member.autonomous_cycles >= TEAMMATE_MAX_AUTONOMOUS_CYCLES:
            return ()
        return self._wake_member(member)

    # ----- 投递 -----

    def send(
        self,
        session_id: int,
        *,
        sender: str,
        recipient: str,
        content: str,
        message_type: str,
        request_id: UUID | None = None,
        approve: bool | None = None,
    ) -> Delivery:
        """团队工具的统一发送入口：普通消息、广播、计划批复、关停请求与关停回应。"""
        session = SessionService(self.db).get_required(session_id)
        team_session = session.team_definition_id is not None
        if message_type not in SENDABLE_TYPES:
            raise AgentException.message("消息类型无效", {"message_type": message_type})
        if not content.strip():
            raise AgentException.message("消息内容不能为空")
        self._ensure_sender(session_id, sender)
        if recipient == BROADCAST_RECIPIENT:
            if message_type != "message":
                raise AgentException.message(
                    "广播只支持普通消息，握手类消息请发给单个成员",
                    {"message_type": message_type},
                )
            return self._broadcast(session_id, sender, content)
        if recipient == sender:
            raise AgentException.message("不能给自己发消息")
        if message_type == "shutdown_request":
            return self._request_shutdown(
                session_id, sender, recipient, content, team_session=team_session
            )
        if message_type == "shutdown_response":
            return self._respond_shutdown(
                session_id, sender, recipient, content, request_id, approve
            )
        message, wake = self._deliver(
            session_id, sender, recipient, content, message_type, team_session=team_session
        )
        return Delivery(messages=(message,), wake=wake)

    def notify_lead(self, session_id: int, sender: str, content: str) -> tuple[WakeHint, ...]:
        """队友转空闲或失败时系统给 lead 发通知并入队（§8.3）；返回建出的 lead 回合的唤醒提示。"""
        self.repo.add_message(
            session_id,
            sender=sender,
            recipient=LEAD_NAME,
            content=content,
            message_type="idle_notification",
        )
        return SessionService(self.db).ensure_lead_turn(session_id)

    def _deliver(
        self,
        session_id: int,
        sender: str,
        recipient: str,
        content: str,
        message_type: str,
        request_id: UUID | None = None,
        *,
        team_session: bool = False,
    ) -> tuple[TeamMessageRecord, tuple[WakeHint, ...]]:
        """锁收件人成员行后写入，收件人空闲且可唤醒时建待认领的激活；与激活终态互斥，不会错过唤醒。

        已关停的收件人拒收；Team 会话没有 TeamSpawn，lead 发普通消息即让名单成员复活（回到 active 并激活）。
        收件人是 lead 时写入后走入队握手（§8.3）：lead 有活跃回合由它认领，没有则建 queued 回合。
        """
        wake: tuple[WakeHint, ...] = ()
        if recipient != LEAD_NAME:
            member = self.repo.lock_member(session_id, recipient)
            if member is None:
                raise AgentException.message("接收方不存在", {"recipient": recipient})
            if member.lifecycle == "shutdown":
                if not team_session:
                    raise AgentException.message(
                        "接收方已关停，如需继续请用 TeamSpawn 重新派生",
                        {"recipient": recipient},
                    )
                if sender != LEAD_NAME or message_type != "message":
                    raise AgentException.message(
                        "接收方已关停，只有 lead 发普通消息才能让它重新开工",
                        {"recipient": recipient},
                    )
                member.lifecycle = "active"
                member.autonomous_cycles = 0
            # 自主周期用尽的队友只被 lead 唤醒，队友之间的消息留在收件箱里等它下次工作时处理；
            # 正在工作的收件人由当前激活在轮次边界或周期收尾时认领这条消息。
            wakeable = (
                sender == LEAD_NAME or member.autonomous_cycles < TEAMMATE_MAX_AUTONOMOUS_CYCLES
            )
            if wakeable:
                wake = self._wake_member(member)
        message = self.repo.add_message(
            session_id,
            sender=sender,
            recipient=recipient,
            content=content,
            message_type=message_type,
            request_id=request_id,
        )
        if recipient == LEAD_NAME:
            wake = SessionService(self.db).ensure_lead_turn(session_id)
        return message, wake

    def _broadcast(self, session_id: int, sender: str, content: str) -> Delivery:
        """发给除发送方与已关停成员外的全体队友。"""
        delivered: list[TeamMessageRecord] = []
        wake: list[WakeHint] = []
        for member in self.repo.list_members(session_id):
            if member.name == sender or member.lifecycle == "shutdown":
                continue
            message, woken = self._deliver(session_id, sender, member.name, content, "broadcast")
            delivered.append(message)
            wake.extend(woken)
        return Delivery(messages=tuple(delivered), wake=tuple(wake))

    def _request_shutdown(
        self,
        session_id: int,
        sender: str,
        recipient: str,
        reason: str,
        *,
        team_session: bool,
    ) -> Delivery:
        """关停握手第一步：只有 lead 能发起，建请求后带 request_id 投递给目标队友。"""
        if sender != LEAD_NAME:
            raise AgentException.message("只有 lead 可以请求队友关停")
        if recipient == LEAD_NAME:
            raise AgentException.message("关停请求只能发给队友")
        request = self.repo.create_request(
            session_id,
            kind="shutdown",
            requester=sender,
            target=recipient,
            reason=reason,
        )
        message, wake = self._deliver(
            session_id,
            sender,
            recipient,
            reason,
            "shutdown_request",
            request.id,
            team_session=team_session,
        )
        return Delivery(messages=(message,), wake=wake)

    def _respond_shutdown(
        self,
        session_id: int,
        sender: str,
        recipient: str,
        content: str,
        request_id: UUID | None,
        approve: bool | None,
    ) -> Delivery:
        """关停握手第二步：目标队友同意或拒绝；同意时本人置 shutdown，当前周期结束后不再工作。"""
        if request_id is None or approve is None:
            raise AgentException.message("回应关停请求必须提供 request_id 与 approve")
        request = self.repo.lock_request(session_id, request_id)
        if request is None or request.kind != "shutdown":
            raise AgentException.message("关停请求不存在", {"request_id": str(request_id)})
        if request.target != sender:
            raise AgentException.message("只有被请求关停的队友可以回应")
        if request.requester != recipient:
            raise AgentException.message("关停回应必须发给请求方", {"requester": request.requester})
        if request.status != "pending":
            raise AgentException.message("该关停请求已回应过", {"status": request.status})
        if approve:
            request.status = "approved"
        else:
            request.status = "rejected"
        request.response = content
        request.responded_at = datetime.now(UTC)
        if approve:
            member = self.repo.lock_member(session_id, sender)
            if member is not None:
                member.lifecycle = "shutdown"
            body = f"同意关停：{content}"
        else:
            body = f"拒绝关停：{content}"
        message, wake = self._deliver(
            session_id, sender, recipient, body, "shutdown_response", request.id
        )
        return Delivery(messages=(message,), wake=wake)

    def _ensure_sender(self, session_id: int, sender: str) -> None:
        if sender == LEAD_NAME:
            return
        member = self.repo.get_member(session_id, sender)
        if member is None:
            raise AgentException.message("发送方不存在", {"sender": sender})

    def lock_lead_mail(self, session_id: int, limit: int) -> list[LeadMail]:
        """会话域认领 lead 的输入时用（§8.2）：按到达顺序锁住至多 limit 条未读（FOR UPDATE SKIP LOCKED），
        不标已读；认领的那些由 mark_lead_mail_read 在同一事务里标已读。"""
        return [
            LeadMail(
                id=mail.id,
                created_at=mail.created_at,
                content=mail.content,
                text=render_team_mail(mail),
            )
            for mail in self.repo.lock_unread(session_id, LEAD_NAME, limit)
        ]

    def mark_lead_mail_read(self, mail_ids: Sequence[int]) -> None:
        """认领即入史：被认领的 lead 收件标已读，与入史的消息同一次提交。"""
        self.repo.mark_read_ids(mail_ids)

    # ----- 激活：调度器认领 -----

    def claim_activations(
        self,
        owners: Sequence[str],
        lease_seconds: float,
        max_attempts: int,
    ) -> ActivationClaims:
        """认领至多 len(owners) 个待执行的激活：待认领的与租约已过期的，过期的就地按 §6.3 决策。

        续跑不看阶段直接认领：执行体从已落库的历史接着跑（模型阶段重新调用、工具阶段按悬空调用的
        重放策略处理、收尾阶段以已落库的最终答复收尾）。执行尝试到上限的转 failed（crash_loop），
        成员转空闲并通知 lead，不再认领。
        """
        claims: list[ActivationClaim] = []
        wakes: list[WakeHint] = []
        terminations: list[ActivationTermination] = []
        available = iter(owners)
        for activation in self.repo.lock_runnable_activations(len(owners)):
            if activation.attempt >= max_attempts:
                termination = self._stop_crash_loop(activation)
                terminations.append(termination)
                wakes.extend(termination.wake)
                continue
            owner = next(available)
            offset = self.repo.claim_activation_lease(activation.id, owner, lease_seconds)
            member = self.repo.get_member_by_id(activation.member_id)
            if member is None:
                raise AgentException.message(
                    "激活所属的团队成员不存在", {"activation_id": str(activation.id)}
                )
            # 名单成员按自建 Agent 运行；内置类型队友缺类型时回落 general-purpose。
            agent_type = member.agent_type
            if member.agent_id is None:
                agent_type = agent_type or "general-purpose"
            claims.append(
                ActivationClaim(
                    activation_id=activation.id,
                    session_id=activation.session_id,
                    member_id=member.id,
                    member_name=member.name,
                    agent_type=agent_type,
                    owner=owner,
                    agent_id=member.agent_id,
                    attempt=activation.attempt + 1,
                    start_offset=offset,
                )
            )
        return ActivationClaims(
            claims=tuple(claims), wake=tuple(wakes), terminations=tuple(terminations)
        )

    def _stop_crash_loop(self, activation: TeamActivationRecord) -> ActivationTermination:
        """调度器就地收尾（与 lead 回合的 crash_loop 对齐）：激活失败、成员转空闲并通知 lead，清残留租约并为补写的
        run_end 分配 offset；残留的持有者此后在 offset 预留或围栏处失租，不再写入。"""
        member = self.repo.lock_member_by_id(activation.member_id)
        assert member is not None
        logger.warning(
            "队友激活执行尝试已达上限，按 crash_loop 失败，激活 ID=%s",
            activation.id,
            extra={"activation_id": str(activation.id), "attempt": activation.attempt},
        )
        wake = self._fail(
            member,
            activation.id,
            status="failed",
            end_reason="crash_loop",
            error="多次执行中断，已停止重试",
            notice="[运行失败] 多次执行中断，已停止重试",
        )
        offset = self.repo.release_activation_for_detached_end(activation.id)
        return ActivationTermination(
            activation.id, activation.session_id, activation.status, offset, wake
        )

    # ----- 激活：执行中的各个工作单元（经 runtime/scripts/activation.py 执行，带激活围栏） -----

    def load_activation(self, activation_id: UUID, member_id: int) -> ActivationState:
        """激活开始或续跑时的现场：成员快照与它的全部历史。"""
        member = self.repo.get_member_by_id(member_id)
        activation = self.repo.get_activation(activation_id)
        if member is None or activation is None or activation.member_id != member_id:
            raise AgentException.message("要激活的团队成员不存在", {"member_id": member_id})
        return ActivationState(
            member=_member_view(member),
            history=tuple(self.repo.list_member_message_bodies(member_id)),
            phase=activation.phase,
            attempt=activation.attempt,
            watermark=self.repo.activation_watermark(activation_id),
        )

    def member_status(self, session_id: int, name: str) -> str | None:
        """成员当前状态（派生，读已提交的值），队友每轮工具执行后据此判断是否已同意关停；成员不存在时为 None。"""
        state = self.repo.get_member_state(session_id, name)
        if state is None:
            return None
        return derive_member_status(*state)

    def begin_round(
        self,
        member_id: int,
        activation_id: UUID,
        *,
        identity: str,
        stream_offset: int | None = None,
    ) -> RoundStart:
        """轮次边界（§8.2、§10.2）：认领收件与可认领的任务，写进历史，阶段推进到 model，同一次提交。

        成员还没有历史时先写身份块与初始任务（名单成员没有初始任务）。收件按到达顺序至多
        INBOX_CLAIM_LIMIT 条、INBOX_CLAIM_MAX_CHARS 字，超出的留给下一个边界；一经认领即在历史里，
        失败、取消、崩溃都不重投递。收到 lead 的消息时自主周期计数清零。认领任务的行锁只持续这一次写（F3）。
        """
        member = self.repo.lock_member_by_id(member_id)
        if member is None:
            raise AgentException.message("团队成员不存在", {"member_id": member_id})
        rows: list[tuple[str, Any]] = []
        if not self.repo.has_member_messages(member.id):
            rows.append(_user_row(identity))
            if (member.prompt or "").strip():
                rows.append(_user_row(member.prompt or ""))
        mails = self.repo.claim_unread(
            member.session_id,
            member.name,
            limit=INBOX_CLAIM_LIMIT,
            max_chars=INBOX_CLAIM_MAX_CHARS,
        )
        if any(mail.sender == LEAD_NAME for mail in mails):
            member.autonomous_cycles = 0
        rows.extend(_user_row(render_team_mail(mail)) for mail in mails)
        # 该队友发起的后台命令的完成通知，与收件一起入史（docs/sandbox-design.md 9.2 节）。
        sandboxes = SandboxService(self.db)
        notices = sandboxes.lock_notices(
            member.session_id, f"{TEAMMATE_RECIPIENT_PREFIX}{member.name}", INBOX_CLAIM_LIMIT
        )
        rows.extend(_user_row(notice.content) for notice in notices)
        sandboxes.consume_notices([notice.command_id for notice in notices], None)
        events: list[BusEvent] = []
        tasks = TaskService(self.db)
        for task in tasks.list_claimable_tasks(member.session_id):
            claim = tasks.claim_task(member.session_id, task.id, member.name)
            if claim.snapshot is not None:
                events.append(claim.snapshot)
            if claim.claimed:
                rows.append(
                    _user_row(f"[认领任务 #{task.id}] {task.subject}\n{task.description or ''}")
                )
        self.repo.add_member_messages(member, activation_id, rows, stream_offset=stream_offset)
        self.repo.set_activation_phase(activation_id, "model")
        self.repo.flush()
        return RoundStart(rows=tuple(rows), task_events=tuple(events))

    def append_history(
        self,
        member_id: int,
        activation_id: UUID,
        rows: Sequence[tuple[str, Any]],
        *,
        phase: str | None = None,
        provider: str | None = None,
        model: str | None = None,
        stream_offset: int | None = None,
    ) -> None:
        """往成员历史追加一步（assistant 消息或工具结果），phase 非空时同一次写推进阶段。"""
        member = self.repo.get_member_by_id(member_id)
        if member is None:
            raise AgentException.message("团队成员不存在", {"member_id": member_id})
        self.repo.add_member_messages(
            member,
            activation_id,
            rows,
            provider=provider,
            model=model,
            stream_offset=stream_offset,
        )
        if phase is not None:
            self.repo.set_activation_phase(activation_id, phase)
        self.repo.flush()

    def end_cycle(
        self,
        member_id: int,
        activation_id: UUID,
        *,
        report: str,
        last_cycle: bool,
    ) -> CycleEnd:
        """一个工作周期的收尾：锁成员行后自主周期计数加一，再判断去向。

        已关停 → 激活结束；还有该处理的未读（lead 的总要处理，别人的在自主周期没用尽时处理）→
        同一激活继续，本激活周期数用尽时交给后继激活（确定性 ID，成员仍有活跃激活、保持工作中）；否则激活结束
        （成员随之派生为空闲）并给 lead 发带最终答复的空闲通知。投递持同一把锁，锁后再看未读，不会出现「消息已到、
        成员却停在空闲」。
        """
        member = self.repo.lock_member_by_id(member_id)
        if member is None:
            raise AgentException.message("团队成员不存在", {"member_id": member_id})
        member.autonomous_cycles += 1
        if member.lifecycle == "shutdown":
            self._finish(activation_id, "completed", "completed")
            return CycleEnd(CycleOutcome.SHUTDOWN)
        exhausted = member.autonomous_cycles >= TEAMMATE_MAX_AUTONOMOUS_CYCLES
        pending = self.repo.has_unread(member.session_id, member.name, sender=LEAD_NAME) or (
            not exhausted
            and (
                self.repo.has_unread(member.session_id, member.name)
                or SandboxService(self.db).has_pending_notice(
                    member.session_id, f"{TEAMMATE_RECIPIENT_PREFIX}{member.name}"
                )
            )
        )
        if pending and not last_cycle:
            # 阶段回到周期边界：在下一个轮次边界之前续跑，从新周期开始，不再重复本周期的收尾。
            self.repo.set_activation_phase(activation_id, "preparing")
            self.repo.flush()
            return CycleEnd(CycleOutcome.CONTINUE)
        if pending:
            self._finish(activation_id, "completed", "completed")
            successor = successor_activation_id(activation_id)
            self.repo.insert_queued_activation(member, successor)
            self.repo.flush()
            return CycleEnd(CycleOutcome.HANDOVER, (WakeHint("activation", successor),))
        self._finish(activation_id, "completed", "completed")
        notice = report.strip() or "(没有文字答复)"
        if exhausted:
            notice = (
                f"{notice}\n\n[注意] 已连续自主工作 {member.autonomous_cycles} 个周期没有收到 lead 的消息，"
                "队友之间的消息不再唤醒它，等待 lead 指示。"
            )
        return CycleEnd(CycleOutcome.IDLE, self.notify_lead(member.session_id, member.name, notice))

    def fail_activation(
        self, member_id: int, activation_id: UUID, error: str
    ) -> tuple[WakeHint, ...]:
        """激活出错：激活记失败（成员随之派生为空闲，不自动重试），悬空的工具调用补「未执行」，并通知 lead。

        已认领的收件与任务不回滚（认领即入史），下次激活接着历史。抛错的工具调用已由执行体写了
        失败结果，其后的调用确定没有执行。
        """
        member = self.repo.lock_member_by_id(member_id)
        if member is None:
            raise AgentException.message("团队成员不存在", {"member_id": member_id})
        return self._fail(
            member,
            activation_id,
            status="failed",
            end_reason="failed",
            error=error,
            notice=f"[运行失败] {error}",
        )

    def abandon_activation(
        self,
        member_id: int,
        activation_id: UUID,
        uncertain_tool_use_id: str,
        tool_name: str,
    ) -> tuple[WakeHint, ...]:
        """续跑时发现结果未知、不可重放的工具调用：激活转需要人工处理（§6.3，成员随之派生为空闲），并通知 lead。

        这个调用配对「结果未知」，同一条 assistant 消息里其后的调用配对「未执行」。
        """
        member = self.repo.lock_member_by_id(member_id)
        if member is None:
            raise AgentException.message("团队成员不存在", {"member_id": member_id})
        return self._fail(
            member,
            activation_id,
            status="needs_attention",
            end_reason="needs_attention",
            error=f"工具 {tool_name} 执行中断，结果未知",
            notice=(
                f"[需要人工处理] 工具 {tool_name} 执行中断，结果未知，未自动重试；"
                "确认之后再给它发消息"
            ),
            uncertain_tool_use_id=uncertain_tool_use_id,
        )

    def _fail(
        self,
        member: TeamMemberRecord,
        activation_id: UUID,
        *,
        status: str,
        end_reason: str,
        error: str,
        notice: str,
        uncertain_tool_use_id: str | None = None,
    ) -> tuple[WakeHint, ...]:
        self._pair_dangling_calls(member, activation_id, uncertain_tool_use_id)
        self._finish(activation_id, status, end_reason, error=error)
        return self.notify_lead(member.session_id, member.name, notice)

    def _pair_dangling_calls(
        self,
        member: TeamMemberRecord,
        activation_id: UUID,
        uncertain_tool_use_id: str | None,
    ) -> None:
        """终态补齐历史末尾悬空的 tool_use（I8）：结果未知的（uncertain 那个、账本里仍在执行中的）记「结果未知」，
        还没轮到执行的记「未执行」；本次激活账本里执行中的记录改 unknown（结果未知、未自动重试）。"""
        history = self.repo.list_member_message_bodies(member.id)
        rows = [{"role": role, "content": content} for role, content in history]
        _, dangling = dangling_tool_calls(rows)
        caller = ToolCaller.teammate(activation_id, member.name)
        tools = ToolService(self.db)
        entries = tools.ledger_entries(
            caller.run_id, caller.caller_key, [call.id for call in dangling]
        )
        results = []
        for call in dangling:
            entry = entries.get(call.id)
            uncertain = call.id == uncertain_tool_use_id or (
                entry is not None and entry.status == "running"
            )
            results.append(
                (
                    "tool",
                    ToolResult(
                        tool_call_id=call.id,
                        tool_name=call.tool_name,
                        arguments=call.arguments,
                        content=INTERRUPTED_TOOL_RESULT if uncertain else UNEXECUTED_TOOL_RESULT,
                        is_error=True,
                    ).to_content(),
                )
            )
        if results:
            self.repo.add_member_messages(member, activation_id, results)
        tools.close_run(caller.run_id, INTERRUPTED_TOOL_RESULT)

    def _finish(
        self,
        activation_id: UUID,
        status: str,
        end_reason: str,
        *,
        error: str | None = None,
    ) -> None:
        """激活走到终态：离开写者槽，记终态原因；租约留到执行包装层写完 run_end 再清除。"""
        activation = self.repo.get_activation(activation_id)
        if activation is None or activation.status not in ACTIVATION_ACTIVE_STATUSES:
            return
        activation.status = status
        activation.end_reason = end_reason
        activation.finished_at = datetime.now(UTC)
        activation.error_message = error
        self.repo.flush()

    # ----- 激活的执行租约：执行包装层在独立短会话里调用，提交由调用方负责 -----

    def renew_activation_lease(
        self,
        activation_id: UUID,
        owner: str,
        lease_seconds: float,
    ) -> bool:
        return self.repo.renew_activation_lease(activation_id, owner, lease_seconds)

    def reserve_activation_offsets(self, activation_id: UUID, owner: str, count: int) -> int:
        first = self.repo.reserve_activation_offsets(activation_id, owner, count)
        if first is None:
            raise LeaseLostError("团队成员激活的租约已失效", {"activation_id": str(activation_id)})
        return first

    def verify_activation_lease(self, activation_id: UUID, owner: str) -> None:
        if self.repo.get_activation_lease_owner(activation_id) != owner:
            raise LeaseLostError("团队成员激活的租约已失效", {"activation_id": str(activation_id)})

    def finish_activation_execution(
        self,
        activation_id: UUID,
        owner: str,
    ) -> ActivationTermination:
        """持有者收尾：激活已走到终态时为 run_end 分配 offset，租约在 run_end 写入后由 release 清除；
        仍在执行中（进程关闭、被取消、执行体异常退出）时只交还租约，调度器随即续跑（§6.3），不写 run_end。

        租约已不属于本次执行（被接手）时抛 LeaseLostError，什么都不写。
        """
        lease = self.repo.lock_activation_lease(activation_id, exclusive=True)
        if lease is None or lease.owner != owner:
            raise LeaseLostError("团队成员激活的租约已失效", {"activation_id": str(activation_id)})
        activation = self.repo.get_activation(activation_id)
        assert activation is not None
        if activation.status in ACTIVATION_ACTIVE_STATUSES:
            self.repo.hand_back_activation_lease(activation_id, owner)
            return ActivationTermination(
                activation.id, activation.session_id, activation.status, None
            )
        offset = self.reserve_activation_offsets(activation_id, owner, 1)
        return ActivationTermination(
            activation.id, activation.session_id, activation.status, offset
        )

    def release_activation_lease(self, activation_id: UUID, owner: str) -> None:
        self.repo.clear_activation_lease(activation_id, owner=owner)

    # ----- 子代理运行记录（§13.1）：建记录与结束各是一次带根围栏的写，由子代理运行器经工作单元网关提交 -----

    def list_subagent_runs_for_user(
        self,
        session_id: int,
        user_id: int,
        workspace_id: int,
    ) -> list[SubAgentRunRecord]:
        SessionService(self.db).require_read_access(
            session_id,
            user_id,
            workspace_id,
        )
        return self.run_repo.list_by_session(session_id)

    def open_subagent_run(
        self,
        session_id: int,
        member_name: str,
        prompt: str,
        *,
        agent_id: int | None,
        agent_name: str,
        parent: ToolCallKey,
    ) -> int:
        """建一条 running 的子代理运行记录（指回父调用）并返回 ID；agent_id 只有数据库 Agent 构造的规格才传入，
        agent_name 是显示名（数据库 Agent 为 agents.name 原文，内置子代理为 agent_type 值）。

        同一父调用上一次尝试还在 running（根运行续跑时对账确认可以重新执行）：先把它改 interrupted、它账本里仍在
        执行中的意图改 unknown，再建新记录；同一父调用至多一条 running 由部分唯一索引保证。
        """
        for stale in self.run_repo.interrupt_running(
            parent.run_id, caller_key=parent.caller_key, tool_use_id=parent.tool_use_id
        ):
            caller_key = ToolCaller.subagent(parent.run_id, stale).caller_key
            ToolService(self.db).close_caller(parent.run_id, caller_key, INTERRUPTED_TOOL_RESULT)
        return self.run_repo.create(
            session_id,
            member_name,
            prompt,
            agent_id=agent_id,
            agent_name=agent_name,
            run_id=parent.run_id,
            caller_key=parent.caller_key,
            tool_use_id=parent.tool_use_id,
        )

    def finish_subagent_run(
        self,
        run_id: int,
        *,
        report: str | None = None,
        error: str | None = None,
        stream_offset: int | None = None,
    ) -> bool:
        """子代理结束：有报告记 succeeded，否则 failed（error 写错误信息）；只在仍是 running 时写，返回是否命中。"""
        if report is not None:
            return self.run_repo.finish(
                run_id,
                status="succeeded",
                report=report,
                error_message=None,
                stream_offset=stream_offset,
            )
        return self.run_repo.finish(
            run_id,
            status="failed",
            report=None,
            error_message=error,
            stream_offset=stream_offset,
        )

    def interrupt_subagent_runs(self, root_run_id: UUID) -> None:
        """根运行走到终态：其下仍在 running 的子运行改 interrupted（§13.1）；它们的悬空意图由终态脚本按 §6.3 收尾。"""
        self.run_repo.interrupt_running(root_run_id)

    def parent_call_states(
        self,
        run_id: UUID,
        caller_key: str,
        tool_use_ids: Sequence[str] | None = None,
    ) -> dict[str, ParentCallState]:
        """父调用的子运行现状，按 tool_use_id：最近一次运行的状态与报告，以及历次子运行的账本里是否有 safe 以外的
        已执行效果（续跑对账用，§7.2）。tool_use_ids 为 None 表示这个发起方的全部父调用。"""
        runs = self.run_repo.list_by_parent(run_id, caller_key, tool_use_ids)
        callers: dict[str, list[str]] = {}
        latest: dict[str, SubAgentRunRecord] = {}
        for run in runs:
            assert run.tool_use_id is not None
            callers.setdefault(run.tool_use_id, []).append(
                ToolCaller.subagent(run_id, run.id).caller_key
            )
            latest[run.tool_use_id] = run
        unsafe = ToolService(self.db).callers_with_unsafe_effects(
            run_id, [key for keys in callers.values() for key in keys]
        )
        states: dict[str, ParentCallState] = {}
        for tool_use_id, run in latest.items():
            states[tool_use_id] = ParentCallState(
                status=run.status,
                report=run.report if run.status == "succeeded" else None,
                member_name=run.member_name,
                unsafe_effects=any(key in unsafe for key in callers[tool_use_id]),
                stream_offset=run.stream_offset,
            )
        return states

    def lane_watermarks(self, run_id: UUID, caller_key: str) -> dict[int, int]:
        """发起方名下历次子运行各自的落库水位（续跑时 run_resumed 的 sub_run_watermarks 按子运行丢弃未落库的流式内容）。

        已结束（succeeded / failed）的取结束时的水位：结果已落库、续跑不重跑，它流出的内容保留；还在 running 或已打断的
        什么都没落库，水位 0：续跑重新执行或放弃，它流出的内容整段丢弃。已结束却没记水位的不给，按回合的水位处理。
        """
        lanes: dict[int, int] = {}
        for run in self.run_repo.list_by_parent(run_id, caller_key):
            if run.status in {"running", "interrupted"}:
                lanes[run.id] = 0
            elif run.stream_offset is not None:
                lanes[run.id] = run.stream_offset
        return lanes


# ---------- 事务脚本：HTTP 接口经工作单元网关执行，交回值对象 ----------


def list_team_members(
    db: Session, session_id: int, user_id: int, workspace_id: int
) -> list[TeamMemberResponse]:
    return TeamService(db).list_members_for_user(session_id, user_id, workspace_id)


def list_team_messages(
    db: Session, session_id: int, user_id: int, workspace_id: int
) -> list[TeamMessageResponse]:
    messages = TeamService(db).list_messages_for_user(session_id, user_id, workspace_id)
    return [TeamMessageResponse.model_validate(item) for item in messages]


def list_subagent_runs(
    db: Session, session_id: int, user_id: int, workspace_id: int
) -> list[SubAgentRunResponse]:
    runs = TeamService(db).list_subagent_runs_for_user(session_id, user_id, workspace_id)
    return [SubAgentRunResponse.model_validate(item) for item in runs]


def list_activations(
    db: Session, session_id: int, user_id: int, workspace_id: int, limit: int
) -> list[TeamActivationResponse]:
    """最近的激活在前。"""
    activations = TeamService(db).list_activations_for_user(
        session_id, user_id, workspace_id, limit=limit
    )
    return [TeamActivationResponse.model_validate(item) for item in activations]


def check_activation_access(
    db: Session, session_id: int, activation_id: UUID, user_id: int, workspace_id: int
) -> None:
    """订阅激活事件流之前：会话可读，激活属于该会话。"""
    TeamService(db).require_activation_access(session_id, activation_id, user_id, workspace_id)


def check_read_access(db: Session, session_id: int, user_id: int, workspace_id: int) -> None:
    """订阅会话团队流之前：会话可读。"""
    TeamService(db).require_read_access(session_id, user_id, workspace_id)
