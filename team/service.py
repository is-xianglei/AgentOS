"""团队域服务：团队与成员、只追加的收件箱、队友激活的生命周期与历史、关停握手、子代理运行记录。

成员表只存生命周期（active / shutdown），工作中或空闲由最近一次激活派生（§6.1）：有活跃激活即工作中。
并发约定：投递、周期收尾、激活终态、关停都先锁收件人或本人的成员行，彼此串行，「转空闲」与「投递」
不会互相错过：投递在成员没有活跃激活时建 queued 激活，终态在锁内检查未读决定是否建后继激活（§8.3）。
加锁顺序固定为「激活行（围栏）→ 成员行」；投递只锁成员行、不锁激活行，与之不成环。
本服务使用调用方提供的 AsyncSession，不提交；任务快照与唤醒提示随返回值交回。
普通邮件发给 lead 时经会话域入队。协作邮件只交给所属回合，不另建自动回合。
"""

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Protocol, cast
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from core.events import BusEvent, subagent_run_key
from core.wake import WakeHint
from harness.domain.collaboration import (
    Assignment,
    AssignmentStatus,
    Collaboration,
    MailboxEntry,
    report_excerpt,
)
from harness.domain.messages import ToolResult, UserMessage, dangling_tool_calls
from harness.domain.prompts.runs import INTERRUPTED_TOOL_RESULT
from harness.domain.prompts.team import render_mail
from harness.domain.tool import ToolCaller, ToolCallKey
from sandbox.service import TEAMMATE_RECIPIENT_PREFIX, SandboxService
from session.service import SessionService, TurnExecutionState, require_session_owner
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

if TYPE_CHECKING:
    from team_definition.service import TeamLaunchRoster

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


@dataclass(frozen=True)
class ParentCallState:
    """一次父调用（Agent 工具调用或 Workflow 成员步骤）的子运行现状（§7.2 Agent 行的对账依据）。

    status 是最近一次运行的状态（running / succeeded / failed / interrupted）；report 只在 succeeded 时有值；
    unsafe_effects 表示历次子运行的账本里有 safe 以外、已开始执行的调用（重新执行可能重复副作用）。
    """

    status: str
    report: str | None
    member_name: str
    unsafe_effects: bool
    # 只核对最近一次运行的工具回执，不能沿用同一父调用早先尝试的证据。
    subagent_run_id: UUID | None = None


async def read_parent_call(db: AsyncSession, key: ToolCallKey) -> ParentCallState | None:
    """读取操作：一次父调用的子运行现状，还没有子运行时为 None（Agent 工具续跑时对账用）。"""
    states = await TeamService(db).parent_call_states(
        key.run_id, key.caller_key, (key.tool_use_id,)
    )
    return states.get(key.tool_use_id)


class CycleOutcome(StrEnum):
    """一个工作周期收尾后的去向：同一激活继续、转空闲、已关停、交给后继激活。"""

    CONTINUE = "continue"
    IDLE = "idle"
    SHUTDOWN = "shutdown"
    HANDOVER = "handover"
    FAILED = "failed"


class RosterEntry(Protocol):
    """Team 名单里的一名成员；team_definition 域的 TeamRosterMember 天然满足。"""

    @property
    def name(self) -> str: ...

    @property
    def role(self) -> str: ...

    @property
    def agent_id(self) -> UUID: ...


@dataclass(frozen=True)
class ActivationLaunch:
    """已提交并由当前进程启动的一次队友激活。"""

    activation_id: UUID
    session_id: UUID
    member_id: UUID
    member_name: str
    agent_type: str | None
    agent_id: UUID | None = None
    turn_id: UUID | None = None
    assignment_id: UUID | None = None
    read_only: bool = False


@dataclass(frozen=True)
class MailboxScope:
    """从负责人轮次或成员激活解析的投递范围，工具参数不能指定。"""

    turn_id: UUID
    scope_turn_id: UUID | None
    progress: Collaboration
    sender_id: UUID | None = None
    activation_id: UUID | None = None
    assignment_id: UUID | None = None

    def assignment(self, name: str) -> Assignment:
        for item in self.progress.members:
            if item.name == name and item.task and item.status != "idle":
                return item
        raise AgentException.message("收发成员不在本轮分工中", status_code=409)


@dataclass(frozen=True)
class MailboxRun:
    """负责人只根据激活状态监督执行，交付正文须另行收信。"""

    activation_id: UUID
    assignment_id: str
    status: str


@dataclass(frozen=True)
class AssignmentReceipt:
    """按分工和实际激活核对的邮箱回执。"""

    status: str
    report: str | None
    attempts: int
    unsafe_effects: bool


@dataclass(frozen=True)
class ActivationTermination:
    """激活执行收尾的结果；status 是激活的终态。"""

    activation_id: UUID
    session_id: UUID
    status: str
    # 激活的收尾不建 lead 回合（给 lead 的通知在激活终态操作里已入队）。
    wake: tuple[WakeHint, ...] = ()


@dataclass(frozen=True)
class Delivery:
    """一次投递：落库的消息，以及提交后启动新激活或 lead 回合的提示。"""

    messages: tuple[TeamMessageRecord, ...]
    wake: tuple[WakeHint, ...]


@dataclass(frozen=True)
class LeadMail:
    """发给 lead 的一条未读消息（值对象）：到达时间、正文（按它计限额）与渲染后注入上下文的文本。"""

    id: UUID
    created_at: datetime
    content: str
    text: str


@dataclass(frozen=True)
class MemberView:
    """执行体用的成员快照（值对象，不随会话关闭失效）。"""

    id: UUID
    session_id: UUID
    name: str
    role: str


@dataclass(frozen=True)
class ActivationState:
    """激活开始时读到的成员、历史消息和执行阶段。"""

    member: MemberView
    history: tuple[tuple[str, Any], ...]
    phase: str | None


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


def _formal_activations(
    messages: Sequence[TeamMessageRecord], runs: Sequence[TeamActivationRecord],
) -> dict[UUID, TeamMessageRecord]:
    """沿周期交接追溯最初的分工信。追加询问没有分工信，不能替代验收材料。"""
    assignments = {
        mail.activation_id: mail for mail in messages
        if mail.message_type == "assignment" and mail.sender == LEAD_NAME and mail.activation_id
    }
    formal: dict[UUID, TeamMessageRecord] = {}
    for run in runs:
        mail = assignments.get(run.id)
        if run.predecessor_id is not None:
            mail = formal.get(run.predecessor_id)
        if (
            mail is not None and mail.assignment_id == run.assignment_id
            and mail.recipient_member_id == run.member_id and mail.session_id == run.session_id
            and mail.turn_id == run.turn_id
        ):
            formal[run.id] = mail
    return formal


class TeamService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = TeamRepository(db)
        self.run_repo = SubAgentRunRepository(db)

    # ----- 只读查询 -----

    async def list_members(
        self, session_id: UUID, *, call: ToolCallKey | None = None,
    ) -> list[TeamMemberRecord]:
        scope = await self._mailbox_scope(session_id, call)
        return await self.repo.list_members(
            session_id, scope_turn_id=scope.scope_turn_id if scope else None,
        )

    async def list_members_for_user(
        self,
        session_id: UUID,
        user_id: UUID,
        workspace_id: UUID,
    ) -> list[TeamMemberResponse]:
        """可读会话的团队成员（接口形状）。"""
        await SessionService(self.db).require_read_access(
            session_id,
            user_id,
            workspace_id,
        )
        return await self.member_responses(await self.repo.list_members(session_id))

    async def member_responses(self, members: Sequence[TeamMemberRecord]) -> list[TeamMemberResponse]:
        """成员的接口形状：状态与最近一次激活由激活表派生（成员表只存生命周期，§6.1）。"""
        latest = await self.repo.latest_activations([member.id for member in members])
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

    async def list_messages(
        self, session_id: UUID, *, call: ToolCallKey | None = None,
    ) -> list[TeamMessageRecord]:
        scope = await self._mailbox_scope(session_id, call)
        return await self.repo.list_messages(session_id, turn_id=scope.turn_id if scope else None)

    async def previous_collaboration(
        self, session_id: UUID, turn_id: UUID,
    ) -> Collaboration | None:
        """负责人可以在首次分工前查阅前次实绩，不能据此进入常驻收件箱。"""
        sessions = SessionService(self.db)
        turn = await sessions.get_turn_required(turn_id)
        if (
            turn.session_id != session_id or turn.origin != "user" or turn.status != "running"
            or (turn.execution_target or {}).get("type") != "team"
        ):
            raise AgentException.message("仅当前团队的负责人可以查看上次分工", status_code=403)
        return await sessions.previous_collaboration(session_id, turn_id)

    async def list_messages_for_user(
        self,
        session_id: UUID,
        user_id: UUID,
        workspace_id: UUID,
    ) -> list[TeamMessageRecord]:
        await SessionService(self.db).require_read_access(
            session_id,
            user_id,
            workspace_id,
        )
        # 用户可回看本会话历次协作的消息。按名字收件及成员使用的工具只看当前名单。
        return await self.repo.list_messages(session_id, include_archived=True)

    async def require_read_access(self, session_id: UUID, user_id: UUID, workspace_id: UUID) -> None:
        """会话读取权限，团队通知流订阅前校验。"""
        await SessionService(self.db).require_read_access(
            session_id,
            user_id,
            workspace_id,
        )

    async def list_activations_for_user(
        self,
        session_id: UUID,
        user_id: UUID,
        workspace_id: UUID,
        *,
        limit: int,
    ) -> list[TeamActivationRecord]:
        """按会话读取权限列出最近的激活，前端据此订阅各激活的事件流。"""
        await SessionService(self.db).require_read_access(
            session_id,
            user_id,
            workspace_id,
        )
        return await self.repo.list_activations(session_id, limit)

    async def require_activation_access(
        self,
        session_id: UUID,
        activation_id: UUID,
        user_id: UUID,
        workspace_id: UUID,
    ) -> TurnExecutionState:
        """校验会话读取权限与激活归属，返回激活的执行状态；不属于该会话时按不存在处理。"""
        await SessionService(self.db).require_read_access(
            session_id,
            user_id,
            workspace_id,
        )
        state = await self.get_activation_execution(activation_id)
        if state is None or state.session_id != session_id:
            raise AgentException.message("团队成员激活不存在", status_code=404)
        return state

    async def get_activation_execution(self, activation_id: UUID) -> TurnExecutionState | None:
        """激活的业务状态与是否仍在执行，形状与轮次一致，供事件流跟随复用。

        只有运行中的激活会被视为正在执行。"""
        activation = await self.repo.get_activation(activation_id)
        if activation is None:
            return None
        return TurnExecutionState(
            turn_id=activation.id,
            session_id=activation.session_id,
            status=activation.status,
            executing=activation.status in ACTIVATION_ACTIVE_STATUSES,
            last_event_offset=activation.last_event_offset,
        )

    async def session_owner(self, session_id: UUID) -> tuple[UUID, UUID]:
        """会话所有者的用户与工作区：队友激活与 lead 自动回合以会话所有者的身份运行。"""
        session = await SessionService(self.db).get_required(session_id)
        return require_session_owner(session)

    # ----- 团队与成员 -----

    async def get_or_create_team(
        self,
        session_id: UUID,
        *,
        team_name: str,
        creator_type: str,
        creator_id: str | None,
    ) -> TeamRecord:
        await SessionService(self.db).get_required(session_id)
        team = await self.repo.get_team(session_id)
        if team is not None:
            return team
        return await self.repo.create_team(session_id, team_name, creator_type, creator_id)

    async def spawn_member(
        self,
        session_id: UUID,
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
        session = await SessionService(self.db).get_required(session_id)
        if session.team_definition_id is not None:
            raise AgentException.message(
                "本会话的成员由 Team 名单固定，不能派生新队友；请用 SendMessage 给名单成员分派任务",
                {"name": name},
                status_code=409,
            )
        self._validate_member_input(name, role, prompt)
        team = await self.get_or_create_team(
            session_id,
            team_name="default",
            creator_type=creator_type,
            creator_id=creator_id,
        )
        member = await self.repo.lock_member(session_id, name)
        if member is None:
            member = await self.repo.create_member(
                session_id,
                team.id,
                name=name,
                role=role,
                agent_type=agent_type,
                prompt=prompt,
            )
            return member, Delivery(messages=(), wake=await self._wake_member(member))
        working = await self.repo.get_active_activation(member.id) is not None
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
        message = await self.repo.add_message(
            session_id,
            sender=LEAD_NAME,
            recipient=name,
            content=prompt,
            message_type="message",
        )
        return member, Delivery(messages=(message,), wake=await self._wake_member(member))

    async def require_idle_for_switch(self, session_id: UUID) -> None:
        """切换会话默认执行者前锁定空闲成员，直至会话变更提交。"""
        if not await self.repo.lock_idle_roster(session_id):
            raise AgentException.message(
                "团队成员正在工作或等待执行，请稍后再切换",
                status_code=409,
                error_code="team_busy",
            )

    async def replace_roster(
        self, session_id: UUID, roster: TeamLaunchRoster | None, creator_id: str,
    ) -> None:
        """调用方已锁定空闲会话。切换名单时重新分配成员 ID，保留会话任务和历次协作记录。"""
        await self.require_idle_for_switch(session_id)
        if await self.repo.get_team(session_id) is not None:
            sandboxes = SandboxService(self.db)
            pending = await sandboxes.notices_for_team_switch(session_id)
            for name, notices in pending.items():
                member = await self.repo.get_member(session_id, name)
                if member is None:
                    raise AgentException.message("后台命令的原团队成员不存在", status_code=409)
                rows = [_user_row(notice.content) for notice in notices]
                await self.repo.add_member_messages(member, None, rows)
                await sandboxes.consume_notices([notice.command_id for notice in notices], None)
            await self.repo.archive_roster(session_id)
        if roster is not None:
            await self.seed_roster(
                session_id,
                team_name=roster.name,
                members=roster.members,
                creator_id=creator_id,
            )

    async def seed_roster(
        self,
        session_id: UUID,
        *,
        team_name: str,
        members: Sequence[RosterEntry],
        creator_id: str | None,
    ) -> TeamRecord:
        """新建或切换 Team 时预建运行时团队与名单成员，提交由调用方负责。

        名单用于冻结后续用户轮次的分工，本身不会产生邮箱激活或向成员发送任务。
        调用方已创建或锁住会话，不再复查存在性。
        """
        # teams.team_name 是 String(120)，Team 定义名最长 128，超出部分截掉，只作展示。
        team = await self.repo.create_team(
            session_id, team_name[:TEAM_NAME_MAX_LENGTH], "user", creator_id
        )
        for member in members:
            await self.repo.create_member(
                session_id,
                team.id,
                name=member.name,
                role=member.role,
                agent_type=None,
                prompt=None,
                agent_id=member.agent_id,
            )
        return team

    async def list_roster(self, session_id: UUID) -> list[TeamMemberRecord]:
        """Team 会话的名单成员（按预建顺序），供 lead 系统提示渲染；会话存在性由调用方保证。"""
        members = await self.repo.list_members(session_id)
        return [member for member in members if member.agent_id is not None]

    async def roster_snapshot(
        self, session_id: UUID, definition_id: UUID,
    ) -> TeamLaunchRoster | None:
        """只读会话预建的名单，成员关联失效时整份作废，不能静默减员或换成新定义。"""
        from team_definition.service import TeamLaunchRoster, TeamRosterMember

        team = await self.repo.get_team(session_id)
        if team is None:
            return None
        snapshot: list[TeamRosterMember] = []
        for member in await self.repo.list_members(session_id):
            if member.agent_id is None or member.team_id != team.id:
                return None
            snapshot.append(TeamRosterMember(member.name, member.role, member.agent_id))
        if not snapshot:
            return None
        return TeamLaunchRoster(definition_id, team.team_name, tuple(snapshot))

    def _validate_member_input(self, name: str, role: str, prompt: str) -> None:
        if not name.strip():
            raise AgentException.message("成员名称不能为空")
        if name in {LEAD_NAME, BROADCAST_RECIPIENT}:
            raise AgentException.message("成员名称不能是 lead 或 *", {"name": name})
        if not role.strip():
            raise AgentException.message("成员角色不能为空")
        if not prompt.strip():
            raise AgentException.message("成员初始任务不能为空")

    async def _wake_member(
        self,
        member: TeamMemberRecord,
        *,
        turn_id: UUID | None = None,
        assignment_id: UUID | None = None,
        read_only: bool = False,
    ) -> tuple[WakeHint, ...]:
        """未关停且没有活跃激活的成员建 queued 激活（随之派生为 working），返回它的唤醒提示；调用方持成员行锁。

        与激活终态在同一把成员行锁上串行：终态先提交时这里看得到激活已结束、自己建；
        这里先提交时终态锁后看得到未读、建后继激活（§8.3）。
        """
        if member.lifecycle == "shutdown" or await self.repo.get_active_activation(member.id) is not None:
            return ()
        activation_id = await self.repo.insert_queued_activation(
            member, turn_id=turn_id, assignment_id=assignment_id, read_only=read_only,
        )
        return (WakeHint("activation", activation_id),)

    async def wake_member_for_notice(self, session_id: UUID, name: str) -> tuple[WakeHint, ...]:
        """后台命令的完成通知已写给该队友（docs/sandbox-design.md 9.2 节）：按收到队友消息的同一规则唤醒。

        锁成员行后判断，与激活终态在同一把锁上串行；已关停或自主周期用尽的成员不唤醒，通知留到它下次工作时认领。
        """
        member = await self.repo.lock_member(session_id, name)
        if member is None or member.autonomous_cycles >= TEAMMATE_MAX_AUTONOMOUS_CYCLES:
            return ()
        return await self._wake_member(member)

    # ----- 投递 -----

    async def _mailbox_scope(
        self, session_id: UUID, call: ToolCallKey | None, *, lock: bool = False,
    ) -> MailboxScope | None:
        """工具只信任网关注入的执行身份。普通激活不能读取单轮邮箱，反之亦然。"""
        sessions = SessionService(self.db)
        if call is None:
            await sessions.get_required(session_id)
            return None
        turn_id = call.run_id
        activation = None
        if call.caller_key != LEAD_NAME:
            activation = await self.repo.get_activation(call.run_id)
            if (
                activation is None or activation.session_id != session_id
                or activation.status != "running"
            ):
                raise AgentException.message("团队通信的激活已失效", status_code=409)
            member = await self.repo.get_member_by_id(activation.member_id)
            if member is None or call.caller_key != ToolCaller.teammate(call.run_id, member.name).caller_key:
                raise AgentException.message("无权使用该成员的邮箱", status_code=403)
            if activation.turn_id is None:
                return None
            turn_id = activation.turn_id
        context = await sessions.mailbox_context(session_id, turn_id, lock=lock)
        if context is None:
            if activation is not None:
                raise AgentException.message("本轮分工已失效", status_code=409)
            return None
        progress, temporary = context
        scope_id = turn_id if temporary else None
        if activation is None:
            return MailboxScope(turn_id, scope_id, progress)
        assert member is not None
        scope = MailboxScope(
            turn_id, scope_id, progress, member.id, activation.id, activation.assignment_id,
        )
        item = scope.assignment(member.name)
        if (
            member.scope_turn_id != scope_id or member.agent_id != item.agent_id
            or member.role != item.role or str(activation.assignment_id) != item.assignment_id
        ):
            raise AgentException.message("激活与本轮团队分工不匹配", status_code=409)
        return scope

    async def require_activation_scope(self, launch: ActivationLaunch) -> MailboxScope | None:
        """启动参数仅用于定位，执行前按数据库中的激活、成员和本轮分工复核。"""
        active = await self.repo.get_activation(launch.activation_id)
        if (
            active is None or active.status != "running"
            or active.session_id != launch.session_id or active.member_id != launch.member_id
            or active.turn_id != launch.turn_id or active.assignment_id != launch.assignment_id
            or active.read_only != launch.read_only
        ):
            raise AgentException.message("团队成员激活与启动参数不匹配", status_code=409)
        member = await self.repo.get_member_by_id(launch.member_id)
        if (
            member is None or member.session_id != launch.session_id
            or member.name != launch.member_name or member.agent_id != launch.agent_id
            or member.lifecycle != "active"
        ):
            raise AgentException.message("团队成员身份已变化", status_code=409)
        if active.turn_id is None:
            return None
        actor = ToolCaller.teammate(launch.activation_id, member.name)
        return await self._mailbox_scope(launch.session_id, actor.key("activation"))

    async def assign_members(
        self,
        session_id: UUID,
        turn_id: UUID,
        assignments: Sequence[tuple[Assignment, UserMessage]],
        *,
        read_only: bool,
        retry_failed: bool = False,
    ) -> None:
        """同一轮次锁内核对名单和任务，整批投递。任一收件人忙碌时不留下部分分工。"""
        sessions = SessionService(self.db)
        context = await sessions.mailbox_context(session_id, turn_id, lock=True)
        if context is None:
            raise AgentException.message("该轮次未选择团队", status_code=409)
        progress, temporary = context
        scope = MailboxScope(turn_id, turn_id if temporary else None, progress)
        receipts = await self.assignment_receipts(turn_id)
        seen = set()
        for task, _ in assignments:
            current = scope.assignment(task.name)
            if (
                current.assignment_id != task.assignment_id or current.agent_id != task.agent_id
                or current.role != task.role or current.stage != task.stage
                or current.task != task.task or current.acceptance != task.acceptance
                or current.status not in ("pending", "failed", "running")
                or (task.stage == "review" and progress.phase != "reviewing")
                or (task.stage == "work" and progress.phase != "working")
            ):
                raise AgentException.message("团队分工已变化，无法投递", status_code=409)
            prior = receipts.get(task.assignment_id)
            if task.assignment_id in seen or (prior and (
                not retry_failed or prior.status != "failed" or prior.attempts >= 2
                or prior.unsafe_effects
            )):
                raise AgentException.message("该分工已投递，不能重复派发", status_code=409)
            seen.add(task.assignment_id)
        async with self.db.begin_nested():
            members = await self.repo.list_members(session_id, scope_turn_id=scope.scope_turn_id)
            if temporary and not members:
                for item in progress.members:
                    member = await self.repo.create_member(
                        session_id, None, name=item.name, role=item.role, agent_type=None,
                        agent_id=item.agent_id, prompt=None, scope_turn_id=turn_id,
                    )
                    members.append(member)
            roster = {(m.name, m.role, m.agent_id) for m in members}
            expected = {(m.name, m.role, m.agent_id) for m in progress.members}
            if roster != expected or len(members) != len(expected):
                raise AgentException.message("邮箱成员与本轮冻结的团队名单不匹配", status_code=409)
            for task, question in assignments:
                await self._deliver(
                    session_id, LEAD_NAME, task.name, task.task, "assignment",
                    team_session=True, scope=scope, question=question,
                    read_only=read_only or task.stage == "review",
                )

    async def mailbox_progress(self, turn_id: UUID) -> tuple[MailboxEntry, ...]:
        """进度卡和历史只用投递元数据，不把正文带到 SSE。"""
        messages = await self.repo.list_turn_mail(turn_id, include_payload=False)
        if not messages:
            return ()
        formal = _formal_activations(messages, await self.repo.list_turn_activations(turn_id))
        return tuple(
            MailboxEntry(
                id=mail.id, sender=mail.sender, recipient=mail.recipient,
                message_type=mail.message_type, read=mail.read_at is not None,
                assignment_id=mail.assignment_id, activation_id=mail.activation_id,
                follow_up=(
                    mail.message_type in ("idle_notification", "assignment_failed")
                    and mail.activation_id not in formal
                ),
            )
            for mail in messages
        )

    async def activation_turn_ids(
        self, session_id: UUID, turn_ids: Sequence[UUID],
    ) -> dict[UUID, UUID]:
        """将协作激活的独立工具账本关联回所属轮次，含交接、重试和追问。"""
        if not turn_ids:
            return {}
        return await self.repo.activation_turn_ids(session_id, turn_ids)

    async def active_mailbox_runs(self, turn_id: UUID) -> tuple[MailboxRun, ...]:
        """包括队友相互投递及周期交接产生的后继激活。"""
        runs = await self.repo.list_turn_activations(turn_id, active_only=True)
        return tuple(MailboxRun(run.id, str(run.assignment_id), run.status) for run in runs)

    async def assignment_receipts(self, turn_id: UUID) -> dict[str, AssignmentReceipt]:
        """只认正式分工及其后继激活的回信。追问、普通消息或空答复不能替代交付。"""
        runs = await self.repo.list_turn_activations(turn_id)
        if not runs:
            return {}
        attempts: dict[str, int] = {}
        messages = await self.repo.list_turn_mail(turn_id, include_payload=False)
        formal = _formal_activations(messages, runs)
        for mail in messages:
            if mail.message_type == "assignment" and mail.activation_id:
                key = str(mail.assignment_id)
                attempts[key] = attempts.get(key, 0) + 1
        replies = await self.repo.list_turn_mail(turn_id, recipient=LEAD_NAME)
        by_activation = {
            mail.activation_id: mail for mail in replies if mail.message_type == "idle_notification"
        }
        receipts: dict[str, AssignmentReceipt] = {}
        attempts_by_task: dict[str, list[TeamActivationRecord]] = {}
        for run in runs:
            if run.id not in formal:
                continue
            key = str(run.assignment_id)
            attempts_by_task.setdefault(key, []).append(run)
            report = None
            status = run.status
            reply = by_activation.get(run.id)
            if (
                reply is not None and status == "completed" and formal[run.id].read_at is not None
                and reply.session_id == run.session_id and reply.sender_member_id == run.member_id
                and reply.assignment_id == run.assignment_id
            ):
                body = (reply.private_payload or {}).get("content")
                if isinstance(body, str) and body.strip():
                    report = body
            if status not in ACTIVATION_ACTIVE_STATUSES:
                status = "succeeded" if report else "failed"
            receipts[key] = AssignmentReceipt(status, report, attempts[key], False)

        # 后继激活可能在前驱已写入业务数据后失败，重试前需核实整个分工的工具账本。
        tools = ToolService(self.db)
        for key, receipt in receipts.items():
            if receipt.status != "failed":
                continue
            for run in attempts_by_task[key]:
                member = await self.repo.get_member_by_id(run.member_id)
                if member is None or run.status == "needs_attention":
                    unsafe = True
                else:
                    caller = ToolCaller.teammate(run.id, member.name)
                    unsafe = bool(await tools.callers_with_unsafe_effects(run.id, [caller.caller_key]))
                if unsafe:
                    receipts[key] = AssignmentReceipt("failed", None, receipt.attempts, True)
                    break
        return receipts

    async def claim_turn_replies(self, turn_id: UUID) -> tuple[tuple[str, str], ...]:
        """正式回信与交付摘要同时确认。追问和成员留言单列，不能改变原补丁或审查结论。"""
        routes = await self.repo.list_turn_mail(turn_id, include_payload=False)
        formal = _formal_activations(routes, await self.repo.list_turn_activations(turn_id))
        messages = await self.repo.list_turn_mail(turn_id, recipient=LEAD_NAME, unread_only=True)
        notes = []
        for mail in messages:
            if mail.message_type in ("message", "plan_approval_response") or (
                mail.message_type == "idle_notification" and mail.activation_id not in formal
            ):
                body = (mail.private_payload or {}).get("content")
                if isinstance(body, str):
                    notes.append((mail.sender, body))
            elif mail.message_type == "assignment_failed" and mail.activation_id not in formal:
                notes.append((mail.sender, "本次追问未能取得有效回复"))
        await self.repo.mark_read(messages)
        return tuple(notes)

    async def send(
        self,
        session_id: UUID,
        *,
        sender: str,
        recipient: str,
        content: str,
        message_type: str,
        request_id: UUID | None = None,
        approve: bool | None = None,
        call: ToolCallKey | None = None,
    ) -> Delivery:
        """团队工具的统一发送入口：普通消息、广播、计划批复、关停请求与关停回应。"""
        session = await SessionService(self.db).get_required(session_id)
        team_session = session.team_definition_id is not None
        if message_type not in SENDABLE_TYPES:
            raise AgentException.message("消息类型无效", {"message_type": message_type})
        if not content.strip():
            raise AgentException.message("消息内容不能为空")
        scope = None
        if call is not None:
            scope = await self._mailbox_scope(session_id, call, lock=True)
            expected = LEAD_NAME if sender == LEAD_NAME else ToolCaller.teammate(
                call.run_id, sender,
            ).caller_key
            if call.caller_key != expected:
                raise AgentException.message("团队消息发送方身份不匹配", status_code=403)
        if scope is None:
            await self._ensure_sender(session_id, sender)
        elif message_type in ("shutdown_request", "shutdown_response"):
            raise AgentException.message("单轮分工不能更改常驻队友的关停状态")
        if recipient == BROADCAST_RECIPIENT:
            if message_type != "message":
                raise AgentException.message(
                    "广播只支持普通消息，握手类消息请发给单个成员",
                    {"message_type": message_type},
                )
            return await self._broadcast(session_id, sender, content, scope=scope)
        if recipient == sender:
            raise AgentException.message("不能给自己发消息")
        if message_type == "shutdown_request":
            return await self._request_shutdown(
                session_id, sender, recipient, content, team_session=team_session
            )
        if message_type == "shutdown_response":
            return await self._respond_shutdown(
                session_id, sender, recipient, content, request_id, approve
            )
        message, wake = await self._deliver(
            session_id, sender, recipient, content, message_type, team_session=team_session,
            scope=scope,
        )
        return Delivery(messages=(message,), wake=wake)

    async def notify_lead(
        self,
        session_id: UUID,
        sender: str,
        content: str,
        *,
        activation: TeamActivationRecord | None = None,
    ) -> tuple[WakeHint, ...]:
        """单轮回信交给正在等候的负责人，普通队友仍走自动回合入队握手。"""
        if activation is not None and activation.turn_id is not None:
            success = activation.status == "completed" and bool(content.strip())
            payload = {"content": UserMessage(content).text} if success else None
            await self.repo.add_message(
                session_id, sender=sender, recipient=LEAD_NAME,
                content="已提交本轮交付" if success else "本次任务未能交付",
                message_type="idle_notification" if success else "assignment_failed",
                turn_id=activation.turn_id, sender_member_id=activation.member_id,
                assignment_id=activation.assignment_id, activation_id=activation.id,
                private_payload=payload,
            )
            return ()
        await self.repo.add_message(
            session_id, sender=sender, recipient=LEAD_NAME, content=content,
            message_type="idle_notification",
        )
        return await SessionService(self.db).ensure_lead_turn(session_id)

    async def _deliver(
        self,
        session_id: UUID,
        sender: str,
        recipient: str,
        content: str,
        message_type: str,
        request_id: UUID | None = None,
        *,
        team_session: bool = False,
        scope: MailboxScope | None = None,
        question: UserMessage | None = None,
        read_only: bool = True,
    ) -> tuple[TeamMessageRecord, tuple[WakeHint, ...]]:
        """锁住收件成员后建激活和邮件。单轮邮件由本轮负责人在提交后唤醒，不能开启新回合。"""
        wake: tuple[WakeHint, ...] = ()
        turn_id = scope.turn_id if scope else None
        activation_id = scope.activation_id if scope else None
        assignment_id = scope.assignment_id if scope else None
        member = None
        if recipient != LEAD_NAME:
            member = await self.repo.lock_member(
                session_id, recipient, scope_turn_id=scope.scope_turn_id if scope else None,
            )
            if member is None:
                raise AgentException.message("接收方不存在", {"recipient": recipient})
            if member.lifecycle == "shutdown":
                if not team_session:
                    raise AgentException.message("接收方已关停，请由负责人重新分派任务")
                if sender != LEAD_NAME or message_type not in ("message", "assignment"):
                    raise AgentException.message("只有负责人发消息才能让已关停的成员重新开工")
                member.lifecycle = "active"
                member.autonomous_cycles = 0
            wakeable = sender == LEAD_NAME or member.autonomous_cycles < TEAMMATE_MAX_AUTONOMOUS_CYCLES
            if scope is not None:
                item = scope.assignment(recipient)
                assignment_id = UUID(item.assignment_id)
                if item.role != member.role or item.agent_id != member.agent_id:
                    raise AgentException.message("收件成员与本轮分工不匹配", status_code=409)
                active = await self.repo.get_active_activation(member.id)
                if active is not None:
                    if active.turn_id != turn_id or active.assignment_id != assignment_id:
                        raise AgentException.message("成员正在处理其他邮件，请稍后重试", status_code=409)
                    if message_type == "assignment":
                        raise AgentException.message("该分工已投递", status_code=409)
                    activation_id = active.id
                else:
                    # 追加询问只允许已交付成员只读答复，不能提前唤醒审查员或重放失败任务。
                    if message_type != "assignment":
                        delivered = await self.assignment_receipts(scope.turn_id)
                        receipt = delivered.get(item.assignment_id)
                        if not wakeable or receipt is None or receipt.status != "succeeded":
                            raise AgentException.message("该成员当前不能接收追加询问", status_code=409)
                    hints = await self._wake_member(
                        member, turn_id=turn_id, assignment_id=assignment_id, read_only=read_only,
                    )
                    if not hints:
                        raise AgentException.message("协作成员当前无法唤醒", status_code=409)
                    activation_id = hints[0].run_id
            elif wakeable:
                wake = await self._wake_member(member)
        private_payload = None
        if scope is not None:
            if question is not None:
                private_payload = {"content": question.to_content()}
            else:
                private_payload = {"content": UserMessage(content).text}
                content = "本轮协作留言"
        message = await self.repo.add_message(
            session_id, sender=sender, recipient=recipient, content=content,
            message_type=message_type, request_id=request_id, turn_id=turn_id,
            sender_member_id=scope.sender_id if scope else None,
            recipient_member_id=member.id if member else None,
            activation_id=activation_id, assignment_id=assignment_id,
            private_payload=private_payload,
        )
        if recipient == LEAD_NAME and scope is None:
            wake = await SessionService(self.db).ensure_lead_turn(session_id)
        return message, wake

    async def _broadcast(
        self, session_id: UUID, sender: str, content: str, *, scope: MailboxScope | None = None,
    ) -> Delivery:
        """本轮广播只发给已经派发的成员，独立审查员在收到正式分工前不会提前启动。"""
        delivered: list[TeamMessageRecord] = []
        wake: list[WakeHint] = []
        recipients = await self.repo.list_members(
            session_id, scope_turn_id=scope.scope_turn_id if scope else None,
        )
        eligible = set()
        if scope:
            receipts = await self.assignment_receipts(scope.turn_id)
            for item in scope.progress.members:
                receipt = receipts.get(item.assignment_id)
                if receipt and receipt.status in ("running", "queued", "succeeded"):
                    eligible.add(item.name)
        for member in recipients:
            if member.name == sender or member.lifecycle == "shutdown":
                continue
            if scope and member.name not in eligible:
                continue
            message, woken = await self._deliver(
                session_id, sender, member.name, content, "broadcast", scope=scope,
            )
            delivered.append(message)
            wake.extend(woken)
        return Delivery(messages=tuple(delivered), wake=tuple(wake))

    async def _request_shutdown(
        self,
        session_id: UUID,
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
        request = await self.repo.create_request(
            session_id,
            kind="shutdown",
            requester=sender,
            target=recipient,
            reason=reason,
        )
        message, wake = await self._deliver(
            session_id,
            sender,
            recipient,
            reason,
            "shutdown_request",
            request.id,
            team_session=team_session,
        )
        return Delivery(messages=(message,), wake=wake)

    async def _respond_shutdown(
        self,
        session_id: UUID,
        sender: str,
        recipient: str,
        content: str,
        request_id: UUID | None,
        approve: bool | None,
    ) -> Delivery:
        """关停握手第二步：目标队友同意或拒绝；同意时本人置 shutdown，当前周期结束后不再工作。"""
        if request_id is None or approve is None:
            raise AgentException.message("回应关停请求必须提供 request_id 与 approve")
        request = await self.repo.lock_request(session_id, request_id)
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
            member = await self.repo.lock_member(session_id, sender)
            if member is not None:
                member.lifecycle = "shutdown"
            body = f"同意关停：{content}"
        else:
            body = f"拒绝关停：{content}"
        message, wake = await self._deliver(
            session_id, sender, recipient, body, "shutdown_response", request.id
        )
        return Delivery(messages=(message,), wake=wake)

    async def _ensure_sender(self, session_id: UUID, sender: str) -> None:
        if sender == LEAD_NAME:
            return
        member = await self.repo.get_member(session_id, sender)
        if member is None:
            raise AgentException.message("发送方不存在", {"sender": sender})

    async def lock_lead_mail(self, session_id: UUID, limit: int) -> list[LeadMail]:
        """会话域认领 lead 的输入时用（§8.2）：按到达顺序锁住至多 limit 条未读（FOR UPDATE SKIP LOCKED），
        不标已读；认领的那些由 mark_lead_mail_read 在同一事务里标已读。"""
        return [
            LeadMail(
                id=mail.id,
                created_at=mail.created_at,
                content=mail.content,
                text=render_team_mail(mail),
            )
            for mail in await self.repo.lock_unread(session_id, LEAD_NAME, limit)
        ]

    async def mark_lead_mail_read(self, mail_ids: Sequence[UUID]) -> None:
        """认领即入史：被认领的 lead 收件标已读，与入史的消息同一次提交。"""
        await self.repo.mark_read_ids(mail_ids)

    # ----- 激活：由唤醒直接启动 -----

    async def start_queued_activation(self, activation_id: UUID) -> ActivationLaunch | None:
        """把待启动激活转为运行中，并返回当前进程需要的运行参数。"""
        activation = await self.repo.get_activation_for_update(activation_id)
        if activation is None or activation.status != "queued":
            return None
        member = await self.repo.get_member_by_id(activation.member_id)
        if member is None:
            raise AgentException.message(
                "激活所属的团队成员不存在", {"activation_id": str(activation.id)}
            )
        if activation.turn_id is not None and member.agent_id is None:
            raise AgentException.message("团队成员绑定的 Agent 已不可用", status_code=409)
        activation.status = "running"
        activation.phase = "preparing"
        await self.db.flush()
        agent_type = member.agent_type
        if member.agent_id is None:
            agent_type = agent_type or "general-purpose"
        return ActivationLaunch(
            activation_id=activation.id,
            session_id=activation.session_id,
            member_id=member.id,
            member_name=member.name,
            agent_type=agent_type,
            agent_id=member.agent_id,
            turn_id=activation.turn_id,
            assignment_id=activation.assignment_id,
            read_only=activation.read_only,
        )

    # ----- 激活：执行中的数据库操作 -----

    async def load_activation(self, activation_id: UUID, member_id: UUID) -> ActivationState:
        """激活开始时的现场：成员快照与它的全部历史。"""
        member = await self.repo.get_member_by_id(member_id)
        activation = await self.repo.get_activation(activation_id)
        if member is None or activation is None or activation.member_id != member_id:
            raise AgentException.message("要激活的团队成员不存在", {"member_id": member_id})
        history = await self.repo.list_member_message_bodies(member_id, turn_id=activation.turn_id)
        return ActivationState(
            member=_member_view(member),
            history=tuple(history),
            phase=activation.phase,
        )

    async def member_status(self, session_id: UUID, name: str) -> str | None:
        """成员当前状态（派生，读已提交的值），队友每轮工具执行后据此判断是否已同意关停；成员不存在时为 None。"""
        state = await self.repo.get_member_state(session_id, name)
        if state is None:
            return None
        return derive_member_status(*state)

    async def _inbox_activations(self, activation: TeamActivationRecord) -> tuple[UUID, ...] | None:
        """只有周期交接可以接续前驱未读。重试和追问各自从新激活收件。"""
        if activation.turn_id is None:
            return None
        ids = [activation.id]
        predecessor_id = activation.predecessor_id
        while predecessor_id:
            previous = await self.repo.get_activation(predecessor_id)
            if (
                not previous or previous.id in ids or previous.turn_id != activation.turn_id
                or previous.member_id != activation.member_id
                or previous.assignment_id != activation.assignment_id
            ):
                raise AgentException.message("团队成员激活的前驱记录无效", status_code=409)
            ids.append(previous.id)
            predecessor_id = previous.predecessor_id
        return tuple(ids)

    async def begin_round(
        self,
        member_id: UUID,
        activation_id: UUID,
        *,
        identity: str,
    ) -> RoundStart:
        """轮次边界（§8.2、§10.2）：认领收件与可认领的任务，写进历史，阶段推进到 model，同一次提交。

        成员还没有历史时先写身份块与初始任务（名单成员没有初始任务）。收件按到达顺序至多
        INBOX_CLAIM_LIMIT 条、INBOX_CLAIM_MAX_CHARS 字，超出的留给下一个边界；一经认领即在历史里，
        失败、取消、崩溃都不重投递。收到 lead 的消息时自主周期计数清零。认领任务的行锁只持续这一次写（F3）。
        """
        activation = await self.repo.get_activation_for_update(activation_id)
        if not activation or activation.member_id != member_id or activation.status != "running":
            raise AgentException.message("该成员激活已失效", status_code=409)
        member = await self.repo.lock_member_by_id(member_id)
        if member is None:
            raise AgentException.message("团队成员不存在", {"member_id": member_id})
        turn_id = activation.turn_id
        rows: list[tuple[str, Any]] = []
        first = not await self.repo.has_member_messages(member.id, turn_id=turn_id)
        if first:
            rows.append(_user_row(identity))
            if turn_id is None and (member.prompt or "").strip():
                rows.append(_user_row(member.prompt or ""))
        mails = await self.repo.claim_unread(
            member.session_id,
            member.name,
            limit=INBOX_CLAIM_LIMIT,
            max_chars=INBOX_CLAIM_MAX_CHARS,
            turn_id=turn_id,
            recipient_member_id=member.id if turn_id else None,
            assignment_id=activation.assignment_id,
            activation_ids=await self._inbox_activations(activation),
        )
        if turn_id and first and not any(mail.message_type == "assignment" for mail in mails):
            raise AgentException.message("未找到本轮分工邮件，不能启动成员", status_code=409)
        if any(mail.sender == LEAD_NAME for mail in mails):
            member.autonomous_cycles = 0
        for mail in mails:
            if turn_id is None:
                rows.append(_user_row(render_team_mail(mail)))
                continue
            payload = (mail.private_payload or {}).get("content")
            body = UserMessage.from_content(payload)
            text = render_mail(mail.sender, mail.message_type, body.text, None)
            rows.append(("user", UserMessage(text, body.artifacts).to_content()))
        events: list[BusEvent] = []
        if turn_id is None:
            # 单轮任务只接收本分工的邮件，不代领常驻成员的任务和后台通知。
            events = await self._collect_resident_work(member, rows)
        await self.repo.add_member_messages(member, activation_id, rows)
        await self.repo.set_activation_phase(activation_id, "model")
        await self.db.flush()
        return RoundStart(rows=tuple(rows), task_events=tuple(events))

    async def _collect_resident_work(
        self, member: TeamMemberRecord, rows: list[tuple[str, Any]],
    ) -> list[BusEvent]:
        # 该队友发起的后台命令的完成通知，与收件一起入史（docs/sandbox-design.md 9.2 节）。
        sandboxes = SandboxService(self.db)
        notices = await sandboxes.lock_notices(
            member.session_id, f"{TEAMMATE_RECIPIENT_PREFIX}{member.name}", INBOX_CLAIM_LIMIT
        )
        rows.extend(_user_row(notice.content) for notice in notices)
        await sandboxes.consume_notices([notice.command_id for notice in notices], None)
        events: list[BusEvent] = []
        tasks = TaskService(self.db)
        for task in await tasks.list_claimable_tasks(member.session_id):
            claim = await tasks.claim_task(member.session_id, task.id, member.name)
            if claim.snapshot is not None:
                events.append(claim.snapshot)
            if claim.claimed:
                rows.append(
                    _user_row(f"[认领任务 #{task.id}] {task.subject}\n{task.description or ''}")
                )
        return events

    async def append_history(
        self,
        member_id: UUID,
        activation_id: UUID,
        rows: Sequence[tuple[str, Any]],
        *,
        phase: str | None = None,
        provider: str | None = None,
        model: str | None = None,
        stream_offset: int | None = None,
    ) -> None:
        """往成员历史追加一步（assistant 消息或工具结果），phase 非空时同一次写推进阶段。"""
        activation = await self.repo.get_activation_for_update(activation_id)
        if not activation or activation.member_id != member_id or activation.status != "running":
            raise AgentException.message("该成员激活已失效", status_code=409)
        member = await self.repo.get_member_by_id(member_id)
        if member is None:
            raise AgentException.message("团队成员不存在", {"member_id": member_id})
        await self.repo.add_member_messages(
            member,
            activation_id,
            rows,
            provider=provider,
            model=model,
            stream_offset=stream_offset,
        )
        if phase is not None:
            await self.repo.set_activation_phase(activation_id, phase)
        await self.db.flush()

    async def activation_stream_watermark(self, activation_id: UUID) -> int:
        """本次激活已持久化成员消息对应的最大事件序号。"""
        return await self.repo.activation_stream_watermark(activation_id)

    async def sub_run_stream_watermarks(self, root_run_id: UUID) -> dict[str, int]:
        """根运行各子运行独立的已持久化事件水位。"""
        offsets = await self.run_repo.stream_watermarks(root_run_id)
        return {subagent_run_key(run_id): offset for run_id, offset in offsets.items()}

    async def end_cycle(
        self,
        member_id: UUID,
        activation_id: UUID,
        *,
        report: str,
        last_cycle: bool,
    ) -> CycleEnd:
        """一个工作周期的收尾：锁成员行后自主周期计数加一，再判断去向。

        已关停 → 激活结束；还有该处理的未读（lead 的总要处理，别人的在自主周期没用尽时处理）→
        同一激活继续，本激活周期数用尽时交给后继激活（成员仍有活跃激活、保持工作中）；否则激活结束
        （成员随之派生为空闲）并给 lead 发带最终答复的空闲通知。投递持同一把锁，锁后再看未读，不会出现「消息已到、
        成员却停在空闲」。
        """
        activation = await self.repo.get_activation_for_update(activation_id)
        if activation is None or activation.member_id != member_id:
            raise AgentException.message("激活与团队成员不匹配", status_code=409)
        member = await self.repo.lock_member_by_id(member_id)
        if member is None:
            raise AgentException.message("团队成员不存在", {"member_id": member_id})
        successor = await self.repo.get_successor_activation_id(activation_id)
        if successor is not None:
            hints = () if activation.turn_id else (WakeHint("activation", successor),)
            return CycleEnd(CycleOutcome.HANDOVER, hints)
        if activation.status != "running":
            raise AgentException.message("该成员激活已结束", status_code=409)
        member.autonomous_cycles += 1
        if member.lifecycle == "shutdown":
            await self._finish(activation_id, "completed", "completed")
            return CycleEnd(CycleOutcome.SHUTDOWN)
        exhausted = member.autonomous_cycles >= TEAMMATE_MAX_AUTONOMOUS_CYCLES
        pending = await self.repo.has_unread(
            member.session_id, member.name, sender=LEAD_NAME if exhausted else None,
            turn_id=activation.turn_id, assignment_id=activation.assignment_id,
            recipient_member_id=member.id if activation.turn_id else None,
            activation_ids=await self._inbox_activations(activation),
        )
        if not pending and not exhausted and activation.turn_id is None:
            pending = await SandboxService(self.db).has_pending_notice(
                member.session_id, f"{TEAMMATE_RECIPIENT_PREFIX}{member.name}"
            )
        if pending and not last_cycle:
            # 阶段回到周期边界：在下一个轮次边界之前续跑，从新周期开始，不再重复本周期的收尾。
            await self.repo.set_activation_phase(activation_id, "preparing")
            await self.db.flush()
            return CycleEnd(CycleOutcome.CONTINUE)
        if pending:
            await self._finish(activation_id, "completed", "completed")
            successor = await self.repo.insert_queued_activation(
                member, predecessor_id=activation_id, turn_id=activation.turn_id,
                assignment_id=activation.assignment_id, read_only=activation.read_only,
            )
            hints = () if activation.turn_id else (WakeHint("activation", successor),)
            return CycleEnd(CycleOutcome.HANDOVER, hints)
        if activation.turn_id and not report.strip():
            await self._finish(activation_id, "failed", "failed", error="成员未返回有效交付")
        else:
            await self._finish(activation_id, "completed", "completed")
        if activation.turn_id:
            await self.notify_lead(member.session_id, member.name, report, activation=activation)
            outcome = CycleOutcome.IDLE if activation.status == "completed" else CycleOutcome.FAILED
            return CycleEnd(outcome)
        notice = report.strip() or "(没有文字答复)"
        if exhausted:
            notice = (
                f"{notice}\n\n[注意] 已连续自主工作 {member.autonomous_cycles} 个周期没有收到 lead 的消息，"
                "队友之间的消息不再唤醒它，等待 lead 指示。"
            )
        return CycleEnd(CycleOutcome.IDLE, await self.notify_lead(member.session_id, member.name, notice))

    async def stop_activation(
        self, activation_id: UUID, *, cancelled: bool,
    ) -> tuple[WakeHint, ...]:
        """回收未启动、执行异常或取消的激活。重复收尾不产生第二封回信。"""
        activation = await self.repo.get_activation_for_update(activation_id)
        if activation is None or activation.status not in ACTIVATION_ACTIVE_STATUSES:
            return ()
        member = await self.repo.lock_member_by_id(activation.member_id)
        if member is None:
            await self._finish(activation_id, "failed", "failed", error="团队成员已失效")
            return ()
        notice = "团队成员执行已停止" if cancelled else "团队成员未能完成本次执行"
        return await self._fail(
            member, activation_id, status="interrupted" if cancelled else "failed",
            end_reason="user_cancelled" if cancelled else "failed", error=notice, notice=notice,
        )

    async def interrupt_turn_activations(self, turn_id: UUID) -> None:
        """回合终结时一并回收尚未派发的协作激活，不更改普通队友和别轮的状态。"""
        for run in await self.active_mailbox_runs(turn_id):
            await self.stop_activation(run.activation_id, cancelled=True)

    async def fail_activation(
        self, member_id: UUID, activation_id: UUID, error: str
    ) -> tuple[WakeHint, ...]:
        """激活出错：激活记失败（成员随之派生为空闲，不自动重试），悬空的工具调用补「未执行」，并通知 lead。

        已认领的收件与任务不回滚（认领即入史），下次激活接着历史。抛错的工具调用已由执行体写了
        失败结果，其后的调用确定没有执行。
        """
        activation = await self.repo.get_activation_for_update(activation_id)
        if activation is None or activation.status not in ACTIVATION_ACTIVE_STATUSES:
            return ()
        if activation.member_id != member_id:
            raise AgentException.message("激活与团队成员不匹配", status_code=409)
        member = await self.repo.lock_member_by_id(member_id)
        if member is None:
            raise AgentException.message("团队成员不存在", {"member_id": member_id})
        return await self._fail(
            member,
            activation_id,
            status="failed",
            end_reason="failed",
            error=error,
            notice=f"[运行失败] {error}",
        )

    async def abandon_activation(
        self,
        member_id: UUID,
        activation_id: UUID,
        uncertain_tool_use_id: str,
        tool_name: str,
    ) -> tuple[WakeHint, ...]:
        """续跑时发现结果未知、不可重放的工具调用：激活转需要人工处理（§6.3，成员随之派生为空闲），并通知 lead。

        这个调用配对「结果未知」，同一条 assistant 消息里其后的调用配对「未执行」。
        """
        activation = await self.repo.get_activation_for_update(activation_id)
        if activation is None or activation.status not in ACTIVATION_ACTIVE_STATUSES:
            return ()
        if activation.member_id != member_id:
            raise AgentException.message("激活与团队成员不匹配", status_code=409)
        member = await self.repo.lock_member_by_id(member_id)
        if member is None:
            raise AgentException.message("团队成员不存在", {"member_id": member_id})
        return await self._fail(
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

    async def _fail(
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
        activation = await self.repo.get_activation(activation_id)
        if activation is None or activation.status not in ACTIVATION_ACTIVE_STATUSES:
            return ()
        if activation.status == "running":
            await self._pair_dangling_calls(member, activation, uncertain_tool_use_id)
        if activation.turn_id is not None:
            error = "本轮成员执行未完成"
        await self._finish(activation_id, status, end_reason, error=error)
        return await self.notify_lead(
            member.session_id, member.name, notice, activation=activation,
        )

    async def _pair_dangling_calls(
        self,
        member: TeamMemberRecord,
        activation: TeamActivationRecord,
        uncertain_tool_use_id: str | None,
    ) -> None:
        """终态补齐历史末尾悬空的 tool_use（I8）：结果未知的（uncertain 那个、账本里仍在执行中的）记「结果未知」，
        还没轮到执行的记「未执行」；本次激活账本里执行中的记录改 unknown（结果未知、未自动重试）。"""
        activation_id = activation.id
        history = await self.repo.list_member_message_bodies(member.id, turn_id=activation.turn_id)
        rows = [{"role": role, "content": content} for role, content in history]
        _, dangling = dangling_tool_calls(rows)
        caller = ToolCaller.teammate(activation_id, member.name)
        tools = ToolService(self.db)
        entries = await tools.ledger_entries(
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
            await self.repo.add_member_messages(member, activation_id, results)
        await tools.close_run(caller.run_id, INTERRUPTED_TOOL_RESULT)

    async def _finish(
        self,
        activation_id: UUID,
        status: str,
        end_reason: str,
        *,
        error: str | None = None,
    ) -> None:
        """激活走到终态时记录状态与原因。"""
        activation = await self.repo.get_activation(activation_id)
        if activation is None or activation.status not in ACTIVATION_ACTIVE_STATUSES:
            return
        activation.status = status
        activation.end_reason = end_reason
        activation.finished_at = datetime.now(UTC)
        activation.error_message = error
        await self.db.flush()

    # ----- 子代理运行记录 -----

    async def workflow_member_history(
        self, session_id: UUID, turn_ids: Sequence[UUID],
    ) -> dict[UUID, tuple[Assignment, ...]]:
        """按 Workflow 成员步骤归并历次尝试，只展示最后一次结果。"""
        grouped: dict[UUID, dict[str, Assignment]] = {}
        for row in await self.run_repo.list_workflow_runs(session_id, turn_ids):
            if not row.run_id or not row.tool_use_id or not row.agent_id:
                continue
            items = grouped.setdefault(row.run_id, {})
            previous = items.get(row.tool_use_id)
            items[row.tool_use_id] = Assignment(
                assignment_id=row.tool_use_id,
                agent_id=row.agent_id,
                name=row.agent_name,
                role="工作流成员",
                status=cast(AssignmentStatus, row.status),
                report=report_excerpt(row.report),
                attempts=previous.attempts + 1 if previous else 1,
            )
        return {key: tuple(value.values()) for key, value in grouped.items()}

    async def list_subagent_runs_for_user(
        self,
        session_id: UUID,
        user_id: UUID,
        workspace_id: UUID,
    ) -> list[SubAgentRunRecord]:
        await SessionService(self.db).require_read_access(
            session_id,
            user_id,
            workspace_id,
        )
        return await self.run_repo.list_by_session(session_id)

    async def open_subagent_run(
        self,
        session_id: UUID,
        member_name: str,
        prompt: str,
        *,
        agent_id: UUID | None,
        agent_name: str,
        parent: ToolCallKey,
    ) -> UUID:
        """建一条 running 的子代理运行记录（指回父调用）并返回 ID；agent_id 只有数据库 Agent 构造的规格才传入，
        agent_name 是显示名（数据库 Agent 为 agents.name 原文，内置子代理为 agent_type 值）。

        同一父调用上一次尝试还在 running（根运行续跑时对账确认可以重新执行）：先把它改 interrupted、它账本里仍在
        执行中的意图改 unknown，再建新记录；同一父调用至多一条 running 由部分唯一索引保证。
        """
        for stale in await self.run_repo.interrupt_running(
            parent.run_id, caller_key=parent.caller_key, tool_use_id=parent.tool_use_id
        ):
            caller_key = ToolCaller.subagent(parent.run_id, stale).caller_key
            await ToolService(self.db).close_caller(parent.run_id, caller_key, INTERRUPTED_TOOL_RESULT)
        return await self.run_repo.create(
            session_id,
            member_name,
            prompt,
            agent_id=agent_id,
            agent_name=agent_name,
            run_id=parent.run_id,
            caller_key=parent.caller_key,
            tool_use_id=parent.tool_use_id,
        )

    async def finish_subagent_run(
        self,
        run_id: UUID,
        *,
        report: str | None = None,
        error: str | None = None,
        stream_offset: int | None = None,
    ) -> bool:
        """子代理结束：有报告记 succeeded，否则 failed（error 写错误信息）；只在仍是 running 时写，返回是否命中。"""
        if report is not None:
            return await self.run_repo.finish(
                run_id,
                status="succeeded",
                report=report,
                error_message=None,
                stream_offset=stream_offset,
            )
        return await self.run_repo.finish(
            run_id,
            status="failed",
            report=None,
            error_message=error,
            stream_offset=stream_offset,
        )

    async def interrupt_subagent_runs(self, root_run_id: UUID) -> None:
        """根运行走到终态：其下仍在 running 的子运行改 interrupted（§13.1）；它们的悬空意图由终态操作按 §6.3 收尾。"""
        await self.run_repo.interrupt_running(root_run_id)

    async def parent_call_states(
        self,
        run_id: UUID,
        caller_key: str,
        tool_use_ids: Sequence[str] | None = None,
    ) -> dict[str, ParentCallState]:
        """父调用的子运行现状，按 tool_use_id：最近一次运行的状态与报告，以及历次子运行的账本里是否有 safe 以外的
        已执行效果（续跑对账用，§7.2）。tool_use_ids 为 None 表示这个发起方的全部父调用。"""
        runs = await self.run_repo.list_by_parent(run_id, caller_key, tool_use_ids)
        callers: dict[str, list[str]] = {}
        latest: dict[str, SubAgentRunRecord] = {}
        for run in runs:
            assert run.tool_use_id is not None
            callers.setdefault(run.tool_use_id, []).append(
                ToolCaller.subagent(run_id, run.id).caller_key
            )
            latest[run.tool_use_id] = run
        unsafe = await ToolService(self.db).callers_with_unsafe_effects(
            run_id, [key for keys in callers.values() for key in keys]
        )
        states: dict[str, ParentCallState] = {}
        for tool_use_id, run in latest.items():
            states[tool_use_id] = ParentCallState(
                status=run.status,
                report=run.report if run.status == "succeeded" else None,
                member_name=run.member_name,
                unsafe_effects=any(key in unsafe for key in callers[tool_use_id]),
                subagent_run_id=run.id,
            )
        return states


# ---------- 数据库操作：HTTP 接口经 AsyncSession 直接执行，交回值对象 ----------


async def list_team_members(
    db: AsyncSession, session_id: UUID, user_id: UUID, workspace_id: UUID
) -> list[TeamMemberResponse]:
    return await TeamService(db).list_members_for_user(session_id, user_id, workspace_id)


async def list_team_messages(
    db: AsyncSession, session_id: UUID, user_id: UUID, workspace_id: UUID
) -> list[TeamMessageResponse]:
    messages = await TeamService(db).list_messages_for_user(session_id, user_id, workspace_id)
    return [TeamMessageResponse.model_validate(item) for item in messages]


async def list_subagent_runs(
    db: AsyncSession, session_id: UUID, user_id: UUID, workspace_id: UUID
) -> list[SubAgentRunResponse]:
    runs = await TeamService(db).list_subagent_runs_for_user(session_id, user_id, workspace_id)
    return [SubAgentRunResponse.model_validate(item) for item in runs]


async def list_activations(
    db: AsyncSession, session_id: UUID, user_id: UUID, workspace_id: UUID, limit: int
) -> list[TeamActivationResponse]:
    """最近的激活在前。"""
    activations = await TeamService(db).list_activations_for_user(
        session_id, user_id, workspace_id, limit=limit
    )
    return [TeamActivationResponse.model_validate(item) for item in activations]


async def check_activation_access(
    db: AsyncSession, session_id: UUID, activation_id: UUID, user_id: UUID, workspace_id: UUID
) -> None:
    """订阅激活事件流之前：会话可读，激活属于该会话。"""
    await TeamService(db).require_activation_access(session_id, activation_id, user_id, workspace_id)


async def check_read_access(db: AsyncSession, session_id: UUID, user_id: UUID, workspace_id: UUID) -> None:
    """订阅会话团队流之前：会话可读。"""
    await TeamService(db).require_read_access(session_id, user_id, workspace_id)
