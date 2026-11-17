"""团队域服务：团队与成员、只追加的收件箱、成员激活的认领与收尾、关停握手、子代理运行记录。

并发约定：投递、转空闲、认领、关停都先锁收件人或本人的成员行，彼此串行，
所以「转空闲」与「投递」不会互相错过（见 docs/team-mailbox-design.md 第 4.2 节）。
激活的长事务只在周期收尾时短暂锁成员行，不在模型调用期间持有成员行锁。
本服务是同步数据层，只 flush 不提交：工具写入由团队邮箱在短事务里提交，激活收尾由激活执行提交；
不持有事件总线，认领任务产生的任务快照随返回值交回，由调用方发出。
"""

import json
import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Protocol
from uuid import UUID

from sqlalchemy.exc import DataError
from sqlalchemy.orm import Session

from core.errors import AgentException, LeaseLostError
from harness.app.session_port import TurnExecutionState
from harness.app.uow_port import RunFence
from session.service import SessionService
from task.models import TaskRecord
from task.service import TaskClaim, TaskService
from team.models import (
    LEAD_NAME,
    SubAgentRunRecord,
    TeamActivationRecord,
    TeamMemberRecord,
    TeamMessageRecord,
    TeamRecord,
)
from team.repository import TeamRepository
from team.subagent_run_repository import SubAgentRunRepository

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


def fence_activation(db: Session, fence: RunFence) -> None:
    """激活的围栏：锁住激活行，在锁内校验租约（docs/short-transaction-design.md §5.2 第 3 步）。

    由组装根注册到工作单元网关，在每次带 activation 围栏的写脚本之前执行；失租抛 LeaseLostError。
    """
    fence.verify(TeamRepository(db).lock_activation_lease(fence.run_id, exclusive=fence.exclusive))


def parse_member_history(history: str) -> list[tuple[str, Any]]:
    """队友历史 JSON → [(role, content)]；空串为空历史，其余必须是带 role 的消息对象数组。"""
    text = history.strip()
    if not text:
        return []
    data = json.loads(text)
    if not isinstance(data, list) or not all(
        isinstance(item, dict) and isinstance(item.get("role"), str) for item in data
    ):
        raise AgentException.message("队友历史不是消息对象数组")
    return [(item["role"], item.get("content")) for item in data]


class CycleOutcome(StrEnum):
    """一个工作周期收尾后的去向。"""

    CONTINUE = "continue"
    IDLE = "idle"
    SHUTDOWN = "shutdown"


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
    """认领到的一次激活：提交后由运行时据此启动后台执行。

    agent_id 非空表示 Team 名单里的自建 Agent，此时 agent_type 为空；否则按内置类型 agent_type 运行。
    """

    activation_id: UUID
    session_id: int
    member_name: str
    agent_type: str | None
    owner: str
    agent_id: int | None = None


@dataclass(frozen=True)
class ActivationTermination:
    """激活执行收尾的结果；offset 是为 run_end 分配的 offset。"""

    activation_id: UUID
    session_id: int
    status: str
    offset: int


@dataclass(frozen=True)
class Delivery:
    """一次投递的结果：落库的消息，以及提交后要唤醒谁。"""

    messages: tuple[TeamMessageRecord, ...]
    wake_lead: bool
    wake_members: bool


class TeamService:
    def __init__(self, db: Session):
        self.db = db
        self.repo = TeamRepository(db)
        self.run_repo = SubAgentRunRepository(db)

    # ----- 只读查询 -----

    def list_members(self, session_id: int) -> list[TeamMemberRecord]:
        SessionService(self.db).get_required(session_id)
        return self.repo.list_members(session_id)

    def get_member(self, session_id: int, name: str) -> TeamMemberRecord | None:
        SessionService(self.db).get_required(session_id)
        return self.repo.get_member(session_id, name)

    def list_members_for_user(
        self,
        session_id: int,
        user_id: int,
        workspace_id: int,
    ) -> list[TeamMemberRecord]:
        SessionService(self.db).require_read_access(
            session_id,
            user_id,
            workspace_id,
        )
        return self.repo.list_members(session_id)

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
        """激活的业务状态与是否有执行中的任务，形状与轮次一致，供事件流跟随复用。"""
        found = self.repo.get_activation_lease_state(activation_id)
        if found is None:
            return None
        activation, executing = found
        return TurnExecutionState(
            turn_id=activation.id,
            session_id=activation.session_id,
            status=activation.status,
            executing=executing,
            last_event_offset=activation.last_event_offset,
        )

    def member_status(self, session_id: int, name: str) -> str | None:
        """成员当前状态（读已提交的值），队友每轮工具执行后据此判断是否已同意关停。"""
        return self.repo.get_member_status(session_id, name)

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
        """派生队友，置 working 等待认领。

        新成员的初始任务作为历史首条；已空闲或已关停的同名成员复活，保留历史，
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
            return member, Delivery(messages=(), wake_lead=False, wake_members=True)
        if member.status == "working":
            raise AgentException.message(
                "该队友正在工作，请用 SendMessage 给它追加任务",
                {"name": name},
            )
        member.role = role
        member.agent_type = agent_type
        member.prompt = prompt
        member.team_id = team.id
        member.status = "working"
        member.autonomous_cycles = 0
        message = self.repo.add_message(
            session_id,
            sender=LEAD_NAME,
            recipient=name,
            content=prompt,
            message_type="message",
        )
        return member, Delivery(messages=(message,), wake_lead=False, wake_members=True)

    def seed_roster(
        self,
        session_id: int,
        *,
        team_name: str,
        members: Sequence[RosterEntry],
        creator_id: str | None,
    ) -> TeamRecord:
        """新建 Team 会话时预建运行时团队与名单成员，与发消息准入同一事务，提交由调用方负责。

        成员为 idle、带 agent_id、没有子代理类型与初始任务；lead 收件箱为空，周期兜底不会认领它们，
        也不会起自动回合，lead 用 SendMessage 分派后才激活。会话刚由同一事务建出，不再复查存在性。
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
                status="idle",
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
        message = self._deliver(
            session_id, sender, recipient, content, message_type, team_session=team_session
        )
        return self._delivery((message,))

    def notify_lead(self, session_id: int, sender: str, content: str) -> TeamMessageRecord:
        """队友转空闲或失败时系统给 lead 发通知；lead 没有成员行，无需加锁。"""
        return self.repo.add_message(
            session_id,
            sender=sender,
            recipient=LEAD_NAME,
            content=content,
            message_type="idle_notification",
        )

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
    ) -> TeamMessageRecord:
        """锁收件人成员行后写入，收件人空闲时改回 working；与转空闲互斥，不会错过唤醒。

        已关停的收件人拒收；Team 会话没有 TeamSpawn，lead 发普通消息即让名单成员复活（改回 working）。
        """
        if recipient != LEAD_NAME:
            member = self.repo.lock_member(session_id, recipient)
            if member is None:
                raise AgentException.message("接收方不存在", {"recipient": recipient})
            if member.status == "shutdown":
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
                member.status = "working"
                member.autonomous_cycles = 0
            # 自主周期用尽的队友只被 lead 唤醒，队友之间的消息留在收件箱里等它下次工作时处理。
            wakeable = (
                sender == LEAD_NAME or member.autonomous_cycles < TEAMMATE_MAX_AUTONOMOUS_CYCLES
            )
            if member.status == "idle" and wakeable:
                member.status = "working"
        return self.repo.add_message(
            session_id,
            sender=sender,
            recipient=recipient,
            content=content,
            message_type=message_type,
            request_id=request_id,
        )

    def _broadcast(self, session_id: int, sender: str, content: str) -> Delivery:
        """发给除发送方与已关停成员外的全体队友。"""
        delivered: list[TeamMessageRecord] = []
        for member in self.repo.list_members(session_id):
            if member.name == sender or member.status == "shutdown":
                continue
            delivered.append(
                self._deliver(session_id, sender, member.name, content, "broadcast")
            )
        return self._delivery(tuple(delivered))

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
        message = self._deliver(
            session_id,
            sender,
            recipient,
            reason,
            "shutdown_request",
            request.id,
            team_session=team_session,
        )
        return self._delivery((message,))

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
                member.status = "shutdown"
            body = f"同意关停：{content}"
        else:
            body = f"拒绝关停：{content}"
        message = self._deliver(
            session_id, sender, recipient, body, "shutdown_response", request.id
        )
        return self._delivery((message,))

    def _delivery(self, messages: tuple[TeamMessageRecord, ...]) -> Delivery:
        return Delivery(
            messages=messages,
            wake_lead=any(message.recipient == LEAD_NAME for message in messages),
            wake_members=any(message.recipient != LEAD_NAME for message in messages),
        )

    def _ensure_sender(self, session_id: int, sender: str) -> None:
        if sender == LEAD_NAME:
            return
        member = self.repo.get_member(session_id, sender)
        if member is None:
            raise AgentException.message("发送方不存在", {"sender": sender})

    def claim_inbox(self, session_id: int, recipient: str) -> list[TeamMessageRecord]:
        """取出收件人的未读消息并标已读；已读标记随调用方事务提交，回滚则重回未读（至少一次）。"""
        return self.repo.claim_unread(session_id, recipient)

    def has_unread(self, session_id: int, recipient: str) -> bool:
        return self.repo.has_unread(session_id, recipient)

    # ----- 激活：认领、周期收尾、失败 -----

    def claim_members(
        self,
        session_id: int,
        new_owner: Callable[[], str],
        lease_seconds: float,
    ) -> list[ActivationClaim]:
        """认领本会话全部待认领成员，各建一次执行中的激活；调用方提交后再启动后台执行。"""
        claims: list[ActivationClaim] = []
        for member in self.repo.lock_claimable_members(session_id):
            owner = new_owner()
            activation = self.repo.create_activation(member, owner, lease_seconds)
            # 名单成员按自建 Agent 运行；内置类型队友缺类型时回落 general-purpose。
            agent_type = member.agent_type
            if member.agent_id is None:
                agent_type = agent_type or "general-purpose"
            claims.append(
                ActivationClaim(
                    activation_id=activation.id,
                    session_id=session_id,
                    member_name=member.name,
                    agent_type=agent_type,
                    owner=owner,
                    agent_id=member.agent_id,
                )
            )
        return claims

    def list_sessions_needing_activation(self) -> list[int]:
        return self.repo.list_sessions_with_claimable_members()

    def list_sessions_with_lead_unread(self) -> list[int]:
        return self.repo.list_sessions_with_lead_unread()

    def finish_cycle(
        self,
        session_id: int,
        name: str,
        activation_id: UUID,
        owner: str,
        *,
        history: str,
        heard_from_lead: bool,
        report: str,
    ) -> CycleOutcome:
        """一个工作周期的收尾，与本周期的已读标记同一事务提交。

        锁成员行后判断去向：已关停 → 结束；还有未读且自主周期未用尽 → 同一激活继续；
        否则原子转空闲并给 lead 发带最终答复的空闲通知。转空闲与投递都持成员行锁，
        锁后再看未读，所以不会出现「消息已到、成员却停在空闲」。
        """
        member = self.repo.lock_member(session_id, name)
        if member is None:
            raise AgentException.message("团队成员不存在", {"name": name})
        self._fence(activation_id, owner)
        member.history = history
        self._sync_member_messages(member, activation_id, history)
        if heard_from_lead:
            member.autonomous_cycles = 1
        else:
            member.autonomous_cycles += 1
        if member.status == "shutdown":
            self._end_activation(activation_id, "completed")
            self.repo.flush()
            return CycleOutcome.SHUTDOWN
        exhausted = member.autonomous_cycles >= TEAMMATE_MAX_AUTONOMOUS_CYCLES
        if not exhausted and self.repo.has_unread(session_id, name):
            self.repo.flush()
            return CycleOutcome.CONTINUE
        member.status = "idle"
        self._end_activation(activation_id, "completed")
        notice = report.strip() or "(没有文字答复)"
        if exhausted:
            notice = (
                f"{notice}\n\n[注意] 已连续自主工作 {member.autonomous_cycles} 个周期没有收到 lead 的消息，"
                "队友之间的消息不再唤醒它，等待 lead 指示。"
            )
        self.notify_lead(session_id, name, notice)
        return CycleOutcome.IDLE

    def _sync_member_messages(
        self,
        member: TeamMemberRecord,
        activation_id: UUID,
        history: str,
    ) -> None:
        """双写：让 team_member_messages 与刚写回的 history 逐条一致（§10.1，第 5 步读路径切换前的过渡）。

        历史正常只在末尾追加：已落库的行是新历史的前缀时只追加其后的部分，记本次激活；不是前缀时
        （如给缺身份块的旧历史在最前面补上身份块）软删旧行、整段重写，分不清哪些是本周期的，激活 ID 留空。
        写在 SAVEPOINT 里：新表收不下（如 JSONB 不收的 \\u0000）时回到 SAVEPOINT、记告警，旧字段照常提交，
        下个周期再按前缀对齐。history 由同一个调用方传来，在这里解析才能保证两份内容出自同一份数据。
        """
        messages = parse_member_history(history)
        stored = self.repo.list_member_message_bodies(member.id)
        appended = messages[: len(stored)] == stored
        try:
            with self.db.begin_nested():
                if appended:
                    self.repo.add_member_messages(member, activation_id, messages[len(stored) :])
                else:
                    self.repo.soft_delete_member_messages(member.id)
                    self.repo.add_member_messages(member, None, messages)
        except DataError as exc:
            logger.warning(
                "队友历史写入追加表失败，旧字段照常写回，成员 ID=%s",
                member.id,
                extra={
                    "member_id": member.id,
                    "activation_id": str(activation_id),
                    "error_type": type(exc.orig).__name__,
                },
            )
            return
        if not appended:
            logger.warning(
                "队友历史不是在末尾追加，追加表已整段重写，成员 ID=%s",
                member.id,
                extra={"member_id": member.id, "activation_id": str(activation_id)},
            )

    def end_activation_for_handover(self, activation_id: UUID, owner: str) -> None:
        """单次激活的周期数用尽：激活结束、成员保持 working，由下一次认领接着干。"""
        self._fence(activation_id, owner)
        self._end_activation(activation_id, "completed")
        self.repo.flush()

    def fail_activation(
        self,
        session_id: int,
        name: str,
        activation_id: UUID,
        owner: str,
        error: str,
    ) -> None:
        """激活出错：成员转空闲（不自动重试），激活记失败并通知 lead；本周期的已读标记已随回滚撤销。

        租约已失效（被回收或被接管）时抛 LeaseLostError，什么都不写。
        """
        member = self.repo.lock_member(session_id, name)
        self._fence(activation_id, owner)
        if member is not None and member.status != "shutdown":
            member.status = "idle"
        self._end_activation(activation_id, "failed", error=error)
        self.notify_lead(session_id, name, f"[运行失败] {error}")

    def _end_activation(
        self,
        activation_id: UUID,
        status: str,
        *,
        error: str | None = None,
    ) -> None:
        activation = self.repo.get_activation(activation_id)
        if activation is None or activation.status != "running":
            return
        activation.status = status
        activation.finished_at = datetime.now(UTC)
        activation.error_message = error

    def _fence(self, activation_id: UUID, owner: str) -> None:
        """提交前锁定激活并确认租约仍属于本次执行；已被回收或接管时抛 LeaseLostError。

        加锁顺序固定为「成员 → 激活」，与执行收尾、回收（只锁激活）不会互相等待成环。
        """
        found = self.repo.get_activation_lease_state(activation_id, for_update=True)
        if found is None or found[0].lease_owner != owner:
            raise LeaseLostError("团队成员激活的租约已失效", {"activation_id": str(activation_id)})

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
        """持有者收尾：仍是 running 说明执行被中断（进程关闭或失联），记 interrupted，成员保持原状态
        等下次认领；再为 run_end 分配 offset。租约在 run_end 写入后才由 release 清除。"""
        self._fence(activation_id, owner)
        activation = self.repo.get_activation(activation_id)
        assert activation is not None
        if activation.status == "running":
            activation.status = "interrupted"
            activation.finished_at = datetime.now(UTC)
            self.repo.flush()
        offset = self.reserve_activation_offsets(activation_id, owner, 1)
        return ActivationTermination(
            activation.id, activation.session_id, activation.status, offset
        )

    def release_activation_lease(self, activation_id: UUID, owner: str) -> None:
        self.repo.clear_activation_lease(activation_id, owner=owner)

    def list_reapable_activation_ids(self, *, include_unleased_running: bool) -> list[UUID]:
        return self.repo.list_reapable_activation_ids(
            include_unleased_running=include_unleased_running,
        )

    def reap_activation(
        self,
        activation_id: UUID,
        *,
        include_unleased_running: bool,
    ) -> ActivationTermination | None:
        """回收孤儿激活：加锁复核仍是过期租约（或启动时的无租约 running）才收尾，记 interrupted；
        成员保持 working，之后由周期兜底重新认领。已被续约或认领时返回 None。"""
        found = self.repo.get_activation_lease_state(activation_id, for_update=True)
        if found is None:
            return None
        activation, executing = found
        expired = activation.lease_owner is not None and not executing
        unleased = (
            include_unleased_running
            and activation.lease_owner is None
            and activation.status == "running"
        )
        if not (expired or unleased):
            return None
        offset = self.repo.clear_activation_lease(activation_id, reserve_offset=True)
        if offset is None:
            return None
        if activation.status == "running":
            activation.status = "interrupted"
            activation.finished_at = datetime.now(UTC)
            self.repo.flush()
        return ActivationTermination(
            activation.id, activation.session_id, activation.status, offset
        )

    # ----- 任务认领(委托 task 域 service,多实例安全) -----
    # 任务认领属 task 域，跨域调用经其 service，不直接持有 repository。
    # 会话存在性校验由 TaskService 负责,此处不重复校验以免同一次认领查两遍。

    def list_claimable_tasks(self, session_id: int) -> list[TaskRecord]:
        return TaskService(self.db).list_claimable_tasks(session_id)

    def claim_task(self, session_id: int, task_id: int, owner: str) -> TaskClaim:
        """认领成功时 task 域交回的任务快照随结果原样交回，由调用方发出。"""
        return TaskService(self.db).claim_task(session_id, task_id, owner)

    # ----- 子代理运行记录：只 flush 不提交，提交由子代理运行器在收尾时负责 -----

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

    def create_subagent_run(
        self,
        session_id: int,
        member_name: str,
        prompt: str,
        *,
        agent_id: int | None = None,
    ) -> SubAgentRunRecord:
        """建一条 running 的子代理运行记录；agent_id 只有数据库 Agent 构造的规格才传入。"""
        return self.run_repo.create(session_id, member_name, prompt, agent_id=agent_id)

    def succeed_subagent_run(self, run: SubAgentRunRecord, report: str) -> SubAgentRunRecord:
        return self.run_repo.succeed(run, report)

    def fail_subagent_run(
        self,
        run: SubAgentRunRecord,
        error_message: str,
    ) -> SubAgentRunRecord:
        return self.run_repo.fail(run, error_message)
