"""团队协作的轮次快照。分派按名单席位定位，同一 Agent 可以承担不同职责。"""

from typing import Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field

from core.errors import AgentException
from harness.domain.team_evidence import ReviewReport

type CollaborationPhase = Literal[
    "preparing", "working", "integrating", "reviewing", "completed", "blocked", "lead_only",
]
type AssignmentStatus = Literal["idle", "pending", "running", "succeeded", "failed", "interrupted"]
type AcceptanceDecision = Literal["accepted", "rejected", "partial"]


def report_excerpt(report: str | None, *, review: bool = False) -> str | None:
    """卡片只承载有限的正文摘要，避免把代码块或整份交付重复写进每帧进度。"""
    if not report:
        return None
    if review:
        receipt = ReviewReport.read(report)
        if receipt is None:
            return "未取得有效的审查结论。"
        labels = {"passed": "审查通过", "needs_changes": "需修复", "inconclusive": "证据不足"}
        report = f"{labels[receipt.verdict]}。{receipt.evidence}"
    summary = report.partition("```")[0].strip()
    if not summary:
        return "已提交代码片段"
    return summary[:480] + ("…" if len(summary) > 480 else "")


class Assignment(BaseModel):
    """任务 ID 由服务端生成，模型只能选择预先冻结的名单席位。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    assignment_id: str = Field(default_factory=lambda: str(uuid4()))
    agent_id: UUID
    name: str
    role: str
    stage: Literal["work", "review"] = "work"
    task: str = ""
    acceptance: str = ""
    paths: tuple[str, ...] = ()
    status: AssignmentStatus = "idle"
    report: str | None = None
    decision: AcceptanceDecision | None = None
    reason: str | None = None
    attempts: int = 0
    review_build_id: UUID | None = None


class MailboxEntry(BaseModel):
    """投递轨迹只包含真实邮件的路由和读取状态，不复制内部正文。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: UUID
    sender: str
    recipient: str
    message_type: str
    read: bool
    assignment_id: UUID | None
    activation_id: UUID | None
    follow_up: bool = False


class Collaboration(BaseModel):
    """协作卡只保存分工、进度和回执摘要。原始交付由负责人从邮箱领取。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    team_name: str
    phase: CollaborationPhase
    note: str
    members: tuple[Assignment, ...]
    # 仍按原名单定位席位。已结束的任务再次派发前归档，保留与原始邮件、采纳记录的关联。
    history: tuple[Assignment, ...] = ()
    mailbox: tuple[MailboxEntry, ...] = ()
    build_status: str | None = None
    build_id: UUID | None = None
    edit_sequence: int | None = None
    requires_changes: bool = False
    review_round: int = 0
    clarification_id: str | None = None

    def with_member(self, member: Assignment) -> Collaboration:
        members = list(self.members)
        for index, current in enumerate(members):
            if current.assignment_id == member.assignment_id:
                members[index] = member
                return self.model_copy(update={"members": tuple(members)})
        raise AgentException.message("本轮未分配此团队任务", status_code=409)

    def interrupted(self, note: str) -> Collaboration:
        """保留已完成的成果，未交付的运行不能继续显示为进行中。"""
        members = []
        for member in self.members:
            if member.status in ("running", "pending"):
                member = member.model_copy(update={"status": "interrupted"})
            members.append(member)
        changes = {"phase": "blocked", "note": note, "members": tuple(members)}
        return self.model_copy(update=changes)


class PlannedTask(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    seat: int = Field(description="从 1 开始的名单序号，每批同一席位限一次，交付后可追加")
    stage: Literal["work", "review"]
    task: str = Field(description="独立、具体的任务，以当前业务和现有代码为准")
    acceptance: str = Field(description="可核验的交付要求")
    paths: list[str] = Field(description="所需的已有源码路径，没有则为空数组")


class TeamPlan(BaseModel):
    model_config = ConfigDict(extra="forbid")

    requires_changes: bool = Field(description="本次是否需要修改。应用草稿仅由负责人保存并核验构建")
    tasks: list[PlannedTask] = Field(description="本次正式委派所需的执行和复核任务")

    def assign(
        self,
        initial: Collaboration,
        *,
        development: bool,
        available_paths: tuple[str, ...],
        edit_sequence: int | None,
    ) -> Collaboration:
        """成员身份、路径及依赖完全由运行时校验，不接受模型自造的身份或版本。"""
        if not self.tasks:
            raise AgentException.message("请提供本次需要派发的任务")
        members = list(initial.members)
        history = list(initial.history)
        for item in self.tasks:
            if not 1 <= item.seat <= len(members):
                raise AgentException.message("团队分工包含无效的成员席位")
            previous = members[item.seat - 1]
            if previous.status in ("pending", "running"):
                raise AgentException.message("该成员已有在途分工，请用 SendMessage 补充或等待交付")
            if not (1 <= len(item.task) <= 800 and 1 <= len(item.acceptance) <= 500):
                raise AgentException.message("团队分工缺少清晰的任务或验收要求")
            if set(item.paths).difference(available_paths):
                raise AgentException.message("团队分工引用了当前草稿中不存在的文件")
            if previous.task:
                history.append(previous)
            members[item.seat - 1] = Assignment(
                agent_id=previous.agent_id,
                name=previous.name,
                role=previous.role,
                task=item.task,
                acceptance=item.acceptance,
                paths=tuple(dict.fromkeys(item.paths)),
                stage=item.stage,
                status="pending",
            )
        requires_changes = initial.requires_changes or (development and self.requires_changes)
        if development and self.requires_changes and not any(t.stage == "work" for t in self.tasks):
            raise AgentException.message("需要成员提供修改补丁时，请先指定执行任务")
        changes = {
            "phase": "working",
            "members": tuple(members),
            "history": tuple(history),
            "note": "负责人已安排分工，成员将通过 Mailbox 交付",
            "requires_changes": requires_changes,
            "edit_sequence": initial.edit_sequence if initial.build_id else edit_sequence,
        }
        return initial.model_copy(update=changes)


class MemberDecision(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    seat: int = Field(description="验收请求给出的交付编号，同一席位追加任务时分别核对")
    decision: AcceptanceDecision
    reason: str = Field(description="说明实际采纳或未采纳的具体内容及依据，不含源码")


class TeamAcceptance(BaseModel):
    model_config = ConfigDict(extra="forbid")

    decisions: list[MemberDecision]
    answer_supported: bool = Field(
        strict=True, description="候选答复对交付、采纳、业务操作和验证结果的陈述是否有证据支持",
    )

    def apply(self, state: Collaboration) -> Collaboration:
        members = [*state.members, *state.history]
        pending = {
            index for index, member in enumerate(members, 1) if member.status == "succeeded"
        }
        for item in self.decisions:
            if item.seat not in pending or not item.reason:
                raise AgentException.message("团队验收记录与成员实际交付不一致")
            pending.remove(item.seat)
            changes = {"decision": item.decision, "reason": item.reason[:400]}
            members[item.seat - 1] = members[item.seat - 1].model_copy(update=changes)
        if pending:
            raise AgentException.message("负责人尚未逐项验收成员交付")
        split = len(state.members)
        assignments = {"members": tuple(members[:split]), "history": tuple(members[split:])}
        return state.model_copy(update=assignments)

    def reviews_passed(self, state: Collaboration, reports: dict[str, str | None]) -> bool:
        """逐项核对本次审查原件和负责人采纳决定。卡片摘要和其他轮次的结论不能代替原件。"""
        decisions = {item.seat: item.decision for item in self.decisions}
        # 追加工作不能冲掉先前的审查。只用同一审查员针对当前版本的最新结论。
        latest = {}
        for seat, member in enumerate(state.history, len(state.members) + 1):
            if member.stage == "review" and member.review_build_id == state.build_id:
                latest[member.name] = (seat, member)
        for seat, member in enumerate(state.members, 1):
            if member.stage == "review" and member.review_build_id == state.build_id:
                latest[member.name] = (seat, member)
        for seat, member in latest.values():
            if member.status != "succeeded" or decisions.get(seat) != "accepted":
                return False
            receipt = ReviewReport.read(reports.get(member.assignment_id))
            if receipt is None or receipt.verdict != "passed":
                return False
        return True
