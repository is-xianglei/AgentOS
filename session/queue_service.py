"""回合入队和输入认领，用户发言、团队收件与命令通知共用同一事务。"""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from sqlalchemy.exc import IntegrityError

from artifact.service import ArtifactService
from core.config import settings
from core.errors import AgentException
from core.wake import WakeHint
from harness.domain.collaboration import Collaboration
from harness.domain.execution import ExecutionTarget
from harness.domain.messages import ArtifactReference, UserMessage
from harness.domain.prompts.team import render_lead_inbox
from sandbox.schemas import CommandNotice
from sandbox.service import LEAD_RECIPIENT, SandboxService
from session.access_service import SessionAccessService
from session.models import (
    DEFAULT_SESSION_TITLE,
    SessionInputRecord,
    SessionMessage,
    SessionRecord,
    SessionTurnRecord,
)
from team.inbox_service import LeadMail, TeamInboxService

# 阶段记录上线前结束的轮次没有终态原因，按轮次状态判断。
FAILED_TURN_STATUSES = frozenset({"failed", "needs_attention"})
# 每个轮次边界（或建回合时）至多认领的输入条数与正文字数（§8.2）：保护性上限，超出的留给下一个边界。
INPUT_CLAIM_LIMIT = 20
INPUT_CLAIM_MAX_CHARS = 20_000
# 写者槽（每会话至多一个活跃轮次）的部分唯一索引名，入队撞它时回到握手第 2 步。
_WRITER_SLOT_INDEX = "uq_session_turns_active_session"
# 入队握手至多重试几次：每次落空都说明别人刚建了回合，下一次一定锁得到它。
ENQUEUE_ATTEMPTS = 3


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


def _writer_slot_taken(exc: IntegrityError) -> bool:
    diag = getattr(exc.orig, "diag", None)
    return getattr(diag, "constraint_name", None) == _WRITER_SLOT_INDEX


def accepts_team_mail(session: SessionRecord) -> bool:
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


class SessionQueueService(SessionAccessService):
    async def ensure_lead_turn(self, session_id: UUID) -> tuple[WakeHint, ...]:
        """发给 lead 的队友消息（含空闲通知、关停回应）已写入：按入队握手交给活跃回合，或建 queued 回合（§8.3）。

        团队域在写入消息的同一事务里调用；返回新建回合的唤醒提示，由调用方随回执交回。
        """
        _, wake = await self._ensure_lead_turn(await self.get_required(session_id))
        return wake

    async def _ensure_lead_turn(
        self, session: SessionRecord
    ) -> tuple[UUID | None, tuple[WakeHint, ...]]:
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
        team = accepts_team_mail(session) and (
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
            lead_mail = await TeamInboxService(self.db).lock_lead_mail(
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
        if claimed.inputs:
            await self.repo.mark_inputs_consumed(list(claimed.inputs), turn_id, message_id)
        if claimed.mails:
            await TeamInboxService(self.db).mark_lead_mail_read([mail.id for mail in claimed.mails])
        if claimed.notices:
            await SandboxService(self.db).consume_notices(
                [notice.command_id for notice in claimed.notices], turn_id
            )
        # 一条入史消息可能合并多条发言和通知，标题只取第一条用户发言的原文。
        if claimed.inputs and session.title == DEFAULT_SESSION_TITLE:
            title = self._summarize_title(claimed.inputs[0].content)
            if title != DEFAULT_SESSION_TITLE:
                await self.repo.set_first_application_title(session.id, message_id, title)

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

    def _summarize_title(self, content: str) -> str:
        """从首条消息生成一个简短会话标题。"""
        normalized = " ".join(content.strip().split())
        if not normalized:
            return DEFAULT_SESSION_TITLE
        if len(normalized) <= 24:
            return normalized
        return f"{normalized[:24].rstrip()}..."

    async def _turn_collaborations(
        self,
        session_id: UUID,
        turns: Sequence[SessionTurnRecord],
    ) -> dict[UUID, Collaboration]:
        """Team 只读本轮协作快照。缺少快照的 Workflow 按成员步骤还原。"""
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
        history = await TeamInboxService(self.db).workflow_member_history(
            session_id, list(workflows)
        )
        for turn_id, members in history.items():
            turn = workflows[turn_id]
            target = turn.execution_target or {}
            item = Collaboration(
                team_name=target.get("name") or "Workflow",
                phase="completed" if turn.status == "completed" else "working",
                note="根据本轮成员运行记录还原",
                members=members,
            )
            if turn.status in FAILED_TURN_STATUSES or turn.status == "interrupted":
                item = item.interrupted("本轮未正常完成")
            collaborations[turn_id] = item
        return collaborations

    async def previous_collaboration(
        self,
        session_id: UUID,
        turn_id: UUID,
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
