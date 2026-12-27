"""会话认领团队收件与读取成员历史，独立于队友派发和入队。"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import cast
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from harness.domain.collaboration import Assignment, AssignmentStatus, report_excerpt
from harness.domain.prompts.team import render_mail
from team.models import LEAD_NAME, TeamMessageRecord
from team.repository import TeamRepository
from team.subagent_run_repository import SubAgentRunRepository


@dataclass(frozen=True)
class LeadMail:
    """发给 lead 的一条未读消息（值对象）：到达时间、正文（按它计限额）与渲染后注入上下文的文本。"""

    id: UUID
    created_at: datetime
    content: str
    text: str


def render_team_mail(mail: TeamMessageRecord) -> str:
    """一条团队消息渲染为注入上下文的文本；队友逐条注入，lead 合并成一条。"""
    request_id = None
    if mail.request_id is not None:
        request_id = str(mail.request_id)
    return render_mail(mail.sender, mail.message_type, mail.content, request_id)


class TeamInboxService:
    def __init__(self, db: AsyncSession) -> None:
        self.db = db
        self.repo = TeamRepository(db)
        self.run_repo = SubAgentRunRepository(db)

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

    async def workflow_member_history(
        self,
        session_id: UUID,
        turn_ids: Sequence[UUID],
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
