"""用独立 PostgreSQL 事务检查邮箱投递、收件、成员历史和回信。"""

import asyncio
from uuid import uuid4

from sqlalchemy import select

from harness.domain.messages import AssistantMessage
from session.models import (
    SessionContextRecord,
    SessionInputRecord,
    SessionMessage,
    SessionRecord,
    SessionTurnRecord,
)
from team.models import TeamActivationRecord, TeamMemberMessageRecord
from team.service import CycleOutcome, TeamService
from tests.test_team_roster_switch import _database

_SESSION_TABLES = (
    SessionRecord, SessionTurnRecord, SessionInputRecord, SessionMessage, SessionContextRecord,
)


def test_mailbox_claim_and_history_are_atomic_and_wake_only_once() -> None:
    """同一成员连收两封信只激活一次，收件回滚后能重领，正常交付会唤醒空闲负责人。"""
    async def run() -> None:
        session_id = uuid4()
        async with _database(*_SESSION_TABLES) as sessions:
            async with sessions.begin() as db:
                db.add(SessionRecord(id=session_id, user_id=uuid4(), workspace_id=uuid4()))
                await db.flush()
                team = TeamService(db)
                member, delivery = await team.spawn_member(
                    session_id, name="产品", role="需求", prompt="核对需求",
                    agent_type="general-purpose", creator_type="agent", creator_id="lead",
                )
                wake, = delivery.wake
                assert wake.kind == "activation"
                for content in ("检查字段", "核对统计口径"):
                    mail = await team.send(
                        session_id, sender="lead", recipient=member.name,
                        content=content, message_type="message",
                    )
                    assert not mail.wake

            async with sessions.begin() as db:
                team = TeamService(db)
                launch = await team.start_queued_activation(wake.run_id)
                assert launch is not None and launch.member_id == member.id
                assert await team.start_queued_activation(wake.run_id) is None

            async with sessions() as db:
                team = TeamService(db)
                before = await team.begin_round(member.id, wake.run_id, identity="产品身份")
                assert len(before.rows) == 4
                assert not await team.repo.has_unread(session_id, member.name)
                await db.rollback()

            async with sessions.begin() as db:
                team = TeamService(db)
                assert not await team.repo.has_member_messages(member.id)
                assert await team.repo.has_unread(session_id, member.name)
                actual = await team.begin_round(member.id, wake.run_id, identity="产品身份")
                assert actual.rows == before.rows
                assert "检查字段" in actual.rows[2][1] and "核对统计口径" in actual.rows[3][1]
                duplicate = await team.begin_round(member.id, wake.run_id, identity="产品身份")
                assert not duplicate.rows

            async with sessions.begin() as db:
                team = TeamService(db)
                report = "金额口径一致"
                content = AssistantMessage.from_turn(report, []).to_content()
                await team.append_history(member.id, wake.run_id, (("assistant", content),))
                end = await team.end_cycle(
                    member.id, wake.run_id, report=report, last_cycle=False,
                )
                assert end.outcome == CycleOutcome.IDLE
                lead, = end.wake
                assert lead.kind == "turn"

            async with sessions() as db:
                team = TeamService(db)
                activation, = await db.scalars(select(TeamActivationRecord))
                assert activation.id == wake.run_id and activation.status == "completed"
                history = await team.repo.list_member_message_bodies(member.id)
                assert history == [*actual.rows, ("assistant", content)]
                ids = select(TeamMemberMessageRecord.activation_id)
                assert set(await db.scalars(ids)) == {wake.run_id}
                mails = await team.list_messages(session_id)
                assert len(mails) == 3 and all(mail.read_at is not None for mail in mails)
                assert mails[-1].message_type == "idle_notification"
                assert mails[-1].sender == member.name and mails[-1].recipient == "lead"
                turn, = await db.scalars(select(SessionTurnRecord))
                assert turn.id == lead.run_id and turn.origin == "team"
                message = await db.get(SessionMessage, turn.started_message_id)
                assert message.content.count(report) == 1
                assert not await team.lock_lead_mail(session_id, 10)

    asyncio.run(run())
