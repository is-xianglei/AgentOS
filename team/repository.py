"""团队域持久化：团队、成员、收件箱消息、成员激活、队友历史与协议请求。

批量 UPDATE 不同步 identity map：调用方需要新值时用 populate_existing 重新读取。
"""

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from sqlalchemy import ColumnElement, DateTime, and_, exists, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import defer

from team.models import (
    ACTIVATION_ACTIVE_STATUSES,
    TeamActivationRecord,
    TeamMemberMessageRecord,
    TeamMemberRecord,
    TeamMessageRecord,
    TeamRecord,
    TeamRequestRecord,
)


def _db_clock() -> ColumnElement[datetime]:
    """读取数据库墙钟。"""
    return func.clock_timestamp(type_=DateTime(timezone=True))


def _unread(
    session_id: UUID,
    recipient: str,
    *,
    turn_id: UUID | None,
    recipient_member_id: UUID | None,
    assignment_id: UUID | None,
    activation_ids: Sequence[UUID] | None,
) -> ColumnElement[bool]:
    """未指定回合时只能认领普通邮件。后继激活可按分工接续收取前驱尚未读取的信件。"""
    conditions = [
        TeamMessageRecord.session_id == session_id,
        TeamMessageRecord.recipient == recipient,
        TeamMessageRecord.turn_id == turn_id,
        TeamMessageRecord.read_at.is_(None),
        TeamMessageRecord.is_deleted.is_(False),
    ]
    if recipient_member_id is not None:
        conditions.append(TeamMessageRecord.recipient_member_id == recipient_member_id)
    if assignment_id is not None:
        conditions.append(TeamMessageRecord.assignment_id == assignment_id)
    if activation_ids is not None:
        conditions.append(TeamMessageRecord.activation_id.in_(activation_ids))
    return and_(*conditions)


def _member_history(member_id: UUID, turn_id: UUID | None) -> ColumnElement[bool]:
    """用写入激活区分同一成员的普通历史与单轮协作，旧版无激活的历史只归普通邮箱。"""
    activations = select(TeamActivationRecord.id).where(
        TeamActivationRecord.member_id == member_id,
        TeamActivationRecord.turn_id == turn_id,
        TeamActivationRecord.is_deleted.is_(False),
    )
    matches: ColumnElement[bool] = TeamMemberMessageRecord.activation_id.in_(activations)
    if turn_id is None:
        matches = or_(matches, TeamMemberMessageRecord.activation_id.is_(None))
    return and_(
        TeamMemberMessageRecord.member_id == member_id,
        TeamMemberMessageRecord.is_deleted.is_(False),
        matches,
    )


class TeamRepository:
    """团队域持久化：团队、成员、收件箱、激活与协议请求。"""

    def __init__(self, db: AsyncSession):
        self.db = db

    # ----- 团队(会话 1:1) -----

    async def get_team(self, session_id: UUID) -> TeamRecord | None:
        stmt = select(TeamRecord).where(TeamRecord.session_id == session_id)
        return (await self.db.scalars(stmt)).first()

    async def create_team(
        self,
        session_id: UUID,
        team_name: str,
        creator_type: str,
        creator_id: str | None,
    ) -> TeamRecord:
        # sessions 与 teams 为 1:1，恢复默认后再次组队也复用原行，成员另建新身份。
        archived = (
            select(TeamRecord)
            .where(TeamRecord.session_id == session_id, TeamRecord.is_deleted.is_(True))
            .execution_options(include_deleted=True, populate_existing=True)
            .with_for_update()
        )
        team = await self.db.scalar(archived)
        if team is None:
            team = TeamRecord(session_id=session_id)
            self.db.add(team)
        team.team_name = team_name
        team.creator_type = creator_type
        team.creator_id = creator_id
        team.is_deleted = False
        team.deleted_at = None
        await self.db.flush()
        await self.db.refresh(team)
        return team

    async def lock_idle_roster(self, session_id: UUID) -> bool:
        """切换前只锁定常驻成员，临时成员不参与名单替换。"""
        members = select(TeamMemberRecord.id).where(
            TeamMemberRecord.session_id == session_id,
            TeamMemberRecord.scope_turn_id.is_(None),
        )
        lock_members = members.order_by(TeamMemberRecord.id).with_for_update(skip_locked=True)
        locked_ids = set(await self.db.scalars(lock_members))
        if locked_ids != set(await self.db.scalars(members)):
            return False
        # 投递可能恰好在拿到成员锁前提交，必须用新语句检查它建出的排队激活。
        active = select(TeamActivationRecord.id).where(
            TeamActivationRecord.session_id == session_id,
            TeamActivationRecord.member_id.in_(members),
            TeamActivationRecord.status.in_(ACTIVATION_ACTIVE_STATUSES),
        )
        return await self.db.scalar(active.limit(1)) is None

    async def archive_roster(self, session_id: UUID) -> None:
        """只归档常驻名单和普通邮件，保留按回合寻址的成员及往来邮件。"""
        now = datetime.now(UTC)
        for model in (TeamMemberRecord, TeamMessageRecord, TeamRequestRecord, TeamRecord):
            stmt = (
                update(model)
                .where(model.session_id == session_id, model.is_deleted.is_(False))
                .values(is_deleted=True, deleted_at=now)
                .execution_options(synchronize_session="fetch")
            )
            if model is TeamMemberRecord:
                stmt = stmt.where(TeamMemberRecord.scope_turn_id.is_(None))
            elif model is TeamMessageRecord:
                stmt = stmt.where(TeamMessageRecord.turn_id.is_(None))
            await self.db.execute(stmt)

    # ----- 成员 -----

    async def list_members(
        self,
        session_id: UUID,
        *,
        scope_turn_id: UUID | None = None,
    ) -> list[TeamMemberRecord]:
        stmt = (
            select(TeamMemberRecord)
            .where(
                TeamMemberRecord.session_id == session_id,
                TeamMemberRecord.scope_turn_id == scope_turn_id,
            )
            .order_by(TeamMemberRecord.created_at, TeamMemberRecord.id)
            .execution_options(populate_existing=True)
        )
        return list(await self.db.scalars(stmt))

    async def get_member(
        self,
        session_id: UUID,
        name: str,
        *,
        scope_turn_id: UUID | None = None,
    ) -> TeamMemberRecord | None:
        stmt = (
            select(TeamMemberRecord)
            .where(
                TeamMemberRecord.session_id == session_id,
                TeamMemberRecord.name == name,
                TeamMemberRecord.scope_turn_id == scope_turn_id,
            )
            .execution_options(populate_existing=True)
        )
        return (await self.db.scalars(stmt)).first()

    async def get_member_state(
        self,
        session_id: UUID,
        name: str,
        *,
        scope_turn_id: UUID | None = None,
    ) -> tuple[str, str | None] | None:
        """成员的生命周期与最近一次激活的状态（没有激活为 None），成员不存在时为 None；按列读，不经 identity map。"""
        latest = (
            select(TeamActivationRecord.status)
            .where(
                TeamActivationRecord.member_id == TeamMemberRecord.id,
                TeamActivationRecord.is_deleted.is_(False),
            )
            .order_by(TeamActivationRecord.sequence.desc())
            .limit(1)
            .scalar_subquery()
        )
        stmt = select(TeamMemberRecord.lifecycle, latest).where(
            TeamMemberRecord.session_id == session_id,
            TeamMemberRecord.name == name,
            TeamMemberRecord.scope_turn_id == scope_turn_id,
        )
        row = (await self.db.execute(stmt)).first()
        return None if row is None else (row[0], row[1])

    async def latest_activations(self, member_ids: Sequence[UUID]) -> dict[UUID, tuple[UUID, str]]:
        """成员最近一次激活的 ID 与状态（按创建倒序取第一条）；活跃激活（写者槽）一定是最近的一次。"""
        if not member_ids:
            return {}
        stmt = (
            select(
                TeamActivationRecord.member_id,
                TeamActivationRecord.id,
                TeamActivationRecord.status,
            )
            .where(TeamActivationRecord.member_id.in_(member_ids))
            .distinct(TeamActivationRecord.member_id)
            .order_by(TeamActivationRecord.member_id, TeamActivationRecord.sequence.desc())
        )
        return {row[0]: (row[1], row[2]) for row in await self.db.execute(stmt)}

    async def lock_member(
        self,
        session_id: UUID,
        name: str,
        *,
        scope_turn_id: UUID | None = None,
    ) -> TeamMemberRecord | None:
        """锁定成员行：投递、转空闲、认领与关停都先拿这把锁，互相串行。"""
        stmt = (
            select(TeamMemberRecord)
            .where(
                TeamMemberRecord.session_id == session_id,
                TeamMemberRecord.name == name,
                TeamMemberRecord.scope_turn_id == scope_turn_id,
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return (await self.db.scalars(stmt)).first()

    async def create_member(
        self,
        session_id: UUID,
        team_id: UUID | None,
        *,
        name: str,
        role: str,
        agent_type: str | None,
        prompt: str | None,
        agent_id: UUID | None = None,
        scope_turn_id: UUID | None = None,
    ) -> TeamMemberRecord:
        member = TeamMemberRecord(
            session_id=session_id,
            team_id=team_id,
            scope_turn_id=scope_turn_id,
            name=name,
            role=role,
            agent_type=agent_type,
            agent_id=agent_id,
            prompt=prompt,
        )
        self.db.add(member)
        await self.db.flush()
        await self.db.refresh(member)
        return member

    async def get_member_by_id(self, member_id: UUID) -> TeamMemberRecord | None:
        stmt = (
            select(TeamMemberRecord)
            .where(TeamMemberRecord.id == member_id)
            .execution_options(populate_existing=True)
        )
        return (await self.db.scalars(stmt)).first()

    async def lock_member_by_id(self, member_id: UUID) -> TeamMemberRecord | None:
        """按 ID 锁成员行，与 lock_member 是同一把锁。"""
        stmt = (
            select(TeamMemberRecord)
            .where(TeamMemberRecord.id == member_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return (await self.db.scalars(stmt)).first()

    # ----- 收件箱 -----

    async def add_message(
        self,
        session_id: UUID,
        *,
        sender: str,
        recipient: str,
        content: str,
        message_type: str,
        request_id: UUID | None = None,
        turn_id: UUID | None = None,
        assignment_id: UUID | None = None,
        sender_member_id: UUID | None = None,
        recipient_member_id: UUID | None = None,
        activation_id: UUID | None = None,
        private_payload: dict[str, Any] | None = None,
    ) -> TeamMessageRecord:
        message = TeamMessageRecord(
            session_id=session_id,
            sender=sender,
            recipient=recipient,
            message_type=message_type,
            content=content,
            request_id=request_id,
            turn_id=turn_id,
            assignment_id=assignment_id,
            sender_member_id=sender_member_id,
            recipient_member_id=recipient_member_id,
            activation_id=activation_id,
            private_payload=private_payload,
        )
        self.db.add(message)
        await self.db.flush()
        await self.db.refresh(message)
        return message

    async def list_messages(
        self,
        session_id: UUID,
        *,
        turn_id: UUID | None = None,
        include_archived: bool = False,
    ) -> list[TeamMessageRecord]:
        """工具只读本作用域公开正文，用户按会话回看时包含已归档名单和各轮协作。"""
        stmt = (
            select(TeamMessageRecord)
            .options(defer(TeamMessageRecord.private_payload, raiseload=True))
            .where(TeamMessageRecord.session_id == session_id)
            .order_by(TeamMessageRecord.sequence)
            .execution_options(include_deleted=include_archived, populate_existing=True)
        )
        if not include_archived or turn_id is not None:
            stmt = stmt.where(TeamMessageRecord.turn_id == turn_id)
        return list(await self.db.scalars(stmt))

    async def list_turn_mail(
        self,
        turn_id: UUID,
        *,
        recipient: str | None = None,
        unread_only: bool = False,
        include_payload: bool = True,
    ) -> list[TeamMessageRecord]:
        """按写入顺序回放本轮邮件。负责人收件时等待并锁住未读行，避免跳过在途回执。"""
        stmt = (
            select(TeamMessageRecord)
            .where(TeamMessageRecord.turn_id == turn_id)
            .order_by(TeamMessageRecord.sequence)
            .execution_options(populate_existing=True)
        )
        if recipient is not None:
            stmt = stmt.where(TeamMessageRecord.recipient == recipient)
        if not include_payload:
            stmt = stmt.options(defer(TeamMessageRecord.private_payload, raiseload=True))
        if unread_only:
            stmt = stmt.where(TeamMessageRecord.read_at.is_(None)).with_for_update()
        return list(await self.db.scalars(stmt))

    async def claim_unread(
        self,
        session_id: UUID,
        recipient: str,
        *,
        limit: int | None = None,
        max_chars: int | None = None,
        turn_id: UUID | None = None,
        recipient_member_id: UUID | None = None,
        assignment_id: UUID | None = None,
        activation_ids: Sequence[UUID] | None = None,
    ) -> list[TeamMessageRecord]:
        """按到达顺序取出未读消息并标已读；已被其他事务锁住的跳过，已读标记随调用方事务提交。

        limit 是至多取几条；max_chars 按正文累计截断，首条总取，超长的一条不会卡住队列（§8.2）。
        超出的留在收件箱里，由下一次认领取走。
        """
        messages: list[TeamMessageRecord] = []
        total = 0
        unread = await self.lock_unread(
            session_id,
            recipient,
            limit,
            turn_id=turn_id,
            recipient_member_id=recipient_member_id,
            assignment_id=assignment_id,
            activation_ids=activation_ids,
        )
        for message in unread:
            total += len(message.content)
            if messages and max_chars is not None and total > max_chars:
                break
            messages.append(message)
        await self.mark_read(messages)
        return messages

    async def lock_unread(
        self,
        session_id: UUID,
        recipient: str,
        limit: int | None = None,
        *,
        turn_id: UUID | None = None,
        recipient_member_id: UUID | None = None,
        assignment_id: UUID | None = None,
        activation_ids: Sequence[UUID] | None = None,
    ) -> list[TeamMessageRecord]:
        """按到达顺序锁住未读消息（FOR UPDATE SKIP LOCKED），不标已读。"""
        unread = _unread(
            session_id,
            recipient,
            turn_id=turn_id,
            recipient_member_id=recipient_member_id,
            assignment_id=assignment_id,
            activation_ids=activation_ids,
        )
        stmt = (
            select(TeamMessageRecord)
            .where(unread)
            .order_by(TeamMessageRecord.sequence)
            .with_for_update(skip_locked=True)
            .execution_options(populate_existing=True)
        )
        if limit is not None:
            stmt = stmt.limit(limit)
        return list(await self.db.scalars(stmt))

    async def mark_read(self, messages: list[TeamMessageRecord]) -> None:
        now = datetime.now(UTC)
        for message in messages:
            message.read_at = now
        await self.db.flush()

    async def mark_read_ids(self, message_ids: Sequence[UUID]) -> None:
        """按 ID 标已读（调用方已在本事务锁住这些行）。"""
        if not message_ids:
            return
        stmt = (
            update(TeamMessageRecord)
            .where(TeamMessageRecord.id.in_(list(message_ids)))
            .values(read_at=_db_clock())
            .execution_options(synchronize_session=False)
        )
        await self.db.execute(stmt)

    async def has_unread(
        self,
        session_id: UUID,
        recipient: str,
        *,
        sender: str | None = None,
        turn_id: UUID | None = None,
        recipient_member_id: UUID | None = None,
        assignment_id: UUID | None = None,
        activation_ids: Sequence[UUID] | None = None,
    ) -> bool:
        """有没有未读；sender 非空时只看该发送方的。"""
        condition = _unread(
            session_id,
            recipient,
            turn_id=turn_id,
            recipient_member_id=recipient_member_id,
            assignment_id=assignment_id,
            activation_ids=activation_ids,
        )
        if sender is not None:
            condition = and_(condition, TeamMessageRecord.sender == sender)
        return bool(await self.db.scalar(select(exists().where(condition))))

    # ----- 激活 -----

    async def get_active_activation(self, member_id: UUID) -> TeamActivationRecord | None:
        """成员当前占写者槽的激活（queued 或 running），没有返回 None；部分唯一索引保证至多一个。"""
        stmt = (
            select(TeamActivationRecord)
            .where(
                TeamActivationRecord.member_id == member_id,
                TeamActivationRecord.status.in_(ACTIVATION_ACTIVE_STATUSES),
            )
            .execution_options(populate_existing=True)
        )
        return (await self.db.scalars(stmt)).first()

    async def insert_queued_activation(
        self,
        member: TeamMemberRecord,
        *,
        predecessor_id: UUID | None = None,
        turn_id: UUID | None = None,
        assignment_id: UUID | None = None,
        read_only: bool = False,
    ) -> UUID:
        """持成员行锁创建待认领的激活，返回新激活 ID。"""
        activation = TeamActivationRecord(
            session_id=member.session_id,
            member_id=member.id,
            predecessor_id=predecessor_id,
            turn_id=turn_id,
            assignment_id=assignment_id,
            read_only=read_only,
            status="queued",
            phase="queued",
        )
        self.db.add(activation)
        await self.db.flush()
        return activation.id

    async def get_successor_activation_id(self, activation_id: UUID) -> UUID | None:
        """返回已为该激活创建的后继 ID，包含软删除的激活。"""
        stmt = (
            select(TeamActivationRecord.id)
            .where(TeamActivationRecord.predecessor_id == activation_id)
            .execution_options(include_deleted=True)
        )
        return await self.db.scalar(stmt)

    async def set_activation_phase(self, activation_id: UUID, phase: str) -> None:
        stmt = (
            update(TeamActivationRecord)
            .where(TeamActivationRecord.id == activation_id)
            .values(phase=phase)
            .execution_options(synchronize_session=False)
        )
        await self.db.execute(stmt)

    async def get_activation(self, activation_id: UUID) -> TeamActivationRecord | None:
        stmt = (
            select(TeamActivationRecord)
            .where(TeamActivationRecord.id == activation_id)
            .execution_options(populate_existing=True)
        )
        return (await self.db.scalars(stmt)).first()

    async def get_activation_for_update(self, activation_id: UUID) -> TeamActivationRecord | None:
        """锁住激活行，避免同一唤醒被多个本地任务重复启动。"""
        stmt = (
            select(TeamActivationRecord)
            .where(TeamActivationRecord.id == activation_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return (await self.db.scalars(stmt)).first()

    async def list_activations(self, session_id: UUID, limit: int) -> list[TeamActivationRecord]:
        stmt = (
            select(TeamActivationRecord)
            .where(TeamActivationRecord.session_id == session_id)
            .order_by(TeamActivationRecord.sequence.desc())
            .limit(limit)
            .execution_options(populate_existing=True)
        )
        return list(await self.db.scalars(stmt))

    async def activation_turn_ids(
        self, session_id: UUID, turn_ids: Sequence[UUID],
    ) -> dict[UUID, UUID]:
        """按会话限定账本归属，排除常驻队友独立工作的激活。"""
        stmt = select(TeamActivationRecord.id, TeamActivationRecord.turn_id).where(
            TeamActivationRecord.session_id == session_id,
            TeamActivationRecord.turn_id.in_(turn_ids),
            TeamActivationRecord.is_deleted.is_(False),
        )
        return {row.id: row.turn_id for row in await self.db.execute(stmt)}

    async def list_turn_activations(
        self, turn_id: UUID, *, active_only: bool = False,
    ) -> list[TeamActivationRecord]:
        stmt = (
            select(TeamActivationRecord)
            .where(TeamActivationRecord.turn_id == turn_id)
            .order_by(TeamActivationRecord.sequence)
            .execution_options(populate_existing=True)
        )
        if active_only:
            stmt = stmt.where(TeamActivationRecord.status.in_(ACTIVATION_ACTIVE_STATUSES))
        return list(await self.db.scalars(stmt))

    # ----- 队友历史追加表（§10.1）：每一步追加一行，按 (member_id, sequence) 顺序读出即历史 -----

    async def list_member_message_bodies(
        self,
        member_id: UUID,
        *,
        turn_id: UUID | None = None,
    ) -> list[tuple[str, Any]]:
        """成员已落库的历史消息 (role, content)，按写入顺序。"""
        stmt = (
            select(TeamMemberMessageRecord.role, TeamMemberMessageRecord.content)
            .where(_member_history(member_id, turn_id))
            .order_by(TeamMemberMessageRecord.sequence)
        )
        return [(row.role, row.content) for row in await self.db.execute(stmt)]

    async def has_member_messages(self, member_id: UUID, *, turn_id: UUID | None = None) -> bool:
        stmt = select(exists().where(_member_history(member_id, turn_id)))
        return bool(await self.db.scalar(stmt))

    async def add_member_messages(
        self,
        member: TeamMemberRecord,
        activation_id: UUID | None,
        messages: Sequence[tuple[str, Any]],
        *,
        provider: str | None = None,
        model: str | None = None,
        stream_offset: int | None = None,
    ) -> None:
        """按顺序追加历史消息；token 估算口径与会话消息一致，provider、model 只给模型产出的消息。"""
        if not messages:
            return
        self.db.add_all(
            [
                TeamMemberMessageRecord(
                    session_id=member.session_id,
                    member_id=member.id,
                    activation_id=activation_id,
                    role=role,
                    content=content,
                    token_estimate=len(str(content)) // 4,
                    provider=provider,
                    model=model,
                    stream_offset=stream_offset,
                )
                for role, content in messages
            ]
        )
        await self.db.flush()

    async def activation_stream_watermark(self, activation_id: UUID) -> int:
        """本次激活已持久化成员消息对应的最大事件序号。"""
        value = await self.db.scalar(
            select(func.max(TeamMemberMessageRecord.stream_offset)).where(
                TeamMemberMessageRecord.activation_id == activation_id
            )
        )
        return value or 0

    # ----- 协议请求 -----

    async def create_request(
        self,
        session_id: UUID,
        *,
        kind: str,
        requester: str,
        target: str,
        reason: str,
    ) -> TeamRequestRecord:
        request = TeamRequestRecord(
            session_id=session_id,
            kind=kind,
            requester=requester,
            target=target,
            status="pending",
            reason=reason,
        )
        self.db.add(request)
        await self.db.flush()
        await self.db.refresh(request)
        return request

    async def lock_request(self, session_id: UUID, request_id: UUID) -> TeamRequestRecord | None:
        stmt = (
            select(TeamRequestRecord)
            .where(
                TeamRequestRecord.session_id == session_id,
                TeamRequestRecord.id == request_id,
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return (await self.db.scalars(stmt)).first()
