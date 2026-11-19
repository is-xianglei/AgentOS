"""团队域持久化：团队、成员、收件箱消息、成员激活（含执行租约与阶段）、队友历史与协议请求。

批量 UPDATE 不同步 identity map：调用方需要新值时用 populate_existing 重新读取。
"""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import ColumnElement, DateTime, and_, case, desc, exists, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from harness.app.uow_port import RunLease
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
    """数据库墙钟:用 clock_timestamp() 而非 now(),后者是事务开始时间,长事务里会停滞。"""
    return func.clock_timestamp(type_=DateTime(timezone=True))


# 成员最近一次激活在前：按创建倒序；同一时刻创建的（同一事务里结束旧的、建后继）活跃的那一次在前，
# 活跃激活（写者槽）总是最近的一次。
_LATEST_ACTIVATION_FIRST = (
    desc(TeamActivationRecord.created_at),
    case((TeamActivationRecord.status.in_(ACTIVATION_ACTIVE_STATUSES), 0), else_=1),
)


def _unread(session_id: int, recipient: str) -> ColumnElement[bool]:
    return and_(
        TeamMessageRecord.session_id == session_id,
        TeamMessageRecord.recipient == recipient,
        TeamMessageRecord.read_at.is_(None),
        TeamMessageRecord.is_deleted.is_(False),
    )


class TeamRepository:
    """团队域持久化：团队、成员、收件箱、激活与协议请求。"""

    def __init__(self, db: Session):
        self.db = db

    # ----- 团队(会话 1:1) -----

    def get_team(self, session_id: int) -> TeamRecord | None:
        stmt = select(TeamRecord).where(TeamRecord.session_id == session_id)
        return self.db.scalars(stmt).first()

    def create_team(
        self,
        session_id: int,
        team_name: str,
        creator_type: str,
        creator_id: str | None,
    ) -> TeamRecord:
        team = TeamRecord(
            session_id=session_id,
            team_name=team_name,
            creator_type=creator_type,
            creator_id=creator_id,
        )
        self.db.add(team)
        self.db.flush()
        self.db.refresh(team)
        return team

    # ----- 成员 -----

    def list_members(self, session_id: int) -> list[TeamMemberRecord]:
        stmt = (
            select(TeamMemberRecord)
            .where(TeamMemberRecord.session_id == session_id)
            .order_by(TeamMemberRecord.id)
        )
        return list(self.db.scalars(stmt))

    def get_member(self, session_id: int, name: str) -> TeamMemberRecord | None:
        stmt = select(TeamMemberRecord).where(
            TeamMemberRecord.session_id == session_id,
            TeamMemberRecord.name == name,
        )
        return self.db.scalars(stmt).first()

    def get_member_state(self, session_id: int, name: str) -> tuple[str, str | None] | None:
        """成员的生命周期与最近一次激活的状态（没有激活为 None），成员不存在时为 None；按列读，不经 identity map。"""
        latest = (
            select(TeamActivationRecord.status)
            .where(
                TeamActivationRecord.member_id == TeamMemberRecord.id,
                TeamActivationRecord.is_deleted.is_(False),
            )
            .order_by(*_LATEST_ACTIVATION_FIRST)
            .limit(1)
            .scalar_subquery()
        )
        stmt = select(TeamMemberRecord.lifecycle, latest).where(
            TeamMemberRecord.session_id == session_id,
            TeamMemberRecord.name == name,
        )
        row = self.db.execute(stmt).first()
        return None if row is None else (row[0], row[1])

    def latest_activations(self, member_ids: Sequence[int]) -> dict[int, tuple[UUID, str]]:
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
            .order_by(TeamActivationRecord.member_id, *_LATEST_ACTIVATION_FIRST)
        )
        return {row[0]: (row[1], row[2]) for row in self.db.execute(stmt)}

    def lock_member(self, session_id: int, name: str) -> TeamMemberRecord | None:
        """锁定成员行：投递、转空闲、认领与关停都先拿这把锁，互相串行。"""
        stmt = (
            select(TeamMemberRecord)
            .where(TeamMemberRecord.session_id == session_id, TeamMemberRecord.name == name)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return self.db.scalars(stmt).first()

    def create_member(
        self,
        session_id: int,
        team_id: int,
        *,
        name: str,
        role: str,
        agent_type: str | None,
        prompt: str | None,
        agent_id: int | None = None,
    ) -> TeamMemberRecord:
        member = TeamMemberRecord(
            session_id=session_id,
            team_id=team_id,
            name=name,
            role=role,
            agent_type=agent_type,
            agent_id=agent_id,
            prompt=prompt,
        )
        self.db.add(member)
        self.db.flush()
        self.db.refresh(member)
        return member

    def get_member_by_id(self, member_id: int) -> TeamMemberRecord | None:
        stmt = (
            select(TeamMemberRecord)
            .where(TeamMemberRecord.id == member_id)
            .execution_options(populate_existing=True)
        )
        return self.db.scalars(stmt).first()

    def lock_member_by_id(self, member_id: int) -> TeamMemberRecord | None:
        """按 ID 锁成员行，与 lock_member 是同一把锁。"""
        stmt = (
            select(TeamMemberRecord)
            .where(TeamMemberRecord.id == member_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return self.db.scalars(stmt).first()

    def flush(self) -> None:
        self.db.flush()

    # ----- 收件箱 -----

    def add_message(
        self,
        session_id: int,
        *,
        sender: str,
        recipient: str,
        content: str,
        message_type: str,
        request_id: UUID | None = None,
    ) -> TeamMessageRecord:
        message = TeamMessageRecord(
            session_id=session_id,
            sender=sender,
            recipient=recipient,
            message_type=message_type,
            content=content,
            request_id=request_id,
        )
        self.db.add(message)
        self.db.flush()
        self.db.refresh(message)
        return message

    def list_messages(self, session_id: int) -> list[TeamMessageRecord]:
        stmt = (
            select(TeamMessageRecord)
            .where(TeamMessageRecord.session_id == session_id)
            .order_by(TeamMessageRecord.id)
        )
        return list(self.db.scalars(stmt))

    def claim_unread(
        self,
        session_id: int,
        recipient: str,
        *,
        limit: int | None = None,
        max_chars: int | None = None,
    ) -> list[TeamMessageRecord]:
        """按到达顺序取出未读消息并标已读；已被其他事务锁住的跳过，已读标记随调用方事务提交。

        limit 是至多取几条；max_chars 按正文累计截断，首条总取，超长的一条不会卡住队列（§8.2）。
        超出的留在收件箱里，由下一次认领取走。
        """
        messages: list[TeamMessageRecord] = []
        total = 0
        for message in self.lock_unread(session_id, recipient, limit):
            total += len(message.content)
            if messages and max_chars is not None and total > max_chars:
                break
            messages.append(message)
        self.mark_read(messages)
        return messages

    def lock_unread(
        self,
        session_id: int,
        recipient: str,
        limit: int | None = None,
    ) -> list[TeamMessageRecord]:
        """按到达顺序锁住未读消息（FOR UPDATE SKIP LOCKED），不标已读。"""
        stmt = (
            select(TeamMessageRecord)
            .where(_unread(session_id, recipient))
            .order_by(TeamMessageRecord.id)
            .with_for_update(skip_locked=True)
            .execution_options(populate_existing=True)
        )
        if limit is not None:
            stmt = stmt.limit(limit)
        return list(self.db.scalars(stmt))

    def mark_read(self, messages: list[TeamMessageRecord]) -> None:
        now = datetime.now(UTC)
        for message in messages:
            message.read_at = now
        self.db.flush()

    def mark_read_ids(self, message_ids: Sequence[int]) -> None:
        """按 ID 标已读（调用方已在本事务锁住这些行）。"""
        if not message_ids:
            return
        stmt = (
            update(TeamMessageRecord)
            .where(TeamMessageRecord.id.in_(list(message_ids)))
            .values(read_at=_db_clock())
            .execution_options(synchronize_session=False)
        )
        self.db.execute(stmt)

    def has_unread(self, session_id: int, recipient: str, *, sender: str | None = None) -> bool:
        """有没有未读；sender 非空时只看该发送方的。"""
        condition = _unread(session_id, recipient)
        if sender is not None:
            condition = and_(condition, TeamMessageRecord.sender == sender)
        return bool(self.db.scalar(select(exists().where(condition))))

    # ----- 激活与执行租约 -----

    def get_active_activation(self, member_id: int) -> TeamActivationRecord | None:
        """成员当前占写者槽的激活（queued 或 running），没有返回 None；部分唯一索引保证至多一个。"""
        stmt = (
            select(TeamActivationRecord)
            .where(
                TeamActivationRecord.member_id == member_id,
                TeamActivationRecord.status.in_(ACTIVATION_ACTIVE_STATUSES),
            )
            .execution_options(populate_existing=True)
        )
        return self.db.scalars(stmt).first()

    def insert_queued_activation(self, member: TeamMemberRecord, activation_id: UUID) -> bool:
        """插入待认领的激活（status、phase 都是 queued），同一 ID 已存在时什么都不做，返回是否插入。

        后继激活用确定性 ID：终态脚本被重跑时收敛到同一行（§8.3）。
        """
        stmt = (
            insert(TeamActivationRecord)
            .values(
                id=activation_id,
                session_id=member.session_id,
                member_id=member.id,
                status="queued",
                phase="queued",
            )
            .on_conflict_do_nothing(index_elements=[TeamActivationRecord.id])
            .returning(TeamActivationRecord.id)
        )
        return self.db.execute(stmt).scalar_one_or_none() is not None

    def lock_runnable_activations(self, limit: int) -> list[TeamActivationRecord]:
        """调度器认领：待认领的，与租约已过期（或执行中却没有租约）的激活，按创建先后，
        FOR UPDATE SKIP LOCKED，别的进程正在认领的跳过（§9）。"""
        expired = and_(
            TeamActivationRecord.status == "running",
            or_(
                TeamActivationRecord.lease_owner.is_(None),
                TeamActivationRecord.lease_expires_at <= _db_clock(),
            ),
        )
        stmt = (
            select(TeamActivationRecord)
            .where(or_(TeamActivationRecord.status == "queued", expired))
            .order_by(TeamActivationRecord.created_at, TeamActivationRecord.id)
            .limit(limit)
            .with_for_update(skip_locked=True)
            .execution_options(populate_existing=True)
        )
        return list(self.db.scalars(stmt))

    def claim_activation_lease(
        self,
        activation_id: UUID,
        owner: str,
        lease_seconds: float,
    ) -> int:
        """认领激活：置 running、写租约、尝试次数加一，待认领的推进到 preparing；返回 last_event_offset。

        续跑的激活保留最后提交的阶段，执行体据此与已落库的历史接着跑（§6.3）。
        """
        phase = func.coalesce(
            func.nullif(TeamActivationRecord.phase, "queued"),
            "preparing",
        )
        stmt = (
            update(TeamActivationRecord)
            .where(TeamActivationRecord.id == activation_id)
            .values(
                status="running",
                phase=phase,
                attempt=TeamActivationRecord.attempt + 1,
                lease_owner=owner,
                lease_expires_at=_db_clock() + timedelta(seconds=lease_seconds),
            )
            .returning(TeamActivationRecord.last_event_offset)
            .execution_options(synchronize_session=False)
        )
        return self.db.execute(stmt).scalar_one()

    def set_activation_phase(self, activation_id: UUID, phase: str) -> None:
        stmt = (
            update(TeamActivationRecord)
            .where(TeamActivationRecord.id == activation_id)
            .values(phase=phase)
            .execution_options(synchronize_session=False)
        )
        self.db.execute(stmt)

    def hand_back_activation_lease(self, activation_id: UUID, owner: str) -> bool:
        """交还租约：仍在执行中（没走到终态）时把到期时间置为当前，调度器随即可以续跑；返回是否交还。"""
        stmt = (
            update(TeamActivationRecord)
            .where(
                TeamActivationRecord.id == activation_id,
                TeamActivationRecord.lease_owner == owner,
                TeamActivationRecord.status.in_(ACTIVATION_ACTIVE_STATUSES),
            )
            .values(lease_expires_at=_db_clock())
            .execution_options(synchronize_session=False)
        )
        return (self.db.execute(stmt).rowcount or 0) > 0

    def get_activation(self, activation_id: UUID) -> TeamActivationRecord | None:
        stmt = (
            select(TeamActivationRecord)
            .where(TeamActivationRecord.id == activation_id)
            .execution_options(populate_existing=True)
        )
        return self.db.scalars(stmt).first()

    def lock_activation_lease(self, activation_id: UUID, *, exclusive: bool) -> RunLease | None:
        """围栏用：锁住激活行并读出租约状态，行不存在返回 None；经工作单元网关在 run_sync 里执行。

        exclusive 取 FOR UPDATE，否则取 FOR NO KEY UPDATE；数据库时钟在加锁之后另取，理由同
        SessionRepository.lock_turn_lease（session/repository.py）。
        """
        stmt = (
            select(
                TeamActivationRecord.status,
                TeamActivationRecord.lease_owner,
                TeamActivationRecord.lease_expires_at,
            )
            .where(TeamActivationRecord.id == activation_id)
            .with_for_update(key_share=not exclusive)
        )
        row = self.db.execute(stmt).one_or_none()
        if row is None:
            return None
        return RunLease(
            status=row.status,
            owner=row.lease_owner,
            expires_at=row.lease_expires_at,
            clock=self.db.execute(select(_db_clock())).scalar_one(),
        )

    def list_activations(self, session_id: int, limit: int) -> list[TeamActivationRecord]:
        stmt = (
            select(TeamActivationRecord)
            .where(TeamActivationRecord.session_id == session_id)
            .order_by(TeamActivationRecord.created_at.desc(), TeamActivationRecord.id)
            .limit(limit)
        )
        return list(self.db.scalars(stmt))

    def renew_activation_lease(
        self,
        activation_id: UUID,
        owner: str,
        lease_seconds: float,
    ) -> bool:
        stmt = (
            update(TeamActivationRecord)
            .where(
                TeamActivationRecord.id == activation_id,
                TeamActivationRecord.lease_owner == owner,
            )
            .values(lease_expires_at=_db_clock() + timedelta(seconds=lease_seconds))
            .execution_options(synchronize_session=False)
        )
        result = self.db.execute(stmt)
        return (result.rowcount or 0) > 0

    def reserve_activation_offsets(
        self,
        activation_id: UUID,
        owner: str,
        count: int,
    ) -> int | None:
        """在租约内预留 count 个连续 offset,返回首个;租约不属于 owner 时返回 None。"""
        stmt = (
            update(TeamActivationRecord)
            .where(
                TeamActivationRecord.id == activation_id,
                TeamActivationRecord.lease_owner == owner,
            )
            .values(last_event_offset=TeamActivationRecord.last_event_offset + count)
            .returning(TeamActivationRecord.last_event_offset)
            .execution_options(synchronize_session=False)
        )
        last_offset = self.db.execute(stmt).scalar_one_or_none()
        if last_offset is None:
            return None
        return last_offset - count + 1

    def get_activation_lease_owner(self, activation_id: UUID) -> str | None:
        stmt = select(TeamActivationRecord.lease_owner).where(
            TeamActivationRecord.id == activation_id
        )
        return self.db.execute(stmt).scalar_one_or_none()

    def release_activation_for_detached_end(self, activation_id: UUID) -> int:
        """执行之外收尾激活（调度器就地收尾）：清除残留租约，同一语句为补写的 run_end 分配一个 offset 并返回。"""
        stmt = (
            update(TeamActivationRecord)
            .where(TeamActivationRecord.id == activation_id)
            .values(
                lease_owner=None,
                lease_expires_at=None,
                last_event_offset=TeamActivationRecord.last_event_offset + 1,
            )
            .returning(TeamActivationRecord.last_event_offset)
            .execution_options(synchronize_session=False)
        )
        return self.db.execute(stmt).scalar_one()

    def clear_activation_lease(self, activation_id: UUID, *, owner: str) -> None:
        """清除 owner 自己持有的租约（激活走到终态、run_end 写入之后）。"""
        stmt = (
            update(TeamActivationRecord)
            .where(
                TeamActivationRecord.id == activation_id,
                TeamActivationRecord.lease_owner == owner,
            )
            .values(lease_owner=None, lease_expires_at=None)
            .execution_options(synchronize_session=False)
        )
        self.db.execute(stmt)

    # ----- 队友历史追加表（§10.1）：每一步追加一行，按 (member_id, id) 顺序读出即历史 -----

    def list_member_message_bodies(self, member_id: int) -> list[tuple[str, Any]]:
        """成员已落库的历史消息 (role, content)，按写入顺序。"""
        stmt = (
            select(TeamMemberMessageRecord.role, TeamMemberMessageRecord.content)
            .where(TeamMemberMessageRecord.member_id == member_id)
            .order_by(TeamMemberMessageRecord.id)
        )
        return [(row.role, row.content) for row in self.db.execute(stmt)]

    def activation_watermark(self, activation_id: UUID) -> int:
        """本次激活已落库消息的最大 stream_offset（落库水位）；还没有记录过水位时为 0。"""
        stmt = select(func.max(TeamMemberMessageRecord.stream_offset)).where(
            TeamMemberMessageRecord.activation_id == activation_id
        )
        return int(self.db.scalar(stmt) or 0)

    def has_member_messages(self, member_id: int) -> bool:
        stmt = select(exists().where(TeamMemberMessageRecord.member_id == member_id))
        return bool(self.db.scalar(stmt))

    def add_member_messages(
        self,
        member: TeamMemberRecord,
        activation_id: UUID | None,
        messages: Sequence[tuple[str, Any]],
        *,
        provider: str | None = None,
        model: str | None = None,
        stream_offset: int | None = None,
    ) -> None:
        """按顺序追加历史消息；token 估算口径与会话消息一致，provider、model 只给模型产出的消息。

        stream_offset 是写入时激活事件流已折叠到的 offset（落库水位，§13.2），没有事件流时为空。
        """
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
        self.db.flush()

    # ----- 协议请求 -----

    def create_request(
        self,
        session_id: int,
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
        self.db.flush()
        self.db.refresh(request)
        return request

    def lock_request(self, session_id: int, request_id: UUID) -> TeamRequestRecord | None:
        stmt = (
            select(TeamRequestRecord)
            .where(
                TeamRequestRecord.session_id == session_id,
                TeamRequestRecord.id == request_id,
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return self.db.scalars(stmt).first()
