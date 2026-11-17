"""团队域持久化：团队、成员、收件箱消息、成员激活（含执行租约）与协议请求。

批量 UPDATE 不同步 identity map：调用方需要新值时用 populate_existing 重新读取。
"""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import ColumnElement, DateTime, and_, exists, func, or_, select, update
from sqlalchemy.orm import Session

from harness.app.uow_port import RunLease
from session.models import SessionRecord
from team.models import (
    LEAD_NAME,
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


def _activation_lease_active() -> ColumnElement[bool]:
    """激活租约有效:持有者非空且未过期,由数据库时钟判断。"""
    return and_(
        TeamActivationRecord.lease_owner.is_not(None),
        TeamActivationRecord.lease_expires_at > _db_clock(),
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

    def get_member_status(self, session_id: int, name: str) -> str | None:
        """只读成员状态列：长事务里也能读到其他事务已提交的最新值，不受 identity map 缓存影响。"""
        stmt = select(TeamMemberRecord.status).where(
            TeamMemberRecord.session_id == session_id,
            TeamMemberRecord.name == name,
        )
        return self.db.execute(stmt).scalar_one_or_none()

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
        status: str = "working",
    ) -> TeamMemberRecord:
        member = TeamMemberRecord(
            session_id=session_id,
            team_id=team_id,
            name=name,
            role=role,
            agent_type=agent_type,
            agent_id=agent_id,
            prompt=prompt,
            status=status,
        )
        self.db.add(member)
        self.db.flush()
        self.db.refresh(member)
        return member

    def lock_claimable_members(self, session_id: int) -> list[TeamMemberRecord]:
        """待认领的成员：working 且最近一次激活不在执行中；被他人锁住的跳过，由持锁方负责后续唤醒。"""
        running = exists().where(
            TeamActivationRecord.id == TeamMemberRecord.activation_id,
            TeamActivationRecord.status == "running",
        )
        stmt = (
            select(TeamMemberRecord)
            .where(
                TeamMemberRecord.session_id == session_id,
                TeamMemberRecord.status == "working",
                ~running,
            )
            .order_by(TeamMemberRecord.id)
            .with_for_update(skip_locked=True)
            .execution_options(populate_existing=True)
        )
        return list(self.db.scalars(stmt))

    def list_sessions_with_claimable_members(self) -> list[int]:
        """周期兜底的初筛：存在待认领成员的会话。"""
        running = exists().where(
            TeamActivationRecord.id == TeamMemberRecord.activation_id,
            TeamActivationRecord.status == "running",
        )
        stmt = (
            select(TeamMemberRecord.session_id)
            .where(TeamMemberRecord.status == "working", ~running)
            .distinct()
        )
        return list(self.db.scalars(stmt))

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

    def claim_unread(self, session_id: int, recipient: str) -> list[TeamMessageRecord]:
        """取出未读消息并标已读；已被其他事务锁住的跳过，已读标记随调用方事务提交。"""
        stmt = (
            select(TeamMessageRecord)
            .where(_unread(session_id, recipient))
            .order_by(TeamMessageRecord.id)
            .with_for_update(skip_locked=True)
            .execution_options(populate_existing=True)
        )
        messages = list(self.db.scalars(stmt))
        now = datetime.now(UTC)
        for message in messages:
            message.read_at = now
        self.db.flush()
        return messages

    def has_unread(self, session_id: int, recipient: str) -> bool:
        stmt = select(exists().where(_unread(session_id, recipient)))
        return bool(self.db.scalar(stmt))

    def list_sessions_with_lead_unread(self) -> list[int]:
        """周期兜底的初筛：lead 有未读消息且会话空闲的会话。"""
        stmt = (
            select(TeamMessageRecord.session_id)
            .join(SessionRecord, SessionRecord.id == TeamMessageRecord.session_id)
            .where(
                TeamMessageRecord.recipient == LEAD_NAME,
                TeamMessageRecord.read_at.is_(None),
                SessionRecord.status == "idle",
            )
            .distinct()
        )
        return list(self.db.scalars(stmt))

    # ----- 激活与执行租约 -----

    def create_activation(
        self,
        member: TeamMemberRecord,
        owner: str,
        lease_seconds: float,
    ) -> TeamActivationRecord:
        """新建执行中的激活并认领租约，同时登记为成员的最近一次激活。"""
        activation = TeamActivationRecord(
            session_id=member.session_id,
            member_id=member.id,
            status="running",
            lease_owner=owner,
        )
        self.db.add(activation)
        self.db.flush()
        self.db.execute(
            update(TeamActivationRecord)
            .where(TeamActivationRecord.id == activation.id)
            .values(lease_expires_at=_db_clock() + timedelta(seconds=lease_seconds))
            .execution_options(synchronize_session=False)
        )
        member.activation_id = activation.id
        self.db.flush()
        return activation

    def get_activation(self, activation_id: UUID) -> TeamActivationRecord | None:
        stmt = (
            select(TeamActivationRecord)
            .where(TeamActivationRecord.id == activation_id)
            .execution_options(populate_existing=True)
        )
        return self.db.scalars(stmt).first()

    def get_activation_lease_state(
        self,
        activation_id: UUID,
        *,
        for_update: bool = False,
    ) -> tuple[TeamActivationRecord, bool] | None:
        """返回激活及其租约是否有效;for_update 时锁定激活行。"""
        stmt = (
            select(TeamActivationRecord, _activation_lease_active())
            .where(TeamActivationRecord.id == activation_id)
            .execution_options(populate_existing=True)
        )
        if for_update:
            stmt = stmt.with_for_update(of=TeamActivationRecord)
        row = self.db.execute(stmt).first()
        if row is None:
            return None
        activation, lease_active = row
        return activation, bool(lease_active)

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

    def clear_activation_lease(
        self,
        activation_id: UUID,
        *,
        owner: str | None = None,
        reserve_offset: bool = False,
    ) -> int | None:
        """清除租约;reserve_offset 时同语句为 run_end 分配一个 offset。owner 非空时只清除它自己的。"""
        conditions = [TeamActivationRecord.id == activation_id]
        if owner is not None:
            conditions.append(TeamActivationRecord.lease_owner == owner)
        values: dict[str, object] = {"lease_owner": None, "lease_expires_at": None}
        if reserve_offset:
            values["last_event_offset"] = TeamActivationRecord.last_event_offset + 1
        stmt = (
            update(TeamActivationRecord)
            .where(*conditions)
            .values(**values)
            .returning(TeamActivationRecord.last_event_offset)
            .execution_options(synchronize_session=False)
        )
        return self.db.execute(stmt).scalar_one_or_none()

    def list_reapable_activation_ids(self, *, include_unleased_running: bool) -> list[UUID]:
        """租约已过期的激活;启动时另含 running 且无租约的激活。"""
        condition = and_(
            TeamActivationRecord.lease_owner.is_not(None),
            TeamActivationRecord.lease_expires_at <= _db_clock(),
        )
        if include_unleased_running:
            condition = or_(
                condition,
                and_(
                    TeamActivationRecord.lease_owner.is_(None),
                    TeamActivationRecord.status == "running",
                ),
            )
        stmt = select(TeamActivationRecord.id).where(condition)
        return list(self.db.scalars(stmt))

    # ----- 队友历史追加表：与 team_members.history 双写，读路径在第 5 步切换 -----

    def list_member_message_bodies(self, member_id: int) -> list[tuple[str, Any]]:
        """成员已落库的历史消息 (role, content)，按写入顺序。"""
        stmt = (
            select(TeamMemberMessageRecord.role, TeamMemberMessageRecord.content)
            .where(TeamMemberMessageRecord.member_id == member_id)
            .order_by(TeamMemberMessageRecord.id)
        )
        return [(row.role, row.content) for row in self.db.execute(stmt)]

    def add_member_messages(
        self,
        member: TeamMemberRecord,
        activation_id: UUID | None,
        messages: Sequence[tuple[str, Any]],
    ) -> None:
        """按顺序追加历史消息；token 估算口径与会话消息一致。"""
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
                )
                for role, content in messages
            ]
        )
        self.db.flush()

    def soft_delete_member_messages(self, member_id: int) -> None:
        stmt = (
            update(TeamMemberMessageRecord)
            .where(
                TeamMemberMessageRecord.member_id == member_id,
                TeamMemberMessageRecord.is_deleted.is_(False),
            )
            .values(is_deleted=True, deleted_at=func.now(), updated_at=func.now())
            .execution_options(synchronize_session=False)
        )
        self.db.execute(stmt)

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
