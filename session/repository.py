from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import ColumnElement, DateTime, and_, case, desc, func, or_, select, true, update
from sqlalchemy.orm import Session

from harness.app.uow_port import RunLease
from interaction.models import InteractionRequestRecord, RuntimeSuspensionRecord
from memory.models import TurnMemoryContextRecord
from permission.models import PermissionRuleRecord
from plan.models import SessionPlanRecord
from session.models import (
    TURN_ACTIVE_STATUSES,
    SessionInputRecord,
    SessionMessage,
    SessionRecord,
    SessionSnapshot,
    SessionTurnRecord,
)
from task.models import TaskRecord
from team.models import (
    SubAgentRunRecord,
    TeamActivationRecord,
    TeamMemberRecord,
    TeamMessageRecord,
    TeamRecord,
    TeamRequestRecord,
)
from tools.models import ToolCallRecord

# 会话软删除时需一并标记的子表(均以 session_id 关联)。
# 物理删除靠外键 ON DELETE CASCADE 清理,软删除只改标记,故须在此显式登记。
_SESSION_CHILD_MODELS = (
    SessionMessage,
    SessionInputRecord,
    SessionSnapshot,
    SessionTurnRecord,
    ToolCallRecord,
    TaskRecord,
    TeamRecord,
    TeamMemberRecord,
    TeamMessageRecord,
    TeamActivationRecord,
    TeamRequestRecord,
    SubAgentRunRecord,
    PermissionRuleRecord,
    RuntimeSuspensionRecord,
    InteractionRequestRecord,
    SessionPlanRecord,
)


def _db_clock() -> ColumnElement[datetime]:
    """数据库墙钟:用 clock_timestamp() 而非 now(),后者是事务开始时间,长事务里会停滞。"""
    return func.clock_timestamp(type_=DateTime(timezone=True))


def _lease_active() -> ColumnElement[bool]:
    """租约有效:持有者非空且未过期,由数据库时钟判断,避免各进程时钟漂移。"""
    return and_(
        SessionTurnRecord.lease_owner.is_not(None),
        SessionTurnRecord.lease_expires_at > _db_clock(),
    )


class SessionRepository:
    def __init__(self, db: Session):
        self.db = db

    def create(
        self,
        title: str,
        model_name: str | None,
        system_prompt: str | None,
        metadata: dict[str, Any],
        user_id: int | None = None,
        workspace_id: int | None = None,
        agent_id: int | None = None,
        workflow_id: int | None = None,
        team_definition_id: int | None = None,
    ) -> SessionRecord:
        session = SessionRecord(
            title=title,
            model_name=model_name,
            system_prompt=system_prompt,
            extra=metadata,
            user_id=user_id,
            workspace_id=workspace_id,
            agent_id=agent_id,
            workflow_id=workflow_id,
            team_definition_id=team_definition_id,
        )
        self.db.add(session)
        self.db.flush()
        self.db.refresh(session)
        return session

    def list(self) -> list[SessionRecord]:
        stmt = select(SessionRecord).order_by(
            desc(SessionRecord.last_active_at), desc(SessionRecord.id)
        )
        return list(self.db.scalars(stmt))

    def list_by_user(self, user_id: int) -> list[SessionRecord]:
        """查询指定用户的会话列表。"""
        stmt = (
            select(SessionRecord)
            .where(SessionRecord.user_id == user_id)
            .order_by(desc(SessionRecord.last_active_at), desc(SessionRecord.id))
        )
        return list(self.db.scalars(stmt))

    def list_by_user_and_workspace(
        self,
        user_id: int,
        workspace_id: int,
    ) -> list[SessionRecord]:
        """查询当前工作区内的用户会话。"""
        stmt = (
            select(SessionRecord)
            .where(
                SessionRecord.user_id == user_id,
                SessionRecord.workspace_id == workspace_id,
            )
            .order_by(desc(SessionRecord.last_active_at), desc(SessionRecord.id))
        )
        return list(self.db.scalars(stmt))

    def list_accessible(
        self,
        user_id: int,
        workspace_id: int,
        *,
        department_scope_ids: list[int],
        group_ids: list[int],
    ) -> list[tuple[SessionRecord, str | None, str | None]]:
        """按调用方已解析的组织范围查询当前用户可读会话，连同各自最近一轮的状态与终态原因（没有轮次为 None）。

        最近一轮经 LATERAL 按 (session_id, started_message_id) 索引倒序取一条，派生会话运行态（§6.1）。
        """
        # 满足任一条件即可读：本人创建、工作区/公开可见、直接共享给本人、
        # 共享给本人直属部门或其有效祖先部门、共享给本人所在的任一群组。
        access_conditions = [
            SessionRecord.user_id == user_id,
            SessionRecord.visibility.in_(("workspace", "public")),
            SessionRecord.shared_with.contains([user_id]),
        ]
        for department_id in department_scope_ids:
            access_conditions.append(
                SessionRecord.shared_with_departments.contains([department_id])
            )
        for group_id in group_ids:
            access_conditions.append(SessionRecord.shared_with_groups.contains([group_id]))

        # 软删除过滤由全局读过滤（database/engine.py）带进 LATERAL 子查询。
        latest = (
            select(SessionTurnRecord.status, SessionTurnRecord.end_reason)
            .where(SessionTurnRecord.session_id == SessionRecord.id)
            .order_by(desc(SessionTurnRecord.started_message_id))
            .limit(1)
            .lateral("latest_turn")
        )
        stmt = (
            select(SessionRecord, latest.c.status, latest.c.end_reason)
            .outerjoin(latest, true())
            .where(
                SessionRecord.workspace_id == workspace_id,
                SessionRecord.user_id.is_not(None),
                or_(*access_conditions),
            )
            .order_by(desc(SessionRecord.last_active_at), desc(SessionRecord.id))
        )
        return [(row[0], row[1], row[2]) for row in self.db.execute(stmt)]

    def latest_turn_state(self, session_id: int) -> tuple[str, str | None] | None:
        """会话最近一轮的状态与终态原因（按起始消息倒序），没有轮次时为 None；派生会话运行态用（§6.1）。"""
        stmt = (
            select(SessionTurnRecord.status, SessionTurnRecord.end_reason)
            .where(SessionTurnRecord.session_id == session_id)
            .order_by(desc(SessionTurnRecord.started_message_id))
            .limit(1)
        )
        row = self.db.execute(stmt).first()
        return None if row is None else (row.status, row.end_reason)

    def get(self, session_id: int) -> SessionRecord | None:
        return self.db.get(SessionRecord, session_id)

    def update_sharing(
        self,
        session: SessionRecord,
        *,
        visibility: str,
        user_ids: list[int],
        department_ids: list[int],
        group_ids: list[int],
    ) -> SessionRecord:
        """覆盖会话共享范围，提交由工作单元网关负责。"""
        session.visibility = visibility
        session.shared_with = user_ids
        session.shared_with_departments = department_ids
        session.shared_with_groups = group_ids
        self.db.flush()
        self.db.refresh(session)
        return session

    def delete(self, session: SessionRecord) -> None:
        """软删除单个会话:标记会话本身并级联标记其所有子表记录。"""
        self._soft_delete_ids([session.id])

    def delete_by_ids(self, ids: list[int]) -> int:
        """按 id 批量软删除会话,返回实际标记的会话行数。级联同上。"""
        if not ids:
            return 0
        return self._soft_delete_ids(ids)

    def _soft_delete_ids(self, ids: list[int]) -> int:
        """把给定会话及其全部子表记录标记为已删除(is_deleted / deleted_at)。

        子表以 session_id 关联,逐表 bulk UPDATE;已删除的行跳过,避免覆盖首次删除时间。
        返回实际新标记的会话行数(已处于删除态的不计入)。
        """
        now = datetime.now(UTC)
        turn_ids = select(SessionTurnRecord.id).where(SessionTurnRecord.session_id.in_(ids))
        self.db.execute(
            update(TurnMemoryContextRecord)
            .where(
                TurnMemoryContextRecord.turn_id.in_(turn_ids),
                TurnMemoryContextRecord.is_deleted.is_(False),
            )
            .values(is_deleted=True, deleted_at=now)
        )
        for model in _SESSION_CHILD_MODELS:
            self.db.execute(
                update(model)
                .where(model.session_id.in_(ids), model.is_deleted.is_(False))
                .values(is_deleted=True, deleted_at=now)
            )
        result = self.db.execute(
            update(SessionRecord)
            .where(SessionRecord.id.in_(ids), SessionRecord.is_deleted.is_(False))
            .values(is_deleted=True, deleted_at=now)
        )
        self.db.flush()
        return result.rowcount or 0

    def get_for_update(self, session_id: int) -> SessionRecord | None:
        # PATCH 改模型选项时锁会话行，防并发修改互相覆盖。持锁方只改普通列，用 FOR NO KEY UPDATE：
        # FOR UPDATE 与外键检查加的 KEY SHARE 冲突，会挡住往子表写数据的事务。
        stmt = (
            select(SessionRecord)
            .where(SessionRecord.id == session_id)
            .with_for_update(key_share=True)
            .execution_options(populate_existing=True)
        )
        return self.db.scalars(stmt).first()

    def touch(self, session: SessionRecord) -> SessionRecord:
        """最后活跃时间记为当前：会话列表按它排序，回合建立、挂起、决定、终态与归档时刷新。"""
        session.last_active_at = datetime.now(UTC)
        self.db.flush()
        self.db.refresh(session)
        return session

    def add_message(
        self,
        session_id: int,
        role: str,
        content: Any,
        token_estimate: int,
        turn_id: UUID | None = None,
        provider: str | None = None,
        model: str | None = None,
        stream_offset: int | None = None,
    ) -> SessionMessage:
        message = SessionMessage(
            session_id=session_id,
            role=role,
            content=content,
            token_estimate=token_estimate,
            turn_id=turn_id,
            provider=provider,
            model=model,
            stream_offset=stream_offset,
        )
        self.db.add(message)
        self.db.flush()
        self.db.refresh(message)
        return message

    def list_messages(self, session_id: int) -> list[SessionMessage]:
        stmt = (
            select(SessionMessage)
            .where(SessionMessage.session_id == session_id)
            .order_by(SessionMessage.id)
        )
        return list(self.db.scalars(stmt))

    def list_messages_range(
        self,
        session_id: int,
        *,
        after_message_id: int | None = None,
        before_message_id: int | None = None,
        turn_id: UUID | None = None,
    ) -> list[SessionMessage]:
        """按消息水位或轮次查询消息，边界均为开区间。"""
        stmt = select(SessionMessage).where(SessionMessage.session_id == session_id)
        if after_message_id is not None:
            stmt = stmt.where(SessionMessage.id > after_message_id)
        if before_message_id is not None:
            stmt = stmt.where(SessionMessage.id < before_message_id)
        if turn_id is not None:
            stmt = stmt.where(SessionMessage.turn_id == turn_id)
        stmt = stmt.order_by(SessionMessage.id)
        return list(self.db.scalars(stmt))

    def list_messages_for_extraction(
        self,
        session_id: int,
        *,
        through_message_id: int,
        required_message_ids: tuple[int, int],
        limit: int,
    ) -> list[SessionMessage]:
        """读取提取窗口，并固定保留当前 Turn 的起止消息。"""
        # 起止消息可能是同一条，按去重后的数量占用名额。
        required_count = len(set(required_message_ids))
        if limit < required_count:
            raise ValueError("提取消息上限不能小于必选消息数量")

        # 必选消息之外的名额留给水位之前最近的消息。
        remaining = limit - required_count
        recent_stmt = (
            select(SessionMessage)
            .where(
                SessionMessage.session_id == session_id,
                SessionMessage.id <= through_message_id,
                SessionMessage.id.not_in(required_message_ids),
            )
            .order_by(SessionMessage.id.desc())
            .limit(remaining)
        )
        required_stmt = select(SessionMessage).where(
            SessionMessage.session_id == session_id,
            SessionMessage.id.in_(required_message_ids),
            SessionMessage.id <= through_message_id,
        )
        recent: list[SessionMessage] = []
        if remaining > 0:
            recent = list(self.db.scalars(recent_stmt))
        required = list(self.db.scalars(required_stmt))

        # 两批合并后按消息 ID 升序返回，恢复对话的原始顺序。
        messages_by_id: dict[int, SessionMessage] = {}
        for message in recent + required:
            messages_by_id[message.id] = message
        return [messages_by_id[message_id] for message_id in sorted(messages_by_id)]

    def bind_message_to_turn(
        self,
        message: SessionMessage,
        turn_id: UUID,
    ) -> SessionMessage:
        """在 Turn 创建后补齐首条消息的轮次外键。"""
        message.turn_id = turn_id
        self.db.flush()
        self.db.refresh(message)
        return message

    def insert_queued_turn(
        self,
        turn_id: UUID,
        session: SessionRecord,
        started_message_id: int,
        origin: str,
    ) -> SessionTurnRecord:
        """建待认领的轮次（queued，阶段 queued）；同会话已有活跃轮次时撞写者槽索引，flush 时抛 IntegrityError。"""
        # 回合归属执行时的 active 上下文；切换上下文后历史回合仍指向旧上下文。
        from session.contexts import active_context

        context = active_context(self.db, session.id)
        turn = SessionTurnRecord(
            id=turn_id,
            session_id=session.id,
            user_id=session.user_id,
            workspace_id=session.workspace_id,
            context_id=context.id if context is not None else None,
            status="queued",
            phase="queued",
            started_message_id=started_message_id,
            origin=origin,
        )
        self.db.add(turn)
        self.db.flush()
        self.db.refresh(turn)
        return turn

    def get_message(self, message_id: int) -> SessionMessage | None:
        return self.db.get(SessionMessage, message_id)

    def get_turn(self, turn_id: UUID) -> SessionTurnRecord | None:
        """按 ID 查询交互轮次。"""
        return self.db.get(SessionTurnRecord, turn_id)

    def update_turn_status(
        self,
        turn: SessionTurnRecord,
        status: str,
        completed_message_id: int | None = None,
    ) -> SessionTurnRecord:
        """更新轮次状态，并维护完成字段的不变量。"""
        turn.status = status
        if status == "completed":
            turn.completed_message_id = completed_message_id
            turn.completed_at = datetime.now(UTC)
        else:
            turn.completed_message_id = None
            turn.completed_at = None
        self.db.flush()
        self.db.refresh(turn)
        return turn

    def add_snapshot(
        self,
        session_id: int,
        messages: list[Any],
        summary: str,
        through_message_id: int,
        snapshot_type: str = "compact",
    ) -> SessionSnapshot:
        snapshot = SessionSnapshot(
            session_id=session_id,
            snapshot_type=snapshot_type,
            messages=messages,
            summary=summary,
            through_message_id=through_message_id,
        )
        self.db.add(snapshot)
        self.db.flush()
        self.db.refresh(snapshot)
        return snapshot

    def latest_snapshot(self, session_id: int) -> SessionSnapshot | None:
        stmt = (
            select(SessionSnapshot)
            .where(
                SessionSnapshot.session_id == session_id,
                SessionSnapshot.through_message_id.is_not(None),
            )
            .order_by(desc(SessionSnapshot.id))
            .limit(1)
        )
        return self.db.scalars(stmt).first()

    # ---- 执行租约(run 即 turn) ----
    # 批量 UPDATE 不同步 identity map:调用方需要新值时用 populate_existing 重新读取。

    def lock_turn_lease(self, turn_id: UUID, *, exclusive: bool) -> RunLease | None:
        """围栏用：锁住轮次行并读出租约状态，行不存在返回 None；经工作单元网关在 run_sync 里执行。

        exclusive 取 FOR UPDATE，否则取 FOR NO KEY UPDATE。数据库时钟在加锁之后另取：加锁 SELECT 里
        算出的表达式可能早于等锁，等锁期间到期的租约会被误判为有效。
        """
        stmt = (
            select(
                SessionTurnRecord.status,
                SessionTurnRecord.lease_owner,
                SessionTurnRecord.lease_expires_at,
            )
            .where(SessionTurnRecord.id == turn_id)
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

    def claim_turn_lease(
        self,
        turn_id: UUID,
        owner: str,
        lease_seconds: float,
    ) -> int | None:
        """无人持有或已过期时认领租约,返回 last_event_offset;未认领到返回 None。"""
        now = _db_clock()
        stmt = (
            update(SessionTurnRecord)
            .where(
                SessionTurnRecord.id == turn_id,
                or_(
                    SessionTurnRecord.lease_owner.is_(None),
                    SessionTurnRecord.lease_expires_at < now,
                ),
            )
            .values(
                lease_owner=owner,
                lease_expires_at=now + timedelta(seconds=lease_seconds),
                # 每次认领执行加一（到上限转 failed，§6.3）；新回合从这里进入 preparing，人工交互已决定的回合
                # 接着执行挂起时那一批工具（进入 tools），续跑保留最后提交的阶段（阶段记录上线前的轮次记为 preparing）。
                attempt=SessionTurnRecord.attempt + 1,
                phase=case(
                    (
                        and_(
                            SessionTurnRecord.status == "queued",
                            SessionTurnRecord.phase == "awaiting_interaction",
                        ),
                        "tools",
                    ),
                    (SessionTurnRecord.status == "queued", "preparing"),
                    else_=func.coalesce(SessionTurnRecord.phase, "preparing"),
                ),
                # 待认领的轮次随认领进入执行；续跑与恢复人工交互保留原状态。
                status=case(
                    (SessionTurnRecord.status == "queued", "running"),
                    else_=SessionTurnRecord.status,
                ),
            )
            .returning(SessionTurnRecord.last_event_offset)
            .execution_options(synchronize_session=False)
        )
        return self.db.execute(stmt).scalar_one_or_none()

    def renew_turn_lease(self, turn_id: UUID, owner: str, lease_seconds: float) -> bool:
        """仅当租约仍由 owner 持有时续约。"""
        stmt = (
            update(SessionTurnRecord)
            .where(SessionTurnRecord.id == turn_id, SessionTurnRecord.lease_owner == owner)
            .values(lease_expires_at=_db_clock() + timedelta(seconds=lease_seconds))
            .execution_options(synchronize_session=False)
        )
        result = self.db.execute(stmt)
        renewed_rows = result.rowcount or 0
        return renewed_rows > 0

    def reserve_turn_offsets(self, turn_id: UUID, owner: str, count: int) -> int | None:
        """在租约内预留 count 个连续 offset,返回首个;租约不属于 owner 时返回 None。"""
        stmt = (
            update(SessionTurnRecord)
            .where(SessionTurnRecord.id == turn_id, SessionTurnRecord.lease_owner == owner)
            .values(last_event_offset=SessionTurnRecord.last_event_offset + count)
            .returning(SessionTurnRecord.last_event_offset)
            .execution_options(synchronize_session=False)
        )
        last_offset = self.db.execute(stmt).scalar_one_or_none()
        if last_offset is None:
            return None
        # 本次预留的区间是 [last_offset - count + 1, last_offset]。
        return last_offset - count + 1

    def hand_back_turn_lease(self, turn_id: UUID, owner: str) -> bool:
        """交还租约:到期时间置为当前(持有者不变),调度器随即可以认领续跑;返回是否交还。"""
        stmt = (
            update(SessionTurnRecord)
            .where(SessionTurnRecord.id == turn_id, SessionTurnRecord.lease_owner == owner)
            .values(lease_expires_at=_db_clock())
            .execution_options(synchronize_session=False)
        )
        return (self.db.execute(stmt).rowcount or 0) > 0

    def get_turn_lease_owner(self, turn_id: UUID) -> str | None:
        stmt = select(SessionTurnRecord.lease_owner).where(SessionTurnRecord.id == turn_id)
        return self.db.execute(stmt).scalar_one_or_none()

    def get_turn_for_update(
        self, turn_id: UUID, *, key_share: bool = False
    ) -> SessionTurnRecord | None:
        """锁住轮次行读出；key_share 取 FOR NO KEY UPDATE（只改普通列），否则 FOR UPDATE。"""
        stmt = (
            select(SessionTurnRecord)
            .where(SessionTurnRecord.id == turn_id)
            .with_for_update(key_share=key_share)
            .execution_options(populate_existing=True)
        )
        return self.db.scalars(stmt).first()

    def get_turn_lease_state(
        self,
        turn_id: UUID,
        *,
        for_update: bool = False,
    ) -> tuple[SessionTurnRecord, bool] | None:
        """返回轮次及其租约是否有效;for_update 时锁定轮次行。"""
        stmt = (
            select(SessionTurnRecord, _lease_active())
            .where(SessionTurnRecord.id == turn_id)
            .execution_options(populate_existing=True)
        )
        if for_update:
            stmt = stmt.with_for_update(of=SessionTurnRecord)
        row = self.db.execute(stmt).first()
        if row is None:
            return None
        turn, lease_active = row
        return turn, bool(lease_active)

    def clear_turn_lease(
        self,
        turn_id: UUID,
        *,
        owner: str | None = None,
        reserve_offset: bool = False,
        closing: int = 0,
    ) -> int | None:
        """清除租约;reserve_offset 时同语句为 run_end 分配一个 offset,closing 个收尾事件的 offset 紧排在它之前。

        owner 非空时仅清除该持有者的租约。返回清除后的 last_event_offset(即 run_end 的 offset),未命中返回 None。
        """
        conditions = [SessionTurnRecord.id == turn_id]
        if owner is not None:
            conditions.append(SessionTurnRecord.lease_owner == owner)
        values: dict[str, Any] = {"lease_owner": None, "lease_expires_at": None}
        if reserve_offset:
            values["last_event_offset"] = SessionTurnRecord.last_event_offset + 1 + closing
        stmt = (
            update(SessionTurnRecord)
            .where(*conditions)
            .values(**values)
            .returning(SessionTurnRecord.last_event_offset)
            .execution_options(synchronize_session=False)
        )
        return self.db.execute(stmt).scalar_one_or_none()

    def get_latest_turn_lease_state(
        self,
        session_id: int,
    ) -> tuple[SessionTurnRecord, bool] | None:
        """会话最新一轮及其租约是否有效;按起始消息 ID 排序,同一事务内也有确定顺序。"""
        stmt = (
            select(SessionTurnRecord, _lease_active())
            .where(SessionTurnRecord.session_id == session_id)
            .order_by(desc(SessionTurnRecord.started_message_id))
            .limit(1)
            .execution_options(populate_existing=True)
        )
        row = self.db.execute(stmt).first()
        if row is None:
            return None
        turn, lease_active = row
        return turn, bool(lease_active)

    def list_session_turns(self, session_id: int) -> list[SessionTurnRecord]:
        """会话的全部轮次，按起始消息先后（与消息列表同序）。"""
        stmt = (
            select(SessionTurnRecord)
            .where(SessionTurnRecord.session_id == session_id)
            .order_by(SessionTurnRecord.started_message_id)
        )
        return list(self.db.scalars(stmt))

    # ---- lead 回合的执行列与续跑（docs/short-transaction-design.md §6、§13） ----

    def set_turn_phase(self, turn_id: UUID, phase: str) -> None:
        """推进执行阶段：只改普通列，与阶段概括的数据同一次提交。"""
        stmt = (
            update(SessionTurnRecord)
            .where(SessionTurnRecord.id == turn_id)
            .values(phase=phase)
            .execution_options(synchronize_session=False)
        )
        self.db.execute(stmt)

    def end_turn(self, turn: SessionTurnRecord, status: str, end_reason: str) -> None:
        """运行走到终态：记状态与终态原因（离开写者槽）；租约留给执行包装层写完 run_end 再清除。"""
        self.update_turn_status(turn, status)
        turn.end_reason = end_reason
        self.db.flush()

    def list_turn_messages(self, turn_id: UUID) -> list[SessionMessage]:
        """本回合按写入顺序的消息。"""
        stmt = (
            select(SessionMessage)
            .where(SessionMessage.turn_id == turn_id)
            .order_by(SessionMessage.id)
        )
        return list(self.db.scalars(stmt))

    def turn_watermark(self, turn_id: UUID) -> int:
        """本回合已落库消息的最大 stream_offset（落库水位）；还没有记录过水位时为 0。"""
        stmt = select(func.max(SessionMessage.stream_offset)).where(
            SessionMessage.turn_id == turn_id
        )
        return int(self.db.scalar(stmt) or 0)

    def turn_states(self, turn_ids: set[UUID]) -> dict[UUID, tuple[str, bool]]:
        """轮次的状态与租约是否有效（重建上下文时据此加未完成标记、跳过其他执行中的运行）。"""
        if not turn_ids:
            return {}
        stmt = select(SessionTurnRecord.id, SessionTurnRecord.status, _lease_active()).where(
            SessionTurnRecord.id.in_(turn_ids)
        )
        return {row[0]: (row[1], bool(row[2])) for row in self.db.execute(stmt)}

    def lock_claimable_turns(self, limit: int) -> list[tuple[SessionTurnRecord, int | None]]:
        """调度器认领（§9）：待认领的轮次（新回合与人工交互已决定的），执行中但租约过期或没有持有者的轮次，以及
        挂起后写出 run_end 之前失联（等待人工交互、租约过期）的轮次；按创建先后，SKIP LOCKED，连同会话锁定的
        Workflow（只锁轮次行）。"""
        now = _db_clock()
        expired = SessionTurnRecord.lease_expires_at <= now
        stmt = (
            select(SessionTurnRecord, SessionRecord.workflow_id)
            .join(SessionRecord, SessionRecord.id == SessionTurnRecord.session_id)
            .where(
                or_(
                    SessionTurnRecord.status == "queued",
                    and_(
                        SessionTurnRecord.status == "running",
                        or_(SessionTurnRecord.lease_owner.is_(None), expired),
                    ),
                    and_(
                        SessionTurnRecord.status == "awaiting_interaction",
                        SessionTurnRecord.lease_owner.is_not(None),
                        expired,
                    ),
                )
            )
            .order_by(SessionTurnRecord.created_at)
            .limit(limit)
            .with_for_update(of=SessionTurnRecord, skip_locked=True)
            .execution_options(populate_existing=True)
        )
        return [(turn, workflow_id) for turn, workflow_id in self.db.execute(stmt)]

    # ---- 运行输入队列（docs/short-transaction-design.md §8） ----

    def lock_active_turn(self, session_id: int) -> UUID | None:
        """入队握手第 2 步：会话的活跃轮次取 FOR KEY SHARE，没有时返回 None。

        与终态的 FOR UPDATE 冲突、与检查点和决定的 NO KEY UPDATE 兼容；终态先提交时按提交后的行重新判定，
        已不活跃即返回 None。
        """
        stmt = (
            select(SessionTurnRecord.id)
            .where(
                SessionTurnRecord.session_id == session_id,
                SessionTurnRecord.status.in_(TURN_ACTIVE_STATUSES),
            )
            .with_for_update(read=True, key_share=True)
        )
        return self.db.execute(stmt).scalar_one_or_none()

    def active_turn_id(self, session_id: int) -> UUID | None:
        """会话的活跃轮次（不加锁，跟随方只读），没有时返回 None。"""
        stmt = select(SessionTurnRecord.id).where(
            SessionTurnRecord.session_id == session_id,
            SessionTurnRecord.status.in_(TURN_ACTIVE_STATUSES),
        )
        return self.db.execute(stmt).scalar_one_or_none()

    def add_input(
        self,
        session_id: int,
        user_id: int,
        content: str,
        additional_context: str | None = None,
        client_input_id: str | None = None,
    ) -> SessionInputRecord:
        record = SessionInputRecord(
            session_id=session_id,
            user_id=user_id,
            content=content,
            additional_context=additional_context,
            client_input_id=client_input_id,
        )
        self.db.add(record)
        self.db.flush()
        self.db.refresh(record)
        return record

    def get_input(self, input_id: int) -> SessionInputRecord | None:
        stmt = (
            select(SessionInputRecord)
            .where(SessionInputRecord.id == input_id)
            .execution_options(populate_existing=True)
        )
        return self.db.scalars(stmt).first()

    def get_client_input(self, user_id: int, client_input_id: str) -> SessionInputRecord | None:
        """发起用户带这个客户端发言ID的输入，含已软删除的（唯一索引同样覆盖它们）。"""
        stmt = (
            select(SessionInputRecord)
            .where(
                SessionInputRecord.user_id == user_id,
                SessionInputRecord.client_input_id == client_input_id,
            )
            .execution_options(include_deleted=True, populate_existing=True)
        )
        return self.db.scalars(stmt).first()

    def input_contexts(self, message_ids: list[int]) -> dict[int, list[str]]:
        """这些消息认领的输入里 UserPromptSubmit 给出的附加上下文：消息 ID → 按到达先后的附加上下文。"""
        if not message_ids:
            return {}
        stmt = (
            select(SessionInputRecord.consumed_message_id, SessionInputRecord.additional_context)
            .where(
                SessionInputRecord.consumed_message_id.in_(message_ids),
                SessionInputRecord.additional_context.is_not(None),
            )
            .order_by(SessionInputRecord.created_at, SessionInputRecord.id)
        )
        contexts: dict[int, list[str]] = {}
        for message_id, context in self.db.execute(stmt):
            contexts.setdefault(message_id, []).append(context)
        return contexts

    def list_pending_inputs(self, session_id: int) -> list[SessionInputRecord]:
        """未消费的输入（不加锁，只读），按到达顺序。"""
        stmt = (
            select(SessionInputRecord)
            .where(
                SessionInputRecord.session_id == session_id,
                SessionInputRecord.consumed_at.is_(None),
            )
            .order_by(SessionInputRecord.created_at, SessionInputRecord.id)
        )
        return list(self.db.scalars(stmt))

    def inputs_by_message(self, message_ids: list[int]) -> dict[int, list[tuple[int, str | None]]]:
        """这些消息认领的输入：消息 ID → (输入 ID, 客户端发言ID)（按到达先后）。"""
        if not message_ids:
            return {}
        stmt = (
            select(
                SessionInputRecord.consumed_message_id,
                SessionInputRecord.id,
                SessionInputRecord.client_input_id,
            )
            .where(SessionInputRecord.consumed_message_id.in_(message_ids))
            .order_by(SessionInputRecord.created_at, SessionInputRecord.id)
        )
        found: dict[int, list[tuple[int, str | None]]] = {}
        for message_id, input_id, client_input_id in self.db.execute(stmt):
            found.setdefault(message_id, []).append((input_id, client_input_id))
        return found

    def has_pending_input(self, session_id: int) -> bool:
        stmt = select(
            select(SessionInputRecord.id)
            .where(
                SessionInputRecord.session_id == session_id,
                SessionInputRecord.consumed_at.is_(None),
            )
            .exists()
        )
        return bool(self.db.scalar(stmt))

    def lock_pending_inputs(self, session_id: int, limit: int) -> list[SessionInputRecord]:
        """按到达顺序取未消费的输入，FOR UPDATE SKIP LOCKED。"""
        stmt = (
            select(SessionInputRecord)
            .where(
                SessionInputRecord.session_id == session_id,
                SessionInputRecord.consumed_at.is_(None),
            )
            .order_by(SessionInputRecord.created_at, SessionInputRecord.id)
            .limit(limit)
            .with_for_update(skip_locked=True)
            .execution_options(populate_existing=True)
        )
        return list(self.db.scalars(stmt))

    def mark_inputs_consumed(
        self,
        inputs: list[SessionInputRecord],
        turn_id: UUID,
        message_id: int,
    ) -> None:
        now = datetime.now(UTC)
        for record in inputs:
            record.consumed_at = now
            record.consumed_turn_id = turn_id
            record.consumed_message_id = message_id
        self.db.flush()

    def team_turns_since_user(self, session_id: int) -> int:
        """最近一次用户发言之后新建的 origin=team 轮次数（§8.4）。

        用户发言取输入的到达时间；入队上线前的会话没有输入记录，取最近一个 origin=user 轮次。
        """
        last_input = (
            select(func.max(SessionInputRecord.created_at))
            .where(SessionInputRecord.session_id == session_id)
            .scalar_subquery()
        )
        last_user_turn = (
            select(func.max(SessionTurnRecord.created_at))
            .where(
                SessionTurnRecord.session_id == session_id,
                SessionTurnRecord.origin == "user",
            )
            .scalar_subquery()
        )
        since = func.greatest(last_input, last_user_turn)
        stmt = select(func.count(SessionTurnRecord.id)).where(
            SessionTurnRecord.session_id == session_id,
            SessionTurnRecord.origin == "team",
            or_(since.is_(None), SessionTurnRecord.created_at > since),
        )
        return int(self.db.scalar(stmt) or 0)
