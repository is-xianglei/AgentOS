import builtins
from collections.abc import Collection
from datetime import UTC, datetime
from typing import Any
from typing import cast as type_cast
from uuid import UUID

from sqlalchemy import CursorResult, Select, case, cast, desc, func, or_, select, true, update
from sqlalchemy.dialects.postgresql import UUID as PostgreSQLUUID
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased
from sqlalchemy.sql.selectable import ScalarSelect

from interaction.models import InteractionRequestRecord, RuntimeSuspensionRecord
from memory.models import TurnMemoryContextRecord
from permission.models import PermissionRuleRecord
from plan.models import SessionPlanRecord
from session.models import (
    APPLICATION_DEVELOPMENT_KIND,
    APPLICATION_RUNTIME_KIND,
    APPLICATION_TARGET_KIND,
    DEFAULT_SESSION_TITLE,
    TURN_ACTIVE_STATUSES,
    SessionContextRecord,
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

# 先于会话行软删除的子表。上下文绑定先锁会话行，故会话上下文在会话行之后更新。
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
_UUID_PATTERN = (
    "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
    "[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)


def _legacy_application_fields() -> tuple[Any, Any]:
    """解析旧会话 metadata 中的应用版本和模式，仅接受完整 UUID。"""
    version_text = SessionRecord.extra["application_version_id"].as_string()
    version_id = case(
        (
            version_text.op("~")(_UUID_PATTERN),
            cast(version_text, PostgreSQLUUID(as_uuid=True)),
        ),
        else_=None,
    )
    mode = case(
        (
            SessionRecord.extra["mode"].as_string() == "development",
            APPLICATION_DEVELOPMENT_KIND,
        ),
        (
            SessionRecord.extra["mode"].as_string() == "production",
            APPLICATION_RUNTIME_KIND,
        ),
        else_=None,
    )
    return version_id, mode


def _latest_application_context() -> Select[tuple[SessionContextRecord]]:
    """按最近的应用绑定确定会话归属，当前绑定优先于历史绑定。"""
    return (
        select(SessionContextRecord)
        .where(
            SessionContextRecord.session_id == SessionRecord.id,
            SessionContextRecord.target_kind == APPLICATION_TARGET_KIND,
            SessionContextRecord.is_deleted.is_(False),
        )
        .order_by(
            (SessionContextRecord.status == "active").desc(),
            SessionContextRecord.updated_at.desc(),
            SessionContextRecord.id.desc(),
        )
        .limit(1)
        .correlate(SessionRecord)
    )


class SessionRepository:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def create(
        self,
        title: str,
        model_name: str | None,
        system_prompt: str | None,
        metadata: dict[str, Any],
        user_id: UUID | None = None,
        workspace_id: UUID | None = None,
        agent_id: UUID | None = None,
        workflow_id: UUID | None = None,
        team_definition_id: UUID | None = None,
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
        await self.db.flush()
        await self.db.refresh(session)
        return session

    async def list(self) -> builtins.list[SessionRecord]:
        stmt = select(SessionRecord).order_by(
            desc(SessionRecord.last_active_at), desc(SessionRecord.id)
        )
        return list(await self.db.scalars(stmt))

    async def list_by_user(self, user_id: UUID) -> builtins.list[SessionRecord]:
        """查询指定用户的会话列表。"""
        stmt = (
            select(SessionRecord)
            .where(SessionRecord.user_id == user_id)
            .order_by(desc(SessionRecord.last_active_at), desc(SessionRecord.id))
        )
        return list(await self.db.scalars(stmt))

    async def list_by_user_and_workspace(
        self,
        user_id: UUID,
        workspace_id: UUID,
    ) -> builtins.list[SessionRecord]:
        """查询当前工作区内的用户会话。"""
        stmt = (
            select(SessionRecord)
            .where(
                SessionRecord.user_id == user_id,
                SessionRecord.workspace_id == workspace_id,
            )
            .order_by(desc(SessionRecord.last_active_at), desc(SessionRecord.id))
        )
        return list(await self.db.scalars(stmt))

    async def list_accessible(
        self,
        user_id: UUID,
        workspace_id: UUID,
        *,
        department_scope_ids: builtins.list[UUID],
        group_ids: builtins.list[UUID],
    ) -> builtins.list[tuple[SessionRecord, str | None, str | None]]:
        """查询可读的普通会话，应用上下文挂起后仍归入应用会话。"""
        application_context = (
            select(SessionContextRecord.id)
            .where(
                SessionContextRecord.session_id == SessionRecord.id,
                SessionContextRecord.target_kind == APPLICATION_TARGET_KIND,
                SessionContextRecord.is_deleted.is_(False),
            )
            .exists()
        )
        legacy_version_id, legacy_kind = _legacy_application_fields()
        legacy_application = legacy_version_id.is_not(None) & legacy_kind.is_not(None)
        stmt = self._accessible_query(
            user_id,
            workspace_id,
            department_scope_ids,
            group_ids,
        ).where(~application_context, ~legacy_application)
        return [(row[0], row[1], row[2]) for row in await self.db.execute(stmt)]

    async def list_application_sessions(
        self,
        user_id: UUID,
        workspace_id: UUID,
        *,
        application_version_ids: Collection[UUID],
        context_kind: str | None = None,
        development_target_ids: Collection[UUID] | None = None,
        department_scope_ids: builtins.list[UUID],
        group_ids: builtins.list[UUID],
    ) -> builtins.list[tuple[SessionRecord, str | None, str | None, UUID, str]]:
        """按当前或最后关联的应用上下文查询可读会话。"""
        latest_context = _latest_application_context()
        context_target_id = latest_context.with_only_columns(
            SessionContextRecord.target_id
        ).scalar_subquery()
        context_kind_value = latest_context.with_only_columns(
            SessionContextRecord.kind
        ).scalar_subquery()
        legacy_version_id, legacy_kind = _legacy_application_fields()
        app_version_id = func.coalesce(context_target_id, legacy_version_id).label(
            "application_version_id"
        )
        app_kind = func.coalesce(context_kind_value, legacy_kind).label(
            "application_context_kind"
        )
        stmt = (
            self._accessible_query(user_id, workspace_id, department_scope_ids, group_ids)
            .add_columns(app_version_id, app_kind)
            .where(
                app_version_id.in_(application_version_ids),
                app_kind.in_((APPLICATION_DEVELOPMENT_KIND, APPLICATION_RUNTIME_KIND)),
            )
        )
        if context_kind is not None:
            stmt = stmt.where(app_kind == context_kind)
        if development_target_ids is not None:
            stmt = stmt.where(
                or_(
                    app_kind == APPLICATION_RUNTIME_KIND,
                    app_version_id.in_(development_target_ids),
                )
            )
        return [(row[0], row[1], row[2], row[3], row[4]) for row in await self.db.execute(stmt)]

    async def active_application_session_id(
        self, workspace_id: UUID, user_id: UUID, version_id: UUID, kind: str
    ) -> UUID | None:
        """独立窗口只复用本人仍活跃的实际绑定，不依赖历史元数据或共享会话。"""
        session = SessionRecord
        context = SessionContextRecord
        stmt = (
            select(session.id)
            .join(context, context.session_id == session.id)
            .where(
                session.workspace_id == workspace_id,
                session.user_id == user_id,
                session.lifecycle == "active",
                session.is_deleted.is_(False),
                context.target_kind == APPLICATION_TARGET_KIND,
                context.target_id == version_id,
                context.kind == kind,
                context.status == "active",
                context.is_deleted.is_(False),
            )
            .order_by(session.last_active_at.desc(), session.id.desc())
            .limit(1)
        )
        return await self.db.scalar(stmt)

    async def list_application_development_session_ids(
        self, workspace_id: UUID, version_id: UUID
    ) -> builtins.list[UUID]:
        """按最近的应用绑定归属查询指定草稿的开发会话。"""
        latest_context = _latest_application_context()
        latest_context_id = latest_context.with_only_columns(
            SessionContextRecord.id
        ).scalar_subquery()
        # 元数据供旧会话展示使用。只有真实的开发上下文绑定可以触发删除。
        stmt = (
            select(SessionRecord.id)
            .join(SessionContextRecord, SessionContextRecord.session_id == SessionRecord.id)
            .where(
                SessionContextRecord.target_kind == APPLICATION_TARGET_KIND,
                SessionContextRecord.target_id == version_id,
                SessionContextRecord.kind == APPLICATION_DEVELOPMENT_KIND,
                SessionContextRecord.is_deleted.is_(False),
                SessionContextRecord.id == latest_context_id,
                SessionRecord.workspace_id == workspace_id,
                SessionRecord.is_deleted.is_(False),
            )
        )
        return list(await self.db.scalars(stmt))

    def _accessible_query(
        self,
        user_id: UUID,
        workspace_id: UUID,
        department_scope_ids: builtins.list[UUID],
        group_ids: builtins.list[UUID],
    ) -> Select[tuple[SessionRecord, str | None, str | None]]:
        """复用会话读权限和最近轮次查询，由调用方附加会话归属条件。"""
        # 满足任一条件即可读：本人创建、工作区/公开可见、直接共享给本人、
        # 共享给本人直属部门或其有效祖先部门、共享给本人所在的任一群组。
        access_conditions = [
            SessionRecord.user_id == user_id,
            SessionRecord.visibility.in_(("workspace", "public")),
            SessionRecord.shared_with.contains([str(user_id)]),
        ]
        for department_id in department_scope_ids:
            access_conditions.append(
                SessionRecord.shared_with_departments.contains([str(department_id)])
            )
        for group_id in group_ids:
            access_conditions.append(SessionRecord.shared_with_groups.contains([str(group_id)]))

        # 软删除过滤由全局读过滤（database/engine.py）带进 LATERAL 子查询。
        latest = (
            select(SessionTurnRecord.status, SessionTurnRecord.end_reason)
            .where(SessionTurnRecord.session_id == SessionRecord.id)
            .order_by(desc(SessionTurnRecord.sequence))
            .limit(1)
            .lateral("latest_turn")
        )
        return (
            select(SessionRecord, latest.c.status, latest.c.end_reason)
            .outerjoin_from(SessionRecord, latest, true())
            .where(
                SessionRecord.workspace_id == workspace_id,
                SessionRecord.user_id.is_not(None),
                or_(*access_conditions),
            )
            .order_by(desc(SessionRecord.last_active_at), desc(SessionRecord.id))
        )

    async def latest_turn_state(self, session_id: UUID) -> tuple[str, str | None] | None:
        """会话最近一轮的状态与终态原因（按轮次序号倒序），没有轮次时为 None；派生会话运行态用（§6.1）。"""
        stmt = (
            select(SessionTurnRecord.status, SessionTurnRecord.end_reason)
            .where(SessionTurnRecord.session_id == session_id)
            .order_by(desc(SessionTurnRecord.sequence))
            .limit(1)
        )
        row = (await self.db.execute(stmt)).first()
        return None if row is None else (row.status, row.end_reason)

    async def get(self, session_id: UUID) -> SessionRecord | None:
        return await self.db.get(SessionRecord, session_id)

    async def update_sharing(
        self,
        session: SessionRecord,
        *,
        visibility: str,
        user_ids: builtins.list[UUID],
        department_ids: builtins.list[UUID],
        group_ids: builtins.list[UUID],
    ) -> SessionRecord:
        """覆盖会话共享范围，由请求或运行会话提交。"""
        session.visibility = visibility
        session.shared_with = [str(item) for item in user_ids]
        session.shared_with_departments = [str(item) for item in department_ids]
        session.shared_with_groups = [str(item) for item in group_ids]
        await self.db.flush()
        await self.db.refresh(session)
        return session

    async def delete(self, session: SessionRecord) -> None:
        """软删除单个会话:标记会话本身并级联标记其所有子表记录。"""
        await self._soft_delete_ids([session.id])

    async def delete_by_ids(self, ids: builtins.list[UUID]) -> int:
        """按 id 批量软删除会话,返回实际标记的会话行数。级联同上。"""
        if not ids:
            return 0
        return await self._soft_delete_ids(ids)

    async def _soft_delete_ids(self, ids: builtins.list[UUID]) -> int:
        """把给定会话及其全部子表记录标记为已删除(is_deleted / deleted_at)。

        子表以 session_id 关联,逐表 bulk UPDATE;已删除的行跳过,避免覆盖首次删除时间。
        返回实际新标记的会话行数(已处于删除态的不计入)。
        """
        now = datetime.now(UTC)
        turn_ids = select(SessionTurnRecord.id).where(SessionTurnRecord.session_id.in_(ids))
        await self.db.execute(
            update(TurnMemoryContextRecord)
            .where(
                TurnMemoryContextRecord.turn_id.in_(turn_ids),
                TurnMemoryContextRecord.is_deleted.is_(False),
            )
            .values(is_deleted=True, deleted_at=now)
        )
        for model in _SESSION_CHILD_MODELS:
            await self.db.execute(
                update(model)
                .where(model.session_id.in_(ids), model.is_deleted.is_(False))
                .values(is_deleted=True, deleted_at=now)
            )
        result = await self.db.execute(
            update(SessionRecord)
            .where(SessionRecord.id.in_(ids), SessionRecord.is_deleted.is_(False))
            .values(is_deleted=True, deleted_at=now)
        )
        await self.db.execute(
            update(SessionContextRecord)
            .where(
                SessionContextRecord.session_id.in_(ids),
                SessionContextRecord.is_deleted.is_(False),
            )
            .values(is_deleted=True, deleted_at=now)
        )
        await self.db.flush()
        return type_cast(CursorResult[Any], result).rowcount or 0

    async def get_for_update(self, session_id: UUID) -> SessionRecord | None:
        # PATCH 改模型选项时锁会话行，防并发修改互相覆盖。持锁方只改普通列，用 FOR NO KEY UPDATE：
        # FOR UPDATE 与外键检查加的 KEY SHARE 冲突，会挡住往子表写数据的事务。
        stmt = (
            select(SessionRecord)
            .where(SessionRecord.id == session_id)
            .with_for_update(key_share=True)
            .execution_options(populate_existing=True)
        )
        return (await self.db.scalars(stmt)).first()

    async def get_context_for_update(
        self,
        session_id: UUID,
        kind: str,
        target_kind: str,
        target_id: UUID,
    ) -> SessionContextRecord | None:
        """读取同目标的最近上下文并加锁，供 Service 在会话行锁内复用。"""
        stmt = (
            select(SessionContextRecord)
            .where(
                SessionContextRecord.session_id == session_id,
                SessionContextRecord.kind == kind,
                SessionContextRecord.target_kind == target_kind,
                SessionContextRecord.target_id == target_id,
                SessionContextRecord.is_deleted.is_(False),
                SessionContextRecord.status != "closed",
            )
            .order_by(SessionContextRecord.created_at.desc(), SessionContextRecord.id.desc())
            .limit(1)
            .with_for_update(key_share=True)
            .execution_options(populate_existing=True)
        )
        return (await self.db.scalars(stmt)).first()

    async def get_context_by_id(
        self, session_id: UUID, context_id: UUID, *, lock: bool
    ) -> SessionContextRecord | None:
        """按会话和 ID 读取未关闭的上下文，恢复画布时另加行锁。"""
        stmt = select(SessionContextRecord).where(
            SessionContextRecord.session_id == session_id,
            SessionContextRecord.id == context_id,
            SessionContextRecord.is_deleted.is_(False),
            SessionContextRecord.status != "closed",
        )
        if lock:
            stmt = stmt.with_for_update(key_share=True).execution_options(populate_existing=True)
        return (await self.db.scalars(stmt)).first()

    async def list_active_contexts_for_update(
        self, session_id: UUID
    ) -> builtins.list[SessionContextRecord]:
        """锁定会话内当前 active 上下文，切换时统一挂起。"""
        stmt = (
            select(SessionContextRecord)
            .where(
                SessionContextRecord.session_id == session_id,
                SessionContextRecord.status == "active",
                SessionContextRecord.is_deleted.is_(False),
            )
            # 只改状态与工作态。NO KEY UPDATE 不阻塞轮次写入 context_id 时的外键检查。
            .with_for_update(key_share=True)
            .execution_options(populate_existing=True)
        )
        return list(await self.db.scalars(stmt))

    async def touch(self, session: SessionRecord) -> SessionRecord:
        """最后活跃时间记为当前：会话列表按它排序，回合建立、挂起、决定、终态与归档时刷新。"""
        session.last_active_at = datetime.now(UTC)
        await self.db.flush()
        await self.db.refresh(session)
        return session

    async def add_message(
        self,
        session_id: UUID,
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
        await self.db.flush()
        await self.db.refresh(message)
        return message

    async def list_messages(self, session_id: UUID) -> builtins.list[SessionMessage]:
        stmt = (
            select(SessionMessage)
            .where(SessionMessage.session_id == session_id)
            .order_by(SessionMessage.sequence)
        )
        return list(await self.db.scalars(stmt))

    async def latest_message_id(self, session_id: UUID) -> UUID | None:
        """返回会话最新落库消息的 ID。"""
        stmt = (
            select(SessionMessage.id)
            .where(SessionMessage.session_id == session_id)
            .order_by(SessionMessage.sequence.desc())
            .limit(1)
        )
        return await self.db.scalar(stmt)

    def _message_sequence(self, session_id: UUID, message_id: UUID) -> ScalarSelect[int]:
        """把消息引用解析为同一会话内的顺序边界，软删除的消息仍可作边界。"""
        messages = SessionMessage.__table__
        return (
            select(messages.c.sequence)
            .where(messages.c.session_id == session_id, messages.c.id == message_id)
            .correlate(None)
            .scalar_subquery()
        )

    async def list_messages_range(
        self,
        session_id: UUID,
        *,
        after_message_id: UUID | None = None,
        before_message_id: UUID | None = None,
        turn_id: UUID | None = None,
    ) -> builtins.list[SessionMessage]:
        """按消息水位或轮次查询消息，边界均为开区间。"""
        stmt = select(SessionMessage).where(SessionMessage.session_id == session_id)
        if after_message_id is not None:
            after = self._message_sequence(session_id, after_message_id)
            stmt = stmt.where(SessionMessage.sequence > after)
        if before_message_id is not None:
            before = self._message_sequence(session_id, before_message_id)
            stmt = stmt.where(SessionMessage.sequence < before)
        if turn_id is not None:
            stmt = stmt.where(SessionMessage.turn_id == turn_id)
        stmt = stmt.order_by(SessionMessage.sequence)
        return list(await self.db.scalars(stmt))

    async def list_messages_for_extraction(
        self,
        session_id: UUID,
        *,
        context_id: UUID | None,
        through_message_id: UUID,
        required_message_ids: tuple[UUID, UUID],
        limit: int,
    ) -> builtins.list[SessionMessage]:
        """仅从相同绑定的轮次取提取窗口，起止消息也必须满足该范围。"""
        # 起止消息可能是同一条，按去重后的数量占用名额。
        required_count = len(set(required_message_ids))
        if limit < required_count:
            raise ValueError("提取消息上限不能小于必选消息数量")

        # 必选消息之外的名额留给水位之前最近的消息。
        remaining = limit - required_count
        through_sequence = self._message_sequence(session_id, through_message_id)
        # 历史消息可能没有轮次，无法证明其归属时不用于提取。
        window = (
            select(SessionMessage)
            .join(SessionTurnRecord, SessionTurnRecord.id == SessionMessage.turn_id)
            .where(
                SessionMessage.session_id == session_id,
                SessionMessage.sequence <= through_sequence,
                SessionTurnRecord.session_id == session_id,
                SessionTurnRecord.context_id == context_id,
            )
        )
        recent_stmt = (
            window.where(SessionMessage.id.not_in(required_message_ids))
            .order_by(SessionMessage.sequence.desc())
            .limit(remaining)
        )
        required_stmt = window.where(SessionMessage.id.in_(required_message_ids))
        recent: list[SessionMessage] = []
        if remaining > 0:
            recent = list(await self.db.scalars(recent_stmt))
        required = list(await self.db.scalars(required_stmt))

        return sorted(recent + required, key=lambda message: message.sequence)

    async def extraction_user_inputs(
        self,
        session_id: UUID,
        user_id: UUID,
        message_ids: tuple[UUID, ...],
    ) -> dict[UUID, tuple[str, ...]]:
        """仅投影与提取窗口内消息、轮次及会话归属一致的已消费发言。"""
        if not message_ids:
            return {}
        # 一条 user 消息可能合并多条发言和通知，按输入序号保留原文及每条发言的边界。
        stmt = (
            select(SessionMessage.id, SessionInputRecord.content)
            .select_from(SessionInputRecord)
            .join(SessionMessage, SessionMessage.id == SessionInputRecord.consumed_message_id)
            .join(SessionTurnRecord, SessionTurnRecord.id == SessionMessage.turn_id)
            .join(SessionRecord, SessionRecord.id == SessionTurnRecord.session_id)
            .where(
                SessionInputRecord.consumed_message_id.in_(message_ids),
                SessionInputRecord.consumed_turn_id == SessionTurnRecord.id,
                SessionInputRecord.consumed_at.is_not(None),
                SessionInputRecord.session_id == session_id,
                SessionInputRecord.user_id == user_id,
                SessionMessage.session_id == session_id,
                SessionMessage.role == "user",
                SessionTurnRecord.user_id == user_id,
                SessionTurnRecord.workspace_id == SessionRecord.workspace_id,
                SessionRecord.id == session_id,
                SessionRecord.user_id == user_id,
            )
            .order_by(SessionInputRecord.sequence)
        )
        grouped: dict[UUID, list[str]] = {}
        for message_id, content in await self.db.execute(stmt):
            grouped.setdefault(message_id, []).append(content)
        return {message_id: tuple(texts) for message_id, texts in grouped.items()}

    async def bind_message_to_turn(
        self,
        message: SessionMessage,
        turn_id: UUID,
    ) -> SessionMessage:
        """在 Turn 创建后补齐首条消息的轮次外键。"""
        message.turn_id = turn_id
        await self.db.flush()
        await self.db.refresh(message)
        return message

    async def insert_queued_turn(
        self,
        session: SessionRecord,
        started_message_id: UUID,
        origin: str,
        *,
        predecessor_id: UUID | None = None,
        execution_target: dict[str, Any] | None = None,
    ) -> SessionTurnRecord:
        """建待认领的轮次（queued，阶段 queued）；同会话已有活跃轮次时撞写者槽索引，flush 时抛 IntegrityError。"""
        # 回合归属执行时的 active 上下文；切换上下文后历史回合仍指向旧上下文。
        from session.contexts import active_context

        context = await active_context(self.db, session.id)
        turn = SessionTurnRecord(
            predecessor_id=predecessor_id,
            execution_target=execution_target,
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
        await self.db.flush()
        await self.db.refresh(turn)
        return turn

    async def get_message(self, message_id: UUID) -> SessionMessage | None:
        return await self.db.get(SessionMessage, message_id)

    async def get_turn(self, turn_id: UUID) -> SessionTurnRecord | None:
        """按 ID 查询交互轮次。"""
        return await self.db.get(SessionTurnRecord, turn_id)

    async def get_successor_turn_id(self, turn_id: UUID) -> UUID | None:
        """返回已为该轮次创建的后继 ID，包含软删除的轮次。"""
        stmt = (
            select(SessionTurnRecord.id)
            .where(SessionTurnRecord.predecessor_id == turn_id)
            .execution_options(include_deleted=True)
        )
        return await self.db.scalar(stmt)

    async def update_turn_status(
        self,
        turn: SessionTurnRecord,
        status: str,
        completed_message_id: UUID | None = None,
    ) -> SessionTurnRecord:
        """更新轮次状态，并维护完成字段的不变量。"""
        turn.status = status
        if status == "completed":
            turn.completed_message_id = completed_message_id
            turn.completed_at = datetime.now(UTC)
        else:
            turn.completed_message_id = None
            turn.completed_at = None
        await self.db.flush()
        await self.db.refresh(turn)
        return turn

    async def add_snapshot(
        self,
        session_id: UUID,
        messages: builtins.list[Any],
        summary: str,
        through_message_id: UUID,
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
        await self.db.flush()
        await self.db.refresh(snapshot)
        return snapshot

    async def latest_snapshot(self, session_id: UUID) -> SessionSnapshot | None:
        stmt = (
            select(SessionSnapshot)
            .where(
                SessionSnapshot.session_id == session_id,
                SessionSnapshot.through_message_id.is_not(None),
            )
            .order_by(desc(SessionSnapshot.sequence))
            .limit(1)
        )
        return (await self.db.scalars(stmt)).first()

    async def get_turn_for_update(
        self, turn_id: UUID, *, key_share: bool = False
    ) -> SessionTurnRecord | None:
        """锁住轮次行读出；key_share 取 FOR NO KEY UPDATE（只改普通列），否则 FOR UPDATE。"""
        stmt = (
            select(SessionTurnRecord)
            .where(SessionTurnRecord.id == turn_id)
            .with_for_update(key_share=key_share)
            .execution_options(populate_existing=True)
        )
        return (await self.db.scalars(stmt)).first()

    async def get_latest_turn(
        self, session_id: UUID, *, for_update: bool = False,
    ) -> SessionTurnRecord | None:
        """按轮次序号读取会话的最新一轮，手动压缩时先锁轮次再锁会话。"""
        stmt = (
            select(SessionTurnRecord)
            .where(SessionTurnRecord.session_id == session_id)
            .order_by(desc(SessionTurnRecord.sequence))
            .limit(1)
            .execution_options(populate_existing=True)
        )
        if for_update:
            stmt = stmt.with_for_update(key_share=True)
        return (await self.db.scalars(stmt)).first()

    async def list_session_turns(self, session_id: UUID) -> builtins.list[SessionTurnRecord]:
        """按轮次序号读取会话的全部轮次。"""
        stmt = (
            select(SessionTurnRecord)
            .where(SessionTurnRecord.session_id == session_id)
            .order_by(SessionTurnRecord.sequence)
        )
        return list(await self.db.scalars(stmt))

    async def previous_user_task(
        self, session_id: UUID, turn_id: UUID,
    ) -> SessionTurnRecord | None:
        """只跳过自动轮次和进度问答，普通 Agent 任务也界定了上次任务的边界。"""
        current = aliased(SessionTurnRecord)
        stmt = (
            select(SessionTurnRecord)
            .join(current, current.session_id == SessionTurnRecord.session_id)
            .where(
                current.id == turn_id,
                current.session_id == session_id,
                SessionTurnRecord.sequence < current.sequence,
                SessionTurnRecord.context_id.is_not_distinct_from(current.context_id),
                SessionTurnRecord.origin == "user",
                SessionTurnRecord.collaboration["phase"].as_string().is_distinct_from("lead_only"),
            )
            .order_by(SessionTurnRecord.sequence.desc())
            .limit(1)
        )
        return await self.db.scalar(stmt)

    # ---- lead 回合的执行状态 ----

    async def set_turn_phase(
        self, turn_id: UUID, phase: str | None, *, context_usage: dict[str, Any] | None = None,
    ) -> None:
        """推进执行阶段，主模型的窗口用量随助手消息一并更新。"""
        values: dict[str, Any] = {}
        if phase is not None:
            values["phase"] = phase
        if context_usage is not None:
            values["context_usage"] = context_usage
        if not values:
            return
        stmt = (
            update(SessionTurnRecord)
            .where(SessionTurnRecord.id == turn_id)
            .values(**values)
            .execution_options(synchronize_session=False)
        )
        await self.db.execute(stmt)

    async def end_turn(self, turn: SessionTurnRecord, status: str, end_reason: str) -> None:
        """运行走到终态时记录状态与原因。"""
        await self.update_turn_status(turn, status)
        turn.end_reason = end_reason
        await self.db.flush()

    async def list_turn_messages(self, turn_id: UUID) -> builtins.list[SessionMessage]:
        """本回合按写入顺序的消息。"""
        stmt = (
            select(SessionMessage)
            .where(SessionMessage.turn_id == turn_id)
            .order_by(SessionMessage.sequence)
        )
        return list(await self.db.scalars(stmt))

    async def turn_stream_watermark(self, turn_id: UUID) -> int:
        """本回合已持久化消息对应的最大事件序号。"""
        value = await self.db.scalar(
            select(func.max(SessionMessage.stream_offset)).where(
                SessionMessage.turn_id == turn_id
            )
        )
        return value or 0

    async def turn_states(self, turn_ids: set[UUID]) -> dict[UUID, tuple[str, bool]]:
        """轮次状态与是否仍活跃，用于重建上下文时标注未完成的运行。"""
        if not turn_ids:
            return {}
        stmt = select(SessionTurnRecord.id, SessionTurnRecord.status).where(
            SessionTurnRecord.id.in_(turn_ids)
        )
        return {
            row[0]: (row[1], row[1] in TURN_ACTIVE_STATUSES)
            for row in await self.db.execute(stmt)
        }

    # ---- 运行输入队列 ----

    async def lock_active_turn(self, session_id: UUID) -> UUID | None:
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
        return (await self.db.execute(stmt)).scalar_one_or_none()

    async def active_turn_id(self, session_id: UUID) -> UUID | None:
        """会话的活跃轮次（不加锁，跟随方只读），没有时返回 None。"""
        stmt = select(SessionTurnRecord.id).where(
            SessionTurnRecord.session_id == session_id,
            SessionTurnRecord.status.in_(TURN_ACTIVE_STATUSES),
        )
        return (await self.db.execute(stmt)).scalar_one_or_none()

    async def add_input(
        self,
        session_id: UUID,
        user_id: UUID,
        content: str,
        artifact_ids: builtins.list[UUID],
        additional_context: str | None = None,
        client_input_id: str | None = None,
        application_context: dict[str, Any] | None = None,
        execution_target: dict[str, Any] | None = None,
    ) -> SessionInputRecord:
        record = SessionInputRecord(
            session_id=session_id,
            user_id=user_id,
            content=content,
            artifact_ids=[str(item) for item in artifact_ids],
            additional_context=additional_context,
            client_input_id=client_input_id,
            application_context=application_context,
            execution_target=execution_target,
        )
        self.db.add(record)
        await self.db.flush()
        await self.db.refresh(record)
        return record

    async def claimed_turn_inputs(
        self, session_id: UUID, turn_id: UUID, user_id: UUID
    ) -> builtins.list[SessionInputRecord]:
        """同一轮次可分多批认领输入，按发言顺序保留每批的页面快照。"""
        stmt = (
            select(SessionInputRecord)
            .where(
                SessionInputRecord.session_id == session_id,
                SessionInputRecord.consumed_turn_id == turn_id,
                SessionInputRecord.user_id == user_id,
            )
            .order_by(SessionInputRecord.sequence)
        )
        return list(await self.db.scalars(stmt))

    async def get_input(self, input_id: UUID) -> SessionInputRecord | None:
        stmt = (
            select(SessionInputRecord)
            .where(SessionInputRecord.id == input_id)
            .execution_options(populate_existing=True)
        )
        return (await self.db.scalars(stmt)).first()

    async def get_client_input(self, user_id: UUID, client_input_id: str) -> SessionInputRecord | None:
        """发起用户带这个客户端发言ID的输入，含已软删除的（唯一索引同样覆盖它们）。"""
        stmt = (
            select(SessionInputRecord)
            .where(
                SessionInputRecord.user_id == user_id,
                SessionInputRecord.client_input_id == client_input_id,
            )
            .execution_options(include_deleted=True, populate_existing=True)
        )
        return (await self.db.scalars(stmt)).first()

    async def input_contexts(
        self, message_ids: builtins.list[UUID]
    ) -> dict[UUID, builtins.list[str]]:
        """这些消息认领的输入里 UserPromptSubmit 给出的附加上下文：消息 ID → 按到达先后的附加上下文。"""
        if not message_ids:
            return {}
        stmt = (
            select(SessionInputRecord.consumed_message_id, SessionInputRecord.additional_context)
            .where(
                SessionInputRecord.consumed_message_id.in_(message_ids),
                SessionInputRecord.additional_context.is_not(None),
            )
            .order_by(SessionInputRecord.sequence)
        )
        contexts: dict[UUID, list[str]] = {}
        for message_id, context in await self.db.execute(stmt):
            contexts.setdefault(message_id, []).append(context)
        return contexts

    async def list_pending_inputs(self, session_id: UUID) -> builtins.list[SessionInputRecord]:
        """未消费的输入（不加锁，只读），按到达顺序。"""
        stmt = (
            select(SessionInputRecord)
            .where(
                SessionInputRecord.session_id == session_id,
                SessionInputRecord.consumed_at.is_(None),
            )
            .order_by(SessionInputRecord.sequence)
        )
        return list(await self.db.scalars(stmt))

    async def inputs_by_message(
        self, message_ids: builtins.list[UUID]
    ) -> dict[UUID, builtins.list[tuple[UUID, str | None]]]:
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
            .order_by(SessionInputRecord.sequence)
        )
        found: dict[UUID, list[tuple[UUID, str | None]]] = {}
        for message_id, input_id, client_input_id in await self.db.execute(stmt):
            found.setdefault(message_id, []).append((input_id, client_input_id))
        return found

    async def has_pending_input(self, session_id: UUID) -> bool:
        stmt = select(
            select(SessionInputRecord.id)
            .where(
                SessionInputRecord.session_id == session_id,
                SessionInputRecord.consumed_at.is_(None),
            )
            .exists()
        )
        return bool(await self.db.scalar(stmt))

    async def lock_pending_inputs(
        self, session_id: UUID, limit: int
    ) -> builtins.list[SessionInputRecord]:
        """按到达顺序取未消费的输入，FOR UPDATE SKIP LOCKED。"""
        stmt = (
            select(SessionInputRecord)
            .where(
                SessionInputRecord.session_id == session_id,
                SessionInputRecord.consumed_at.is_(None),
            )
            .order_by(SessionInputRecord.sequence)
            .limit(limit)
            .with_for_update(skip_locked=True)
            .execution_options(populate_existing=True)
        )
        return list(await self.db.scalars(stmt))

    async def mark_inputs_consumed(
        self,
        inputs: builtins.list[SessionInputRecord],
        turn_id: UUID,
        message_id: UUID,
    ) -> None:
        now = datetime.now(UTC)
        for record in inputs:
            record.consumed_at = now
            record.consumed_turn_id = turn_id
            record.consumed_message_id = message_id
        await self.db.flush()

    async def set_first_application_title(
        self, session_id: UUID, message_id: UUID, title: str
    ) -> None:
        """首批用户发言入史后更新应用会话的默认标题，保留用户并发修改的标题。"""
        app_context = (
            select(SessionContextRecord.id)
            .where(
                SessionContextRecord.session_id == session_id,
                SessionContextRecord.target_kind == APPLICATION_TARGET_KIND,
                SessionContextRecord.kind.in_(
                    (APPLICATION_DEVELOPMENT_KIND, APPLICATION_RUNTIME_KIND)
                ),
                SessionContextRecord.is_deleted.is_(False),
            )
            .exists()
        )
        previous_input = (
            select(SessionInputRecord.id)
            .where(
                SessionInputRecord.session_id == session_id,
                SessionInputRecord.consumed_at.is_not(None),
                SessionInputRecord.consumed_message_id.is_distinct_from(message_id),
                SessionInputRecord.is_deleted.is_(False),
            )
            .exists()
        )
        stmt = (
            update(SessionRecord)
            .where(
                SessionRecord.id == session_id,
                SessionRecord.title == DEFAULT_SESSION_TITLE,
                SessionRecord.is_deleted.is_(False),
                app_context,
                ~previous_input,
            )
            .values(title=title)
            .execution_options(synchronize_session="fetch")
        )
        await self.db.execute(stmt)

    async def team_turns_since_user(self, session_id: UUID) -> int:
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
        return int(await self.db.scalar(stmt) or 0)
