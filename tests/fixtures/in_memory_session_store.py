"""会话存储端口的内存实现：不连数据库，供测试替换数据库实现 DatabaseSessionStore。

实现运行时请求路径用到的 SessionStore 方法：追加消息，会话与轮次的读写，发消息准入的最小入队语义（没有活跃回合时
建 queued 回合、有则记为排队的发言），以及认领、隔离租约的最小语义；加载本轮上下文与写压缩快照留给内存工作单元（tests/fixtures/in_memory_uow.py）
解释 lead 回合的事务脚本时使用。租约的 offset、心跳与回收（TurnLeaseStore）
属执行包装层，不在这里实现。语义对齐数据库实现：上下文是「最新快照 + 水位之后的消息」，
记忆正文与输入带的 UserPromptSubmit 附加上下文只拼进返回值，返回的消息内容都是副本，改写它们不影响已存的消息。
传回的会话与轮次按 ID 换成本存储自己的记录再改写，所以入参只需满足端口视图。
"""

from copy import deepcopy
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID, uuid4

from core.errors import AgentException, LeaseLostError
from core.wake import WakeHint
from harness.app.session_port import StoredSession, StoredTurn, TurnTermination


@dataclass
class MemorySession:
    """内存会话，字段覆盖 StoredSession 视图。"""

    id: int
    workspace_id: int | None
    user_id: int | None
    title: str = "新会话"
    status: str = "idle"
    mode_slug: str = "standard"
    thinking_effort: str = "fast"
    model_provider_id: str | None = None
    model_name: str | None = None
    system_prompt: str | None = None
    agent_id: int | None = None
    workflow_id: int | None = None
    team_definition_id: int | None = None
    extra: dict[str, Any] = field(default_factory=dict)


@dataclass
class MemoryTurn:
    """内存轮次，字段覆盖 StoredTurn 视图；lease_owner 只供执行内隔离使用。"""

    id: UUID
    session_id: int
    user_id: int
    workspace_id: int
    started_message_id: int
    status: str = "queued"
    # user 为用户发言，team 为队友消息自动触发。
    origin: str = "user"
    completed_message_id: int | None = None
    lease_owner: str | None = None


@dataclass
class MemoryMessage:
    """内存消息；provider、model 与数据库实现一样只记成本归因。"""

    id: int
    session_id: int
    role: str
    content: Any
    turn_id: UUID | None = None
    provider: str | None = None
    model: str | None = None


@dataclass(frozen=True)
class MemoryAdmission:
    """内存准入结果，字段覆盖 AdmittedMessage 视图。"""

    session: MemorySession
    turn_id: UUID
    start_offset: int
    input_id: int | None
    wake: tuple[WakeHint, ...]


@dataclass(frozen=True)
class MemorySnapshot:
    """内存压缩快照：加载上下文时以 messages 替换 through_message_id 及之前的消息。"""

    session_id: int
    messages: list[dict[str, Any]]
    summary: str
    through_message_id: int


class InMemorySessionStore:
    """SessionStore 的内存实现；sessions、turns、messages、snapshots 公开，供测试布置与断言。"""

    def __init__(self) -> None:
        self.sessions: dict[int, MemorySession] = {}
        self.turns: dict[UUID, MemoryTurn] = {}
        self.messages: list[MemoryMessage] = []
        self.snapshots: list[MemorySnapshot] = []
        # 排队中的发言（注入活跃回合、尚未认领）：(输入 ID, 会话 ID, 正文)。
        self.pending_inputs: list[tuple[int, int, str]] = []
        # 输入带的 UserPromptSubmit 附加上下文：排队中的按输入 ID，已入史的按所在消息 ID（按到达先后）。
        self.pending_contexts: dict[int, str] = {}
        self.message_contexts: dict[int, list[str]] = {}

    # ---- 布置 ----

    def create_session(self, session_id: int, *, workspace_id: int, user_id: int) -> MemorySession:
        session = MemorySession(id=session_id, workspace_id=workspace_id, user_id=user_id)
        self.sessions[session_id] = session
        return session

    def session_messages(self, session_id: int) -> list[tuple[str, Any]]:
        """按写入顺序返回会话的 (role, content)，供断言消息序列。"""
        return [(m.role, m.content) for m in self.messages if m.session_id == session_id]

    # ---- MessageWriter；上下文与快照供内存工作单元（tests/fixtures/in_memory_uow.py）使用 ----

    async def add_message(
        self,
        session_id: int,
        role: str,
        content: Any,
        turn_id: UUID | None = None,
        provider: str | None = None,
        model: str | None = None,
        stream_offset: int | None = None,
    ) -> MemoryMessage:
        message = MemoryMessage(
            id=len(self.messages) + 1,
            session_id=session_id,
            role=role,
            content=deepcopy(content),
            turn_id=turn_id,
            provider=provider,
            model=model,
        )
        self.messages.append(message)
        return message

    async def save_compact_snapshot(
        self,
        session_id: int,
        messages: list[dict[str, Any]],
        summary: str,
        through_message_id: int,
    ) -> MemorySnapshot:
        snapshot = MemorySnapshot(session_id, deepcopy(messages), summary, through_message_id)
        self.snapshots.append(snapshot)
        return snapshot

    async def load_context_for_turn(
        self,
        turn: StoredTurn,
        rendered_memories: str | None = None,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int | None]:
        snapshot = self._latest_snapshot(turn.session_id)
        history: list[dict[str, Any]] = []
        snapshot_through_id: int | None = None
        if snapshot is not None:
            history = deepcopy(snapshot.messages)
            snapshot_through_id = snapshot.through_message_id
        history_messages = [
            message
            for message in self.messages
            if message.session_id == turn.session_id
            and (snapshot_through_id is None or message.id > snapshot_through_id)
            and message.id < turn.started_message_id
        ]
        history.extend(_rows(history_messages))
        current: list[dict[str, Any]] = []
        for message in self.messages:
            if message.session_id != turn.session_id or message.turn_id != turn.id:
                continue
            content = deepcopy(message.content)
            if message.id == turn.started_message_id and isinstance(content, str):
                if rendered_memories:
                    content = f"{rendered_memories}\n\n{content}"
            extras = self.message_contexts.get(message.id)
            if extras and isinstance(content, str):
                content = f"{content}\n\n" + "\n\n".join(extras)
            current.append({"role": message.role, "content": content})
        if history_messages:
            through_message_id = history_messages[-1].id
        else:
            through_message_id = snapshot_through_id
        return history, current, through_message_id

    # ---- TurnStateStore ----

    async def get(self, session_id: int) -> MemorySession | None:
        return self.sessions.get(session_id)

    async def get_required(self, session_id: int) -> MemorySession:
        session = self.sessions.get(session_id)
        if session is None:
            raise AgentException.message("会话不存在")
        return session

    async def lock_required(self, session_id: int) -> MemorySession:
        # 单任务内存实现没有并发，加锁即读取。
        return await self.get_required(session_id)

    async def runtime_model_options(self, session_id: int) -> MemorySession:
        return await self.get_required(session_id)

    async def ensure_interaction_resumable(self, session_id: int) -> MemorySession:
        session = await self.lock_required(session_id)
        if session.status != "awaiting_interaction":
            raise AgentException.message("会话当前没有待处理的人工交互")
        return session

    async def admit_message(
        self,
        session_id: int | None,
        content: str,
        user_id: int,
        workspace_id: int,
        agent_id: int | None = None,
        workflow_id: int | None = None,
        model_options: dict[str, Any] | None = None,
        team_definition_id: int | None = None,
        additional_context: str | None = None,
    ) -> MemoryAdmission:
        """只支持已有会话的最小准入：没有活跃回合时以发言为起始消息建 queued 回合，有则记为排队的发言；
        不建会话、不校验 Agent 与模型选项。同数据库实现，请求带的 Team 与会话不同时 409。"""
        if session_id is None:
            raise AgentException.message("内存会话存储不支持按首条消息建会话")
        session = await self.get_required(session_id)
        if session.user_id != user_id or session.workspace_id != workspace_id:
            raise AgentException.message("会话不属于当前用户或工作区")
        if team_definition_id is not None and team_definition_id != session.team_definition_id:
            raise AgentException.message("已有会话不能切换Team", status_code=409)
        active = next(
            (
                turn
                for turn in self._session_turns(session_id)
                if turn.status in {"queued", "running", "awaiting_interaction"}
            ),
            None,
        )
        if active is not None:
            input_id = len(self.pending_inputs) + 1
            self.pending_inputs.append((input_id, session_id, content))
            if additional_context is not None:
                self.pending_contexts[input_id] = additional_context
            return MemoryAdmission(session, active.id, 0, input_id, ())
        turn_id = uuid4()
        message = await self.add_message(session.id, "user", content, turn_id=turn_id)
        if additional_context is not None:
            self.message_contexts[message.id] = [additional_context]
        self.turns[turn_id] = MemoryTurn(
            id=turn_id,
            session_id=session.id,
            user_id=user_id,
            workspace_id=workspace_id,
            started_message_id=message.id,
        )
        session.status = "running"
        return MemoryAdmission(session, turn_id, 0, None, (WakeHint("turn", turn_id),))

    async def message_mode(
        self,
        session_id: int | None,
        user_id: int,
        workspace_id: int,
        agent_id: int | None = None,
        team_definition_id: int | None = None,
        model_options: dict[str, Any] | None = None,
    ) -> str:
        """只读模式：请求带的模式优先，否则取已有会话的模式，新会话为标准模式。"""
        mode = (model_options or {}).get("mode_slug")
        if mode is None and session_id is not None:
            mode = (await self.get_required(session_id)).mode_slug
        return mode or "standard"

    async def started_text(self, turn_id: UUID) -> str:
        turn = await self.get_turn_required(turn_id)
        return next(m.content for m in self.messages if m.id == turn.started_message_id)

    async def latest_turn_id(self, session_id: int) -> UUID | None:
        turns = self._session_turns(session_id)
        if not turns:
            return None
        return turns[-1].id

    async def get_turn(self, turn_id: UUID) -> MemoryTurn | None:
        return self.turns.get(turn_id)

    async def get_turn_required(self, turn_id: UUID) -> MemoryTurn:
        turn = self.turns.get(turn_id)
        if turn is None:
            raise AgentException.message("交互轮次不存在")
        return turn

    async def claim_turn_lease(self, turn_id: UUID, owner: str, lease_seconds: float) -> int:
        """最小租约：没有过期与 offset，只记持有者；已有持有者时按 409 拒绝。"""
        turn = await self.get_turn_required(turn_id)
        if turn.lease_owner is not None:
            raise AgentException.message(
                "该轮次已有执行中的任务", {"turn_id": str(turn_id)}, status_code=409
            )
        turn.lease_owner = owner
        if turn.status == "queued":
            turn.status = "running"
        return 0

    async def lock_owned_turn(
        self,
        session_id: int,
        turn_id: UUID,
        owner: str,
    ) -> tuple[MemorySession, MemoryTurn]:
        session = await self.lock_required(session_id)
        turn = self.turns.get(turn_id)
        if turn is None or turn.lease_owner != owner:
            raise LeaseLostError("执行租约已失效", {"turn_id": str(turn_id)})
        return session, turn

    async def complete_workflow_turn(
        self,
        session_id: int,
        turn_id: UUID,
        owner: str,
        completed_message_id: int,
    ) -> tuple[WakeHint, ...]:
        session, turn = await self.lock_owned_turn(session_id, turn_id, owner)
        turn.status, turn.completed_message_id = "completed", completed_message_id
        session.status = "idle"
        return ()

    async def fail_workflow_turn(
        self, session_id: int, turn_id: UUID, owner: str
    ) -> tuple[WakeHint, ...]:
        session, turn = await self.lock_owned_turn(session_id, turn_id, owner)
        if turn.status == "running":
            turn.status, session.status = "failed", "failed"
        return ()

    async def cancel_interaction_turn(self, turn_id: UUID) -> tuple[WakeHint, ...]:
        turn = await self.get_turn_required(turn_id)
        turn.status = "interrupted"
        self.sessions[turn.session_id].status = "idle"
        return ()

    async def release_turn_for_detached_end(
        self,
        session: StoredSession,
        turn: StoredTurn,
    ) -> TurnTermination:
        self.turns[turn.id].lease_owner = None
        return TurnTermination(turn.id, session.id, turn.status, session.status, 0)

    def _session_turns(self, session_id: int) -> list[MemoryTurn]:
        """会话的全部轮次，按起始消息 ID 升序，与数据库实现的排序键一致。"""
        turns = [turn for turn in self.turns.values() if turn.session_id == session_id]
        return sorted(turns, key=lambda turn: turn.started_message_id)

    def _latest_snapshot(self, session_id: int) -> MemorySnapshot | None:
        for snapshot in reversed(self.snapshots):
            if snapshot.session_id == session_id:
                return snapshot
        return None


def _rows(messages: list[MemoryMessage]) -> list[dict[str, Any]]:
    """持久化消息转中立上下文；与数据库实现一样只透出三种角色，内容取副本。"""
    return [
        {"role": message.role, "content": deepcopy(message.content)}
        for message in messages
        if message.role in {"user", "assistant", "tool"}
    ]
