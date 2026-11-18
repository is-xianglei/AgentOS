"""应用层端口：会话存储（SessionStore）。

运行时的请求路径（准入、人工交互的保存与取消、恢复的前半段）与执行包装层经它存取会话：追加消息，会话与轮次的
状态读写和加锁，执行租约、offset 与收尾。lead 回合的执行体不再经它：每个时点是一个经工作单元网关执行的
事务脚本（runtime/scripts/turn.py，docs/short-transaction-design.md §6.2）。端口按职责拆成几个协议，
每个协作者只依赖自己用到的那一部分，SessionStore 把它们合在一起。

数据库实现是 session/actions.py 的 DatabaseSessionStore：端口方法与同步 SessionService 的公开方法同名同参，
经 AsyncSession.run_sync 原样转发（docs/short-transaction-design.md §18 第 2 步的过渡层，端口在第 10 步退役时
一并删除）；测试用的内存实现在 tests/fixtures/in_memory_session_store.py。

事务约定：存储只写不提交，提交时点由调用方决定（请求阶段的准入、恢复前半段、执行包装层的独立短会话）。
存储交出的会话、轮次与消息只承诺运行时读取的字段（StoredSession 等视图）；
传回存储的实体必须是同一个存储交出的实例，实现可以直接改写它们。
"""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Protocol
from uuid import UUID

from core.wake import WakeHint
from harness.app.ports import SessionModelOptions


@dataclass(frozen=True)
class TurnExecutionState:
    """轮次的业务状态与执行状态;executing 表示租约有效、有执行中的任务。"""

    turn_id: UUID
    session_id: int
    status: str
    executing: bool
    last_event_offset: int

    @property
    def live(self) -> bool:
        """还会有事件与 run_end:执行中,或待调度器认领(queued),或执行中断、租约过期待接手(running 而没有
        有效租约,调度器会续跑或就地收尾并补写 run_end)。跟随方据此继续等,不合成 run_end。"""
        return self.executing or self.status in {"queued", "running"}


@dataclass(frozen=True)
class TurnTermination:
    """清除租约后的收尾结果;offset 是为 run_end 分配的 offset,wake 是同一事务建出的后继回合的唤醒提示
    (有未消费输入时,docs/short-transaction-design.md §8.3),调用方提交之后交给调度器。"""

    turn_id: UUID
    session_id: int
    status: str
    session_status: str
    offset: int
    wake: tuple[WakeHint, ...] = ()


@dataclass(frozen=True)
class MessageDraft:
    """取消收尾时补写的一条中立形状消息(assistant 中立块数组或 tool 结果 dict)。

    offset 是它所属那次模型调用最早的建块 offset：收尾脚本在锁内读落库水位，不大于水位的已经落库，丢弃。
    """

    role: str
    content: Any
    offset: int | None = None


def drafts_after(drafts: list[MessageDraft], watermark: int) -> list[MessageDraft]:
    """在途的草稿:所属模型调用的建块 offset 大于落库水位的(不大于的已经落库);没有 offset 的无从判断,丢弃。"""
    return [draft for draft in drafts if draft.offset is not None and draft.offset > watermark]


# 取消方在锁内按需读取未落库内容:只有轮次仍是 running 时才调用。
type PartialLoader = Callable[[], Awaitable[list[MessageDraft]]]


class StoredSession(SessionModelOptions, Protocol):
    """存储交出的会话：运行时读取的字段，模型选择相关的字段继承自 SessionModelOptions。"""

    @property
    def id(self) -> int: ...

    @property
    def title(self) -> str: ...

    @property
    def status(self) -> str: ...

    @property
    def mode_slug(self) -> str: ...

    @property
    def agent_id(self) -> int | None: ...

    @property
    def team_definition_id(self) -> int | None:
        """新建会话时选用的 Team；非空时会话的名单固定，lead 不能再建团队或派生队友。"""
        ...

    @property
    def model_name(self) -> str | None: ...

    @property
    def system_prompt(self) -> str | None: ...


class StoredTurn(Protocol):
    """存储交出的轮次；started_message_id 是本轮起始用户消息，加载上下文时据此切分历史与本轮。"""

    @property
    def id(self) -> UUID: ...

    @property
    def session_id(self) -> int: ...

    @property
    def user_id(self) -> int: ...

    @property
    def workspace_id(self) -> int: ...

    @property
    def status(self) -> str: ...

    @property
    def origin(self) -> str:
        """轮次来源：user 用户发言 / team 队友消息自动触发。"""
        ...

    @property
    def started_message_id(self) -> int: ...


class AdmittedMessage(Protocol):
    """一次发消息的准入结果；session 域的 Admission 天然满足。

    input_id 为空表示发言成了新建回合的起始消息；非空表示注入了已有的活跃回合（排队中）。
    wake 是新建回合的唤醒提示，调用方提交之后交给调度器。
    """

    @property
    def session(self) -> StoredSession: ...

    @property
    def turn_id(self) -> UUID: ...

    @property
    def start_offset(self) -> int: ...

    @property
    def input_id(self) -> int | None: ...

    @property
    def wake(self) -> tuple[WakeHint, ...]: ...


class StoredMessage(Protocol):
    """存储交出的消息：运行时只读取 ID（工具调用关联的助手消息、回合完成消息）。"""

    @property
    def id(self) -> int: ...


class MessageWriter(Protocol):
    """追加会话消息。"""

    async def add_message(
        self,
        session_id: int,
        role: str,
        content: Any,
        turn_id: UUID | None = None,
        provider: str | None = None,
        model: str | None = None,
        stream_offset: int | None = None,
    ) -> StoredMessage:
        """追加一条中立形状的消息；provider、model 只有模型产出的 assistant 消息才传，用于成本归因；
        stream_offset 是执行体写入时事件流已折叠到的 offset（落库水位）。"""
        ...


class SessionOptionsReader(Protocol):
    """读取会话冻结的模型选项；子代理据此解析自己的模型。"""

    async def runtime_model_options(self, session_id: int) -> StoredSession:
        """会话不存在时抛「会话不存在」。"""
        ...


class TurnStateStore(SessionOptionsReader, Protocol):
    """会话与轮次的状态：读取、加行锁、发消息准入与状态流转。"""

    async def get(self, session_id: int) -> StoredSession | None: ...

    async def get_required(self, session_id: int) -> StoredSession:
        """会话不存在时抛「会话不存在」。"""
        ...

    async def lock_required(self, session_id: int) -> StoredSession:
        """人工交互路径的互斥：先锁会话的活跃轮次、再锁会话行（与终态、入队的加锁顺序一致）。"""
        ...

    async def ensure_interaction_resumable(self, session_id: int) -> StoredSession:
        """加锁并确认会话正在等待人工交互。"""
        ...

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
    ) -> AdmittedMessage:
        """发消息的准入：取或建会话并校验（切换绑定、已归档为 409），用户发言入队并按入队握手落到活跃回合
        （注入）或新建的 queued 回合，最后写入模型选项。

        team_definition_id 与 agent_id、workflow_id 互斥：新会话写入，已有会话不能切换（409）。
        additional_context 是入队之前执行 UserPromptSubmit 得到的附加上下文，随这条输入落库。
        """
        ...

    async def message_mode(
        self,
        session_id: int | None,
        user_id: int,
        workspace_id: int,
        agent_id: int | None = None,
        team_definition_id: int | None = None,
        model_options: dict[str, Any] | None = None,
    ) -> str:
        """发言提交前的读：按准入同样的规则校验目标会话，返回这条发言生效的对话模式（新会话按请求选项或默认）。"""
        ...

    async def latest_turn_id(self, session_id: int) -> UUID | None:
        """会话最新一轮 lead 回合，队友激活据此继承冻结的记忆；尚无轮次时返回 None。"""
        ...

    async def get_turn(self, turn_id: UUID) -> StoredTurn | None: ...

    async def get_turn_required(self, turn_id: UUID) -> StoredTurn:
        """轮次不存在时抛「交互轮次不存在」。"""
        ...

    async def started_text(self, turn_id: UUID) -> str:
        """回合起始用户消息的正文（Workflow 编排的输入）。"""
        ...

    # 以下租约操作发生在运行时自己的事务里，与状态写入同一事务、按同一加锁顺序（先轮次、后会话），所以归这里；
    # 执行包装层在独立短会话里的租约操作见 TurnLeaseStore。

    async def claim_turn_lease(self, turn_id: UUID, owner: str, lease_seconds: float) -> int:
        """恢复人工交互时对原轮次认领执行租约，返回认领时的 last_event_offset；已有执行中的任务时抛 409。"""
        ...

    async def lock_owned_turn(
        self,
        session_id: int,
        turn_id: UUID,
        owner: str,
    ) -> tuple[StoredSession, StoredTurn]:
        """提交终态前锁住轮次行并确认租约仍属于 owner，否则抛 LeaseLostError。"""
        ...

    async def complete_workflow_turn(
        self,
        session_id: int,
        turn_id: UUID,
        owner: str,
        completed_message_id: int,
    ) -> tuple[WakeHint, ...]:
        """Workflow 回合完成：确认租约仍属于 owner 后写终态，有未消费输入时建后继回合，返回它的唤醒提示。"""
        ...

    async def fail_workflow_turn(
        self, session_id: int, turn_id: UUID, owner: str
    ) -> tuple[WakeHint, ...]:
        """Workflow 回合失败：确认租约仍属于 owner，仍在执行中时写 failed 终态并建后继回合。"""
        ...

    async def cancel_interaction_turn(self, turn_id: UUID) -> tuple[WakeHint, ...]:
        """人工交互被取消：轮次中断、会话回到 idle，排队的发言由后继回合认领，返回它的唤醒提示。"""
        ...

    async def release_turn_for_detached_end(
        self,
        session: StoredSession,
        turn: StoredTurn,
    ) -> TurnTermination:
        """执行之外写了轮次终态（如交互取消）后清除残留租约，并为补写的 run_end 分配 offset。"""
        ...


class TurnLeaseStore(Protocol):
    """执行包装层的租约与 offset：心跳续约、offset 预留与校验、持有者收尾、用户取消。

    这些操作各在一个独立的短数据库会话里执行，store 的生命周期跟随那个会话，由调用方决定是否提交；
    租约在 run_end 写入事件流之后才清除，保证下一次执行的事件排在本次 run_end 之后。
    """

    async def renew_turn_lease(self, turn_id: UUID, owner: str, lease_seconds: float) -> bool:
        """心跳续约；返回 False 表示租约已不属于 owner。"""
        ...

    async def reserve_turn_offsets(self, turn_id: UUID, owner: str, count: int) -> int:
        """在租约内预留 count 个连续 offset，返回首个；租约丢失时抛 LeaseLostError。"""
        ...

    async def verify_turn_lease(self, turn_id: UUID, owner: str) -> None:
        """只读校验租约归属，不属于 owner 时抛 LeaseLostError。"""
        ...

    async def finish_turn_execution(
        self,
        session_id: int,
        turn_id: UUID,
        owner: str,
        *,
        partial: list[MessageDraft] | None = None,
        interrupted_session_status: str = "failed",
        hand_back: bool = False,
    ) -> TurnTermination | None:
        """持有者收尾：为 run_end 分配 offset；轮次仍是 running 时先补写 partial 再按中断收尾。

        hand_back（进程关闭）且仍是 running 时只交还租约、返回 None，由调度器续跑。
        """
        ...

    async def release_turn_lease(self, turn_id: UUID, owner: str) -> None:
        """清除 owner 自己的租约；已被他人清除时为空操作。"""
        ...

    async def cancel_turn_execution(
        self,
        session_id: int,
        turn_id: UUID,
        *,
        partial_loader: PartialLoader | None = None,
    ) -> TurnTermination:
        """用户取消执行中的轮次：在锁内补写 partial_loader 给出的半截回答，清除租约并分配 offset。"""
        ...

    async def get_turn_execution(self, turn_id: UUID) -> TurnExecutionState | None: ...

    async def input_turn(self, input_id: int) -> UUID | None:
        """负责这条输入的回合：已认领的是认领它的回合，还没认领的是会话的活跃回合；都没有时为 None。"""
        ...

    async def get_session_turn_execution(
        self,
        session_id: int,
        turn_id: UUID,
    ) -> TurnExecutionState:
        """轮次不存在或不属于该会话时抛 404「交互轮次不存在」。"""
        ...


class SessionStore(MessageWriter, TurnStateStore, Protocol):
    """运行时持有的会话存储：本轮上下文加上会话与轮次状态，再按协作者拆成窄端口分发出去。

    不含 TurnLeaseStore：执行包装层按短会话另行取用，它的生命周期不跟随运行时的数据库会话。
    """
