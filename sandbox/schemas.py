"""会话沙箱操作使用的值对象。"""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field

from harness.domain.sandbox import CommandState, CommandView, OutputCursor, SandboxRef
from harness.domain.tool import ToolCallKey


@dataclass(frozen=True)
class VerificationCommand:
    """独立验收副本中的一条已结束命令，保留调用键供执行回执交叉核对。"""

    call: ToolCallKey
    cwd: str
    view: CommandView
    started_at: datetime
    finished_at: datetime


@dataclass(frozen=True)
class SandboxBinding:
    """会话沙箱行的现状；clock 是读到这行时的数据库时钟，creating 行据此判断期限是否已过。"""

    row_id: UUID
    session_id: UUID
    workspace_id: UUID
    state: str
    driver: str
    external_id: str | None
    snapshot_ref: str | None
    template_ref: str
    spec_hash: str
    creation_deadline: datetime | None
    last_used_at: datetime
    clock: datetime
    access_token: str | None = field(default=None, repr=False)

    def ref(self) -> SandboxRef:
        """驱动句柄；只有建成的沙箱（有 external_id）才有。"""
        if self.external_id is None:
            raise ValueError(f"沙箱记录 {self.row_id} 还没有驱动侧 ID")
        return SandboxRef(self.driver, self.external_id, self.access_token)


type ClaimKind = Literal["existing", "wait", "create", "restore"]


@dataclass(frozen=True)
class SandboxClaim:
    """认领创建的结论：existing 已有可用沙箱；wait 别的执行在建；create 新建；restore 从归档快照恢复。

    create、restore 带本次创建的令牌，建成后按它 CAS 绑定。
    """

    kind: ClaimKind
    binding: SandboxBinding
    token: UUID | None = None


@dataclass(frozen=True)
class CommandOpen:
    """登记一条命令所需的值。工具发起的命令携带完整账本键，recipient 是通知接收方。"""

    sandbox_row_id: UUID
    session_id: UUID
    user_id: UUID | None
    call: ToolCallKey | None
    command: str
    cwd: str
    run_as: str
    timeout_seconds: int
    background: bool
    recipient: str | None
    # 前台等待窗口加宽限（秒）：过了这段时间、仍没写终态的命令由看护进程接手。
    watch_after_seconds: int
    max_running: int


@dataclass(frozen=True)
class CommandOutcome:
    """命令的终态或最新进展：有界的输出尾部与游标。"""

    state: CommandState
    exit_code: int | None
    stop_reason: str | None
    stdout_tail: str
    stderr_tail: str
    omitted_bytes: int
    cursor: OutputCursor


@dataclass(frozen=True)
class CommandRow:
    """命令账本的一行；created 表示本次脚本新插入（不是取回已有行）。"""

    command_id: UUID
    sandbox_row_id: UUID
    session_id: UUID
    command: str
    cwd: str
    run_as: str
    timeout_seconds: int
    state: CommandState
    exit_code: int | None
    stop_reason: str | None
    background: bool
    recipient: str | None
    notice_state: str
    stdout_tail: str
    stderr_tail: str
    omitted_bytes: int
    cursor: OutputCursor
    started_at: datetime
    finished_at: datetime | None
    created: bool = False

    def view(self) -> CommandView:
        return CommandView(
            command_id=self.command_id,
            command=self.command,
            state=self.state,
            exit_code=self.exit_code,
            stop_reason=self.stop_reason,
            background=self.background,
            timeout_seconds=self.timeout_seconds,
            stdout=self.stdout_tail,
            stderr=self.stderr_tail,
            omitted_bytes=self.omitted_bytes,
            cursor=self.cursor,
        )


@dataclass(frozen=True)
class WatchedCommand:
    """看护进程认领到的命令与它所在的沙箱。"""

    command: CommandRow
    binding: SandboxBinding


@dataclass(frozen=True)
class CommandNotice:
    """待认领的完成通知：created_at 是命令结束时间（与其他输入按到达先后排），content 是渲染好的入史文本。"""

    command_id: UUID
    created_at: datetime
    content: str


@dataclass(frozen=True)
class LiveSandbox:
    """对账用：一台存活沙箱的驱动侧 ID 与状态。"""

    row_id: UUID
    state: str
    external_id: str | None
    creation_deadline: datetime | None
    clock: datetime


type CleanupKind = Literal["destroy_sandbox", "delete_snapshot"]


class SandboxCleanup(BaseModel):
    """待销毁的驱动资源。只随消息传递标识，不携带访问凭据。"""

    model_config = {"frozen": True, "extra": "forbid"}

    kind: CleanupKind
    driver: str = Field(min_length=1, max_length=32)
    external_id: str = Field(min_length=1, max_length=128)

    @property
    def message_id(self) -> str:
        """正常释放和孤儿对账对同一个驱动资源共用去重键。"""
        return f"sandbox.release:{self.driver}:{self.kind}:{self.external_id}"
