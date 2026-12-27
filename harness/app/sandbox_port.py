"""沙箱驱动端口：用语言中立的词汇描述建、恢复、销毁、快照、命令、文件与出口策略（docs/sandbox-design.md 5.1 节）。

实现在 harness/adapters/sandbox（cube、host），只有组装根实例化；替身在 tests/fixtures/fake_sandbox_driver.py。
"""

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol
from uuid import UUID

from harness.domain.sandbox import (
    CommandProgress,
    CommandSpec,
    CommandView,
    DriverCapabilities,
    EgressPolicy,
    ExecResult,
    FileWrite,
    OutputCursor,
    SandboxInventoryItem,
    SandboxLayout,
    SandboxRef,
    SandboxSpec,
    SandboxUser,
)
from harness.domain.tool_identity import ShellAccess, ToolCallKey

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True)
class SandboxConfig:
    """组装根由 Settings 构造的沙箱配置：基础规格（模板、空闲暂停、出口策略）与各项上限。"""

    spec: SandboxSpec
    deployment_tag: str
    create_deadline_seconds: int
    max_per_workspace: int
    max_running_commands: int
    bash_yield_seconds: int
    default_timeout_seconds: int
    max_timeout_seconds: int
    output_limit_chars: int
    file_max_bytes: int
    exec_timeout_seconds: int

    def timeout_for(self, requested: int | None) -> int:
        """执行期限：省略取默认值，超过上限按上限。"""
        if requested is None:
            return self.default_timeout_seconds
        return max(1, min(requested, self.max_timeout_seconds))


@dataclass(frozen=True)
class SandboxCallScope:
    """一次工具调用的沙箱作用域：会话身份、数据库会话、运行档位与这次调用的账本键。"""

    session_id: UUID
    workspace_id: UUID | None
    user_id: UUID | None
    profile: str | None
    access: ShellAccess
    tmp_root: str | None
    db: AsyncSession
    call: ToolCallKey | None
    commit_tool_batch: Callable[[AsyncSession], Awaitable[None]]


class SandboxDriver(Protocol):
    """一种沙箱技术的驱动。

    契约：
    - 每个方法都有上界：驱动给每次远端调用设时限，超时抛 SandboxUnavailable；调用方被取消时不保证远端已停止。
    - 幂等：start_command 对同一个 command_id 幂等（已存在就返回现状、不再启动）；destroy、delete_snapshot
      遇到不存在视为成功。
    - 只读：poll_command、inspect_command 只读外部状态，没有副作用。
    - 能力声明：没有声明的能力调用时抛 SandboxUnsupported。
    - 驱动不认识会话：不读写数据库，会话、绑定与配额都是编排层的事。
    """

    @property
    def name(self) -> str: ...

    @property
    def capabilities(self) -> DriverCapabilities: ...

    def layout(self, ref: SandboxRef) -> SandboxLayout:
        """这台沙箱里的目录布局（纯计算，不做 I/O）。"""
        ...

    # ---- 生命周期 ----

    async def ensure_volume(self, volume_id: str, *, create: bool) -> None:
        """按预分配的标识开通持久卷。恢复时传 create=False，缺失的卷不能重建为空卷。"""
        ...

    async def destroy_volume(self, volume_id: str) -> None:
        """删除已卸载的持久卷，不存在视为成功。"""
        ...

    async def create(self, spec: SandboxSpec, *, from_snapshot: str | None = None) -> SandboxRef:
        """建一台沙箱；from_snapshot 非空时从归档快照建。不自动重试。"""
        ...

    async def resume(self, ref: SandboxRef) -> SandboxRef:
        """恢复暂停中的沙箱并重置空闲计时，返回可用的句柄；不存在抛 SandboxGone。"""
        ...

    async def resume_workspace(self, ref: SandboxRef) -> SandboxRef:
        """核实挂卷实例的实时状态。仅在实例不存在或已确认销毁后抛 SandboxGone。"""
        ...

    async def destroy(self, ref: SandboxRef) -> None:
        """销毁沙箱；不存在视为成功。"""
        ...

    async def snapshot_fs(self, ref: SandboxRef) -> str:
        """只保存文件系统的快照，返回快照 ID（要求 fs_snapshot 能力）。"""
        ...

    async def delete_snapshot(self, snapshot_id: str) -> None:
        """删除快照；不存在视为成功。"""
        ...

    async def update_egress(self, ref: SandboxRef, egress: EgressPolicy) -> None:
        """替换运行中沙箱的出口策略（要求 egress_update 能力）。"""
        ...

    async def inventory(
        self, labels: Mapping[str, str], *, include_unknown: bool = False
    ) -> list[SandboxInventoryItem]:
        """列出带这些标签的沙箱。清理挂卷实例时包含状态未知的实例，查询失败须抛错。"""
        ...

    # ---- 命令：状态在沙箱里，按 command_id 幂等 ----

    async def start_command(self, ref: SandboxRef, spec: CommandSpec) -> CommandProgress:
        """分离启动命令并立即返回现状（通常是 running），不带输出。"""
        ...

    async def poll_command(
        self,
        ref: SandboxRef,
        command_id: UUID,
        cursor: OutputCursor,
        *,
        max_bytes: int,
        tail: bool,
    ) -> CommandProgress:
        """命令现状与游标之后的输出；tail 为 True 时只取每个流最后 max_bytes 字节。命令不存在抛 CommandNotFound。"""
        ...

    async def stop_command(self, ref: SandboxRef, command_id: UUID, *, reason: str) -> CommandProgress:
        """停止命令（先 TERM 后 KILL 整个进程组）；已结束的直接返回终态。命令不存在抛 CommandNotFound。"""
        ...

    async def inspect_command(self, ref: SandboxRef, command_id: UUID) -> CommandProgress | None:
        """命令现状，不带输出；沙箱里没有这条命令时返回 None。"""
        ...

    # ---- 短调用与文件（不进命令账本） ----

    async def exec(
        self,
        ref: SandboxRef,
        argv: Sequence[str],
        *,
        run_as: SandboxUser | None,
        cwd: str,
        deadline_seconds: int,
    ) -> ExecResult:
        """前台执行一个短命令并等它结束；run_as 为 None 表示以管理身份（cube 是 root）执行。"""
        ...

    async def write_files(
        self, ref: SandboxRef, files: Sequence[FileWrite], *, run_as: SandboxUser | None
    ) -> None:
        """写文件（自动建上级目录），以 run_as 的身份写入，权限不足抛 SandboxFileDenied。"""
        ...

    async def read_file(
        self, ref: SandboxRef, path: str, *, run_as: SandboxUser, max_bytes: int
    ) -> bytes:
        """以 run_as 的身份读文件：不存在抛 SandboxFileNotFound，超过 max_bytes 抛 SandboxFileTooLarge。"""
        ...

    async def aclose(self) -> None:
        """关闭驱动持有的连接与线程池；lifespan 退出时调用。"""
        ...


class DiskSandbox(Protocol):
    """文件和命令工具的最小接口。开发工作区不提供后台命令、对账和技能安装。"""

    async def run_command(
        self,
        script: str,
        *,
        cwd: str | None,
        timeout_seconds: int | None,
        background: bool,
        stdin: bytes | None = None,
        env: Mapping[str, str] | None = None,
    ) -> CommandView:
        """执行命令，开发工作区仅接受前台模式。"""
        ...

    async def read_file(self, path: str) -> bytes:
        ...

    async def write_file(self, path: str, data: bytes) -> str:
        """写文件并返回规范化后的沙箱内路径。"""
        ...

    def reset_notice(self) -> str | None:
        """本次调用是否刚发现沙箱丢失并重建：文件工具把这句提醒放进结果。"""
        ...

    async def run_short(
        self, argv: Sequence[str], *, cwd: str | None = None
    ) -> ExecResult:
        """以本次调用的运行身份前台执行一个短命令（Glob、Grep），受短调用期限约束，不进命令账本。"""
        ...


class SessionSandbox(DiskSandbox, Protocol):
    """会话沙箱按调用绑定身份和网关。普通命令超出等待窗口可转后台，命令 ID 由账本键推导。"""

    async def development_resources(self) -> tuple[SandboxDriver, SandboxConfig]:
        """主线在提交调用意图后取得开发工作区的驱动与配置，不创建会话沙箱。"""
        ...

    async def command_output(
        self, command_id: UUID, *, offset: OutputCursor | None, wait_seconds: int
    ) -> CommandView:
        """命令的输出：offset 为 None 时给两个流的尾部，否则给从 offset 起的增量；最多等 wait_seconds 秒。"""
        ...

    async def stop_command(self, command_id: UUID) -> CommandView:
        ...

    async def list_commands(self) -> list[CommandView]:
        ...

    async def inspect_call(self) -> CommandView | None:
        """对账用（只读）：本次调用推导出的命令现状；账本里没有这条命令时为 None。"""
        ...

    async def ensure_skill(self, name: str, files: Mapping[str, bytes]) -> str:
        """把技能文件物化进沙箱的技能目录（内容不变时复用），返回沙箱内的技能根目录。"""
        ...


class SandboxAccess(Protocol):
    """工具网关持有的沙箱入口：按一次工具调用给出门面；驱动与配置在第一次用到时才解析。"""

    def for_call(self, scope: SandboxCallScope) -> SessionSandbox: ...
