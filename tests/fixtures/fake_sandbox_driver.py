"""测试用沙箱驱动替身：内存里的「沙箱」（docs/sandbox-design.md 14.2 节）。

- 每台沙箱有自己的文件字典与命令表；可模拟丢失（drop），丢失后 resume 与数据面调用都报 SandboxGone。
- 命令按 ``script`` 预设结果：``results[script] = FakeResult(...)``；没预设的命令立即以退出码 0、空输出结束。
  ``hold=True`` 的结果一直 running，直到测试调 ``release(command_id)``。
- 短调用（exec）按 argv[0] 交给 ``exec_handler``，默认退出码 0、空输出。
- 能力位可配置；调用记在 ``calls`` 里，供断言次数与顺序。
"""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from uuid import UUID

from harness.app.sandbox import SandboxConfig
from harness.domain.sandbox import (
    CommandNotFound,
    CommandProgress,
    CommandSpec,
    CommandState,
    DriverCapabilities,
    EgressPolicy,
    ExecResult,
    FileWrite,
    OutputCursor,
    SandboxFileNotFound,
    SandboxFileTooLarge,
    SandboxGone,
    SandboxInventoryItem,
    SandboxLayout,
    SandboxRef,
    SandboxSpec,
    SandboxUser,
)

FAKE_LAYOUT = SandboxLayout(
    workspace="/workspace",
    commands="/var/lib/agentos/cmd",
    skills="/opt/agentos/skills",
    tmp="/tmp",
)


@dataclass
class FakeResult:
    """预设的命令结果。"""

    stdout: str = ""
    stderr: str = ""
    exit_code: int = 0
    state: CommandState = CommandState.EXITED
    hold: bool = False


@dataclass
class _Command:
    spec: CommandSpec
    result: FakeResult
    running: bool
    stop_reason: str | None = None
    state: CommandState = CommandState.RUNNING


@dataclass
class _Box:
    spec: SandboxSpec
    files: dict[str, bytes] = field(default_factory=dict)
    commands: dict[UUID, _Command] = field(default_factory=dict)
    egress: EgressPolicy | None = None


class FakeSandboxDriver:
    """SandboxDriver 的内存替身。"""

    def __init__(
        self,
        *,
        capabilities: DriverCapabilities | None = None,
        exec_handler: Callable[[Sequence[str], SandboxUser | None, str], ExecResult] | None = None,
    ) -> None:
        self._capabilities = capabilities or DriverCapabilities(
            isolated=True,
            pause=True,
            fs_snapshot=True,
            egress_update=True,
            inventory=True,
            user_switch=True,
        )
        self.boxes: dict[str, _Box] = {}
        self.results: dict[str, FakeResult] = {}
        self.calls: list[tuple[str, str]] = []
        self.exec_handler = exec_handler
        self.snapshots: set[str] = set()
        self._next = 0

    @property
    def name(self) -> str:
        return "fake"

    @property
    def capabilities(self) -> DriverCapabilities:
        return self._capabilities

    def layout(self, ref: SandboxRef) -> SandboxLayout:
        return FAKE_LAYOUT

    def _box(self, ref: SandboxRef) -> _Box:
        box = self.boxes.get(ref.external_id)
        if box is None:
            raise SandboxGone(f"沙箱已不存在: {ref.external_id}")
        return box

    # ---- 测试控制 ----

    def drop(self, external_id: str) -> None:
        """模拟沙箱被平台销毁。"""
        self.boxes.pop(external_id, None)

    def release(self, command_id: UUID) -> None:
        """让 hold 住的命令按预设结果结束。"""
        for box in self.boxes.values():
            command = box.commands.get(command_id)
            if command is not None:
                command.running = False
                command.state = command.result.state

    def command(self, command_id: UUID) -> _Command:
        for box in self.boxes.values():
            if command_id in box.commands:
                return box.commands[command_id]
        raise KeyError(command_id)

    # ---- 生命周期 ----

    async def create(self, spec: SandboxSpec, *, from_snapshot: str | None = None) -> SandboxRef:
        self._next += 1
        external_id = f"fake-{self._next}"
        self.calls.append(("create", external_id))
        self.boxes[external_id] = _Box(spec=spec)
        return SandboxRef("fake", external_id, f"token-{self._next}")

    async def resume(self, ref: SandboxRef) -> SandboxRef:
        self.calls.append(("resume", ref.external_id))
        self._box(ref)
        return ref

    async def destroy(self, ref: SandboxRef) -> None:
        self.calls.append(("destroy", ref.external_id))
        self.boxes.pop(ref.external_id, None)

    async def snapshot_fs(self, ref: SandboxRef) -> str:
        self._box(ref)
        snapshot = f"snap-{ref.external_id}"
        self.snapshots.add(snapshot)
        return snapshot

    async def delete_snapshot(self, snapshot_id: str) -> None:
        self.calls.append(("delete_snapshot", snapshot_id))
        self.snapshots.discard(snapshot_id)

    async def update_egress(self, ref: SandboxRef, egress: EgressPolicy) -> None:
        self.calls.append(("update_egress", ref.external_id))
        self._box(ref).egress = egress

    async def inventory(self, labels: Mapping[str, str]) -> list[SandboxInventoryItem]:
        items: list[SandboxInventoryItem] = []
        for external_id, box in self.boxes.items():
            found = box.spec.label_map()
            if all(found.get(key) == value for key, value in labels.items()):
                items.append(SandboxInventoryItem(external_id, "running", tuple(sorted(found.items()))))
        return items

    # ---- 命令 ----

    def _progress(
        self, command: _Command, cursor: OutputCursor, *, max_bytes: int, tail: bool
    ) -> CommandProgress:
        running = command.running
        stdout = "" if running else command.result.stdout
        stderr = "" if running else command.result.stderr
        out, out_cut = _slice(stdout, cursor.stdout, max_bytes, tail)
        err, err_cut = _slice(stderr, cursor.stderr, max_bytes, tail)
        return CommandProgress(
            command_id=command.spec.command_id,
            state=CommandState.RUNNING if running else command.state,
            exit_code=None if running else command.result.exit_code,
            stdout=out,
            stderr=err,
            cursor=OutputCursor(len(stdout.encode()), len(stderr.encode())),
            omitted_bytes=out_cut + err_cut,
            stop_reason=command.stop_reason,
        )

    async def start_command(self, ref: SandboxRef, spec: CommandSpec) -> CommandProgress:
        self.calls.append(("start", str(spec.command_id)))
        box = self._box(ref)
        command = box.commands.get(spec.command_id)
        if command is None:
            result = self.results.get(spec.script, FakeResult())
            command = _Command(spec=spec, result=result, running=result.hold)
            if not result.hold:
                command.state = result.state
            box.commands[spec.command_id] = command
        return self._progress(command, OutputCursor(), max_bytes=0, tail=False)

    async def poll_command(
        self,
        ref: SandboxRef,
        command_id: UUID,
        cursor: OutputCursor,
        *,
        max_bytes: int,
        tail: bool,
    ) -> CommandProgress:
        command = self._box(ref).commands.get(command_id)
        if command is None:
            raise CommandNotFound(command_id)
        return self._progress(command, cursor, max_bytes=max_bytes, tail=tail)

    async def stop_command(
        self, ref: SandboxRef, command_id: UUID, *, reason: str
    ) -> CommandProgress:
        self.calls.append(("stop", str(command_id)))
        command = self._box(ref).commands.get(command_id)
        if command is None:
            raise CommandNotFound(command_id)
        if command.running:
            command.running = False
            command.state = CommandState.KILLED
            command.stop_reason = reason
        return self._progress(command, OutputCursor(), max_bytes=0, tail=False)

    async def inspect_command(self, ref: SandboxRef, command_id: UUID) -> CommandProgress | None:
        command = self._box(ref).commands.get(command_id)
        if command is None:
            return None
        return self._progress(command, OutputCursor(), max_bytes=0, tail=False)

    # ---- 短调用与文件 ----

    async def exec(
        self,
        ref: SandboxRef,
        argv: Sequence[str],
        *,
        run_as: SandboxUser | None,
        cwd: str,
        deadline_seconds: int,
    ) -> ExecResult:
        self._box(ref)
        self.calls.append(("exec", argv[0]))
        if self.exec_handler is None:
            return ExecResult(0, "", "")
        return self.exec_handler(argv, run_as, cwd)

    async def write_files(
        self, ref: SandboxRef, files: Sequence[FileWrite], *, run_as: SandboxUser | None
    ) -> None:
        box = self._box(ref)
        for item in files:
            box.files[item.path] = item.data

    async def read_file(
        self, ref: SandboxRef, path: str, *, run_as: SandboxUser, max_bytes: int
    ) -> bytes:
        box = self._box(ref)
        if path not in box.files:
            raise SandboxFileNotFound(f"文件不存在: {path}")
        data = box.files[path]
        if len(data) > max_bytes:
            raise SandboxFileTooLarge(f"文件 {path} 超过上限 {max_bytes} 字节")
        return data

    async def aclose(self) -> None:
        return None


def _slice(text: str, offset: int, max_bytes: int, tail: bool) -> tuple[str, int]:
    data = text.encode()
    start = min(offset, len(data))
    if tail:
        begin = max(start, len(data) - max_bytes)
        return data[begin:].decode(errors="replace"), begin - start
    return data[start : start + max_bytes].decode(errors="replace"), 0


def fake_sandbox_config(**overrides: object) -> SandboxConfig:
    """测试用沙箱配置：等待窗口短，上限宽松。"""
    values: dict[str, object] = {
        "spec": SandboxSpec(
            template_ref="tpl-test",
            idle_pause_seconds=900,
            egress=EgressPolicy(allow_internet=False, deny_out=("10.0.0.0/8",)),
        ),
        "deployment_tag": "test",
        "create_deadline_seconds": 120,
        "max_per_workspace": 50,
        "max_running_commands": 8,
        "bash_yield_seconds": 2,
        "default_timeout_seconds": 600,
        "max_timeout_seconds": 7200,
        "output_limit_chars": 30000,
        "file_max_bytes": 1024 * 1024,
        "exec_timeout_seconds": 60,
    }
    values.update(overrides)
    return SandboxConfig(**values)  # type: ignore[arg-type]
