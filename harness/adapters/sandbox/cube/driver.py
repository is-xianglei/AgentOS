"""cube 驱动：经 CubeSandbox Python SDK 管理 MicroVM（docs/sandbox-design.md 6.1 节）。全仓唯一导入 cubesandbox 的包。

SDK 的事实与处理：
- 全同步（控制面 requests、数据面 httpx）：一律经专用线程池执行，不占默认线程池。
- Config 默认从 CUBE_* 环境变量取值：一律显式构造，值来自 AGENTOS_CUBE_*（config.py）。
- commands.run 只有前台执行：后台命令由模板里的命令助手实现；助手以 root 调用，由它把命令降权到 agent / agent-ro。
- 限制公网访问时签发的数据面令牌只在创建响应里出现：随 SandboxRef 落库，connect 之后补回句柄。
- files.read(format="stream") 实际整块读入内存：先 stat 核对大小，超限不读。
"""

import asyncio
import logging
import shlex
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from cubesandbox import Config, FilesystemNotFoundError, Sandbox, SandboxNotFoundError

from harness.adapters.sandbox.cube.errors import translate
from harness.adapters.sandbox.helper import codec
from harness.domain.sandbox import (
    CommandNotFound,
    CommandProgress,
    CommandSpec,
    DriverCapabilities,
    EgressPolicy,
    ExecResult,
    FileWrite,
    OutputCursor,
    SandboxError,
    SandboxFileDenied,
    SandboxFileNotFound,
    SandboxFileTooLarge,
    SandboxGone,
    SandboxInventoryItem,
    SandboxLayout,
    SandboxRef,
    SandboxSpec,
    SandboxUnavailable,
    SandboxUser,
)

logger = logging.getLogger(__name__)

DRIVER_NAME = "cube"
_LAYOUT = SandboxLayout(
    workspace="/workspace",
    commands="/var/lib/agentos/cmd",
    skills="/opt/agentos/skills",
    tmp="/tmp",
)
# 句柄在这段时间内确认过存在就直接用，不再 connect；暂停中的数据面请求会被平台自动恢复。
_HANDLE_FRESH_SECONDS = 30


@dataclass(frozen=True)
class CubeSettings:
    """组装根由 Settings 构造。"""

    api_url: str
    api_key: str | None
    proxy_node_ip: str | None
    proxy_port: int
    sandbox_domain: str
    request_timeout_seconds: float
    helper_timeout_seconds: int
    io_threads: int
    log_max_bytes: int

    def sdk_config(self) -> Config:
        return Config(
            api_url=self.api_url,
            api_key=self.api_key,
            template_id=None,
            proxy_node_ip=self.proxy_node_ip,
            proxy_port=self.proxy_port,
            sandbox_domain=self.sandbox_domain,
            request_timeout=self.request_timeout_seconds,
        )


class _Handle:
    """一台沙箱在本进程的 SDK 句柄：控制面调用（requests.Session 非线程安全）经锁串行，数据面可并发。"""

    def __init__(self, sandbox: Sandbox) -> None:
        self.sandbox = sandbox
        self.verified_at = time.monotonic()
        self.control = threading.Lock()


class CubeSandboxDriver:
    """SandboxDriver 的 CubeSandbox 实现。"""

    def __init__(self, settings: CubeSettings, *, idle_pause_seconds: int) -> None:
        self._settings = settings
        self._config = settings.sdk_config()
        self._idle_pause_seconds = idle_pause_seconds
        self._pool = ThreadPoolExecutor(
            max_workers=settings.io_threads, thread_name_prefix="cube-sandbox"
        )
        self._handles: dict[str, _Handle] = {}
        self._handles_lock = threading.Lock()

    @property
    def name(self) -> str:
        return DRIVER_NAME

    @property
    def capabilities(self) -> DriverCapabilities:
        return DriverCapabilities(
            isolated=True,
            pause=True,
            fs_snapshot=True,
            egress_update=True,
            inventory=True,
            user_switch=True,
        )

    def layout(self, ref: SandboxRef) -> SandboxLayout:
        return _LAYOUT

    async def _call[T](self, fn: Callable[[], T]) -> T:
        """在专用线程池里执行一次 SDK 调用，异常翻成领域错误。"""
        loop = asyncio.get_running_loop()
        try:
            return await loop.run_in_executor(self._pool, fn)
        except SandboxError:
            raise
        except Exception as exc:
            raise translate(exc) from exc

    # ---- 句柄 ----

    def _cached(self, external_id: str) -> _Handle | None:
        with self._handles_lock:
            return self._handles.get(external_id)

    def _remember(self, sandbox: Sandbox, access_token: str | None) -> _Handle:
        if access_token and not sandbox.traffic_access_token:
            # connect 的响应里没有令牌（只在创建时下发）；数据面客户端首次使用时才按 _data 构造请求头，
            # 在那之前补回即可。这是 SDK 的内部字段，升级 SDK 时要复核（V5）。
            sandbox._data["trafficAccessToken"] = access_token
        handle = _Handle(sandbox)
        with self._handles_lock:
            self._handles[sandbox.sandbox_id] = handle
        return handle

    def _forget(self, external_id: str) -> None:
        with self._handles_lock:
            self._handles.pop(external_id, None)

    async def _connect(self, ref: SandboxRef) -> _Handle:
        """connect 会恢复暂停中的沙箱并重置空闲计时；不存在抛 SandboxGone。"""
        sandbox = await self._call(
            lambda: Sandbox.connect(
                ref.external_id, timeout=self._idle_pause_seconds, config=self._config
            )
        )
        return self._remember(sandbox, ref.access_token)

    async def _handle(self, ref: SandboxRef) -> _Handle:
        handle = self._cached(ref.external_id)
        if handle is not None and time.monotonic() - handle.verified_at < _HANDLE_FRESH_SECONDS:
            return handle
        return await self._connect(ref)

    async def _data[T](self, ref: SandboxRef, fn: Callable[[Sandbox], T]) -> T:
        """数据面调用（只用于幂等的调用）：失败时先 connect 核实沙箱还在，再重试一次；不在就是 SandboxGone。"""
        handle = await self._handle(ref)
        try:
            return await self._call(lambda: fn(handle.sandbox))
        except SandboxUnavailable as first:
            self._forget(ref.external_id)
            try:
                handle = await self._connect(ref)
            except SandboxGone:
                raise
            except SandboxUnavailable:
                raise first from None
            return await self._call(lambda: fn(handle.sandbox))

    # ---- 生命周期 ----

    async def create(self, spec: SandboxSpec, *, from_snapshot: str | None = None) -> SandboxRef:
        network: dict[str, Any] = {"allow_public_traffic": False}
        if spec.egress.allow_out:
            network["allow_out"] = list(spec.egress.allow_out)
        if spec.egress.deny_out:
            network["deny_out"] = list(spec.egress.deny_out)
        sandbox = await self._call(
            lambda: Sandbox.create(
                template=from_snapshot or spec.template_ref,
                timeout=spec.idle_pause_seconds,
                lifecycle={"on_timeout": "pause", "auto_resume": True},
                allow_internet_access=spec.egress.allow_internet,
                network=network,
                metadata=spec.label_map(),
                envs={},
                config=self._config,
            )
        )
        self._remember(sandbox, None)
        return SandboxRef(DRIVER_NAME, sandbox.sandbox_id, sandbox.traffic_access_token)

    async def resume(self, ref: SandboxRef) -> SandboxRef:
        await self._handle(ref)
        return ref

    async def destroy(self, ref: SandboxRef) -> None:
        self._forget(ref.external_id)
        # 不先 connect：那会把暂停中的沙箱恢复起来再杀。
        sandbox = Sandbox({"sandboxID": ref.external_id, "templateID": ""}, self._config)

        def kill() -> None:
            try:
                sandbox.kill()
            except SandboxNotFoundError:
                return
            finally:
                sandbox.close()

        await self._call(kill)

    async def snapshot_fs(self, ref: SandboxRef) -> str:
        handle = await self._handle(ref)

        def snapshot() -> str:
            with handle.control:
                return handle.sandbox.create_snapshot(mode="fs-only").snapshot_id

        return await self._call(snapshot)

    async def delete_snapshot(self, snapshot_id: str) -> None:
        await self._call(lambda: Sandbox.delete_snapshot(snapshot_id, config=self._config))

    async def update_egress(self, ref: SandboxRef, egress: EgressPolicy) -> None:
        handle = await self._handle(ref)
        network: dict[str, Any] = {
            "allow_internet_access": egress.allow_internet,
            "allow_public_traffic": False,
            "allow_out": list(egress.allow_out),
            "deny_out": list(egress.deny_out),
        }

        def update() -> None:
            with handle.control:
                handle.sandbox.update_network(network)

        await self._call(update)

    async def inventory(self, labels: Mapping[str, str]) -> list[SandboxInventoryItem]:
        listed = await self._call(lambda: Sandbox.list_v2(config=self._config))
        items: list[SandboxInventoryItem] = []
        for entry in listed:
            metadata = entry.get("metadata") or {}
            if all(metadata.get(key) == value for key, value in labels.items()):
                items.append(
                    SandboxInventoryItem(
                        external_id=str(entry.get("sandboxID")),
                        state=str(entry.get("state") or "unknown"),
                        labels=tuple(sorted((str(k), str(v)) for k, v in metadata.items())),
                    )
                )
        return items

    # ---- 命令 ----

    async def _helper(self, ref: SandboxRef, args: Sequence[str]) -> dict[str, Any]:
        line = shlex.join([codec.HELPER_PATH, *codec.with_root(_LAYOUT.commands, args)])

        def run(sandbox: Sandbox) -> str:
            result = sandbox.commands.run(
                line, timeout=self._settings.helper_timeout_seconds, user="root",
            )
            if result.exit_code != 0 and not result.stdout.strip():
                raise SandboxUnavailable(
                    f"命令助手退出码 {result.exit_code}: {result.stderr.strip()[:200]}"
                )
            return result.stdout

        return codec.parse(await self._data(ref, run))

    async def start_command(self, ref: SandboxRef, spec: CommandSpec) -> CommandProgress:
        payload = await self._helper(
            ref,
            codec.start_args(
                spec, run_as=spec.run_as.value, log_max_bytes=self._settings.log_max_bytes
            ),
        )
        found = codec.progress(payload, spec.command_id)
        if found is None:
            raise SandboxUnavailable(f"命令助手没有登记命令 {spec.command_id}")
        return found

    async def poll_command(
        self,
        ref: SandboxRef,
        command_id: UUID,
        cursor: OutputCursor,
        *,
        max_bytes: int,
        tail: bool,
    ) -> CommandProgress:
        payload = await self._helper(
            ref, codec.poll_args(command_id, cursor, max_bytes=max_bytes, tail=tail)
        )
        found = codec.progress(payload, command_id)
        if found is None:
            raise CommandNotFound(command_id)
        return found

    async def stop_command(
        self, ref: SandboxRef, command_id: UUID, *, reason: str
    ) -> CommandProgress:
        payload = await self._helper(ref, codec.stop_args(command_id, reason=reason))
        found = codec.progress(payload, command_id)
        if found is None:
            raise CommandNotFound(command_id)
        return found

    async def inspect_command(self, ref: SandboxRef, command_id: UUID) -> CommandProgress | None:
        return codec.progress(await self._helper(ref, codec.inspect_args(command_id)), command_id)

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
        line = shlex.join(argv)
        user = run_as.value if run_as is not None else "root"
        result = await self._data(
            ref,
            lambda sandbox: sandbox.commands.run(
                line, timeout=deadline_seconds, cwd=cwd, user=user
            ),
        )
        return ExecResult(result.exit_code, result.stdout, result.stderr)

    async def write_files(
        self, ref: SandboxRef, files: Sequence[FileWrite], *, run_as: SandboxUser | None
    ) -> None:
        user = run_as.value if run_as is not None else "root"

        def write(sandbox: Sandbox) -> None:
            for item in files:
                try:
                    sandbox.files.write(item.path, item.data, user=user)
                except OSError as exc:
                    raise _file_error(item.path, exc) from exc

        await self._data(ref, write)

    async def read_file(
        self, ref: SandboxRef, path: str, *, run_as: SandboxUser, max_bytes: int
    ) -> bytes:
        user = run_as.value

        def read(sandbox: Sandbox) -> bytes:
            try:
                entry = sandbox.files.stat(path, user=user)
            except FilesystemNotFoundError as exc:
                raise SandboxFileNotFound(f"文件不存在: {path}") from exc
            except OSError as exc:
                raise _file_error(path, exc) from exc
            if "DIR" in str(entry.get("type", "")).upper():
                raise SandboxFileNotFound(f"不是文件: {path}")
            size = int(entry.get("size") or 0)
            if size > max_bytes:
                raise SandboxFileTooLarge(f"文件 {path} 有 {size} 字节，超过上限 {max_bytes}")
            try:
                data = bytes(sandbox.files.read(path, format="bytes", user=user))
            except OSError as exc:
                raise _file_error(path, exc) from exc
            if len(data) > max_bytes:
                raise SandboxFileTooLarge(f"文件 {path} 超过上限 {max_bytes} 字节")
            return data

        return await self._data(ref, read)

    async def aclose(self) -> None:
        with self._handles_lock:
            handles = list(self._handles.values())
            self._handles.clear()
        for handle in handles:
            handle.sandbox.close()
        self._pool.shutdown(wait=False, cancel_futures=True)


def _file_error(path: str, exc: OSError) -> SandboxError:
    """envd 文件接口的错误：权限与不存在按文件错误报给模型，其余当作数据面不可用（会触发一次核实重试）。"""
    text = str(exc).lower()
    if "permission" in text or "denied" in text:
        return SandboxFileDenied(f"没有权限访问: {path}")
    if "not found" in text or "no such file" in text:
        return SandboxFileNotFound(f"文件不存在: {path}")
    return SandboxUnavailable(f"沙箱文件接口出错: {str(exc)[:200]}")
