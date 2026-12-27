"""host 驱动：在本机目录里跑同一个命令助手，只用于开发（docs/sandbox-design.md 6.4 节，D1）。

没有隔离：命令在后端所在机器上以后端用户身份执行，能力全部声明为 False（含 user_switch），
所以 READ_ONLY / TMP_WRITABLE 档位只剩静态校验一道关。这是声明过的限制，启动时打 warning，不是静默降级。
每台「沙箱」是 ``<root>/<id>/``：workspace、cmd（助手状态）、skills、tmp 四个子目录，标签存在 labels.json。
"""

import asyncio
import contextlib
import json
import logging
import os
import shutil
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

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
    SandboxFileDenied,
    SandboxFileNotFound,
    SandboxFileTooLarge,
    SandboxGone,
    SandboxInventoryItem,
    SandboxLayout,
    SandboxRef,
    SandboxSpec,
    SandboxUnavailable,
    SandboxUnsupported,
    SandboxUser,
)

logger = logging.getLogger(__name__)

DRIVER_NAME = "host"
_HELPER = Path(__file__).resolve().parents[1] / "helper" / "agentos_cmd.py"
_LABELS_FILE = "labels.json"


class HostSandboxDriver:
    """SandboxDriver 的本机实现。"""

    def __init__(self, root: Path, *, log_max_bytes: int, helper_timeout_seconds: int) -> None:
        self._root = root
        self._log_max_bytes = log_max_bytes
        self._helper_timeout_seconds = helper_timeout_seconds
        logger.warning(
            "沙箱驱动为 host：命令在本机以后端用户身份执行，没有隔离，只读档位只靠命令静态校验；仅用于开发",
            extra={"sandbox_root": str(root)},
        )

    @property
    def name(self) -> str:
        return DRIVER_NAME

    @property
    def capabilities(self) -> DriverCapabilities:
        return DriverCapabilities(
            isolated=False,
            pause=False,
            fs_snapshot=False,
            egress_update=False,
            inventory=True,
            user_switch=False,
        )

    def _dir(self, external_id: str) -> Path:
        return self._root / external_id

    def layout(self, ref: SandboxRef) -> SandboxLayout:
        base = self._dir(ref.external_id)
        return SandboxLayout(
            workspace=str(base / "workspace"),
            commands=str(base / "cmd"),
            skills=str(base / "skills"),
            tmp=str(base / "tmp"),
        )

    # ---- 生命周期 ----

    async def ensure_volume(self, volume_id: str, *, create: bool) -> None:
        raise SandboxUnsupported("host 驱动不支持持久卷")

    async def destroy_volume(self, volume_id: str) -> None:
        raise SandboxUnsupported("host 驱动不支持持久卷")

    async def create(self, spec: SandboxSpec, *, from_snapshot: str | None = None) -> SandboxRef:
        if spec.volume_id is not None:
            raise SandboxUnsupported("host 驱动不支持挂载持久卷")
        if from_snapshot is not None:
            raise SandboxUnsupported("host 驱动不支持从快照恢复")
        external_id = uuid4().hex
        base = self._dir(external_id)

        def make() -> None:
            for name in ("workspace", "cmd", "skills", "tmp"):
                (base / name).mkdir(parents=True, exist_ok=False)
            (base / _LABELS_FILE).write_text(
                json.dumps(spec.label_map(), ensure_ascii=False), encoding="utf-8"
            )

        await asyncio.to_thread(make)
        return SandboxRef(DRIVER_NAME, external_id)

    async def resume(self, ref: SandboxRef) -> SandboxRef:
        exists = await asyncio.to_thread(self._dir(ref.external_id).is_dir)
        if not exists:
            raise SandboxGone(f"沙箱目录已不存在: {ref.external_id}")
        return ref

    async def resume_workspace(self, ref: SandboxRef) -> SandboxRef:
        raise SandboxUnsupported("host 驱动不支持持久卷")

    async def destroy(self, ref: SandboxRef) -> None:
        base = self._dir(ref.external_id)
        if not await asyncio.to_thread(base.is_dir):
            return
        # 先停掉还在跑的命令，免得删了目录进程还在本机跑。
        listed = await self._helper(ref, ["list"])
        for item in listed.get("commands", []):
            if item.get("state") == "running":
                with contextlib.suppress(SandboxUnavailable):
                    await self._helper(ref, codec.stop_args(UUID(item["id"]), reason="requested"))
        await asyncio.to_thread(shutil.rmtree, base, True)

    async def snapshot_fs(self, ref: SandboxRef) -> str:
        raise SandboxUnsupported("host 驱动不支持快照")

    async def delete_snapshot(self, snapshot_id: str) -> None:
        raise SandboxUnsupported("host 驱动不支持快照")

    async def update_egress(self, ref: SandboxRef, egress: EgressPolicy) -> None:
        raise SandboxUnsupported("host 驱动不支持出口策略")

    async def inventory(
        self, labels: Mapping[str, str], *, include_unknown: bool = False
    ) -> list[SandboxInventoryItem]:
        def scan() -> list[SandboxInventoryItem]:
            items: list[SandboxInventoryItem] = []
            if not self._root.is_dir():
                return items
            for entry in sorted(self._root.iterdir()):
                label_file = entry / _LABELS_FILE
                if not label_file.is_file():
                    continue
                found = json.loads(label_file.read_text(encoding="utf-8"))
                if all(found.get(key) == value for key, value in labels.items()):
                    items.append(
                        SandboxInventoryItem(entry.name, "running", tuple(sorted(found.items())))
                    )
            return items

        return await asyncio.to_thread(scan)

    # ---- 命令 ----

    async def _helper(self, ref: SandboxRef, args: Sequence[str]) -> dict[str, Any]:
        root = self.layout(ref).commands
        result = await self._run(
            [sys.executable, str(_HELPER), *codec.with_root(root, args)],
            cwd=str(self._dir(ref.external_id)),
            deadline_seconds=self._helper_timeout_seconds,
        )
        return codec.parse(result.stdout)

    async def start_command(self, ref: SandboxRef, spec: CommandSpec) -> CommandProgress:
        await self.resume(ref)
        payload = await self._helper(
            ref, codec.start_args(spec, run_as=None, log_max_bytes=self._log_max_bytes)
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
        await self.resume(ref)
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
        await self.resume(ref)
        return await self._run(argv, cwd=cwd, deadline_seconds=deadline_seconds)

    async def _run(self, argv: Sequence[str], *, cwd: str, deadline_seconds: int) -> ExecResult:
        # 最小环境变量：不把后端的密钥、数据库连接串带给子进程。
        env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "LANG": os.environ.get("LANG", "C.UTF-8"),
            "HOME": os.environ.get("HOME", ""),
        }
        try:
            process = await asyncio.create_subprocess_exec(
                *argv,
                cwd=cwd,
                env=env,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                start_new_session=True,
            )
        except (OSError, ValueError) as exc:
            raise SandboxUnavailable(f"启动本机进程失败: {exc}") from exc
        try:
            stdout, stderr = await asyncio.wait_for(process.communicate(), deadline_seconds)
        except TimeoutError as exc:
            with contextlib.suppress(ProcessLookupError):
                process.kill()
            await process.wait()
            raise SandboxUnavailable(f"命令超过 {deadline_seconds} 秒未结束") from exc
        return ExecResult(
            exit_code=process.returncode if process.returncode is not None else -1,
            stdout=stdout.decode("utf-8", errors="replace"),
            stderr=stderr.decode("utf-8", errors="replace"),
        )

    async def write_files(
        self, ref: SandboxRef, files: Sequence[FileWrite], *, run_as: SandboxUser | None
    ) -> None:
        await self.resume(ref)

        def write() -> None:
            for item in files:
                path = Path(item.path)
                try:
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_bytes(item.data)
                except PermissionError as exc:
                    raise SandboxFileDenied(f"没有权限写入: {item.path}") from exc
                except IsADirectoryError as exc:
                    raise SandboxFileDenied(f"目标是目录: {item.path}") from exc

        await asyncio.to_thread(write)

    async def read_file(
        self, ref: SandboxRef, path: str, *, run_as: SandboxUser, max_bytes: int
    ) -> bytes:
        await self.resume(ref)

        def read() -> bytes:
            target = Path(path)
            if not target.is_file():
                raise SandboxFileNotFound(f"文件不存在或不是普通文件: {path}")
            size = target.stat().st_size
            if size > max_bytes:
                raise SandboxFileTooLarge(f"文件 {path} 有 {size} 字节，超过上限 {max_bytes}")
            try:
                return target.read_bytes()
            except PermissionError as exc:
                raise SandboxFileDenied(f"没有权限读取: {path}") from exc

        return await asyncio.to_thread(read)

    async def aclose(self) -> None:
        return None
