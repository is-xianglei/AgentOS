"""工具测试用的会话沙箱门面：直接落在本机临时目录上，不经数据库与驱动。

只实现文件与短调用（Read、Write、Edit、Glob、Grep 用到的部分）；短调用在本机真实执行，
所以 Glob、Grep 在沙箱里运行的那段 python3 程序也被真实跑到。命令类方法不在这里，测它们走替身驱动加真实网关。
"""

import asyncio
from collections.abc import Mapping, Sequence
from pathlib import Path
from uuid import UUID

from harness.domain.sandbox import (
    CommandView,
    ExecResult,
    OutputCursor,
    SandboxFileNotFound,
    resolve_path,
)


class LocalSessionSandbox:
    """SessionSandbox 的本机替身：工作区是给定目录。"""

    def __init__(self, workspace: Path) -> None:
        self.workspace = str(workspace)

    async def read_file(self, path: str) -> bytes:
        target = Path(resolve_path(path, self.workspace))
        if not target.is_file():
            raise SandboxFileNotFound(f"文件不存在: {path}")
        return target.read_bytes()

    async def write_file(self, path: str, data: bytes) -> str:
        target = Path(resolve_path(path, self.workspace))
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
        return str(target)

    def reset_notice(self) -> str | None:
        return None

    async def run_short(self, argv: Sequence[str], *, cwd: str | None = None) -> ExecResult:
        process = await asyncio.create_subprocess_exec(
            *argv,
            cwd=resolve_path(cwd or self.workspace, self.workspace),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await process.communicate()
        return ExecResult(process.returncode or 0, stdout.decode(), stderr.decode())

    async def run_command(self, *args: object, **kwargs: object) -> CommandView:
        raise NotImplementedError

    async def command_output(
        self, command_id: UUID, *, offset: OutputCursor | None, wait_seconds: int
    ) -> CommandView:
        raise NotImplementedError

    async def stop_command(self, command_id: UUID) -> CommandView:
        raise NotImplementedError

    async def list_commands(self) -> list[CommandView]:
        raise NotImplementedError

    async def inspect_call(self) -> CommandView | None:
        raise NotImplementedError

    async def ensure_skill(self, name: str, files: Mapping[str, bytes]) -> str:
        raise NotImplementedError
