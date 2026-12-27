"""在不挂载开发卷的独立 Cube 中核验已保存草稿。"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import PurePosixPath
from uuid import UUID, uuid7

from application import actions
from application.build_types import VerificationSnapshot
from application.development import APPLICATION_DIRECTORY, DevelopmentError, initialize_project
from application.sandbox_assets import CONTROL, runtime_files
from application.workspace_actions import run_workspace_command
from core.errors import AgentException
from harness.app.sandbox import SandboxConfig
from harness.app.sandbox_port import SandboxDriver
from harness.domain.sandbox import (
    CommandSpec,
    CommandState,
    CommandView,
    ExecResult,
    FileWrite,
    SandboxError,
    SandboxRef,
    SandboxUnsupported,
    SandboxUser,
    resolve_path,
)
from harness.domain.tool import ToolCallKey
from sandbox.schemas import VerificationCommand

logger = logging.getLogger(__name__)

# 仅在独占的新镜像上执行，且先于任何工程命令。只移交镜像缓存和产物目录，
# 不让验收用户持有任何源码文件或父目录的写权限。
_PREPARE_READER = """\
import os
import pwd
import subprocess
from pathlib import Path

agent = pwd.getpwnam("agent")
reader = pwd.getpwnam("agent-ro")
if (
    reader.pw_uid in (0, agent.pw_uid)
    or not reader.pw_gid
    or agent.pw_gid in os.getgrouplist("agent-ro", reader.pw_gid)
):
    raise RuntimeError("验收身份未隔离")
for name in ("node_modules", "dist", ".vite", ".deno", "/tmp/agentos-verification"):
    path = Path(name)
    path.mkdir(exist_ok=name.startswith("/tmp/"))
    os.chown(path, reader.pw_uid, reader.pw_gid)
command = [
    "/usr/bin/chown", "-R", f"{reader.pw_uid}:{reader.pw_gid}", "/var/cache/agentos/deno"
]
subprocess.run(command, check=True)
"""


@dataclass
class VerificationSandbox:
    driver: SandboxDriver
    config: SandboxConfig
    ref: SandboxRef
    project: str
    commands: list[VerificationCommand] = field(default_factory=list)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    interrupted: bool = False

    def disk(self, call: ToolCallKey) -> VerificationDisk:
        """每次调用独立绑定账本键，避免并发覆盖。"""
        return VerificationDisk(self, call)


@asynccontextmanager
async def verification_sandbox(
    driver: SandboxDriver,
    config: SandboxConfig,
    snapshot: VerificationSnapshot,
    *,
    workspace_id: UUID,
    turn_id: UUID | None = None,
) -> AsyncIterator[VerificationSandbox]:
    capabilities = driver.capabilities
    if driver.name != "cube" or not capabilities.isolated or not capabilities.user_switch:
        raise SandboxUnsupported("应用验收需要支持用户隔离的 Cube 沙箱")
    files = await asyncio.to_thread(
        runtime_files, snapshot.sdk_version, snapshot.sdk_hash, snapshot.protected_files
    )
    helper = (actions.TEMPLATE_ROOT / "development_workspace.py").read_bytes()
    files.append(FileWrite(f"{CONTROL}/development_workspace.py", helper))
    files.append(FileWrite(f"{CONTROL}/source.zip", snapshot.source))
    labels = {
        "agentos-verification-deployment": config.deployment_tag,
        "agentos-application-version": str(snapshot.version_id),
        "agentos-workspace": str(workspace_id),
    }
    if turn_id is not None:
        # 同一次清单扫描可识别验收孤儿，归属按父回合判断，绝不借用会话沙箱行。
        labels["agentos-deployment"] = config.deployment_tag
        labels["agentos-verification-turn"] = str(turn_id)
    spec = replace(config.spec, volume_id=None, labels=()).labelled(labels)
    ref = await driver.create(spec)
    try:
        await initialize_project(
            driver, config, ref, files, snapshot.application_id, snapshot.version_id,
            snapshot.sdk_version,
        )
        command = ["python3", "-I", "-S", "-c", _PREPARE_READER]
        result = await driver.exec(
            ref, command, run_as=None, cwd=APPLICATION_DIRECTORY,
            deadline_seconds=config.default_timeout_seconds,
        )
        if result.exit_code:
            raise DevelopmentError("verification_setup_failed", "应用验收只读环境初始化失败")
        online = spec.egress.allow_internet or spec.egress.allow_out
        install = CommandSpec(
            command_id=uuid7(),
            script="deno install --frozen" if online else "deno install --cached-only --frozen",
            cwd=APPLICATION_DIRECTORY,
            run_as=SandboxUser.AGENT_RO,
            timeout_seconds=config.default_timeout_seconds,
        )
        view = await run_workspace_command(
            driver, ref, install, output_limit=config.output_limit_chars
        )
        if view.state != CommandState.EXITED or view.exit_code != 0:
            raise DevelopmentError("verification_install_failed", "应用验收依赖准备失败，请核对构建诊断")
        project = f"/workspace/{snapshot.application_id}/{snapshot.version_id}/application_source"
        sandbox = VerificationSandbox(driver, config, ref, project)
        yield sandbox
        if sandbox.interrupted:
            raise DevelopmentError("verification_interrupted", "验收命令异常中断，请重新验收")
    finally:
        try:
            await driver.destroy(ref)
        except SandboxError:
            logger.exception("释放独立验收沙箱失败，沙箱 ID=%s", ref.external_id)


@dataclass(frozen=True)
class VerificationDisk:
    sandbox: VerificationSandbox
    call: ToolCallKey

    def reset_notice(self) -> str | None:
        """独立副本随本次派发销毁，验收途中不会切换工程。"""
        return None

    def _path(self, path: str) -> str:
        if ".." in PurePosixPath(path).parts or "\\" in path or ":" in path:
            raise AgentException.message("请使用验收工程内的路径", status_code=422)
        normalized = PurePosixPath(resolve_path(path, APPLICATION_DIRECTORY))
        for root in (APPLICATION_DIRECTORY, self.sandbox.project):
            if not normalized.is_relative_to(root):
                continue
            relative = normalized.relative_to(root)
            # 可写的依赖和输出目录中可能含有链接，文件工具仅开放静态源码。
            if relative.parts and relative.parts[0] in {"node_modules", "dist", ".vite", ".deno"}:
                break
            return str(PurePosixPath(APPLICATION_DIRECTORY) / relative)
        raise AgentException.message("只能访问本次验收的工程源码", status_code=403)

    async def read_file(self, path: str) -> bytes:
        box = self.sandbox
        return await box.driver.read_file(
            box.ref, self._path(path), run_as=SandboxUser.AGENT_RO,
            max_bytes=box.config.file_max_bytes,
        )

    async def write_file(self, path: str, data: bytes) -> str:
        raise AgentException.message("验收副本的源码只读", status_code=403)

    async def run_short(self, argv: Sequence[str], *, cwd: str | None = None) -> ExecResult:
        if list(argv[:2]) != ["python3", "-c"] or cwd is not None:
            raise AgentException.message("验收工程仅允许内置搜索程序", status_code=403)
        box = self.sandbox
        command = ["python3", "-I", "-S", "-c", *argv[2:], box.project]
        return await box.driver.exec(
            box.ref, command, run_as=SandboxUser.AGENT_RO, cwd=APPLICATION_DIRECTORY,
            deadline_seconds=box.config.exec_timeout_seconds,
        )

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
        if background:
            raise AgentException.message("应用验收仅允许前台命令", status_code=403)
        box = self.sandbox
        # 验收逐行核对原始输出，避免 Deno 的 ANSI 控制字符被模型抄录时丢失。
        environment = {"NO_COLOR": "1", **(env or {})}
        spec = CommandSpec(
            command_id=uuid7(),
            script=script,
            cwd=self._path(cwd or "."),
            run_as=SandboxUser.AGENT_RO,
            timeout_seconds=box.config.timeout_for(timeout_seconds),
            stdin=stdin,
            env=tuple(environment.items()),
        )
        started_at = datetime.now(UTC)
        # 未能确认清场的沙箱不能再运行后续命令或提供通过凭证。
        box.interrupted = True
        view = await run_workspace_command(
            box.driver, box.ref, spec, output_limit=box.config.output_limit_chars
        )
        box.interrupted = False
        record = VerificationCommand(self.call, spec.cwd, view, started_at, datetime.now(UTC))
        box.commands.append(record)
        return view
