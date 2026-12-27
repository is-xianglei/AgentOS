"""在独立的 Cube 开发沙箱中准备应用，生成与 HMR 隔离的候选预览。"""

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from uuid import UUID, uuid7

from application.runtime_versions import RUNTIME_SDK_VERSIONS
from application.sandbox_assets import CONTROL, runtime_files
from harness.app.sandbox import SandboxConfig
from harness.app.sandbox_port import SandboxDriver
from harness.domain.sandbox import (
    CommandProgress,
    CommandSpec,
    CommandState,
    FileWrite,
    OutputCursor,
    SandboxError,
    SandboxMisconfigured,
    SandboxRef,
    SandboxUser,
)

logger = logging.getLogger(__name__)

APPLICATION_DIRECTORY = "/workspace/application"
MAX_PREVIEW_BYTES = 32 * 1024 * 1024
type Progress = Callable[[str, SandboxRef | None], Awaitable[None]]
type LogOutput = Callable[[str, UUID, CommandProgress], Awaitable[None]]
_LOG_POLL_BYTES = 64 * 1024
_DIAGNOSTIC_OUTPUT_CHARS = 32_000

# 从沙箱内直连，不向浏览器暴露数据面凭据。镜像已有 python3，探活不依赖项目依赖。
_PROBE = """\
import http.client
import sys

connection = http.client.HTTPConnection("127.0.0.1", 5173, timeout=1)
try:
    connection.request("GET", "/")
    response = connection.getresponse()
    sys.exit(0 if response.status == 200 and response.read(1) else 1)
except (OSError, http.client.HTTPException):
    sys.exit(1)
finally:
    connection.close()
"""


class DevelopmentError(Exception):
    """可向开发者展示的阶段错误及有界命令输出。"""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        phase: str | None = None,
        stdout: str = "",
        stderr: str = "",
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.phase = phase
        self.stdout = stdout
        self.stderr = stderr


async def prepare_development(
    driver: SandboxDriver,
    config: SandboxConfig,
    *,
    application_id: UUID,
    workspace_id: UUID,
    token: UUID,
    source: bytes,
    progress: Progress,
    version_id: UUID,
    sdk_version: str,
    sdk_hash: str,
    protected_files: tuple[str, ...],
    log_output: LogOutput | None = None,
) -> bytes:
    """每次构建使用全新实例，只装入已保存的完整工程和对应的 SDK。"""
    capabilities = driver.capabilities
    if driver.name != "cube" or not capabilities.isolated or not capabilities.user_switch:
        raise DevelopmentError("sandbox_unsupported", "应用开发需要支持用户隔离的 Cube 沙箱")
    egress = config.spec.egress
    offline = not (egress.allow_internet or egress.allow_out)
    try:
        files = await asyncio.to_thread(runtime_files, sdk_version, sdk_hash, protected_files)
    except SandboxMisconfigured as exc:
        raise DevelopmentError("runtime_assets_invalid", exc.message) from exc
    files.append(FileWrite(f"{CONTROL}/source.zip", source))
    await progress("creating_sandbox", None)
    labels = {
        "agentos-application-deployment": config.deployment_tag,
        "agentos-application": str(application_id),
        "agentos-application-version": str(version_id),
        "agentos-workspace": str(workspace_id),
        "agentos-creation-token": str(token),
    }
    ref = await driver.create(config.spec.labelled(labels))
    try:
        await progress("initializing", ref)
    except BaseException:
        # 认领已过期或任务被取消，尚未登记的沙箱由创建方释放。
        try:
            await driver.destroy(ref)
        except SandboxError:
            logger.exception("释放未登记的开发沙箱失败，应用 ID=%s", application_id)
        raise

    await initialize_project(driver, config, ref, files, application_id, version_id, sdk_version)
    return await _build_preview(
        driver,
        config,
        ref,
        progress,
        offline=offline,
        log_output=log_output,
    )


async def initialize_project(
    driver: SandboxDriver,
    config: SandboxConfig,
    ref: SandboxRef,
    files: list[FileWrite],
    application_id: UUID,
    version_id: UUID,
    sdk_version: str,
) -> None:
    """构建与独立验收用同一入口解包已保存的源码、安装 SDK 并保护平台文件。"""
    await driver.write_files(ref, files, run_as=None)
    # 管理身份只在全新镜像上初始化目录和权限，后续所有项目命令均降权。
    command = [
        "python3",
        "-I",
        "-S",
        f"{CONTROL}/application.py",
        "prepare",
        str(application_id),
        str(version_id),
        RUNTIME_SDK_VERSIONS[sdk_version],
    ]
    result = await driver.exec(
        ref,
        command,
        run_as=None,
        cwd="/workspace",
        deadline_seconds=config.exec_timeout_seconds,
    )
    if result.exit_code != 0:
        raise DevelopmentError(
            "initialization_failed",
            "应用源码初始化失败，请检查模板与受保护文件",
            phase="initializing",
        )


async def _run_step(
    driver: SandboxDriver,
    ref: SandboxRef,
    config: SandboxConfig,
    script: str,
    error_code: str,
    message: str,
    phase: str,
    log_output: LogOutput | None,
) -> None:
    """用命令助手限制构建时长和日志大小，避免把项目的任意输出完整载入后端。"""
    spec = CommandSpec(
        command_id=uuid7(),
        script=script,
        cwd=APPLICATION_DIRECTORY,
        run_as=SandboxUser.AGENT,
        timeout_seconds=config.default_timeout_seconds,
    )
    await driver.start_command(ref, spec)
    deadline = time.monotonic() + spec.timeout_seconds + config.exec_timeout_seconds
    interval = 0.2
    status: CommandProgress | None = None
    stdout = ""
    stderr = ""
    while time.monotonic() < deadline:
        # 终态也可能有一整页未读输出。只补取一次尾部，由游标统计跳过的字节。
        fetch_tail = status is not None and status.state.terminal
        status = await driver.poll_command(
            ref,
            spec.command_id,
            status.cursor if status is not None else OutputCursor(),
            max_bytes=_LOG_POLL_BYTES,
            tail=fetch_tail,
        )
        if log_output is not None and (status.stdout or status.stderr or status.omitted_bytes):
            await log_output(phase, spec.command_id, status)
        separator = "\n" if status.omitted_bytes else ""
        stdout = (stdout + separator + status.stdout)[-_DIAGNOSTIC_OUTPUT_CHARS:]
        stderr = (stderr + separator + status.stderr)[-_DIAGNOSTIC_OUTPUT_CHARS:]
        if status.state.terminal:
            if fetch_tail or not status.remaining_bytes:
                break
            continue
        await asyncio.sleep(interval)
        interval = min(interval * 2, 2.0)
    if status and status.state == CommandState.EXITED and status.exit_code == 0:
        return
    logger.warning("应用开发命令失败，阶段错误码=%s，命令 ID=%s", error_code, spec.command_id)
    raise DevelopmentError(
        error_code,
        message,
        phase=phase,
        stdout=stdout,
        stderr=stderr,
    )


async def _vite_ready(
    driver: SandboxDriver,
    ref: SandboxRef,
    command_id: UUID,
    timeout: int,
    log_output: LogOutput | None,
) -> bool:
    deadline = time.monotonic() + timeout
    cursor = OutputCursor()
    while time.monotonic() < deadline:
        status = await driver.poll_command(
            ref,
            command_id,
            cursor,
            max_bytes=_LOG_POLL_BYTES,
            tail=False,
        )
        cursor = status.cursor
        if log_output is not None and (status.stdout or status.stderr):
            await log_output("starting_dev_server", command_id, status)
        if status.state.terminal:
            return False
        result = await driver.exec(
            ref,
            ["python3", "-I", "-c", _PROBE],
            run_as=SandboxUser.AGENT,
            cwd=APPLICATION_DIRECTORY,
            deadline_seconds=timeout,
        )
        if result.exit_code == 0:
            return True
        await asyncio.sleep(0.3)
    return False


async def _start_vite(
    driver: SandboxDriver,
    config: SandboxConfig,
    ref: SandboxRef,
    progress: Progress,
    log_output: LogOutput | None,
) -> None:
    spec = CommandSpec(
        command_id=uuid7(),
        script="deno task dev",
        cwd=APPLICATION_DIRECTORY,
        run_as=SandboxUser.AGENT,
        timeout_seconds=config.max_timeout_seconds,
    )
    await progress("starting_dev_server", ref)
    status = await driver.start_command(ref, spec)
    if status.state.terminal or not await _vite_ready(
        driver, ref, spec.command_id, config.exec_timeout_seconds, log_output
    ):
        output = await driver.poll_command(
            ref,
            spec.command_id,
            OutputCursor(),
            max_bytes=_LOG_POLL_BYTES,
            tail=True,
        )
        if status.state.terminal and log_output is not None:
            await log_output("starting_dev_server", spec.command_id, output)
        raise DevelopmentError(
            "dev_server_failed",
            "Vite 开发服务器启动失败",
            phase="starting_dev_server",
            stdout=output.stdout[-_DIAGNOSTIC_OUTPUT_CHARS:],
            stderr=output.stderr[-_DIAGNOSTIC_OUTPUT_CHARS:],
        )


async def _build_preview(
    driver: SandboxDriver,
    config: SandboxConfig,
    ref: SandboxRef,
    progress: Progress,
    *,
    offline: bool,
    log_output: LogOutput | None,
) -> bytes:
    await progress("installing_dependencies", ref)
    install = "deno install --cached-only --frozen" if offline else "deno install --frozen"
    await _run_step(
        driver,
        ref,
        config,
        install,
        "install_failed",
        "应用依赖安装失败",
        "installing_dependencies",
        log_output,
    )
    await _start_vite(driver, config, ref, progress, log_output)
    await progress("checking", ref)
    await _run_step(
        driver,
        ref,
        config,
        "deno task check",
        "check_failed",
        "应用类型检查失败",
        "checking",
        log_output,
    )

    await progress("building_frontend", ref)
    # 用户正在查看的成功预览已独立保存。清空旧输出，防止空构建复用上次的文件。
    cleanup = await driver.exec(
        ref,
        ["rm", "-rf", "--", "dist", "/workspace/preview.zip"],
        run_as=SandboxUser.AGENT,
        cwd=APPLICATION_DIRECTORY,
        deadline_seconds=config.exec_timeout_seconds,
    )
    if cleanup.exit_code != 0:
        raise DevelopmentError("build_failed", "清理旧构建产物失败", phase="building_frontend")
    await _run_step(
        driver,
        ref,
        config,
        "deno task build",
        "build_failed",
        "应用构建失败",
        "building_frontend",
        log_output,
    )
    await progress("packaging", ref)
    await _run_step(
        driver,
        ref,
        config,
        f"python3 -I -S {CONTROL}/application.py pack",
        "packaging_failed",
        "应用预览打包失败",
        "packaging",
        log_output,
    )
    return await driver.read_file(
        ref,
        "/workspace/preview.zip",
        run_as=SandboxUser.AGENT,
        max_bytes=min(MAX_PREVIEW_BYTES, config.file_max_bytes),
    )
