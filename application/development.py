"""在独立的 Cube 开发沙箱中准备应用，生成与 HMR 隔离的候选预览。"""

import asyncio
import hashlib
import logging
import time
from collections.abc import Awaitable, Callable
from uuid import UUID, uuid7

from application import actions
from harness.app.sandbox import SandboxConfig
from harness.app.sandbox_port import SandboxDriver
from harness.domain.sandbox import (
    CommandProgress,
    CommandSpec,
    CommandState,
    FileWrite,
    OutputCursor,
    SandboxError,
    SandboxGone,
    SandboxRef,
    SandboxUser,
)

logger = logging.getLogger(__name__)

APPLICATION_DIRECTORY = "/workspace/application"
MAX_PREVIEW_BYTES = 32 * 1024 * 1024
type Progress = Callable[[str, SandboxRef | None, UUID | None], Awaitable[None]]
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
    ref: SandboxRef | None,
    command_id: UUID | None,
    source: bytes | None,
    progress: Progress,
    version_id: UUID,
    sdk_version: str,
    sdk_hash: str,
    offline: bool | None = None,
    log_output: LogOutput | None = None,
) -> bytes:
    """优先复用当前版本的沙箱。仅在确认丢失时重建，连接超时不能视为丢失。"""
    capabilities = driver.capabilities
    if driver.name != "cube" or not capabilities.isolated or not capabilities.user_switch:
        raise DevelopmentError("sandbox_unsupported", "应用开发需要支持用户隔离的 Cube 沙箱")
    if ref is not None:
        if ref.driver != driver.name:
            raise DevelopmentError("sandbox_driver_mismatch", "应用沙箱与当前驱动不匹配")
        try:
            ref = await driver.resume(ref)
            return await _build_preview(
                driver,
                config,
                ref,
                command_id,
                progress,
                offline=False,
                log_output=log_output,
            )
        except SandboxGone:
            logger.info("应用开发沙箱已丢失，按草稿重建，应用 ID=%s", application_id)

    await progress("creating_sandbox", None, None)
    labels = {
        "agentos-application-deployment": config.deployment_tag,
        "agentos-application": str(application_id),
        "agentos-application-version": str(version_id),
        "agentos-workspace": str(workspace_id),
        "agentos-creation-token": str(token),
    }
    ref = await driver.create(config.spec.labelled(labels))
    try:
        await progress("initializing", ref, None)
    except BaseException:
        # 认领已过期或任务被取消，尚未登记的沙箱由创建方释放。
        try:
            await driver.destroy(ref)
        except SandboxError:
            logger.exception("释放未登记的开发沙箱失败，应用 ID=%s", application_id)
        raise

    sdk = await asyncio.to_thread(actions.sdk_archive, sdk_version)
    if hashlib.sha256(sdk).hexdigest() != sdk_hash:
        raise DevelopmentError("sdk_mismatch", "运行 SDK 与模板发布版不匹配")
    files = [
        FileWrite(
            "/workspace/application.py", (actions.TEMPLATE_ROOT / "application.py").read_bytes()
        ),
        FileWrite("/workspace/runtime-sdk.zip", sdk),
    ]
    if source is not None:
        files.append(FileWrite("/workspace/source.zip", source))
    await driver.write_files(ref, files, run_as=None)
    # 管理身份只在全新镜像上初始化目录和权限，后续所有项目命令均降权。
    result = await driver.exec(
        ref,
        [
            "python3",
            "-I",
            "/workspace/application.py",
            "prepare",
            str(application_id),
            str(version_id),
            sdk_version,
        ],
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
    return await _build_preview(
        driver,
        config,
        ref,
        None,
        progress,
        offline=source is None if offline is None else offline,
        log_output=log_output,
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


async def _ensure_vite(
    driver: SandboxDriver,
    config: SandboxConfig,
    ref: SandboxRef,
    command_id: UUID | None,
    progress: Progress,
    log_output: LogOutput | None,
) -> UUID:
    if command_id is not None:
        await progress("starting_dev_server", ref, command_id)
        if await _vite_ready(driver, ref, command_id, config.exec_timeout_seconds, log_output):
            return command_id
        status = await driver.inspect_command(ref, command_id)
        if status is not None and not status.state.terminal:
            await driver.stop_command(ref, command_id, reason="requested")

    spec = CommandSpec(
        command_id=uuid7(),
        script="deno task dev",
        cwd=APPLICATION_DIRECTORY,
        run_as=SandboxUser.AGENT,
        timeout_seconds=config.max_timeout_seconds,
    )
    # 先登记命令 ID，启动后进程中断时其他节点依然能找回开发服务器。
    await progress("starting_dev_server", ref, spec.command_id)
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
    return spec.command_id


async def _build_preview(
    driver: SandboxDriver,
    config: SandboxConfig,
    ref: SandboxRef,
    command_id: UUID | None,
    progress: Progress,
    *,
    offline: bool,
    log_output: LogOutput | None,
) -> bytes:
    await progress("installing_dependencies", ref, command_id)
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
    command_id = await _ensure_vite(driver, config, ref, command_id, progress, log_output)
    await progress("checking", ref, command_id)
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

    await progress("building_frontend", ref, command_id)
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
    await progress("packaging", ref, command_id)
    await _run_step(
        driver,
        ref,
        config,
        "python3 -I /workspace/application.py pack",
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
