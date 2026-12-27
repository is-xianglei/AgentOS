"""应用开发卷的 Cube 操作。沙箱和卷的所有权、写入互斥由调用方管理。"""

import asyncio
import hashlib
import logging
import re
import time
from uuid import UUID, uuid4

from application import actions
from application.runtime_versions import RUNTIME_SDK_VERSIONS
from application.sandbox_assets import CONTROL, runtime_files
from core.errors import AgentException
from harness.app.sandbox import command_outcome
from harness.app.sandbox_port import SandboxDriver
from harness.domain.sandbox import (
    SANDBOX_VOLUME_ROOT,
    CommandSpec,
    CommandState,
    CommandView,
    ExecResult,
    FileWrite,
    OutputCursor,
    SandboxError,
    SandboxFileDenied,
    SandboxFileNotFound,
    SandboxFileTooLarge,
    SandboxRef,
    SandboxUnavailable,
    SandboxUnsupported,
    SandboxUser,
)

logger = logging.getLogger(__name__)

WORKSPACE_DIRECTORY = "/workspace/application"
WORKSPACE_PROJECT = f"{SANDBOX_VOLUME_ROOT}/draft/project"
_HELPER = f"{CONTROL}/development_workspace.py"
_CLEANUP_TIMEOUT = 10


def _require_cube(driver: SandboxDriver, ref: SandboxRef) -> None:
    capabilities = driver.capabilities
    if (
        driver.name != "cube"
        or ref.driver != driver.name
        or not capabilities.isolated
        or not capabilities.user_switch
    ):
        raise SandboxUnsupported("应用开发需要支持用户隔离的 Cube 沙箱")


async def _run_helper(
    driver: SandboxDriver, ref: SandboxRef, *args: str, timeout: int,
) -> ExecResult:
    """Cube 短命令先运行登录脚本。使用管理入口启动固定助手，助手在访问工程前降权。"""
    command = ["python3", "-I", "-S", _HELPER, *args]
    return await driver.exec(ref, command, run_as=None, cwd="/", deadline_seconds=timeout)


async def prepare_workspace(
    driver: SandboxDriver,
    ref: SandboxRef,
    *,
    version_id: UUID,
    source: bytes | None,
    sdk_version: str,
    sdk_hash: str,
    protected_files: tuple[str, ...],
    timeout: int,
) -> None:
    """只在新沙箱中安装可信脚本。已经初始化的卷重挂时保留尚未保存的改动。"""
    _require_cube(driver, ref)
    files = await asyncio.to_thread(runtime_files, sdk_version, sdk_hash, protected_files)
    helper = (actions.TEMPLATE_ROOT / "development_workspace.py").read_bytes()
    files.append(FileWrite(_HELPER, helper))
    mode = "restore"
    if source is not None:
        await actions.validate_source(source)
        files.append(FileWrite(f"{CONTROL}/source.zip", source))
        mode = "initialize"
    await driver.write_files(ref, files, run_as=None)
    runtime_version = RUNTIME_SDK_VERSIONS[sdk_version]
    result = await _run_helper(
        driver, ref, "prepare", str(version_id), runtime_version, mode, timeout=timeout
    )
    if result.exit_code:
        logger.error(
            "应用开发卷初始化失败，草稿 ID=%s，模式=%s，退出码=%s",
            version_id,
            mode,
            result.exit_code,
        )
        raise SandboxUnavailable("无法验证应用开发卷，请检查挂载、草稿版本标记和文件权限")


async def workspace_status(driver: SandboxDriver, ref: SandboxRef, *, timeout: int) -> str:
    """复用前核实本地目录与依赖标记。旧助手对未知命令返回 12，需要二次确认。"""
    _require_cube(driver, ref)
    result = await _run_helper(driver, ref, "status", timeout=timeout)
    status = result.stdout.strip()
    if result.exit_code == 0 and status in {"ready", "missing", "invalid", "failed"}:
        return status
    if result.exit_code == 12:
        probe = await driver.exec(
            ref, ["test", "!", "-e", "/workspace/generated"],
            run_as=None, cwd="/", deadline_seconds=timeout,
        )
        if probe.exit_code == 0:
            return "legacy"
    raise SandboxUnavailable("无法核对沙箱本地生成目录")


async def prepare_dependencies(
    driver: SandboxDriver, ref: SandboxRef, *, offline: bool, timeout: int,
) -> bool:
    """安装失败仍允许编辑有误的清单。命令状态未知时保留工作区的中断恢复语义。"""
    mode = "offline" if offline else "online"
    spec = CommandSpec(
        command_id=uuid4(),
        script=f"python3 -I -S {_HELPER} dependencies {mode}",
        cwd="/",
        run_as=SandboxUser.AGENT,
        timeout_seconds=timeout,
    )
    result = await run_workspace_command(driver, ref, spec, output_limit=1024)
    if result.state == CommandState.EXITED and result.exit_code == 0:
        return True
    logger.warning(
        "开发沙箱准备依赖失败，沙箱 ID=%s，命令 ID=%s，状态=%s，退出码=%s，离线=%s",
        ref.external_id, spec.command_id, result.state, result.exit_code, offline,
    )
    return False


async def check_workspace_path(
    driver: SandboxDriver,
    ref: SandboxRef,
    path: str,
    *,
    write: bool,
    timeout: int,
) -> None:
    """逐层检查路径。文件读写须与本检查共用一次沙箱占用，防止中途替换链接。"""
    _require_cube(driver, ref)
    mode = "write" if write else "read"
    result = await _run_helper(driver, ref, "check", path, mode, timeout=timeout)
    if result.exit_code == 14:
        raise SandboxFileNotFound("应用文件不存在")
    if result.exit_code == 12:
        raise SandboxFileDenied("应用路径无效、包含链接或文件受保护")
    if result.exit_code:
        raise SandboxUnavailable("无法核对应用开发卷，请检查挂载和文件权限")


async def _discard_temporary_file(
    driver: SandboxDriver, ref: SandboxRef, path: str, timeout: int,
) -> None:
    """临时文件位于可回收的沙箱磁盘，清理失败不改变原始操作结果。"""
    try:
        result = await _run_helper(driver, ref, "discard", path, timeout=timeout)
        if result.exit_code:
            logger.warning("清理开发沙箱临时文件失败，路径=%s，退出码=%s", path, result.exit_code)
    except SandboxError:
        logger.exception("清理开发沙箱临时文件失败，路径=%s", path)


async def write_workspace_file(
    driver: SandboxDriver,
    ref: SandboxRef,
    path: str,
    data: bytes,
    *,
    timeout: int,
) -> None:
    """上传至沙箱私有暂存目录，再由普通用户在持久卷内原子替换目标文件。"""
    _require_cube(driver, ref)
    if len(data) > actions.MAX_EDITABLE_FILE_BYTES:
        raise SandboxFileTooLarge("应用文件超过 2 MiB")
    token = uuid4().hex
    staged = f"{CONTROL}/workspace-input/{token}"
    digest = hashlib.sha256(data).hexdigest()
    try:
        await driver.write_files(ref, [FileWrite(staged, data)], run_as=SandboxUser.AGENT)
        result = await _run_helper(driver, ref, "write", path, token, digest, timeout=timeout)
        if result.exit_code == 12:
            raise SandboxFileDenied("应用路径无效、包含链接或文件受保护")
        if result.exit_code:
            raise SandboxUnavailable("写入应用文件失败，请检查挂载和文件权限")
    finally:
        await _discard_temporary_file(driver, ref, staged, timeout)


async def workspace_digest(
    driver: SandboxDriver, ref: SandboxRef, *, timeout: int,
) -> str | None:
    """只在沙箱内计算可保存源码的摘要，校验未通过时不能认定文件未发生变化。"""
    _require_cube(driver, ref)
    result = await _run_helper(driver, ref, "digest", timeout=timeout)
    if result.exit_code in (11, 12, 14):
        return None
    digest = result.stdout.strip()
    if result.exit_code or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise SandboxUnavailable("无法核对应用源码摘要，请检查挂载和文件权限")
    return digest


async def snapshot_workspace(
    driver: SandboxDriver,
    ref: SandboxRef,
    *,
    timeout: int,
) -> bytes:
    """以普通用户读取工程，保存服务仍须按模板核对保护文件及草稿编辑序号。"""
    _require_cube(driver, ref)
    token = uuid4().hex
    path = f"{CONTROL}/workspace-input/{token}.zip"
    result = await _run_helper(driver, ref, "snapshot", token, timeout=timeout)
    if result.exit_code == 11:
        raise AgentException.message("打包期间源码发生变化，请重新保存", status_code=409)
    if result.exit_code == 12:
        raise AgentException.message(
            "应用源码快照无效，请检查 package.json、文件大小、路径及链接",
            status_code=422,
        )
    if result.exit_code:
        raise SandboxUnavailable("无法读取应用开发卷，请检查持久卷状态及文件权限")
    try:
        return await driver.read_file(
            ref, path, run_as=SandboxUser.AGENT, max_bytes=actions.MAX_SOURCE_BYTES
        )
    finally:
        await _discard_temporary_file(driver, ref, path, timeout)


async def run_workspace_command(
    driver: SandboxDriver,
    ref: SandboxRef,
    spec: CommandSpec,
    *,
    output_limit: int,
) -> CommandView:
    """等待应用命令结束，清理派生进程后再交还沙箱。执行异常时由调用方隔离旧沙箱。"""
    _require_cube(driver, ref)
    if not isinstance(spec.run_as, SandboxUser):
        raise SandboxUnsupported("应用命令只能使用沙箱普通用户")
    command_id = spec.command_id
    deadline = time.monotonic() + spec.timeout_seconds + _CLEANUP_TIMEOUT
    try:
        progress = await driver.start_command(ref, spec)
        interval = 0.2
        while not progress.state.terminal:
            if time.monotonic() >= deadline:
                raise SandboxUnavailable("应用命令超时后仍未确认停止")
            await asyncio.sleep(interval)
            interval = min(interval * 2, 2)
            current = await driver.inspect_command(ref, command_id)
            if current is None:
                raise SandboxUnavailable("无法确认应用命令状态")
            progress = current
        # 常规命令助手允许脚本退出后留下进程，开发卷交给其他会话前必须先清场。
        result = await _run_helper(
            driver, ref, "cleanup", spec.run_as.value, timeout=_CLEANUP_TIMEOUT
        )
        if result.exit_code:
            raise SandboxUnavailable("无法确认应用命令的后台进程已停止")
        progress = await driver.poll_command(
            ref, command_id, OutputCursor(), max_bytes=output_limit * 4, tail=True
        )
        if not progress.state.terminal:
            raise SandboxUnavailable("应用命令尚未停止")
    except BaseException:
        try:
            await driver.stop_command(ref, command_id, reason="turn_cancelled")
        except SandboxError:
            logger.exception("中止应用命令失败，命令 ID=%s", command_id)
        raise
    outcome = command_outcome(progress, output_limit)
    return CommandView(
        command_id=command_id,
        command=spec.script,
        state=outcome.state,
        exit_code=outcome.exit_code,
        stop_reason=outcome.stop_reason,
        background=False,
        timeout_seconds=spec.timeout_seconds,
        stdout=outcome.stdout_tail,
        stderr=outcome.stderr_tail,
        omitted_bytes=outcome.omitted_bytes,
        cursor=outcome.cursor,
    )
