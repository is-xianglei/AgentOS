"""为一次开发工具调用取得草稿工作区。持久卷跨会话和沙箱重建保留。"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import PurePosixPath
from typing import TYPE_CHECKING
from uuid import uuid4

from application.actions import MAX_EDITABLE_FILE_BYTES, paths_overlap
from application.workspace_actions import (
    WORKSPACE_DIRECTORY,
    WORKSPACE_PROJECT,
    check_workspace_path,
    prepare_dependencies,
    prepare_workspace,
    run_workspace_command,
    snapshot_workspace,
    workspace_digest,
    workspace_status,
    write_workspace_file,
)
from application.workspace_service import WORKSPACE_LEASE, WorkspaceLease, WorkspaceService
from core.errors import AgentException
from database.engine import AsyncSessionLocal
from harness.app.sandbox import SandboxConfig
from harness.app.sandbox_port import SandboxDriver
from harness.domain.sandbox import (
    CommandSpec,
    CommandState,
    CommandView,
    ExecResult,
    SandboxError,
    SandboxFileDenied,
    SandboxFileNotFound,
    SandboxFileTooLarge,
    SandboxGone,
    SandboxPathInvalid,
    SandboxRef,
    SandboxUser,
    resolve_path,
)
from harness.domain.tool import ShellAccess, ToolContext

if TYPE_CHECKING:
    from application.service import ApplicationDevelopmentContext

logger = logging.getLogger(__name__)
_HEARTBEAT_SECONDS = 20


@asynccontextmanager
async def open_workspace(
    ctx: ToolContext, target: ApplicationDevelopmentContext, *, write: bool
) -> AsyncIterator[DevelopmentWorkspace]:
    """先提交调用意图再执行远程操作，避免长命令占住业务事务或与上一条保存自锁。"""
    if ctx.workspace_id is None or ctx.user_id is None or not ctx.is_context_lead:
        raise AgentException.message("仅当前应用开发主线可以使用工作区", status_code=403)
    if write and (ctx.plan_mode or ctx.shell_access != ShellAccess.FULL):
        raise AgentException.message("当前模式不能修改应用工程", status_code=403)
    try:
        driver, config = await ctx.require_sandbox().development_resources()
    except SandboxError as exc:
        raise AgentException.message("无法取得应用开发沙箱，请检查配置", status_code=503) from exc
    capabilities = driver.capabilities
    if driver.name != "cube" or not capabilities.isolated or not capabilities.user_switch:
        raise AgentException.message("应用开发需要支持用户隔离的 Cube 沙箱", status_code=503)
    deadline = asyncio.get_running_loop().time() + WORKSPACE_LEASE.total_seconds()
    async with AsyncSessionLocal.begin() as db:
        lease = await WorkspaceService(db).claim(
            target, ctx.workspace_id, ctx.user_id, ctx.session_id, write=write
        )
    workspace = DevelopmentWorkspace(ctx, target, lease, driver, config)
    timeout = asyncio.timeout_at(deadline)
    completed = False
    try:
        async with timeout:
            heartbeat = asyncio.create_task(_heartbeat(lease, timeout))
            try:
                await workspace.prepare()
                yield workspace
            finally:
                heartbeat.cancel()
                await asyncio.gather(heartbeat, return_exceptions=True)
        completed = True
    except TimeoutError as exc:
        if not timeout.expired():
            raise
        raise AgentException.message(
            "开发工作区续租失败，操作结果待核对，请重新读取工程",
            status_code=409,
            error_code="application_workspace_expired",
        ) from exc
    except (SandboxFileDenied, SandboxFileNotFound, SandboxFileTooLarge, SandboxPathInvalid) as exc:
        raise AgentException.message(exc.message, status_code=422) from exc
    except SandboxError as exc:
        logger.warning("应用开发卷操作失败，工作区 ID=%s，异常类型=%s", lease.id, type(exc).__name__)
        raise AgentException.message(
            "应用开发沙箱或持久卷暂不可用，请检查 Cube 和 JuiceFS 后重试",
            status_code=503,
            error_code="application_workspace_unavailable",
        ) from exc
    finally:
        if not workspace.save_pending:
            try:
                async with AsyncSessionLocal.begin() as db:
                    await WorkspaceService(db).finish(
                        lease, interrupted=workspace.interrupted, unchanged=workspace.unchanged
                    )
            except Exception:
                if completed:
                    raise
                # 失租、删除应用或数据库暂不可达时，保留原始错误及外部取消语义。
                logger.exception("结束开发工作区操作失败，工作区 ID=%s", lease.id)


async def _heartbeat(lease: WorkspaceLease, timeout: asyncio.Timeout) -> None:
    """以续租开始时间推算保守截止点，数据库失联时也能中止远程操作。"""
    loop = asyncio.get_running_loop()
    try:
        while True:
            await asyncio.sleep(_HEARTBEAT_SECONDS)
            deadline = loop.time() + WORKSPACE_LEASE.total_seconds()
            async with AsyncSessionLocal.begin() as db:
                await WorkspaceService(db).renew(lease)
            if timeout.expired():
                return
            timeout.reschedule(deadline)
    except Exception:
        logger.exception("应用开发工作区续租失败，工作区 ID=%s", lease.id)
        if not timeout.expired():
            timeout.reschedule(loop.time())


async def _destroy_instances(
    driver: SandboxDriver, volume_id: str, ref: SandboxRef | None
) -> None:
    """先隔离旧写者，再处理创建已成功但登记前中断的孤儿实例。"""
    if ref is not None:
        await driver.destroy(ref)
    labels = {"agentos-draft-volume": volume_id}
    for item in await driver.inventory(labels, include_unknown=True):
        if ref is None or item.external_id != ref.external_id:
            await driver.destroy(SandboxRef(driver.name, item.external_id))


async def cleanup_workspaces(driver: SandboxDriver) -> None:
    """只回收已退役的卷。卸载未完成或集群暂不可用时让租约到期后重试。"""
    if driver.name != "cube":
        return
    for _ in range(10):
        async with AsyncSessionLocal.begin() as db:
            cleanup = await WorkspaceService(db).claim_cleanup()
        if cleanup is None:
            return
        try:
            await _destroy_instances(driver, cleanup.volume_id, cleanup.ref)
            await driver.destroy_volume(cleanup.volume_id)
        except SandboxError:
            logger.exception("回收应用开发卷失败，工作区 ID=%s", cleanup.id)
            continue
        async with AsyncSessionLocal.begin() as db:
            await WorkspaceService(db).cleaned(cleanup)


class DevelopmentWorkspace:
    """仅向本次调用提供工程文件、前台命令与源码快照。"""

    def __init__(
        self,
        ctx: ToolContext,
        target: ApplicationDevelopmentContext,
        lease: WorkspaceLease,
        driver: SandboxDriver,
        config: SandboxConfig,
    ) -> None:
        self.ctx = ctx
        self.target = target
        self.lease = lease
        self.driver = driver
        self.config = config
        self.ref: SandboxRef
        self.interrupted = lease.interrupted
        self.save_pending = False
        self.unchanged = False
        self.dependency_state = "missing"

    async def prepare(self) -> None:
        from application.service import ApplicationService

        lease = self.lease
        if lease.interrupted:
            await _destroy_instances(self.driver, lease.volume_id, lease.ref)
            self.interrupted = False
        elif lease.ref is not None and lease.initialized:
            try:
                self.ref = await self.driver.resume_workspace(lease.ref)
                self.dependency_state = await workspace_status(
                    self.driver, self.ref, timeout=self.config.exec_timeout_seconds
                )
            except SandboxGone:
                logger.info("应用开发沙箱已回收，重新挂载原卷，工作区 ID=%s", lease.id)
            else:
                if self.dependency_state != "legacy":
                    return
                # 老助手不支持本地挂载。仅在明确识别后替换计算实例，原卷和编辑基线不变。
                logger.info("升级应用开发沙箱的生成目录，工作区 ID=%s", lease.id)
                await self.driver.destroy(self.ref)
        async with AsyncSessionLocal() as db:
            template = await WorkspaceService(db).template(lease.template_id)
        source = None
        if not lease.initialized:
            assert self.ctx.workspace_id is not None and self.ctx.user_id is not None
            async with AsyncSessionLocal() as db:
                source = await ApplicationService(db).get_development_source(
                    self.ctx.workspace_id,
                    self.ctx.user_id,
                    self.target.application_id,
                    lease.version_id,
                    lease.edit_sequence,
                )
        await self.driver.ensure_volume(lease.volume_id, create=not lease.initialized)
        labels = {
            "agentos-draft-deployment": self.config.deployment_tag,
            "agentos-draft-volume": lease.volume_id,
            "agentos-application-version": str(lease.version_id),
            "agentos-workspace": str(self.ctx.workspace_id),
        }
        spec = replace(
            self.config.spec.labelled(labels),
            volume_id=lease.volume_id,
        )
        self.interrupted = True
        self.ref = await self.driver.create(spec)
        try:
            async with AsyncSessionLocal.begin() as db:
                await WorkspaceService(db).bind(lease, self.ref, ready=False)
            await prepare_workspace(
                self.driver,
                self.ref,
                version_id=lease.version_id,
                source=source,
                sdk_version=template.sdk_version,
                sdk_hash=template.sdk_hash,
                protected_files=template.protected_files,
                timeout=self.config.exec_timeout_seconds,
            )
            # 首次访问也可能是只读工具，只使用镜像缓存。缺包不阻止用户读取和修正清单。
            ready = await prepare_dependencies(
                self.driver, self.ref, offline=True, timeout=self.config.default_timeout_seconds
            )
            self.dependency_state = "ready" if ready else "cache_miss"
            async with AsyncSessionLocal.begin() as db:
                await WorkspaceService(db).bind(lease, self.ref, ready=True)
        except BaseException:
            try:
                await self.driver.destroy(self.ref)
            except SandboxError:
                logger.exception("释放未就绪的开发沙箱失败，工作区 ID=%s", lease.id)
            raise
        self.interrupted = False

    def reset_notice(self) -> str | None:
        if self.lease.initialized and self.ref != self.lease.ref:
            return "已重新挂载原应用工程，未保存的文件仍在持久卷中。"
        return None

    async def _path(self, path: str, *, write: bool = False) -> str:
        if ".." in PurePosixPath(path).parts or "\\" in path or ":" in path:
            raise AgentException.message("请使用应用工程内的路径", status_code=422)
        normalized = PurePosixPath(resolve_path(path, WORKSPACE_DIRECTORY))
        if normalized.is_relative_to(WORKSPACE_DIRECTORY):
            relative = normalized.relative_to(WORKSPACE_DIRECTORY)
        elif normalized.is_relative_to(WORKSPACE_PROJECT):
            relative = normalized.relative_to(WORKSPACE_PROJECT)
        else:
            raise AgentException.message("路径超出应用工程", status_code=403)
        if write:
            if any(paths_overlap(str(relative), item) for item in self.target.protected_files):
                raise AgentException.message("不能修改模板保护文件", status_code=403)
            if (
                not relative.parts
                or len(str(relative)) > 512
                or any(part in {".git", "node_modules"} for part in relative.parts)
                or relative.parts[0] in {"dist", ".deno", ".vite", "application_dict"}
            ):
                raise AgentException.message("该路径不属于可保存的源码", status_code=422)
        physical = str(PurePosixPath(WORKSPACE_PROJECT) / relative)
        await check_workspace_path(
            self.driver, self.ref, physical, write=write, timeout=self.config.exec_timeout_seconds
        )
        return physical

    async def read_file(self, path: str) -> bytes:
        physical = await self._path(path)
        return await self.driver.read_file(
            self.ref, physical, run_as=SandboxUser.AGENT_RO, max_bytes=self.config.file_max_bytes
        )

    async def _begin_write(self) -> None:
        async with AsyncSessionLocal.begin() as db:
            await WorkspaceService(db).begin_write(self.lease)
        self.interrupted = True

    async def write_file(self, path: str, data: bytes) -> str:
        if len(data) > min(MAX_EDITABLE_FILE_BYTES, self.config.file_max_bytes):
            raise AgentException.message("应用文件超过大小限制", status_code=413)
        physical = await self._path(path, write=True)
        await self._begin_write()
        await write_workspace_file(
            self.driver, self.ref, physical, data, timeout=self.config.exec_timeout_seconds
        )
        self.interrupted = False
        return str(PurePosixPath(physical).relative_to(WORKSPACE_PROJECT))

    async def run_short(self, argv: Sequence[str], *, cwd: str | None = None) -> ExecResult:
        # 搜索程序由通用工具提供。隔离 Python 启动环境，禁止从项目目录加载模块。
        if list(argv[:2]) != ["python3", "-c"] or cwd is not None:
            raise AgentException.message("应用工程仅允许内置搜索程序", status_code=403)
        command = ["python3", "-I", "-S", "-c", *argv[2:], WORKSPACE_PROJECT]
        return await self.driver.exec(
            self.ref,
            command,
            run_as=SandboxUser.AGENT_RO,
            cwd=WORKSPACE_DIRECTORY,
            deadline_seconds=self.config.exec_timeout_seconds,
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
            raise AgentException.message("应用开发只允许前台命令", status_code=403)
        directory = await self._path(cwd or ".")
        spec = CommandSpec(
            command_id=uuid4(),
            script=script,
            cwd=directory,
            run_as=SandboxUser.AGENT,
            timeout_seconds=self.config.timeout_for(timeout_seconds),
            stdin=stdin,
            env=tuple((env or {}).items()),
        )
        before = None
        if not self.lease.dirty:
            before = await workspace_digest(
                self.driver, self.ref, timeout=self.config.exec_timeout_seconds
            )
        await self._begin_write()
        egress = self.config.spec.egress
        offline = not (egress.allow_internet or egress.allow_out)
        if self.dependency_state == "missing" or (
            self.dependency_state == "cache_miss" and not offline
        ):
            ready = await prepare_dependencies(
                self.driver, self.ref, offline=offline, timeout=self.config.default_timeout_seconds
            )
            self.dependency_state = "ready" if ready else "failed"
        view = await run_workspace_command(
            self.driver, self.ref, spec, output_limit=self.config.output_limit_chars
        )
        self.interrupted = False
        if before is not None and view.state is CommandState.EXITED:
            after = await workspace_digest(
                self.driver, self.ref, timeout=self.config.exec_timeout_seconds
            )
            self.unchanged = before == after
        if self.dependency_state != "ready":
            notice = (
                "命令执行前未能自动准备依赖，已继续执行原命令。"
                "请核对 package.json 和 deno.lock，修正后再验证，勿改用 npm install。"
            )
            view = replace(view, notice=notice)
        return view

    async def snapshot(self) -> bytes:
        if not self.lease.write:
            raise AgentException.message("当前操作不能保存草稿", status_code=403)
        return await snapshot_workspace(
            self.driver, self.ref, timeout=self.config.exec_timeout_seconds
        )

    async def saved(self, edit_sequence: int) -> None:
        await WorkspaceService(self.ctx.require_db()).saved(self.lease, edit_sequence)
        self.save_pending = True
