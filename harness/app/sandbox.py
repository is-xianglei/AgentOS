"""会话沙箱的编排（docs/sandbox-design.md 5.2～5.4 节）：会话到沙箱的绑定、命令的启动与等待、工具看到的门面。

绑定与认领经不属于任何执行的事务（会话沙箱是会话级资源，子代理、队友都会触发）：认领 → 事务外建沙箱 → 按令牌 CAS
绑定，建成却没绑上的沙箱当场销毁，崩溃留下的孤儿由对账清理。真正产生效果的命令登记经本执行的事务、带围栏，
所以已经失租的运行最多建出一台没人用的沙箱，不会启动命令。驱动只认沙箱，不认会话；数据库只经数据库操作。
"""

import asyncio
import hashlib
import logging
import posixpath
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from harness.app.sandbox_port import SandboxCallScope, SandboxDriver, SessionSandbox
from harness.domain.prompts.sandbox import SANDBOX_RESET_NOTICE
from harness.domain.sandbox import (
    CommandNotFound,
    CommandProgress,
    CommandSpec,
    CommandState,
    CommandView,
    ExecResult,
    FileWrite,
    OutputCursor,
    SandboxError,
    SandboxGone,
    SandboxLayout,
    SandboxMisconfigured,
    SandboxRef,
    SandboxSpec,
    SandboxUnavailable,
    SandboxUnsupported,
    SandboxUser,
    notice_recipient,
    resolve_path,
    tail_text,
    user_for,
)
from harness.domain.tool import CONTEXT_LEADS, ShellAccess, WakeSink
from sandbox.schemas import CommandOpen, CommandOutcome, CommandRow, SandboxBinding
from sandbox.service import (
    CreationRequest,
    abandon_sandbox_creation,
    bind_created_sandbox,
    claim_sandbox_creation,
    detach_command,
    finish_command,
    list_session_commands,
    mark_sandbox_lost,
    open_command,
    read_call_command,
    read_command_sandbox,
    read_session_command,
    read_session_sandbox,
    record_command_started,
    touch_sandbox,
    update_sandbox_spec,
)

logger = logging.getLogger(__name__)

# 轮询沙箱内命令状态的间隔：从 200ms 起倍增到 2s。
_POLL_INITIAL_SECONDS = 0.2
_POLL_MAX_SECONDS = 2.0
# 前台命令过了等待窗口再加这段宽限还没写终态，说明发起它的执行已经不在了，看护进程接手。
_WATCH_GRACE_SECONDS = 30
# 同一会话的获取最多重来几次（被接管、发现丢失后重建）；超过说明有异常的竞争，报不可用。
_ACQUIRE_ATTEMPTS = 6
# 最近使用时间每隔这么久才写一次，免得每个工具调用都多一次写。
_TOUCH_INTERVAL_SECONDS = 60
# BashList 返回的最近命令数。
_LIST_LIMIT = 20
# 给模型的字符上限折算成从沙箱取的字节数：UTF-8 一个字符最多 4 字节。
_BYTES_PER_CHAR = 4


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
class BoundSandbox:
    """获取到的会话沙箱：行 ID、驱动句柄与布局；reset_notice 非空表示这次调用发现沙箱丢失并重建了。"""

    row_id: UUID
    ref: SandboxRef
    layout: SandboxLayout
    reset_notice: str | None = None


class SessionSandboxes:
    """SandboxAccess 的实现：持有驱动与配置的工厂，按调用给出门面。

    绑定与认领经不属于任何执行的事务，命令登记经本执行的检查脚本（与写入同一个事务）。
    驱动与配置在第一次真正用到沙箱时才解析，从不调用沙箱工具的执行不会因为沙箱没配置而失败。
    丢失通知的唤醒提示在提交之后交给 wake（本进程调度器的提示口）。
    """

    def __init__(
        self,
        *,
        driver: Callable[[], SandboxDriver],
        config: Callable[[], SandboxConfig],
        wake: WakeSink,
    ) -> None:
        self._driver = driver
        self._config = config
        self._wake = wake

    def driver(self) -> SandboxDriver:
        return self._driver()

    def config(self) -> SandboxConfig:
        return self._config()

    def for_call(self, scope: SandboxCallScope) -> SessionSandbox:
        return CallSandbox(self, scope)

    # ---- 会话到沙箱 ----

    async def acquire(
        self,
        db: AsyncSession,
        session_id: UUID,
        workspace_id: UUID,
        user_id: UUID | None,
    ) -> BoundSandbox:
        """取会话的沙箱：已有就恢复，没有就认领后新建，归档的从快照恢复（5.2 节）。"""
        driver = self.driver()
        config = self.config()
        reset_notice: str | None = None
        for _ in range(_ACQUIRE_ATTEMPTS):
            binding = await read_session_sandbox(db, session_id)
            if binding is not None and binding.state == "active":
                try:
                    ref = await driver.resume(binding.ref())
                except SandboxGone:
                    await self.mark_lost(db, binding)
                    reset_notice = SANDBOX_RESET_NOTICE
                    continue
                await self._reconcile_spec(db, driver, config, binding, ref)
                await self._touch(db, binding)
                return BoundSandbox(binding.row_id, ref, driver.layout(ref), reset_notice)
            if binding is not None and _pending(binding):
                await _sleep_until_deadline(binding)
                continue
            request = CreationRequest(
                session_id=session_id,
                workspace_id=workspace_id,
                user_id=user_id,
                driver=driver.name,
                template_ref=config.spec.template_ref,
                spec_hash=config.spec.fingerprint(),
                deadline_seconds=config.create_deadline_seconds,
                max_per_workspace=config.max_per_workspace,
            )
            claim = await claim_sandbox_creation(db, request)
            if claim.kind == "existing":
                continue
            if claim.kind == "wait":
                await _sleep_until_deadline(claim.binding)
                continue
            assert claim.token is not None
            bound = await self._create(db, driver, config, claim.binding, claim.token)
            if bound is None:
                continue
            return BoundSandbox(bound.row_id, bound.ref, bound.layout, reset_notice)
        raise SandboxUnavailable("会话沙箱反复被并发重建，暂时不可用，请稍后重试")

    async def _create(
        self,
        db: AsyncSession,
        driver: SandboxDriver,
        config: SandboxConfig,
        binding: SandboxBinding,
        token: UUID,
    ) -> BoundSandbox | None:
        """事务外建沙箱，再按令牌 CAS 绑定；没绑上（令牌已被接管）时销毁刚建的那台，返回 None 让调用方重来。"""
        spec = config.spec.labelled(
            {
                "agentos-deployment": config.deployment_tag,
                "agentos-session": str(binding.session_id),
                "agentos-workspace": str(binding.workspace_id),
                "agentos-sandbox-row": str(binding.row_id),
                "agentos-creation-token": str(token),
            }
        )
        if binding.snapshot_ref is not None and not driver.capabilities.fs_snapshot:
            raise SandboxUnsupported(f"沙箱驱动 {driver.name} 不支持从快照恢复")
        try:
            ref = await driver.create(spec, from_snapshot=binding.snapshot_ref)
        except BaseException as exc:
            # 取消也要交还认领：否则别的执行要等到创建期限才能接管。
            await abandon_sandbox_creation(db, binding.row_id, token, _error_text(exc))
            raise
        bound = await bind_created_sandbox(
            db, binding.row_id, token, ref.external_id, ref.access_token
        )
        if not bound:
            logger.warning(
                "沙箱建成后认领已被接管，销毁刚建的沙箱，沙箱记录 ID=%s",
                binding.row_id,
                extra={"session_id": binding.session_id, "sandbox_row_id": binding.row_id},
            )
            await _destroy_quietly(driver, ref)
            return None
        logger.info(
            "会话沙箱已创建，会话 ID=%s 沙箱记录 ID=%s",
            binding.session_id,
            binding.row_id,
            extra={"session_id": binding.session_id, "sandbox_row_id": binding.row_id},
        )
        return BoundSandbox(binding.row_id, ref, driver.layout(ref))

    async def _reconcile_spec(
        self,
        db: AsyncSession,
        driver: SandboxDriver,
        config: SandboxConfig,
        binding: SandboxBinding,
        ref: SandboxRef,
    ) -> None:
        """规格漂移：只有出口策略变了且驱动能热更新时就地更新；模板变了继续用旧沙箱，直到重置或释放（10.6 节）。"""
        fingerprint = config.spec.fingerprint()
        if binding.spec_hash == fingerprint or binding.template_ref != config.spec.template_ref:
            return
        if not driver.capabilities.egress_update:
            return
        await driver.update_egress(ref, config.spec.egress)
        await update_sandbox_spec(db, binding.row_id, fingerprint)

    async def _touch(self, db: AsyncSession, binding: SandboxBinding) -> None:
        if (binding.clock - binding.last_used_at).total_seconds() >= _TOUCH_INTERVAL_SECONDS:
            await touch_sandbox(db, binding.row_id)

    async def mark_lost(self, db: AsyncSession, binding: SandboxBinding) -> None:
        """驱动确认沙箱不存在：行转 lost、运行中的命令转 lost 并通知接收方（提交后交出唤醒提示）。"""
        assert binding.external_id is not None
        logger.warning(
            "会话沙箱已不存在，标记丢失，沙箱记录 ID=%s",
            binding.row_id,
            extra={"session_id": binding.session_id, "sandbox_row_id": binding.row_id},
        )
        self._wake(await mark_sandbox_lost(db, binding.row_id, binding.external_id))

    async def handle(self, db: AsyncSession, binding: SandboxBinding) -> SandboxRef:
        """命令所在沙箱的可用句柄（BashOutput、BashStop、对账用）：恢复暂停中的；已不存在时标记丢失再抛 SandboxGone。"""
        if binding.state != "active":
            raise SandboxGone("命令所在的会话沙箱已不可用")
        try:
            return await self.driver().resume(binding.ref())
        except SandboxGone:
            await self.mark_lost(db, binding)
            raise


def _pending(binding: SandboxBinding) -> bool:
    """别的执行正在建或归档这台沙箱，且还没到期限。"""
    return (
        binding.state in ("creating", "archiving")
        and binding.creation_deadline is not None
        and binding.creation_deadline > binding.clock
    )


async def _sleep_until_deadline(binding: SandboxBinding) -> None:
    """等别的执行建完：最多睡到期限，每次不超过 2 秒，醒来重读。"""
    remaining = 1.0
    if binding.creation_deadline is not None:
        remaining = (binding.creation_deadline - binding.clock).total_seconds()
    await asyncio.sleep(min(max(remaining, 0.2), _POLL_MAX_SECONDS))


async def _destroy_quietly(driver: SandboxDriver, ref: SandboxRef) -> None:
    """尽力销毁；失败只记日志，留给孤儿对账（沙箱带着本次的令牌标签）。"""
    try:
        await driver.destroy(ref)
    except SandboxError:
        logger.exception("销毁多余的沙箱失败，留给孤儿对账，沙箱 ID=%s", ref.external_id)


def _error_text(exc: BaseException) -> str:
    if isinstance(exc, SandboxError):
        return exc.message
    if isinstance(exc, asyncio.CancelledError):
        return "创建被取消"
    return f"{type(exc).__name__}"


# ---------- 一次工具调用的门面 ----------


class CallSandbox:
    """SessionSandbox 的实现：绑定一次工具调用的会话、运行身份、本执行的网关与账本键。"""

    def __init__(self, sandboxes: SessionSandboxes, scope: SandboxCallScope) -> None:
        self._sandboxes = sandboxes
        self._scope = scope
        self._run_as = user_for(scope.access)
        self._bound: BoundSandbox | None = None

    async def development_resources(self) -> tuple[SandboxDriver, SandboxConfig]:
        """开发工具先持久化调用意图，释放业务事务后再操作独立的草稿卷。"""
        scope = self._scope
        if (
            scope.profile not in CONTEXT_LEADS
            or scope.call is None
            or scope.call.caller_key != "lead"
            or scope.workspace_id is None
            or scope.user_id is None
        ):
            raise AgentException.message("仅应用开发主线可取得开发沙箱资源", status_code=403)
        await scope.commit_tool_batch(scope.db)
        return self._sandboxes.driver(), self._sandboxes.config()

    async def _acquire(self) -> BoundSandbox:
        if self._bound is None:
            scope = self._scope
            if scope.workspace_id is None:
                raise SandboxMisconfigured("会话没有所属工作区，不能使用会话沙箱")
            self._bound = await self._sandboxes.acquire(
                scope.db, scope.session_id, scope.workspace_id, scope.user_id
            )
            if scope.access is ShellAccess.TMP_WRITABLE and scope.tmp_root is not None:
                await self._ensure_tmp_root(self._bound, scope.tmp_root)
        return self._bound

    async def _ensure_tmp_root(self, bound: BoundSandbox, tmp_root: str) -> None:
        """TMP_WRITABLE 档位的可写临时目录归 agent-ro 所有（8.5 节）；驱动不能切用户时它就是普通目录。"""
        driver = self._sandboxes.driver()
        script = f"mkdir -p {_quote(tmp_root)}"
        if driver.capabilities.user_switch:
            script += f" && chown {SandboxUser.AGENT_RO.value} {_quote(tmp_root)}"
        result = await driver.exec(
            bound.ref,
            ["/bin/sh", "-c", script],
            run_as=None,
            cwd="/",
            deadline_seconds=self._sandboxes.config().exec_timeout_seconds,
        )
        if result.exit_code != 0:
            raise SandboxUnavailable(f"准备临时目录失败: {result.stderr.strip()[:200]}")

    # ---- 命令 ----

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
        config = self._sandboxes.config()
        driver = self._sandboxes.driver()
        bound = await self._acquire()
        scope = self._scope
        timeout = config.timeout_for(timeout_seconds)
        workdir = resolve_path(cwd or bound.layout.workspace, bound.layout.workspace)
        call = scope.call
        row = await open_command(
            scope.db,
            CommandOpen(
                sandbox_row_id=bound.row_id,
                session_id=scope.session_id,
                user_id=scope.user_id,
                call=call,
                command=script,
                cwd=workdir,
                run_as=self._run_as.value,
                timeout_seconds=timeout,
                background=background,
                recipient=notice_recipient(call.caller_key if call else None, scope.profile),
                watch_after_seconds=0 if background else config.bash_yield_seconds + _WATCH_GRACE_SECONDS,
                max_running=config.max_running_commands,
            ),
        )
        command_id = row.command_id
        if row.state.terminal:
            # 重放：同一次调用的命令已经结束，直接交回账本里的结果。
            return self._with_notice(self._row_view(row, bound))
        spec = CommandSpec(
            command_id=command_id,
            script=script,
            cwd=workdir,
            run_as=self._run_as,
            timeout_seconds=timeout,
            stdin=stdin,
            env=tuple(sorted((env or {}).items())),
        )
        try:
            await self._start(driver, bound, spec)
        except SandboxGone:
            await self._sandboxes.mark_lost(
                scope.db, await self._binding_of(command_id)
            )
            raise
        await record_command_started(scope.db, command_id)
        if background or row.background:
            return self._with_notice(await self._detach(driver, bound, command_id, row))
        try:
            view = await self._wait_foreground(driver, bound, row, config.bash_yield_seconds)
        except asyncio.CancelledError:
            # 回合取消（D9）：停止还没转后台的命令，写终态后把取消交出去；清理本身不随取消中断。
            cleanup = asyncio.ensure_future(self._stop_cancelled(driver, bound, command_id))
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError:
                pass
            raise
        return self._with_notice(view)

    async def _start(self, driver: SandboxDriver, bound: BoundSandbox, spec: CommandSpec) -> None:
        progress = await driver.start_command(bound.ref, spec)
        logger.info(
            "沙箱命令已启动，命令 ID=%s 状态=%s",
            spec.command_id,
            progress.state.value,
            extra={"session_id": self._scope.session_id, "command_id": str(spec.command_id)},
        )

    async def _wait_foreground(
        self, driver: SandboxDriver, bound: BoundSandbox, row: CommandRow, window: int
    ) -> CommandView:
        """在等待窗口内轮询状态（不取输出），结束就取尾部写终态；到期转后台。"""
        deadline = time.monotonic() + window
        interval = _POLL_INITIAL_SECONDS
        while True:
            status = await driver.inspect_command(bound.ref, row.command_id)
            if status is not None and status.state.terminal:
                return await self._finish(driver, bound, row)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return await self._detach(driver, bound, row.command_id, row)
            await asyncio.sleep(min(interval, remaining))
            interval = min(interval * 2, _POLL_MAX_SECONDS)

    async def _tail(
        self, driver: SandboxDriver, bound: BoundSandbox, command_id: UUID
    ) -> tuple[CommandProgress, CommandOutcome]:
        """取两个流的尾部，按字符上限裁好，折成账本里的进展。"""
        limit = self._sandboxes.config().output_limit_chars
        progress = await driver.poll_command(
            bound.ref,
            command_id,
            OutputCursor(),
            max_bytes=limit * _BYTES_PER_CHAR,
            tail=True,
        )
        return progress, command_outcome(progress, limit)

    async def _finish(
        self, driver: SandboxDriver, bound: BoundSandbox, row: CommandRow
    ) -> CommandView:
        _, outcome = await self._tail(driver, bound, row.command_id)
        finished = await finish_command(self._scope.db, row.command_id, outcome)
        assert finished is not None
        return self._row_view(finished, bound)

    async def _detach(
        self, driver: SandboxDriver, bound: BoundSandbox, command_id: UUID, row: CommandRow
    ) -> CommandView:
        scope = self._scope
        progress, outcome = await self._tail(driver, bound, command_id)
        if progress.state.terminal:
            # 刚好在转后台之前结束：按前台结束收尾，不再通知。
            finished = await finish_command(scope.db, command_id, outcome)
            assert finished is not None
            return self._row_view(finished, bound)
        detached = await detach_command(scope.db, command_id, outcome)
        return self._row_view(detached or row, bound)

    async def _stop_cancelled(
        self, driver: SandboxDriver, bound: BoundSandbox, command_id: UUID
    ) -> None:
        try:
            await driver.stop_command(bound.ref, command_id, reason="turn_cancelled")
            _, outcome = await self._tail(driver, bound, command_id)
            # 回合已取消、围栏不再成立：终态按命令状态 CAS 写，不带围栏。
            await finish_command(self._scope.db, command_id, outcome)
        except Exception:
            logger.exception(
                "回合取消时停止沙箱命令失败，留给看护进程，命令 ID=%s",
                command_id,
                extra={"session_id": self._scope.session_id, "command_id": str(command_id)},
            )

    async def command_output(
        self, command_id: UUID, *, offset: OutputCursor | None, wait_seconds: int
    ) -> CommandView:
        row, binding = await self._owned(command_id)
        if binding.state != "active":
            return self._row_view(row, None)
        driver = self._sandboxes.driver()
        try:
            ref = await self._sandboxes.handle(self._scope.db, binding)
        except SandboxGone:
            row, _ = await self._owned(command_id)
            return self._row_view(row, None)
        deadline = time.monotonic() + max(0, wait_seconds)
        interval = _POLL_INITIAL_SECONDS
        while True:
            status = await driver.inspect_command(ref, command_id)
            if status is None:
                return self._row_view(row, None)
            remaining = deadline - time.monotonic()
            if status.state.terminal or remaining <= 0:
                break
            await asyncio.sleep(min(interval, remaining))
            interval = min(interval * 2, _POLL_MAX_SECONDS)
        limit = self._sandboxes.config().output_limit_chars
        progress = await driver.poll_command(
            ref,
            command_id,
            offset or OutputCursor(),
            max_bytes=limit * _BYTES_PER_CHAR,
            tail=offset is None,
        )
        outcome = command_outcome(progress, limit)
        layout = driver.layout(ref)
        return CommandView(
            command_id=command_id,
            command=row.command,
            state=progress.state,
            exit_code=progress.exit_code,
            stop_reason=progress.stop_reason,
            background=row.background,
            timeout_seconds=row.timeout_seconds,
            stdout=outcome.stdout_tail,
            stderr=outcome.stderr_tail,
            omitted_bytes=outcome.omitted_bytes,
            cursor=progress.cursor,
            stdout_log=layout.command_log(command_id, "stdout"),
            stderr_log=layout.command_log(command_id, "stderr"),
        )

    async def stop_command(self, command_id: UUID) -> CommandView:
        """停止命令并写终态（按命令状态 CAS）：之后看护进程不会再为它发完成通知。"""
        row, binding = await self._owned(command_id)
        if row.state.terminal or binding.state != "active":
            return self._row_view(row, None)
        driver = self._sandboxes.driver()
        ref = await self._sandboxes.handle(self._scope.db, binding)
        bound = BoundSandbox(binding.row_id, ref, driver.layout(ref))
        await driver.stop_command(ref, command_id, reason="requested")
        _, outcome = await self._tail(driver, bound, command_id)
        finished = await finish_command(self._scope.db, command_id, outcome)
        return self._row_view(finished or row, bound)

    async def list_commands(self) -> list[CommandView]:
        rows = await list_session_commands(
            self._scope.db, self._scope.session_id, _LIST_LIMIT
        )
        return [row.view() for row in rows]

    async def inspect_call(self) -> CommandView | None:
        """对账（8.1 节）：账本里没有命令行 → None；有行就按沙箱现状给出视图，判断不了时抛 SandboxError。"""
        call = self._scope.call
        if call is None:
            return None
        row = await read_call_command(self._scope.db, self._scope.session_id, call)
        if row is None:
            return None
        command_id = row.command_id
        if row.state.terminal:
            return row.view()
        binding = await self._binding_of(command_id)
        ref = await self._sandboxes.handle(self._scope.db, binding)
        status = await self._sandboxes.driver().inspect_command(ref, command_id)
        if status is None:
            # 命令行已登记但沙箱里没有：启动之前就崩溃了，重新执行仍用同一个 ID。
            return CommandView(
                command_id=command_id,
                command=row.command,
                state=CommandState.LAUNCHING,
                exit_code=None,
                stop_reason=None,
                background=row.background,
                timeout_seconds=row.timeout_seconds,
            )
        return CommandView(
            command_id=command_id,
            command=row.command,
            state=status.state,
            exit_code=status.exit_code,
            stop_reason=status.stop_reason,
            background=True,
            timeout_seconds=row.timeout_seconds,
        )

    async def _owned(self, command_id: UUID) -> tuple[CommandRow, SandboxBinding]:
        row = await read_session_command(
            self._scope.db, self._scope.session_id, command_id
        )
        if row is None:
            raise CommandNotFound(command_id)
        return row, await self._binding_of(command_id)

    async def _binding_of(self, command_id: UUID) -> SandboxBinding:
        binding = await read_command_sandbox(self._scope.db, command_id)
        if binding is None:
            raise CommandNotFound(command_id)
        return binding

    def _row_view(self, row: CommandRow, bound: BoundSandbox | None) -> CommandView:
        view = row.view()
        if bound is None:
            return view
        return replace(
            view,
            stdout_log=bound.layout.command_log(row.command_id, "stdout"),
            stderr_log=bound.layout.command_log(row.command_id, "stderr"),
        )

    def _with_notice(self, view: CommandView) -> CommandView:
        """沙箱刚丢失重建时，把提醒随结果告诉模型。"""
        if self._bound is None or self._bound.reset_notice is None:
            return view
        return replace(view, notice=self._bound.reset_notice)

    # ---- 文件与短调用 ----

    def reset_notice(self) -> str | None:
        """本次调用是否刚发现沙箱丢失并重建（文件工具把它放进结果）。"""
        return None if self._bound is None else self._bound.reset_notice

    async def read_file(self, path: str) -> bytes:
        bound = await self._acquire()
        target = resolve_path(path, bound.layout.workspace)
        return await self._sandboxes.driver().read_file(
            bound.ref,
            target,
            run_as=self._run_as,
            max_bytes=self._sandboxes.config().file_max_bytes,
        )

    async def write_file(self, path: str, data: bytes) -> str:
        bound = await self._acquire()
        target = resolve_path(path, bound.layout.workspace)
        await self._sandboxes.driver().write_files(
            bound.ref, [FileWrite(target, data)], run_as=self._run_as
        )
        return target

    async def run_short(self, argv: Sequence[str], *, cwd: str | None = None) -> ExecResult:
        bound = await self._acquire()
        workdir = resolve_path(cwd or bound.layout.workspace, bound.layout.workspace)
        return await self._sandboxes.driver().exec(
            bound.ref,
            argv,
            run_as=self._run_as,
            cwd=workdir,
            deadline_seconds=self._sandboxes.config().exec_timeout_seconds,
        )

    async def ensure_skill(self, name: str, files: Mapping[str, bytes]) -> str:
        """技能目录 <skills>/<name> 带内容哈希：一致就复用；否则以管理身份写进临时目录再原子改名，目录对运行身份只读。"""
        bound = await self._acquire()
        driver = self._sandboxes.driver()
        deadline = self._sandboxes.config().exec_timeout_seconds
        digest = _bundle_digest(files)
        root = posixpath.join(bound.layout.skills, name)
        current = await driver.exec(
            bound.ref,
            ["/bin/sh", "-c", f"cat {_quote(posixpath.join(root, '.hash'))} 2>/dev/null || true"],
            run_as=None,
            cwd="/",
            deadline_seconds=deadline,
        )
        if current.stdout.strip() == digest:
            return root
        staging = posixpath.join(bound.layout.skills, f".{name}.{digest[:16]}.tmp")
        writes = [FileWrite(posixpath.join(staging, rel), data) for rel, data in sorted(files.items())]
        writes.append(FileWrite(posixpath.join(staging, ".hash"), digest.encode("ascii")))
        await driver.write_files(bound.ref, writes, run_as=None)
        swap = (
            f"rm -rf {_quote(root)} && mv {_quote(staging)} {_quote(root)} "
            f"&& chmod -R a+rX,go-w {_quote(root)}"
        )
        result = await driver.exec(
            bound.ref, ["/bin/sh", "-c", swap], run_as=None, cwd="/", deadline_seconds=deadline
        )
        if result.exit_code != 0:
            raise SandboxUnavailable(f"物化技能失败: {result.stderr.strip()[:200]}")
        return root


def command_outcome(progress: CommandProgress, limit_chars: int) -> CommandOutcome:
    """把驱动给的一段输出按字符上限裁成尾部：stderr 至多占四分之一，剩下的给 stdout。"""
    stderr_budget = min(len(progress.stderr), limit_chars // 4)
    stderr, stderr_cut = tail_text(progress.stderr, stderr_budget)
    stdout, stdout_cut = tail_text(progress.stdout, limit_chars - len(stderr))
    omitted = progress.omitted_bytes
    if stdout_cut:
        omitted += len(progress.stdout[:stdout_cut].encode("utf-8"))
    if stderr_cut:
        omitted += len(progress.stderr[:stderr_cut].encode("utf-8"))
    return CommandOutcome(
        state=progress.state,
        exit_code=progress.exit_code,
        stop_reason=progress.stop_reason,
        stdout_tail=stdout,
        stderr_tail=stderr,
        omitted_bytes=omitted,
        cursor=progress.cursor,
    )


def _bundle_digest(files: Mapping[str, bytes]) -> str:
    digest = hashlib.sha256()
    for rel, data in sorted(files.items()):
        digest.update(rel.encode("utf-8"))
        digest.update(b"\0")
        digest.update(hashlib.sha256(data).digest())
    return digest.hexdigest()


def _quote(value: str) -> str:
    """单引号转义，供拼进 /bin/sh -c 的路径使用。"""
    return "'" + value.replace("'", "'\"'\"'") + "'"
