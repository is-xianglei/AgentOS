"""会话沙箱的数据层：会话到沙箱的绑定、命令账本、看护认领、完成通知与销毁 outbox（docs/sandbox-design.md 第 7 节）。

只做 SQL 与业务规则，不调驱动：建沙箱、启动命令这些外部 I/O 在应用层（harness/app/sandbox.py）的事务之外进行，
本模块的脚本把它们夹成「认领 → 事务外调用 → 按令牌条件写」。模块末尾是经工作单元网关执行的脚本。
"""

from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy.orm import Session

from core.wake import WakeHint
from harness.app.uow_port import Outcome
from harness.domain.sandbox import (
    CommandState,
    OutputCursor,
    SandboxCapacityExceeded,
    render_notice,
)
from sandbox.models import (
    COMMAND_RUNNING_STATES,
    SandboxCommandRecord,
    SandboxRecord,
)
from sandbox.repository import SandboxRepository
from sandbox.schemas import (
    CommandNotice,
    CommandOpen,
    CommandOutcome,
    CommandRow,
    LiveSandbox,
    SandboxBinding,
    SandboxClaim,
    SandboxRelease,
    WatchedCommand,
)
from workspace.service import WorkspaceService

# 通知接收方：lead 回合，或某个队友（teammate:{成员名}）。
LEAD_RECIPIENT = "lead"
TEAMMATE_RECIPIENT_PREFIX = "teammate:"


@dataclass(frozen=True)
class CreationRequest:
    """认领创建所需的值：规格指纹与模板随新行落库，配额与期限来自配置。"""

    session_id: int
    workspace_id: int
    user_id: int | None
    driver: str
    template_ref: str
    spec_hash: str
    deadline_seconds: int
    max_per_workspace: int


def _binding(record: SandboxRecord, clock: datetime) -> SandboxBinding:
    return SandboxBinding(
        row_id=record.id,
        session_id=record.session_id,
        workspace_id=record.workspace_id,
        state=record.state,
        driver=record.driver,
        external_id=record.external_id,
        snapshot_ref=record.snapshot_ref,
        template_ref=record.template_ref,
        spec_hash=record.spec_hash,
        creation_deadline=record.creation_deadline,
        last_used_at=record.last_used_at,
        clock=clock,
        access_token=record.access_token,
    )


def _command_row(record: SandboxCommandRecord, *, created: bool = False) -> CommandRow:
    return CommandRow(
        command_id=record.id,
        sandbox_row_id=record.sandbox_id,
        session_id=record.session_id,
        command=record.command,
        cwd=record.cwd,
        run_as=record.run_as,
        timeout_seconds=record.timeout_seconds,
        state=CommandState(record.state),
        exit_code=record.exit_code,
        stop_reason=record.stop_reason,
        background=record.background,
        recipient=record.recipient,
        notice_state=record.notice_state,
        stdout_tail=record.stdout_tail,
        stderr_tail=record.stderr_tail,
        omitted_bytes=record.omitted_bytes,
        cursor=OutputCursor(record.stdout_offset, record.stderr_offset),
        started_at=record.started_at,
        finished_at=record.finished_at,
        created=created,
    )


def _apply_outcome(record: SandboxCommandRecord, outcome: CommandOutcome) -> None:
    record.stdout_tail = outcome.stdout_tail
    record.stderr_tail = outcome.stderr_tail
    record.omitted_bytes = outcome.omitted_bytes
    record.stdout_offset = outcome.cursor.stdout
    record.stderr_offset = outcome.cursor.stderr


class SandboxService:
    def __init__(self, db: Session):
        self.db = db
        self.repo = SandboxRepository(db)

    # ---- 会话到沙箱的绑定 ----

    def live_binding(self, session_id: int) -> SandboxBinding | None:
        record = self.repo.get_live(session_id)
        if record is None:
            return None
        return _binding(record, self.repo.now())

    def claim_creation(self, request: CreationRequest) -> SandboxClaim:
        """认领创建（7.2 节）：先锁工作区行串行化配额核对，再锁或插入会话的存活行。

        已有 active 行直接交回；creating 未到期是别的执行在建；过期的 creating 由本次接管（换令牌，旧创建者 bind 会失败）；
        archived 认领恢复；没有存活行时核对配额后插入 creating 行。令牌随行写入，建成后按它 CAS 绑定。
        """
        WorkspaceService(self.db).lock_for_quota(request.workspace_id)
        clock = self.repo.now()
        record = self.repo.get_live(request.session_id, for_update=True)
        deadline = clock + timedelta(seconds=request.deadline_seconds)
        if record is not None:
            if record.state == "active":
                return SandboxClaim("existing", _binding(record, clock))
            pending = record.state in ("creating", "archiving")
            if pending and record.creation_deadline is not None and record.creation_deadline > clock:
                return SandboxClaim("wait", _binding(record, clock))
            if record.state == "archiving":
                # 归档期限已过、归档者大概已经崩溃：快照只在归档完成时才记下，VM 多半还在，按 active 交回；
                # 它若已被销毁，使用方 resume 时得到 SandboxGone，转 lost 后重建。
                record.state = "active"
                record.creation_token = None
                record.creation_deadline = None
                self.db.flush()
                return SandboxClaim("existing", _binding(record, clock))
            token = uuid4()
            record.state = "creating"
            record.creation_token = token
            record.creation_deadline = deadline
            record.user_id = request.user_id
            self.db.flush()
            kind = "restore" if record.snapshot_ref else "create"
            return SandboxClaim(kind, _binding(record, clock), token)
        if self.repo.count_live_in_workspace(request.workspace_id) >= request.max_per_workspace:
            raise SandboxCapacityExceeded(
                f"工作区的会话沙箱数已达上限 {request.max_per_workspace}，请关闭不用的会话后重试"
            )
        token = uuid4()
        record = self.repo.add_sandbox(
            SandboxRecord(
                session_id=request.session_id,
                workspace_id=request.workspace_id,
                user_id=request.user_id,
                driver=request.driver,
                state="creating",
                template_ref=request.template_ref,
                spec_hash=request.spec_hash,
                creation_token=token,
                creation_deadline=deadline,
            )
        )
        return SandboxClaim("create", _binding(record, clock), token)

    def bind_created(
        self, row_id: int, token: UUID, external_id: str, access_token: str | None
    ) -> bool:
        """按令牌 CAS 转 active；令牌已被接管时返回 False，调用方销毁自己建的沙箱。从快照恢复成功时旧快照进 outbox。"""
        record = self.repo.get(row_id, for_update=True)
        if record is None or record.state != "creating" or record.creation_token != token:
            return False
        if record.snapshot_ref is not None:
            self.repo.add_release("delete_snapshot", record.driver, record.snapshot_ref, record.id)
            record.snapshot_ref = None
        record.state = "active"
        record.external_id = external_id
        record.access_token = access_token
        record.creation_token = None
        record.creation_deadline = None
        record.error = None
        record.last_used_at = self.repo.now()
        self.db.flush()
        return True

    def abandon_creation(self, row_id: int, token: UUID, error: str) -> None:
        """创建失败：有归档快照的回到 archived（快照还在，下次再恢复），否则转 failed。按令牌 CAS，被接管时什么都不做。"""
        record = self.repo.get(row_id, for_update=True)
        if record is None or record.state != "creating" or record.creation_token != token:
            return
        record.state = "archived" if record.snapshot_ref else "failed"
        record.creation_token = None
        record.creation_deadline = None
        record.error = error[:2000]
        self.db.flush()

    def mark_lost(self, row_id: int, external_id: str) -> tuple[WakeHint, ...]:
        """驱动确认沙箱已不存在：按 external_id CAS 转 lost，运行中的命令全部转 lost，有接收方的置待通知。"""
        record = self.repo.get(row_id, for_update=True)
        if record is None or record.state != "active" or record.external_id != external_id:
            return ()
        record.state = "lost"
        record.error = "驱动确认沙箱已不存在"
        clock = self.repo.now()
        recipients: set[tuple[int, str]] = set()
        for command in self.repo.running_commands_of(row_id):
            command.state = CommandState.LOST.value
            command.stop_reason = "sandbox_lost"
            command.finished_at = clock
            command.watch_owner = None
            command.watch_until = None
            if command.recipient is not None:
                command.notice_state = "pending"
                recipients.add((command.session_id, command.recipient))
        self.db.flush()
        return self._wake_recipients(recipients)

    def touch(self, row_id: int) -> None:
        self.repo.touch(row_id)

    def update_spec_hash(self, row_id: int, spec_hash: str) -> None:
        record = self.repo.get(row_id, for_update=True)
        if record is not None and record.state == "active":
            record.spec_hash = spec_hash
            self.db.flush()

    # ---- 命令账本 ----

    def open_command(self, spec: CommandOpen) -> CommandRow:
        """登记命令：主键冲突就交回已有行（重放沿用同一个 ID）；新命令先核对本会话运行中的命令数上限。"""
        existing = self.repo.get_command(spec.command_id)
        if existing is not None:
            if existing.session_id != spec.session_id:
                raise ValueError(f"命令 {spec.command_id} 不属于会话 {spec.session_id}")
            return _command_row(existing)
        sandbox = self.repo.get(spec.sandbox_row_id, for_update=True)
        if sandbox is None or sandbox.state != "active" or sandbox.session_id != spec.session_id:
            raise ValueError(f"沙箱记录 {spec.sandbox_row_id} 不是会话 {spec.session_id} 的可用沙箱")
        if self.repo.count_running(spec.session_id) >= spec.max_running:
            raise SandboxCapacityExceeded(
                f"本会话运行中的命令已达上限 {spec.max_running}，请先用 BashStop 停止不需要的命令"
            )
        clock = self.repo.now()
        record = self.repo.add_command(
            SandboxCommandRecord(
                id=spec.command_id,
                sandbox_id=spec.sandbox_row_id,
                session_id=spec.session_id,
                user_id=spec.user_id,
                run_id=spec.run_id,
                caller_key=spec.caller_key,
                tool_use_id=spec.tool_use_id,
                command=spec.command,
                cwd=spec.cwd,
                run_as=spec.run_as,
                timeout_seconds=spec.timeout_seconds,
                state=CommandState.LAUNCHING.value,
                background=spec.background,
                recipient=spec.recipient,
                notice_state="none",
                watch_after=clock + timedelta(seconds=spec.watch_after_seconds),
            )
        )
        sandbox.last_used_at = clock
        self.db.flush()
        return _command_row(record, created=True)

    def record_started(self, command_id: UUID) -> None:
        """launching → running（CAS）；已是别的状态时不动。"""
        record = self.repo.get_command(command_id, for_update=True)
        if record is not None and record.state == CommandState.LAUNCHING.value:
            record.state = CommandState.RUNNING.value
            self.db.flush()

    def detach(self, command_id: UUID, outcome: CommandOutcome) -> CommandRow | None:
        """前台等待窗口到期，转后台：看护进程即刻可以接手；记下到目前为止的输出。"""
        record = self.repo.get_command(command_id, for_update=True)
        if record is None or record.state not in COMMAND_RUNNING_STATES:
            return None if record is None else _command_row(record)
        record.background = True
        record.watch_after = self.repo.now()
        _apply_outcome(record, outcome)
        self.db.flush()
        return _command_row(record)

    def finish(self, command_id: UUID, outcome: CommandOutcome) -> CommandRow | None:
        """前台路径写终态（CAS：只从 launching / running 写）；结果直接交给工具，不发通知。"""
        record = self.repo.get_command(command_id, for_update=True)
        if record is None:
            return None
        if record.state in COMMAND_RUNNING_STATES:
            self._write_terminal(record, outcome)
        return _command_row(record)

    def _write_terminal(self, record: SandboxCommandRecord, outcome: CommandOutcome) -> None:
        if not outcome.state.terminal:
            raise ValueError(f"命令终态不能是 {outcome.state.value}")
        record.state = outcome.state.value
        record.exit_code = outcome.exit_code
        record.stop_reason = outcome.stop_reason
        record.finished_at = self.repo.now()
        record.watch_owner = None
        record.watch_until = None
        _apply_outcome(record, outcome)
        self.db.flush()

    def command(self, session_id: int, command_id: UUID) -> CommandRow | None:
        """本会话的命令；不存在与不属于本会话一样返回 None。"""
        record = self.repo.get_command(command_id)
        if record is None or record.session_id != session_id:
            return None
        return _command_row(record)

    def command_by_id(self, command_id: UUID) -> CommandRow | None:
        record = self.repo.get_command(command_id)
        return None if record is None else _command_row(record)

    def list_commands(self, session_id: int, limit: int) -> list[CommandRow]:
        return [_command_row(record) for record in self.repo.list_session_commands(session_id, limit)]

    def sandbox_of_command(self, command_id: UUID) -> SandboxBinding | None:
        """命令所在的沙箱行（对账、BashOutput 用；行可能已不是存活状态）。"""
        record = self.repo.get_command(command_id)
        if record is None:
            return None
        sandbox = self.repo.get(record.sandbox_id)
        if sandbox is None:
            return None
        return _binding(sandbox, self.repo.now())

    # ---- 看护 ----

    def claim_watch(self, owner: str, lease_seconds: int, limit: int) -> list[WatchedCommand]:
        clock = self.repo.now()
        claimed = self.repo.claim_watch(owner, clock, timedelta(seconds=lease_seconds), limit)
        return [
            WatchedCommand(_command_row(command), _binding(sandbox, clock))
            for command, sandbox in claimed
        ]

    def record_progress(
        self, command_id: UUID, owner: str, outcome: CommandOutcome, lease_seconds: int
    ) -> bool:
        """写最新的输出尾部与游标并续租；租约已不属于 owner 时返回 False。"""
        record = self.repo.get_command(command_id, for_update=True)
        if (
            record is None
            or record.state not in COMMAND_RUNNING_STATES
            or record.watch_owner != owner
        ):
            return False
        if outcome.state is CommandState.RUNNING and record.state == CommandState.LAUNCHING.value:
            record.state = CommandState.RUNNING.value
        record.watch_until = self.repo.now() + timedelta(seconds=lease_seconds)
        _apply_outcome(record, outcome)
        self.db.flush()
        return True

    def finish_watched(
        self, command_id: UUID, owner: str, outcome: CommandOutcome
    ) -> tuple[CommandRow | None, tuple[WakeHint, ...]]:
        """看护进程写终态：按 watch_owner CAS；有接收方的置待通知，并按入队握手交给活跃回合或建回合。"""
        record = self.repo.get_command(command_id, for_update=True)
        if (
            record is None
            or record.state not in COMMAND_RUNNING_STATES
            or record.watch_owner != owner
        ):
            return None, ()
        self._write_terminal(record, outcome)
        wake: tuple[WakeHint, ...] = ()
        if record.recipient is not None:
            record.notice_state = "pending"
            self.db.flush()
            wake = self._wake_recipients({(record.session_id, record.recipient)})
        return _command_row(record), wake

    def _wake_recipients(self, recipients: set[tuple[int, str]]) -> tuple[WakeHint, ...]:
        """待通知已写入：lead 走会话的入队握手（活跃回合认领或建回合），队友走团队域的唤醒。"""
        # 局部导入：session.service、team.service 在认领输入时反过来调本域。
        from session.service import SessionService
        from team.service import TeamService

        wake: list[WakeHint] = []
        for session_id, recipient in sorted(recipients):
            if recipient == LEAD_RECIPIENT:
                wake.extend(SessionService(self.db).ensure_lead_turn(session_id))
            elif recipient.startswith(TEAMMATE_RECIPIENT_PREFIX):
                member = recipient.removeprefix(TEAMMATE_RECIPIENT_PREFIX)
                wake.extend(TeamService(self.db).wake_member_for_notice(session_id, member))
        return tuple(wake)

    # ---- 完成通知：由会话域、团队域的认领函数组合调用 ----

    def lock_notices(self, session_id: int, recipient: str, limit: int) -> list[CommandNotice]:
        """锁住待认领的通知（按完成先后），交回渲染所需的值；调用方随入史调用 consume_notices。"""
        notices: list[CommandNotice] = []
        for record in self.repo.pending_notices(session_id, recipient, limit):
            finished_at = record.finished_at or record.started_at
            content = render_notice(_command_row(record).view())
            notices.append(CommandNotice(record.id, finished_at, content))
        return notices

    def has_pending_notice(self, session_id: int, recipient: str) -> bool:
        return self.repo.has_pending_notice(session_id, recipient)

    def consume_notices(self, command_ids: list[UUID], turn_id: UUID | None) -> None:
        """认领即入史：通知标 consumed 并记下认领它的回合（队友激活时为 None）。"""
        for command_id in command_ids:
            record = self.repo.get_command(command_id, for_update=True)
            if record is not None and record.notice_state == "pending":
                record.notice_state = "consumed"
                record.notice_turn_id = turn_id
        self.db.flush()

    # ---- 释放与对账 ----

    def release_session(self, session_id: int) -> None:
        """会话删除：存活的沙箱转 released 并写 outbox，运行中的命令转 lost（不再通知）。"""
        for record in self.repo.list_live_for_session(session_id):
            self._release(record)

    def release_one(self, row_id: int) -> bool:
        """重置会话沙箱：把这一行转 released 并写 outbox；已不是存活状态时返回 False。"""
        record = self.repo.get(row_id, for_update=True)
        if record is None or record.state not in ("active", "archived"):
            return False
        self._release(record)
        return True

    def _release(self, record: SandboxRecord) -> None:
        clock = self.repo.now()
        for command in self.repo.running_commands_of(record.id):
            command.state = CommandState.LOST.value
            command.stop_reason = "sandbox_lost"
            command.finished_at = clock
            command.watch_owner = None
            command.watch_until = None
        if record.external_id is not None:
            self.repo.add_release("destroy_sandbox", record.driver, record.external_id, record.id)
        if record.snapshot_ref is not None:
            self.repo.add_release("delete_snapshot", record.driver, record.snapshot_ref, record.id)
        record.state = "released"
        record.creation_token = None
        record.creation_deadline = None
        self.db.flush()

    def claim_releases(self, lease_seconds: int, limit: int) -> list[SandboxRelease]:
        clock = self.repo.now()
        return [
            SandboxRelease(item.id, item.kind, item.driver, item.external_id, item.attempts)
            for item in self.repo.claim_releases(clock, timedelta(seconds=lease_seconds), limit)
        ]

    def complete_release(self, release_id: int) -> None:
        release = self.repo.get_release(release_id)
        if release is not None and release.done_at is None:
            release.done_at = self.repo.now()
            self.db.flush()

    def retry_release(self, release_id: int, error: str, backoff_seconds: int) -> None:
        release = self.repo.get_release(release_id)
        if release is not None and release.done_at is None:
            release.last_error = error[:2000]
            release.next_attempt_at = self.repo.now() + timedelta(seconds=backoff_seconds)
            self.db.flush()

    def live_sandboxes(self, driver: str) -> list[LiveSandbox]:
        clock = self.repo.now()
        return [
            LiveSandbox(
                row_id=record.id,
                state=record.state,
                external_id=record.external_id,
                creation_deadline=record.creation_deadline,
                clock=clock,
            )
            for record in self.repo.list_live(driver)
        ]

    def destroy_orphan(self, driver: str, external_id: str) -> None:
        """对账发现的孤儿沙箱：写 outbox 销毁。"""
        self.repo.add_release("destroy_sandbox", driver, external_id, None)


# ---------- 脚本：经工作单元网关执行（docs/sandbox-design.md 7.2 节） ----------
# 绑定、看护与释放经不属于任何执行的网关；命令的登记与前台推进经本执行的网关、带运行围栏；
# 写终态并要唤醒回合的经请求网关（RequestUnitOfWork），唤醒提示提交后交给调度器。


def read_session_sandbox(db: Session, session_id: int) -> SandboxBinding | None:
    return SandboxService(db).live_binding(session_id)


def claim_sandbox_creation(db: Session, request: CreationRequest) -> SandboxClaim:
    return SandboxService(db).claim_creation(request)


def bind_created_sandbox(
    db: Session, row_id: int, token: UUID, external_id: str, access_token: str | None
) -> bool:
    return SandboxService(db).bind_created(row_id, token, external_id, access_token)


def abandon_sandbox_creation(db: Session, row_id: int, token: UUID, error: str) -> None:
    SandboxService(db).abandon_creation(row_id, token, error)


def mark_sandbox_lost(db: Session, row_id: int, external_id: str) -> Outcome[None]:
    return Outcome(None, wake=SandboxService(db).mark_lost(row_id, external_id))


def touch_sandbox(db: Session, row_id: int) -> None:
    SandboxService(db).touch(row_id)


def update_sandbox_spec(db: Session, row_id: int, spec_hash: str) -> None:
    SandboxService(db).update_spec_hash(row_id, spec_hash)


def open_command(db: Session, spec: CommandOpen) -> Outcome[CommandRow]:
    return Outcome(SandboxService(db).open_command(spec))


def record_command_started(db: Session, command_id: UUID) -> Outcome[None]:
    SandboxService(db).record_started(command_id)
    return Outcome(None)


def detach_command(db: Session, command_id: UUID, outcome: CommandOutcome) -> Outcome[CommandRow | None]:
    return Outcome(SandboxService(db).detach(command_id, outcome))


def finish_command(
    db: Session, command_id: UUID, outcome: CommandOutcome
) -> Outcome[CommandRow | None]:
    return Outcome(SandboxService(db).finish(command_id, outcome))


def read_session_command(db: Session, session_id: int, command_id: UUID) -> CommandRow | None:
    return SandboxService(db).command(session_id, command_id)


def read_command(db: Session, command_id: UUID) -> CommandRow | None:
    return SandboxService(db).command_by_id(command_id)


def read_command_sandbox(db: Session, command_id: UUID) -> SandboxBinding | None:
    return SandboxService(db).sandbox_of_command(command_id)


def list_session_commands(db: Session, session_id: int, limit: int) -> list[CommandRow]:
    return SandboxService(db).list_commands(session_id, limit)


def claim_command_watch(
    db: Session, owner: str, lease_seconds: int, limit: int
) -> list[WatchedCommand]:
    return SandboxService(db).claim_watch(owner, lease_seconds, limit)


def record_command_progress(
    db: Session, command_id: UUID, owner: str, outcome: CommandOutcome, lease_seconds: int
) -> bool:
    return SandboxService(db).record_progress(command_id, owner, outcome, lease_seconds)


def finish_watched_command(
    db: Session, command_id: UUID, owner: str, outcome: CommandOutcome
) -> Outcome[CommandRow | None]:
    row, wake = SandboxService(db).finish_watched(command_id, owner, outcome)
    return Outcome(row, wake=wake)


def release_sandbox(db: Session, row_id: int) -> bool:
    return SandboxService(db).release_one(row_id)


def claim_sandbox_releases(db: Session, lease_seconds: int, limit: int) -> list[SandboxRelease]:
    return SandboxService(db).claim_releases(lease_seconds, limit)


def complete_sandbox_release(db: Session, release_id: int) -> None:
    SandboxService(db).complete_release(release_id)


def retry_sandbox_release(db: Session, release_id: int, error: str, backoff_seconds: int) -> None:
    SandboxService(db).retry_release(release_id, error, backoff_seconds)


def read_live_sandboxes(db: Session, driver: str) -> list[LiveSandbox]:
    return SandboxService(db).live_sandboxes(driver)


def mark_orphan_sandbox(db: Session, driver: str, external_id: str) -> None:
    SandboxService(db).destroy_orphan(driver, external_id)
