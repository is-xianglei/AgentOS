"""开发工作区的短事务。一个工具取得一次操作租约，模型推理与人工等待不续租。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from application.models import ApplicationWorkspaceRecord
from application.repository import ApplicationRepository
from core.errors import AgentException
from harness.domain.sandbox import SandboxRef
from session.models import TURN_ACTIVE_STATUSES
from session.service import SessionService

if TYPE_CHECKING:
    from application.service import ApplicationDevelopmentContext

WORKSPACE_LEASE = timedelta(seconds=90)


@dataclass(frozen=True)
class WorkspaceLease:
    id: UUID
    operation_id: UUID
    ref: SandboxRef | None
    initialized: bool
    dirty: bool
    interrupted: bool
    version_id: UUID
    edit_sequence: int
    session_id: UUID
    write: bool
    template_id: UUID

    @property
    def volume_id(self) -> str:
        return f"agentos-{self.id.hex}"


@dataclass(frozen=True)
class WorkspaceCleanup:
    id: UUID
    operation_id: UUID
    ref: SandboxRef | None

    @property
    def volume_id(self) -> str:
        return f"agentos-{self.id.hex}"


@dataclass(frozen=True)
class WorkspaceTemplate:
    protected_files: tuple[str, ...]
    sdk_version: str
    sdk_hash: str


def _sandbox_ref(row: ApplicationWorkspaceRecord) -> SandboxRef | None:
    if row.sandbox_id is None:
        return None
    return SandboxRef("cube", row.sandbox_id, row.access_token)


class WorkspaceService:
    def __init__(self, db: AsyncSession) -> None:
        self.db = db
        self.repo = ApplicationRepository(db)

    async def claim(
        self,
        target: ApplicationDevelopmentContext,
        workspace_id: UUID,
        user_id: UUID,
        session_id: UUID,
        *,
        write: bool,
    ) -> WorkspaceLease:
        """与发布、验收共用草稿行锁。先认领卷标识并提交，断点恢复始终使用同一个标识。"""
        from application.service import _check_draft

        application = await self.repo.get_development_target(
            workspace_id, user_id, target.application_id
        )
        if application is None:
            raise AgentException.message("当前用户不能开发此应用", status_code=403)
        version = await self.repo.get_version(
            target.application_id, target.application_version_id, lock=True
        )
        if version is None:
            raise AgentException.message("应用草稿不存在", status_code=404)
        _check_draft(version, target.edit_sequence)
        row = await self.repo.get_workspace(version.id, lock=True)
        if row is None:
            row = await self.repo.add_workspace(version.id, version.edit_sequence)
        if row.edit_sequence != version.edit_sequence:
            raise AgentException.message(
                "开发卷与当前草稿版本不一致，已保留原卷，请核对版本",
                status_code=409,
                error_code="application_version_conflict",
            )
        now = await self.repo.workspace_clock()
        if row.operation_deadline and row.operation_deadline > now:
            raise AgentException.message(
                "当前草稿有工具正在执行，请稍后重试",
                status_code=409,
                error_code="application_workspace_busy",
            )
        if write and row.owner_session_id and row.owner_session_id != session_id:
            # 仅同一应用开发者可以接续已结束或已删除的会话，等待回答与审批仍算活跃。
            sessions = SessionService(self.db)
            owner = await sessions.get(row.owner_session_id)
            if owner is not None and owner.lifecycle != "archived":
                turn = await sessions.get_active_turn(row.owner_session_id)
                if turn is not None and turn.status in TURN_ACTIVE_STATUSES:
                    raise AgentException.message(
                        "另一开发会话有未保存的改动且仍在处理，请回到该会话继续",
                        status_code=409,
                        error_code="application_workspace_owned",
                    )
        interrupted = row.operation_id is not None
        row.operation_id = uuid4()
        row.operation_deadline = now + WORKSPACE_LEASE
        return WorkspaceLease(
            id=row.id,
            operation_id=row.operation_id,
            ref=_sandbox_ref(row),
            initialized=row.initialized,
            dirty=row.owner_session_id is not None,
            interrupted=interrupted,
            version_id=version.id,
            edit_sequence=version.edit_sequence,
            session_id=session_id,
            write=write,
            template_id=version.template_release_id,
        )

    async def template(self, template_id: UUID) -> WorkspaceTemplate:
        template = await self.repo.get_template(template_id)
        if template is None or not template.toolchain.get("sdk_sha256"):
            raise AgentException.message("应用模板或运行 SDK 校验信息缺失", status_code=409)
        return WorkspaceTemplate(
            tuple(template.protected_files),
            template.runtime_sdk_version,
            template.toolchain["sdk_sha256"],
        )

    async def _owned(self, lease: WorkspaceLease) -> ApplicationWorkspaceRecord:
        row = await self.repo.lock_workspace_operation(lease.id, lease.operation_id)
        if row is None or row.edit_sequence != lease.edit_sequence:
            raise AgentException.message(
                "开发工作区操作已过期，请重新读取草稿",
                status_code=409,
                error_code="application_workspace_expired",
            )
        return row

    async def renew(self, lease: WorkspaceLease) -> None:
        row = await self._owned(lease)
        row.operation_deadline = await self.repo.workspace_clock() + WORKSPACE_LEASE

    async def bind(self, lease: WorkspaceLease, ref: SandboxRef, *, ready: bool) -> None:
        row = await self._owned(lease)
        row.sandbox_id = ref.external_id
        row.access_token = ref.access_token
        if ready:
            row.initialized = True

    async def begin_write(self, lease: WorkspaceLease) -> None:
        """先持久化未保存标记，再允许远端写入。中断时宁可多提示一次保存。"""
        if not lease.write:
            raise AgentException.message("当前操作只允许读取工程", status_code=403)
        version = await self.repo.get_version(None, lease.version_id, lock=True)
        if (
            version is None
            or version.version_type != "draft"
            or version.edit_sequence != lease.edit_sequence
        ):
            raise AgentException.message("当前草稿已变化，请重新读取", status_code=409)
        row = await self._owned(lease)
        row.owner_session_id = lease.session_id

    async def saved(self, lease: WorkspaceLease, edit_sequence: int) -> None:
        """与源码、构建及会话基线在同一事务内写回，回滚后原卷仍有未保存标记。"""
        if not lease.write or edit_sequence != lease.edit_sequence + 1:
            raise AgentException.message("草稿保存序号不匹配", status_code=409)
        row = await self._owned(lease)
        row.edit_sequence = edit_sequence
        row.owner_session_id = None
        row.operation_id = None
        row.operation_deadline = None
        await self.db.flush()

    async def finish(
        self, lease: WorkspaceLease, *, interrupted: bool, unchanged: bool = False
    ) -> None:
        row = await self._owned(lease)
        if interrupted:
            # 留下前次操作标识，下一次访问必须先销毁可能仍持有写权限的旧沙箱。
            row.operation_deadline = await self.repo.workspace_clock()
        else:
            if unchanged and not lease.dirty and row.owner_session_id == lease.session_id:
                row.owner_session_id = None
            row.operation_id = None
            row.operation_deadline = None

    async def claim_cleanup(self) -> WorkspaceCleanup | None:
        row = await self.repo.next_workspace_cleanup()
        if row is None:
            return None
        row.operation_id = uuid4()
        row.operation_deadline = await self.repo.workspace_clock() + WORKSPACE_LEASE
        return WorkspaceCleanup(row.id, row.operation_id, _sandbox_ref(row))

    async def cleaned(self, cleanup: WorkspaceCleanup) -> None:
        row = await self.repo.lock_workspace_operation(
            cleanup.id, cleanup.operation_id, cleanup=True
        )
        if row is None:
            return
        row.cleaned_at = await self.repo.workspace_clock()
        row.sandbox_id = None
        row.access_token = None
        row.operation_id = None
        row.operation_deadline = None
