"""工作区域的数据层：工作区与成员的业务规则；模块末尾是 HTTP 接口经 AsyncSession 直接执行的数据库操作。"""

import hashlib
import secrets
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.schemas import RoleSummary
from authorization.service import AuthorizationService
from core.errors import AgentException
from database.integrity import unique_conflicts
from user.models import UserRecord
from user.service import UserService
from workspace.models import (
    WorkspaceJoinRequestRecord,
    WorkspaceMemberRecord,
    WorkspaceRecord,
)
from workspace.repository import (
    WorkspaceInvitationRepository,
    WorkspaceMemberRepository,
    WorkspaceRepository,
)
from workspace.schemas import (
    WorkspaceCreateRequest,
    WorkspaceInvitationCreatedResponse,
    WorkspaceInvitationLinkPageResponse,
    WorkspaceInvitationLinkResponse,
    WorkspaceInvitationPreviewResponse,
    WorkspaceJoinRequestPageResponse,
    WorkspaceJoinRequestResponse,
    WorkspaceJoinRequestSelfResponse,
    WorkspaceMemberDetailResponse,
    WorkspaceMemberGroupSummary,
    WorkspaceMemberPageResponse,
    WorkspaceMemberResponse,
    WorkspaceResponse,
)

# 工作区名称与标识的唯一索引（含已软删除的工作区）：建工作区与注册按它识别冲突（flush 抛 IntegrityError），
# 不靠先查后插。
WORKSPACE_NAME_INDEX = "ix_workspaces_name"
WORKSPACE_SLUG_INDEX = "ix_workspaces_slug"
WORKSPACE_IDENTIFIER_INDEXES = frozenset({WORKSPACE_NAME_INDEX, WORKSPACE_SLUG_INDEX})
# 成员关系的唯一索引 (workspace_id, user_id)，含已软删除的成员（重新邀请复用旧行）：并发邀请同一用户按它识别。
MEMBER_INDEX = "ix_workspace_members_workspace_user"
JOIN_REQUEST_PENDING_INDEX = "uq_workspace_join_requests_pending_user"
INVITATION_MIN_DURATION = timedelta(days=7)
INVITATION_MAX_DURATION = timedelta(days=90)


@dataclass(frozen=True)
class InvitationTarget:
    """已校验并在当前事务中锁定的邀请目标。"""

    workspace_id: UUID
    invitation_link_id: UUID


class _Unset:
    """参数哨兵：区分“未传”与“显式传 None”，便于 PATCH 语义把字段清空。"""


UNSET = _Unset()


class WorkspaceService:
    """维护工作区及其成员，在成员关系变更时协同授权域。"""

    def __init__(self, db: AsyncSession):
        self.db = db
        self.authz = AuthorizationService(db)
        self.repo = WorkspaceRepository(db)
        self.member_repo = WorkspaceMemberRepository(db)
        self.invitation_repo = WorkspaceInvitationRepository(db)
        self.user_service = UserService(db)

    async def create_invitation_link(
        self,
        workspace_id: UUID,
        creator_user_id: UUID,
        expires_at: datetime,
        *,
        recipient_email: str | None = None,
    ) -> WorkspaceInvitationCreatedResponse:
        await self.authz.require(workspace_id, creator_user_id, Permission.MEMBER_INVITE)
        await self._require_available_workspace(workspace_id)
        now = datetime.now(UTC)
        if expires_at.tzinfo is None or expires_at.utcoffset() is None:
            raise AgentException.message(
                "邀请链接失效时间必须包含时区",
                {"field": "expires_at"},
                status_code=400,
                error_code="INVITATION_EXPIRY_TIMEZONE_REQUIRED",
            )
        normalized_expiry = expires_at.astimezone(UTC)
        duration = normalized_expiry - now
        if duration < INVITATION_MIN_DURATION or duration > INVITATION_MAX_DURATION:
            raise AgentException.message(
                "邀请链接有效期必须在 7 至 90 天之间",
                {"field": "expires_at", "min_days": 7, "max_days": 90},
                status_code=400,
                error_code="INVITATION_EXPIRY_OUT_OF_RANGE",
            )

        if recipient_email is not None:
            recipient = await self.user_service.get_user_by_email(recipient_email)
            if recipient is not None:
                member = await self.member_repo.get_by_workspace_and_user(workspace_id, recipient.id)
                if member is not None:
                    raise _member_exists(recipient_email)

        token = secrets.token_urlsafe(32)
        token_hash = hashlib.sha256(token.encode("utf-8")).hexdigest()
        link = await self.invitation_repo.create_link(
            workspace_id,
            creator_user_id,
            token_hash,
            token,
            normalized_expiry,
        )
        return WorkspaceInvitationCreatedResponse(
            id=link.id,
            token=token,
            expires_at=link.expires_at,
            created_at=link.created_at,
        )

    async def list_invitation_links(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        *,
        limit: int,
        offset: int,
    ) -> WorkspaceInvitationLinkPageResponse:
        await self.authz.require(workspace_id, actor_user_id, Permission.MEMBER_READ)
        links = await self.invitation_repo.list_links(workspace_id, limit=limit, offset=offset)
        applicant_counts = await self.invitation_repo.applicant_counts([link.id for link in links])
        now = datetime.now(UTC)
        items: list[WorkspaceInvitationLinkResponse] = []
        for link in links:
            items.append(
                WorkspaceInvitationLinkResponse(
                    id=link.id,
                    workspace_id=link.workspace_id,
                    created_by_user_id=link.created_by_user_id,
                    token=link.token,
                    expires_at=link.expires_at,
                    status="expired" if link.expires_at <= now else "active",
                    applicant_count=applicant_counts.get(link.id, 0),
                    created_at=link.created_at,
                )
            )
        total = await self.invitation_repo.count_links(workspace_id)
        return WorkspaceInvitationLinkPageResponse(
            items=items,
            total=total,
            limit=limit,
            offset=offset,
        )

    async def delete_invitation_link(
        self,
        workspace_id: UUID,
        link_id: UUID,
        actor_user_id: UUID,
    ) -> None:
        await self.authz.require(workspace_id, actor_user_id, Permission.MEMBER_INVITE)
        link = await self.invitation_repo.link_by_id(workspace_id, link_id, for_update=True)
        if link is None:
            raise AgentException.message(
                "邀请链接不存在",
                status_code=404,
                error_code="INVITATION_LINK_NOT_FOUND",
            )
        await self.invitation_repo.delete_link(link)

    async def resolve_invitation_token(self, token: str) -> InvitationTarget:
        """校验 token 并锁定链接，供注册编排在同一事务内继续创建申请。"""
        token_hash = hashlib.sha256(token.encode("utf-8")).hexdigest()
        link = await self.invitation_repo.link_by_token_hash(token_hash, for_update=True)
        if link is None:
            raise AgentException.message(
                "邀请链接无效",
                status_code=404,
                error_code="INVITATION_LINK_INVALID",
            )
        workspace = await self._require_available_workspace(link.workspace_id)
        if link.revoked_at is not None:
            raise AgentException.message(
                "邀请链接已撤销",
                status_code=410,
                error_code="INVITATION_LINK_REVOKED",
            )
        if link.expires_at <= datetime.now(UTC):
            raise AgentException.message(
                "邀请链接已过期",
                status_code=410,
                error_code="INVITATION_LINK_EXPIRED",
            )
        return InvitationTarget(workspace_id=workspace.id, invitation_link_id=link.id)

    async def preview_invitation(self, token: str) -> WorkspaceInvitationPreviewResponse:
        target = await self.resolve_invitation_token(token)
        workspace = await self._require_available_workspace(target.workspace_id)
        link = await self.invitation_repo.link_by_id(target.workspace_id, target.invitation_link_id)
        if link is None:
            raise AgentException.message(
                "邀请链接无效",
                status_code=404,
                error_code="INVITATION_LINK_INVALID",
            )
        return WorkspaceInvitationPreviewResponse(
            workspace_name=workspace.display_name,
            expires_at=link.expires_at,
        )

    async def create_join_request(
        self,
        target: InvitationTarget,
        user_id: UUID,
    ) -> WorkspaceJoinRequestRecord:
        """创建加入申请；调用方须在当前事务先锁定并校验邀请链接。"""
        await self._require_available_workspace(target.workspace_id)
        member = await self.member_repo.get_by_workspace_and_user(target.workspace_id, user_id)
        if member is not None and member.joined_at is not None:
            raise AgentException.message(
                "你已经是该工作区成员",
                status_code=409,
                error_code="WORKSPACE_MEMBER_ALREADY_JOINED",
            )
        pending = await self.invitation_repo.pending_request(target.workspace_id, user_id)
        if pending is not None:
            raise AgentException.message(
                "已有一条待审核的工作区申请",
                status_code=409,
                error_code="WORKSPACE_JOIN_REQUEST_PENDING",
            )
        return await self.invitation_repo.create_join_request(
            target.workspace_id,
            user_id,
            target.invitation_link_id,
        )

    async def apply_for_workspace(
        self,
        token: str,
        user_id: UUID,
    ) -> WorkspaceJoinRequestResponse:
        target = await self.resolve_invitation_token(token)
        request = await self.create_join_request(target, user_id)
        user = await self.user_service.get_user(user_id)
        return self._join_request_response(request, user)

    async def list_join_requests(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        *,
        status: str | None,
        limit: int,
        offset: int,
    ) -> WorkspaceJoinRequestPageResponse:
        await self.authz.require(workspace_id, actor_user_id, Permission.MEMBER_READ)
        requests = await self.invitation_repo.list_join_requests(
            workspace_id,
            status=status,
            limit=limit,
            offset=offset,
        )
        users = await self.user_service.list_users_by_ids([item.user_id for item in requests])
        users_by_id = {user.id: user for user in users}
        items = [
            self._join_request_response(item, users_by_id[item.user_id])
            for item in requests
            if item.user_id in users_by_id
        ]
        total = await self.invitation_repo.count_join_requests(workspace_id, status=status)
        return WorkspaceJoinRequestPageResponse(items=items, total=total, limit=limit, offset=offset)

    async def list_my_join_requests(self, user_id: UUID) -> list[WorkspaceJoinRequestSelfResponse]:
        requests = await self.invitation_repo.list_user_join_requests(user_id)
        workspace_ids = list(dict.fromkeys(item.workspace_id for item in requests))
        workspaces = await self.repo.list_by_ids(workspace_ids)
        workspaces_by_id = {workspace.id: workspace for workspace in workspaces}
        user = await self.user_service.get_user(user_id)
        results: list[WorkspaceJoinRequestSelfResponse] = []
        for item in requests:
            workspace = workspaces_by_id.get(item.workspace_id)
            if workspace is None:
                continue
            response = self._join_request_response(item, user)
            results.append(
                WorkspaceJoinRequestSelfResponse(
                    **response.model_dump(),
                    workspace_name=workspace.display_name,
                )
            )
        return results

    async def review_join_request(
        self,
        workspace_id: UUID,
        request_id: UUID,
        reviewer_user_id: UUID,
        *,
        approved: bool,
        review_note: str | None,
    ) -> WorkspaceJoinRequestResponse:
        await self.lock_for_authorization(workspace_id)
        await self.authz.require(workspace_id, reviewer_user_id, Permission.MEMBER_REVIEW)
        request = await self.invitation_repo.join_request(workspace_id, request_id, for_update=True)
        if request is None:
            raise AgentException.message(
                "工作区加入申请不存在",
                status_code=404,
                error_code="WORKSPACE_JOIN_REQUEST_NOT_FOUND",
            )
        if request.status != "pending":
            raise AgentException.message(
                "该申请已处理",
                status_code=409,
                error_code="WORKSPACE_JOIN_REQUEST_ALREADY_REVIEWED",
            )
        user = await self.user_service.get_user(request.user_id)
        if user.suspended:
            raise AgentException.message(
                "不能批准或拒绝已停用账号的申请",
                status_code=409,
                error_code="USER_SUSPENDED",
            )

        now = datetime.now(UTC)
        if approved:
            existing = await self.member_repo.get_by_workspace_and_user(workspace_id, request.user_id)
            if existing is not None and existing.joined_at is not None:
                raise AgentException.message(
                    "申请人已经是该工作区成员",
                    status_code=409,
                    error_code="WORKSPACE_MEMBER_ALREADY_JOINED",
                )
            source = None
            if request.invitation_link_id is not None:
                source = await self.invitation_repo.link_by_id(
                    workspace_id,
                    request.invitation_link_id,
                )
            await self.member_repo.create(
                workspace_id=workspace_id,
                user_id=request.user_id,
                invited_by=source.created_by_user_id if source is not None else None,
                invited_at=now,
                joined_at=now,
            )
            request.status = "approved"
        else:
            request.status = "rejected"
        request.reviewed_by_user_id = reviewer_user_id
        request.reviewed_at = now
        request.review_note = review_note
        await self.invitation_repo.update_join_request(request)
        return self._join_request_response(request, user)

    async def _require_available_workspace(self, workspace_id: UUID) -> WorkspaceRecord:
        workspace = await self.repo.get_by_id(workspace_id)
        if workspace is None or workspace.is_deleted:
            raise AgentException.message(
                "工作区不存在",
                status_code=404,
                error_code="WORKSPACE_NOT_FOUND",
            )
        if workspace.suspended:
            raise AgentException.message(
                "工作区已停用",
                status_code=403,
                error_code="WORKSPACE_SUSPENDED",
            )
        return workspace

    @staticmethod
    def _join_request_response(
        request: WorkspaceJoinRequestRecord,
        user: UserRecord,
    ) -> WorkspaceJoinRequestResponse:
        request_data = {
            "id": request.id,
            "workspace_id": request.workspace_id,
            "user_id": request.user_id,
            "username": user.username,
            "email": user.email,
            "full_name": user.full_name,
            "invitation_link_id": request.invitation_link_id,
            "status": request.status,
            "created_at": request.created_at,
            "reviewed_by_user_id": request.reviewed_by_user_id,
            "reviewed_at": request.reviewed_at,
            "review_note": request.review_note,
        }
        return WorkspaceJoinRequestResponse.model_validate(request_data)

    async def create_workspace(
        self,
        creator_user_id: UUID,
        name: str,
        slug: str,
        display_name: str,
        workspace_type: str = "team",
        logo_url: str | None = None,
        industry: str | None = None,
        company_size: str | None = None,
        billing_email: str | None = None,
    ) -> WorkspaceRecord:
        """创建工作区，并在同一事务中把创建者登记为 Admin。

        名称与标识是否被占用只由唯一索引判定，flush 抛 IntegrityError，由写入操作 create_workspace 转成 409。
        """
        return await self._insert_with_admin(
            creator_user_id,
            name=name,
            slug=slug,
            display_name=display_name,
            workspace_type=workspace_type,
            logo_url=logo_url,
            industry=industry,
            company_size=company_size,
            billing_email=billing_email,
        )

    async def create_personal_workspace(
        self,
        creator_user_id: UUID,
        username: str,
        full_name: str | None,
    ) -> WorkspaceRecord:
        """注册时建个人工作区并把用户登记为 Admin，名称与标识随用户名生成。

        不先查后插：已软删除的工作区仍占着唯一索引、并发注册在插入前都查不到对方，冲突只由唯一索引判定，
        flush 抛 IntegrityError（索引见 WORKSPACE_IDENTIFIER_INDEXES），由注册脚本转成 409。
        """
        return await self._insert_with_admin(
            creator_user_id,
            name=f"{username}_personal",
            slug=f"{username}-personal",
            display_name=f"{full_name or username}的个人空间",
            workspace_type="personal",
        )

    async def _insert_with_admin(self, creator_user_id: UUID, **values: Any) -> WorkspaceRecord:
        workspace = await self.repo.create(**values)
        member = await self.member_repo.create(
            workspace_id=workspace.id,
            user_id=creator_user_id,
            joined_at=datetime.now(UTC),
        )
        await self.authz.initialize_admin(workspace.id, member.id, creator_user_id)
        return workspace

    async def get_workspace(self, workspace_id: UUID) -> WorkspaceRecord:
        workspace = await self.repo.get_by_id(workspace_id)
        if workspace is None or workspace.is_deleted:
            raise AgentException.message(
                "工作区不存在",
                status_code=404,
                error_code="WORKSPACE_NOT_FOUND",
            )
        return workspace

    async def lock_for_quota(self, workspace_id: UUID) -> None:
        """锁住工作区行，串行化按工作区统计的配额核对（如会话沙箱数）；工作区不存在或已删除时报错。"""
        workspace = await self.repo.lock(workspace_id)
        if workspace is None or workspace.is_deleted:
            raise AgentException.message(
                "工作区不存在",
                status_code=404,
                error_code="WORKSPACE_NOT_FOUND",
            )

    async def filter_existing_ids(self, workspace_ids: list[UUID]) -> set[UUID]:
        """返回其中未删除的工作区 ID；不存在或已删除的不报错，直接不出现在结果中。"""
        existing_ids = await self.repo.list_existing_ids(list(dict.fromkeys(workspace_ids)))
        return set(existing_ids)

    async def get_display_names_by_ids(self, workspace_ids: list[UUID]) -> dict[UUID, str]:
        """按 ID 批量取工作区展示名；已删除或不存在的工作区不出现在结果中，由调用方决定怎么显示。"""
        workspaces = await self.repo.list_by_ids(list(dict.fromkeys(workspace_ids)))
        display_names: dict[UUID, str] = {}
        for workspace in workspaces:
            display_names[workspace.id] = workspace.display_name
        return display_names

    async def list_workspaces(
        self,
        limit: int = 100,
        offset: int = 0,
    ) -> list[WorkspaceRecord]:
        return await self.repo.list_all(limit=limit, offset=offset)

    async def list_user_workspace_memberships(
        self,
        user_id: UUID,
    ) -> list[WorkspaceMemberRecord]:
        """返回已经正式加入且工作区仍可用的成员关系。"""
        memberships = await self.member_repo.list_by_user(user_id)
        active_memberships: list[WorkspaceMemberRecord] = []
        for member in memberships:
            workspace = member.workspace
            # 全局软删除过滤会让指向已删除工作区的已加载关系表现为 None。
            if workspace is None or workspace.is_deleted or workspace.suspended:
                continue
            active_memberships.append(member)
        return active_memberships

    async def list_user_workspaces(self, user_id: UUID) -> list[WorkspaceRecord]:
        """仅返回已经正式加入且仍可用的工作区。"""
        memberships = await self.list_user_workspace_memberships(user_id)
        return [member.workspace for member in memberships]

    async def update_workspace(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        display_name: str | None | _Unset = UNSET,
        logo_url: str | None | _Unset = UNSET,
        industry: str | None | _Unset = UNSET,
        company_size: str | None | _Unset = UNSET,
        billing_email: str | None | _Unset = UNSET,
        settings: dict | None | _Unset = UNSET,
    ) -> WorkspaceRecord:
        """部分更新工作区，要求编辑权限；未传的字段保持不变。

        display_name 不可清空，传 None 时忽略；settings 传 None 时重置为空字典。
        """
        await self.authz.require(workspace_id, actor_user_id, Permission.WORKSPACE_UPDATE)
        workspace = await self.get_workspace(workspace_id)
        if not isinstance(display_name, _Unset) and display_name is not None:
            workspace.display_name = display_name
        if not isinstance(logo_url, _Unset):
            workspace.logo_url = logo_url
        if not isinstance(industry, _Unset):
            workspace.industry = industry
        if not isinstance(company_size, _Unset):
            workspace.company_size = company_size
        if not isinstance(billing_email, _Unset):
            workspace.billing_email = billing_email
        if not isinstance(settings, _Unset):
            workspace.settings = settings or {}
        return await self.repo.update(workspace)

    async def delete_workspace(self, workspace_id: UUID, actor_user_id: UUID) -> None:
        """软删除工作区，仅 Admin 可操作。"""
        await self.authz.require(workspace_id, actor_user_id, Permission.WORKSPACE_DELETE)
        workspace = await self.get_workspace(workspace_id)
        await self.repo.delete(workspace)

    async def get_membership(
        self,
        workspace_id: UUID,
        user_id: UUID,
    ) -> WorkspaceMemberRecord | None:
        return await self.member_repo.get_by_workspace_and_user(workspace_id, user_id)

    async def require_active_membership(
        self,
        workspace_id: UUID,
        user_id: UUID,
    ) -> WorkspaceMemberRecord:
        """要求工作区存在且未停用，用户已接受邀请正式加入；是各域成员校验的统一入口。"""
        workspace = await self.repo.get_by_id(workspace_id)
        if workspace is None or workspace.is_deleted:
            raise AgentException.message("当前工作区不存在", status_code=403)
        if workspace.suspended:
            raise AgentException.message(
                "当前工作区已被停用",
                status_code=403,
                error_code="WORKSPACE_SUSPENDED",
            )
        member = await self.member_repo.get_by_workspace_and_user(workspace_id, user_id)
        if member is None or member.joined_at is None:
            raise AgentException.message(
                "当前用户不是该工作区的有效成员",
                status_code=403,
                error_code="WORKSPACE_MEMBER_REQUIRED",
            )
        user = await self.user_service.get_user(user_id)
        if user.suspended:
            raise AgentException.message(
                "用户已被禁用",
                status_code=403,
                error_code="USER_SUSPENDED",
            )
        return member

    async def require_active_member(
        self,
        workspace_id: UUID,
        user_id: UUID,
    ) -> WorkspaceRecord:
        """兼容认证域的既有契约，校验后返回工作区。"""
        await self.require_active_membership(workspace_id, user_id)
        return await self.get_workspace(workspace_id)

    async def lock_for_authorization(self, workspace_id: UUID) -> None:
        """串行化成员与授权写入，在同一把工作区行锁下检查最后一位管理员。"""
        workspace = await self.repo.lock(workspace_id)
        if workspace is None or workspace.is_deleted or workspace.suspended:
            raise AgentException.message("工作区不可用", status_code=403)

    async def has_active_members(self, workspace_id: UUID, member_ids: list[UUID]) -> bool:
        if not member_ids:
            return False
        members = await self.member_repo.list_by_workspace(workspace_id)
        user_ids = [m.user_id for m in members if m.id in member_ids and m.joined_at]
        users = await self.user_service.list_users_by_ids(user_ids)
        return any(not user.suspended for user in users)

    async def ensure_user_removable(self, user_id: UUID) -> None:
        memberships = await self.member_repo.list_by_user(user_id)
        for member in sorted(memberships, key=lambda row: row.workspace_id):
            if member.workspace is None:
                continue
            await self.repo.lock(member.workspace_id)
            await self.authz.ensure_other_admin(member.workspace_id, member.id)

    async def is_member(self, workspace_id: UUID, user_id: UUID) -> bool:
        """只看成员记录是否已正式加入，不检查工作区是否已停用。"""
        member = await self.member_repo.get_by_workspace_and_user(workspace_id, user_id)
        return member is not None and member.joined_at is not None

    async def is_active_member(self, workspace_id: UUID, user_id: UUID) -> bool:
        """require_active_membership 的布尔版本，同时检查工作区状态。"""
        try:
            await self.require_active_membership(workspace_id, user_id)
        except AgentException:
            return False
        return True

    async def require_active_user_ids(
        self,
        workspace_id: UUID,
        user_ids: list[UUID],
    ) -> list[WorkspaceMemberRecord]:
        """校验一组用户都是当前工作区的有效成员，并返回去重后的成员记录。"""
        unique_ids = list(dict.fromkeys(user_ids))
        members = await self.member_repo.list_by_user_ids(workspace_id, unique_ids)
        found_ids = {member.user_id for member in members}
        missing_ids = [user_id for user_id in unique_ids if user_id not in found_ids]
        if missing_ids:
            raise AgentException.message(
                "共享或组织目标包含非工作区成员",
                {"user_ids": missing_ids},
                status_code=400,
                error_code="WORKSPACE_MEMBER_TARGET_INVALID",
            )
        users = await self.user_service.list_users_by_ids(unique_ids)
        users_by_id = {user.id: user for user in users}
        unavailable_ids = [user_id for user_id in unique_ids if user_id not in users_by_id]
        if unavailable_ids:
            raise AgentException.message(
                "组织目标包含不存在或已删除的用户",
                {"user_ids": unavailable_ids},
                status_code=400,
                error_code="USER_TARGET_INVALID",
            )
        suspended_ids = [user.id for user in users if user.suspended]
        if suspended_ids:
            raise AgentException.message(
                "不能将已停用账号加入组织关系",
                {"user_ids": suspended_ids},
                status_code=409,
                error_code="USER_SUSPENDED",
            )
        return members

    async def invite_member(
        self,
        workspace_id: UUID,
        inviter_user_id: UUID,
        email: str,
    ) -> WorkspaceMemberRecord:
        """邀请只建立待接受的成员关系，不授予业务权限。"""
        await self.lock_for_authorization(workspace_id)
        await self.authz.require(workspace_id, inviter_user_id, Permission.MEMBER_INVITE)
        invited_user = await self.user_service.get_user_by_email(email)
        if invited_user is None:
            raise AgentException.message(
                "被邀请的用户不存在",
                status_code=404,
                error_code="USER_NOT_FOUND",
            )
        if invited_user.suspended:
            raise AgentException.message(
                "不能邀请已停用的用户",
                status_code=409,
                error_code="USER_SUSPENDED",
            )
        # 已加入或已有待接受的邀请都算已存在，不重复邀请。
        existing = await self.member_repo.get_by_workspace_and_user(
            workspace_id,
            invited_user.id,
        )
        if existing is not None:
            raise _member_exists(email)
        # 并发邀请同一用户时两边都查不到对方，后到者插入撞 MEMBER_INDEX，由写入操作 invite_member 转成 409。
        member = await self.member_repo.create(
            workspace_id=workspace_id,
            user_id=invited_user.id,
            invited_by=inviter_user_id,
            invited_at=datetime.now(UTC),
        )
        await self.authz.clear_member_roles(workspace_id, member.id, inviter_user_id)
        return member

    async def accept_invite(
        self,
        workspace_id: UUID,
        user_id: UUID,
    ) -> WorkspaceMemberRecord:
        """被邀请人接受邀请，写入 joined_at 后才成为有效成员。"""
        await self.lock_for_authorization(workspace_id)
        member = await self.member_repo.get_by_workspace_and_user(workspace_id, user_id)
        if member is None or member.invited_at is None:
            raise AgentException.message(
                "邀请记录不存在",
                status_code=404,
                error_code="WORKSPACE_INVITATION_NOT_FOUND",
            )
        if member.joined_at is not None:
            raise AgentException.message(
                "已经加入工作区",
                status_code=409,
                error_code="WORKSPACE_MEMBER_ALREADY_JOINED",
            )
        member.joined_at = datetime.now(UTC)
        return await self.member_repo.update(member)

    async def list_members(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
    ) -> list[tuple[WorkspaceMemberRecord, dict[str, object]]]:
        await self.authz.require(workspace_id, actor_user_id, Permission.MEMBER_READ)
        members = await self.member_repo.list_by_workspace(workspace_id)
        return await self._attach_users(members)

    async def list_members_page(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        *,
        department_id: UUID | None = None,
        include_descendants: bool = False,
        group_id: UUID | None = None,
        keyword: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> WorkspaceMemberPageResponse:
        """按组织条件批量筛选成员并分页，聚合角色与群组摘要。"""
        await self.authz.require(workspace_id, actor_user_id, Permission.MEMBER_READ)
        if status not in {None, "joined", "pending"}:
            raise AgentException.message(
                "成员状态参数无效",
                {"field": "status"},
                status_code=400,
                error_code="WORKSPACE_MEMBER_STATUS_INVALID",
            )

        department_ids: list[UUID] | None = None
        if department_id is not None:
            from department.service import DepartmentService

            department_service = DepartmentService(self.db)
            department_ids = await department_service.get_department_filter_ids(
                workspace_id,
                department_id,
                include_descendants=include_descendants,
            )

        candidate_user_ids: list[UUID] | None = None
        if group_id is not None:
            from group.service import GroupService

            candidate_user_ids = await GroupService(self.db).list_member_user_ids(
                workspace_id,
                group_id,
            )
        if keyword is not None and keyword.strip():
            keyword_user_ids = await self.user_service.list_user_ids_by_keyword(keyword)
            if candidate_user_ids is None:
                candidate_user_ids = keyword_user_ids
            else:
                keyword_user_id_set = set(keyword_user_ids)
                candidate_user_ids = [
                    user_id for user_id in candidate_user_ids if user_id in keyword_user_id_set
                ]

        joined: bool | None = None
        if status == "joined":
            joined = True
        elif status == "pending":
            joined = False
        total = await self.member_repo.count_filtered(
            workspace_id,
            department_ids=department_ids,
            joined=joined,
            user_ids=candidate_user_ids,
        )
        members = await self.member_repo.list_filtered(
            workspace_id,
            department_ids=department_ids,
            joined=joined,
            user_ids=candidate_user_ids,
            limit=limit,
            offset=offset,
        )
        users = await self.user_service.list_users_by_ids([member.user_id for member in members])
        users_by_id = {user.id: user for user in users}
        page_members = [member for member in members if member.user_id in users_by_id]
        roles = await self.authz.member_roles([member.id for member in page_members])
        from group.service import GroupService

        group_summaries = await GroupService(self.db).list_group_summaries_for_users(
            workspace_id,
            [member.user_id for member in page_members],
        )
        items: list[WorkspaceMemberDetailResponse] = []
        for member in page_members:
            user = users_by_id[member.user_id]
            item_groups = [
                WorkspaceMemberGroupSummary.model_validate(summary)
                for summary in group_summaries.get(member.user_id, [])
            ]
            items.append(
                WorkspaceMemberDetailResponse(
                    id=member.id,
                    workspace_id=member.workspace_id,
                    user_id=member.user_id,
                    username=user.username,
                    email=user.email,
                    full_name=user.full_name,
                    avatar_url=user.avatar_url,
                    groups=item_groups,
                    status="joined" if member.joined_at is not None else "pending",
                    roles=roles.get(member.id, []),
                    department_id=member.department_id,
                    job_title=member.job_title,
                    invited_by=member.invited_by,
                    invited_at=member.invited_at,
                    joined_at=member.joined_at,
                    created_at=member.created_at,
                    updated_at=member.updated_at,
                )
            )
        return WorkspaceMemberPageResponse(
            items=items,
            total=total,
            limit=limit,
            offset=offset,
        )

    async def list_members_by_department_ids(
        self,
        workspace_id: UUID,
        department_ids: list[UUID],
    ) -> list[tuple[WorkspaceMemberRecord, dict[str, object]]]:
        """供 DepartmentService 在完成权限校验后读取部门成员。"""
        members = await self.member_repo.list_by_department_ids(workspace_id, department_ids)
        return await self._attach_users(members)

    async def list_active_member_user_ids(
        self,
        workspace_id: UUID,
        *,
        department_id: UUID | None,
        candidate_user_ids: list[UUID] | None,
    ) -> list[UUID]:
        """供已完成鉴权的调用方组合组织筛选，只返回工作区正式成员的用户 ID。"""
        user_ids = await self.member_repo.list_active_user_ids(
            workspace_id, department_id=department_id, candidate_user_ids=candidate_user_ids
        )
        users = await self.user_service.list_users_by_ids(user_ids)
        return [user.id for user in users if not user.suspended]

    async def _attach_users(
        self,
        members: list[WorkspaceMemberRecord],
    ) -> list[tuple[WorkspaceMemberRecord, dict[str, object]]]:
        """批量查出成员对应的用户摘要；用户已被软删除的成员不出现在结果中。"""
        users = await self.user_service.list_users_by_ids([member.user_id for member in members])
        by_id = {user.id: user for user in users}
        result: list[tuple[WorkspaceMemberRecord, dict[str, object]]] = []
        for member in members:
            user = by_id.get(member.user_id)
            if user is None:
                continue
            result.append(
                (
                    member,
                    {
                        "username": user.username,
                        "email": user.email,
                        "full_name": user.full_name,
                        "avatar_url": user.avatar_url,
                    },
                )
            )
        return result

    async def remove_member(
        self,
        workspace_id: UUID,
        user_id: UUID,
        operator_user_id: UUID,
    ) -> None:
        await self.lock_for_authorization(workspace_id)
        await self.authz.require(workspace_id, operator_user_id, Permission.MEMBER_REMOVE)
        if user_id == operator_user_id:
            raise AgentException.message(
                "不能移除自己的工作区成员身份",
                status_code=409,
                error_code="WORKSPACE_MEMBER_SELF_REMOVE_FORBIDDEN",
            )
        member = await self.get_member(workspace_id, user_id)
        if await self.authz.is_admin_member(workspace_id, member.id):
            await self.authz.require(workspace_id, operator_user_id, Permission.ROLE_MANAGE)
            await self.authz.ensure_other_admin(workspace_id, member.id)
        await self.authz.clear_member_roles(workspace_id, member.id, operator_user_id)
        # 群组成员关系属于 group 域，由该域负责同步软删除。
        # 局部导入：真实双向 Service 依赖，改顶层仍成环 group.service -> workspace.service，待依赖倒置任务处理。
        from group.service import GroupService

        await GroupService(self.db).remove_user_from_workspace_groups(workspace_id, user_id)
        # 部门负责人引用由 department 域维护，工作区移除成员时通过 Service 清理。
        from department.service import DepartmentService

        await DepartmentService(self.db).clear_manager_assignments(workspace_id, user_id)
        await self.member_repo.delete(member)

    async def get_member(self, workspace_id: UUID, user_id: UUID) -> WorkspaceMemberRecord:
        member = await self.member_repo.get_by_workspace_and_user(workspace_id, user_id)
        if member is None:
            raise AgentException.message(
                "成员不存在",
                status_code=404,
                error_code="WORKSPACE_MEMBER_NOT_FOUND",
            )
        return member

    async def require_member_user_available(
        self,
        workspace_id: UUID,
        user_id: UUID,
    ) -> WorkspaceMemberRecord:
        """读取成员关系并拒绝将已停用账号继续用于组织操作。"""
        member = await self.get_member(workspace_id, user_id)
        user = await self.user_service.get_user(user_id)
        if user.suspended:
            raise AgentException.message(
                "不能将已停用账号加入组织关系",
                {"user_id": user_id},
                status_code=409,
                error_code="USER_SUSPENDED",
            )
        return member

    async def set_member_department(
        self,
        workspace_id: UUID,
        user_id: UUID,
        department_id: UUID | None,
        job_title: str | None,
    ) -> WorkspaceMemberRecord:
        """由 DepartmentService 校验组织规则后写入本域的成员记录。"""
        member = await self.get_member(workspace_id, user_id)
        if member.joined_at is None:
            raise AgentException.message(
                "待接受邀请的用户不能分配部门",
                status_code=409,
                error_code="WORKSPACE_INVITATION_PENDING",
            )
        member.department_id = department_id
        member.job_title = job_title
        return await self.member_repo.update(member)

    async def has_members_in_department_ids(
        self,
        workspace_id: UUID,
        department_ids: list[UUID],
    ) -> bool:
        members = await self.member_repo.list_by_department_ids(workspace_id, department_ids)
        return bool(members)

    async def set_member_roles(
        self, workspace_id: UUID, user_id: UUID, operator_user_id: UUID, role_ids: list[UUID]
    ) -> list[RoleSummary]:
        await self.lock_for_authorization(workspace_id)
        await self.authz.require(workspace_id, operator_user_id, Permission.ROLE_MANAGE)
        member = await self.require_active_membership(workspace_id, user_id)
        target = await self.user_service.get_user(user_id)
        if target.suspended and role_ids:
            raise AgentException.message("不能为已停用的账号分配角色", status_code=409)
        return await self.authz.replace_member_roles(
            workspace_id, member.id, operator_user_id, role_ids
        )


# ---------- 数据库操作：HTTP 接口与鉴权依赖经 AsyncSession 直接执行，交回值对象 ----------


async def check_active_member(db: AsyncSession, workspace_id: UUID, user_id: UUID) -> None:
    """鉴权读取操作：工作区可用，用户已正式加入。"""
    await WorkspaceService(db).require_active_member(workspace_id, user_id)


async def create_workspace(
    db: AsyncSession,
    creator_user_id: UUID,
    payload: WorkspaceCreateRequest,
) -> WorkspaceResponse:
    """建工作区并把创建者登记为 Admin；名称或标识已被占用（含已删除的工作区、并发建同名）返回 409。"""
    conflicts = {
        WORKSPACE_NAME_INDEX: AgentException.message(
            "工作区名称已被占用，请换一个名称",
            {"field": "name"},
            status_code=409,
            error_code="WORKSPACE_NAME_CONFLICT",
        ),
        WORKSPACE_SLUG_INDEX: AgentException.message(
            "工作区标识已被占用，请换一个标识",
            {"field": "slug"},
            status_code=409,
            error_code="WORKSPACE_SLUG_CONFLICT",
        ),
    }
    with unique_conflicts(conflicts):
        workspace = await WorkspaceService(db).create_workspace(
            creator_user_id=creator_user_id,
            name=payload.name,
            slug=payload.slug,
            display_name=payload.display_name,
            workspace_type=payload.workspace_type,
            logo_url=payload.logo_url,
            industry=payload.industry,
            company_size=payload.company_size,
            billing_email=payload.billing_email,
        )
    return WorkspaceResponse.model_validate(workspace)


async def list_my_workspaces(db: AsyncSession, user_id: UUID) -> list[WorkspaceResponse]:
    """用户已正式加入且仍可用的工作区，带上用户在其中的角色。"""
    memberships = await WorkspaceService(db).list_user_workspace_memberships(user_id)
    authz = AuthorizationService(db)
    roles = await authz.member_roles([member.id for member in memberships])
    codes = await authz.permissions_by_role(roles)
    result: list[WorkspaceResponse] = []
    for member in memberships:
        assigned = roles.get(member.id, [])
        permissions: set[str] = set()
        for role in assigned:
            permissions.update(codes.get(role.id, []))
        item = WorkspaceResponse.model_validate(member.workspace)
        item.roles = assigned
        item.permission_codes = sorted(permissions)
        if Permission.WORKSPACE_READ not in permissions:
            item.settings = {}
            item.quotas = {}
            item.billing_email = None
        result.append(item)
    return result


async def read_workspace(db: AsyncSession, workspace_id: UUID, user_id: UUID) -> WorkspaceResponse:
    """有效成员查看工作区详情。"""
    service = WorkspaceService(db)
    await service.authz.require(workspace_id, user_id, Permission.WORKSPACE_READ)
    return WorkspaceResponse.model_validate(await service.get_workspace(workspace_id))


async def update_workspace(
    db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    changes: dict[str, Any],
) -> WorkspaceResponse:
    """部分更新工作区；changes 只含客户端显式提交的字段。"""
    workspace = await WorkspaceService(db).update_workspace(
        workspace_id=workspace_id,
        actor_user_id=actor_user_id,
        **changes,
    )
    return WorkspaceResponse.model_validate(workspace)


async def delete_workspace(db: AsyncSession, workspace_id: UUID, actor_user_id: UUID) -> None:
    await WorkspaceService(db).delete_workspace(workspace_id, actor_user_id)


async def list_workspace_members(
    db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    *,
    department_id: UUID | None = None,
    include_descendants: bool = False,
    group_id: UUID | None = None,
    keyword: str | None = None,
    status: str | None = None,
    limit: int = 50,
    offset: int = 0,
) -> WorkspaceMemberPageResponse:
    """有效成员分页列表，带角色、部门和所属群组摘要。"""
    return await WorkspaceService(db).list_members_page(
        workspace_id,
        actor_user_id,
        department_id=department_id,
        include_descendants=include_descendants,
        group_id=group_id,
        keyword=keyword,
        status=status,
        limit=limit,
        offset=offset,
    )


async def invite_member(
    db: AsyncSession,
    workspace_id: UUID,
    inviter_user_id: UUID,
    email: str,
) -> WorkspaceMemberResponse:
    """邀请成员；对方已是成员或已被邀请（含并发邀请同一用户）返回 409。"""
    with unique_conflicts({MEMBER_INDEX: _member_exists(email)}):
        member = await WorkspaceService(db).invite_member(
            workspace_id=workspace_id,
            inviter_user_id=inviter_user_id,
            email=email,
        )
    return WorkspaceMemberResponse.model_validate(member)


def _member_exists(email: str) -> AgentException:
    return AgentException.message(
        "用户已经有工作区成员或邀请记录",
        {"email": email},
        status_code=409,
        error_code="WORKSPACE_MEMBER_EXISTS",
    )


async def accept_invite(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
) -> WorkspaceMemberResponse:
    member = await WorkspaceService(db).accept_invite(workspace_id, user_id)
    return WorkspaceMemberResponse.model_validate(member)


async def remove_member(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    operator_user_id: UUID,
) -> None:
    """移除成员，同一事务里经 group 域清理其群组关系。"""
    await WorkspaceService(db).remove_member(workspace_id, user_id, operator_user_id)


async def create_invitation_link(
    db: AsyncSession,
    workspace_id: UUID,
    creator_user_id: UUID,
    expires_at: datetime,
    *,
    recipient_email: str | None = None,
) -> WorkspaceInvitationCreatedResponse:
    return await WorkspaceService(db).create_invitation_link(
        workspace_id,
        creator_user_id,
        expires_at,
        recipient_email=recipient_email,
    )


async def list_invitation_links(
    db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    *,
    limit: int,
    offset: int,
) -> WorkspaceInvitationLinkPageResponse:
    return await WorkspaceService(db).list_invitation_links(
        workspace_id,
        actor_user_id,
        limit=limit,
        offset=offset,
    )


async def delete_invitation_link(
    db: AsyncSession,
    workspace_id: UUID,
    link_id: UUID,
    actor_user_id: UUID,
) -> None:
    await WorkspaceService(db).delete_invitation_link(
        workspace_id,
        link_id,
        actor_user_id,
    )


async def preview_invitation(
    db: AsyncSession,
    token: str,
) -> WorkspaceInvitationPreviewResponse:
    return await WorkspaceService(db).preview_invitation(token)


async def resolve_invitation_token(db: AsyncSession, token: str) -> InvitationTarget:
    return await WorkspaceService(db).resolve_invitation_token(token)


async def create_join_request(
    db: AsyncSession,
    target: InvitationTarget,
    user_id: UUID,
) -> WorkspaceJoinRequestResponse:
    conflict = AgentException.message(
        "已有一条待审核的工作区申请",
        status_code=409,
        error_code="WORKSPACE_JOIN_REQUEST_PENDING",
    )
    with unique_conflicts({JOIN_REQUEST_PENDING_INDEX: conflict}):
        service = WorkspaceService(db)
        request = await service.create_join_request(target, user_id)
        user = await service.user_service.get_user(user_id)
        return service._join_request_response(request, user)


async def apply_for_workspace(
    db: AsyncSession,
    token: str,
    user_id: UUID,
) -> WorkspaceJoinRequestResponse:
    conflict = AgentException.message(
        "已有一条待审核的工作区申请",
        status_code=409,
        error_code="WORKSPACE_JOIN_REQUEST_PENDING",
    )
    with unique_conflicts({JOIN_REQUEST_PENDING_INDEX: conflict}):
        return await WorkspaceService(db).apply_for_workspace(token, user_id)


async def list_join_requests(
    db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    *,
    status: str | None,
    limit: int,
    offset: int,
) -> WorkspaceJoinRequestPageResponse:
    if status not in {None, "pending", "approved", "rejected"}:
        raise AgentException.message(
            "申请状态参数无效",
            {"field": "status"},
            status_code=400,
            error_code="WORKSPACE_JOIN_REQUEST_STATUS_INVALID",
        )
    return await WorkspaceService(db).list_join_requests(
        workspace_id,
        actor_user_id,
        status=status,
        limit=limit,
        offset=offset,
    )


async def review_join_request(
    db: AsyncSession,
    workspace_id: UUID,
    request_id: UUID,
    reviewer_user_id: UUID,
    *,
    approved: bool,
    review_note: str | None,
) -> WorkspaceJoinRequestResponse:
    return await WorkspaceService(db).review_join_request(
        workspace_id,
        request_id,
        reviewer_user_id,
        approved=approved,
        review_note=review_note,
    )


async def list_my_join_requests(
    db: AsyncSession,
    user_id: UUID,
) -> list[WorkspaceJoinRequestSelfResponse]:
    return await WorkspaceService(db).list_my_join_requests(user_id)
