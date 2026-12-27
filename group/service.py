"""群组域的数据层；模块末尾是 HTTP 接口经 AsyncSession 直接执行的数据库操作。"""

import re
from datetime import UTC, datetime
from typing import Any, Literal
from uuid import UUID, uuid4

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from core.responses import ErrorBody, PageResponse
from database.integrity import unique_conflicts, violated_constraint
from group.models import GroupMemberRecord, GroupRecord
from group.repository import GroupMemberRepository, GroupRepository
from group.schemas import (
    GroupJoinResponse,
    GroupMemberBatchInviteItem,
    GroupMemberBatchInviteResponse,
    GroupMemberPreview,
    GroupMemberResponse,
    GroupResponse,
    UserBrief,
)
from user.directory_service import UserDirectoryService
from workspace.membership_service import MembershipService
from workspace.models import WorkspaceMemberRecord

# 工作区内群组标识与群组成员关系的部分唯一索引（只约束未删除的行）：写入操作按它识别冲突（含并发），不靠先查后插。
SLUG_INDEX = "uq_groups_active_workspace_slug"
MEMBER_INDEX = "ix_group_members_group_user"


class GroupService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.authz = AuthorizationService(db)
        self.repo = GroupRepository(db)
        self.member_repo = GroupMemberRepository(db)
        self.workspace_service = MembershipService(db)
        self.user_service = UserDirectoryService(db)

    async def create_group(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        **values: Any,
    ) -> GroupRecord:
        """创建群组，创建者同时成为负责人和第一个 owner 成员。

        标识在工作区内是否被占用只由部分唯一索引判定（SLUG_INDEX），flush 抛 IntegrityError，由写入操作转成 409。
        """
        await self.workspace_service.require_active_membership(workspace_id, actor_user_id)
        if not values.get("slug"):
            values["slug"] = _default_group_slug(str(values["name"]))
        group = await self.repo.create(
            workspace_id=workspace_id,
            created_by=actor_user_id,
            owner_id=actor_user_id,
            **values,
        )
        await self.member_repo.create_or_restore(
            group_id=group.id,
            user_id=actor_user_id,
            role="owner",
            invited_by=None,
            joined_at=datetime.now(UTC),
        )
        return group

    async def require_group(self, workspace_id: UUID, group_id: UUID) -> GroupRecord:
        group = await self.repo.get(workspace_id, group_id)
        if group is None:
            raise AgentException.message(
                "群组不存在",
                status_code=404,
                error_code="GROUP_NOT_FOUND",
            )
        return group

    async def require_active_group(self, workspace_id: UUID, group_id: UUID) -> GroupRecord:
        group = await self.require_group(workspace_id, group_id)
        if not group.is_active:
            raise AgentException.message(
                "群组已停用",
                status_code=409,
                error_code="GROUP_INACTIVE",
            )
        return group

    async def list_groups(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        *,
        include_inactive: bool = True,
        group_type: str | None = None,
        search: str | None = None,
        created_from: datetime | None = None,
        created_to: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[GroupRecord], int]:
        workspace_member = await self.workspace_service.require_active_membership(
            workspace_id,
            actor_user_id,
        )
        if created_from is not None and created_to is not None and created_from >= created_to:
            raise AgentException.message(
                "创建时间起点必须早于终点",
                {"field": "created_to"},
                status_code=400,
                error_code="GROUP_CREATED_RANGE_INVALID",
            )
        # 工作区群组管理员 能看到全部群组；其他成员看不到自己未加入的私有群组。
        can_manage = await self.authz.allows_member(
            workspace_id,
            workspace_member.id,
            Permission.GROUP_MANAGE,
        )
        return await self.repo.list_visible(
            workspace_id,
            actor_user_id,
            include_private=can_manage,
            include_inactive=can_manage and include_inactive,
            group_type=group_type,
            search=search,
            created_from=created_from,
            created_to=created_to,
            limit=limit,
            offset=offset,
        )

    async def get_group(
        self,
        workspace_id: UUID,
        group_id: UUID,
        actor_user_id: UUID,
    ) -> GroupRecord:
        """查看群组详情：私有群组仅对已加入的成员和工作区群组管理员 可见。"""
        workspace_member = await self.workspace_service.require_active_membership(
            workspace_id,
            actor_user_id,
        )
        group = await self.require_group(workspace_id, group_id)
        can_manage = await self.authz.allows_member(
            workspace_id,
            workspace_member.id,
            Permission.GROUP_MANAGE,
        )
        if not group.is_active and not can_manage:
            raise AgentException.message(
                "群组已停用",
                status_code=409,
                error_code="GROUP_INACTIVE",
            )
        if group.visibility != "private":
            return group
        if can_manage:
            return group
        # 待审批的申请（joined_at 为空）不算已加入。
        membership = await self.member_repo.get(group.id, actor_user_id)
        if membership is None or membership.joined_at is None:
            raise AgentException.message("无权查看该私有群组", status_code=403)
        return group

    async def update_group(
        self,
        workspace_id: UUID,
        group_id: UUID,
        actor_user_id: UUID,
        updates: dict[str, Any],
    ) -> GroupRecord:
        """更新群组信息，仅群组 owner/admin 或工作区群组管理员 可操作。"""
        if not updates:
            raise AgentException.message(
                "至少需要提供一个待更新字段",
                status_code=400,
                error_code="GROUP_UPDATE_EMPTY",
            )
        group = await self.require_group(workspace_id, group_id)
        if not group.is_active:
            # 停用群组只允许具备群组管理权限的成员单独执行恢复，避免恢复时顺带修改配置。
            if updates != {"is_active": True}:
                raise AgentException.message(
                    "群组已停用，只能先恢复群组",
                    status_code=409,
                    error_code="GROUP_INACTIVE",
                )
            workspace_member = await self.workspace_service.require_active_membership(
                workspace_id,
                actor_user_id,
            )
            if not await self.authz.allows_member(
                workspace_id,
                workspace_member.id,
                Permission.GROUP_MANAGE,
            ):
                raise AgentException.message("无权恢复该群组", status_code=403)
        else:
            group, _, _ = await self._require_group_manager(
                workspace_id,
                group_id,
                actor_user_id,
            )
        if "slug" in updates:
            slug = updates["slug"]
            if not isinstance(slug, str) or not slug:
                raise AgentException.message(
                    "群组标识不能为空",
                    {"field": "slug"},
                    status_code=400,
                    error_code="GROUP_SLUG_REQUIRED",
                )
            # 是否与别的群组重复只由部分唯一索引判定（SLUG_INDEX），由写入操作 update_group 转成 409。
        allowed = {
            "name",
            "slug",
            "description",
            "avatar_url",
            "group_type",
            "visibility",
            "join_mode",
            "settings",
            "is_active",
        }
        # 只有 description 和 avatar_url 允许显式置空。
        non_nullable = {
            "name",
            "slug",
            "group_type",
            "visibility",
            "join_mode",
            "settings",
            "is_active",
        }
        for key, value in updates.items():
            # 不在白名单内的字段直接忽略，不报错。
            if key not in allowed:
                continue
            if key in non_nullable and value is None:
                raise AgentException.message(
                    f"{key} 不能设置为空",
                    {"field": key},
                    status_code=400,
                    error_code="GROUP_FIELD_REQUIRED",
                )
            setattr(group, key, value)
        return await self.repo.update(group)

    async def build_group_responses(
        self,
        groups: list[GroupRecord],
        actor_user_id: UUID,
    ) -> list[GroupResponse]:
        """批量拼接群组用户摘要、成员统计和当前用户状态。"""
        if not groups:
            return []

        group_ids = [group.id for group in groups]
        member_counts = await self.member_repo.joined_member_counts(group_ids)
        joined_members = await self.member_repo.list_joined_members_for_groups(group_ids)
        preview_ids_by_group: dict[UUID, list[UUID]] = {}
        for member in joined_members:
            preview_ids = preview_ids_by_group.setdefault(member.group_id, [])
            if len(preview_ids) < 3:
                preview_ids.append(member.user_id)

        actor_members = await self.member_repo.list_members_for_user_groups(
            group_ids,
            actor_user_id,
        )
        actor_by_group = {member.group_id: member for member in actor_members}

        user_ids: list[UUID] = []
        for group in groups:
            user_ids.extend((group.created_by, group.owner_id))
        for preview_ids in preview_ids_by_group.values():
            user_ids.extend(preview_ids)
        users = await self.user_service.list_users_by_ids(list(dict.fromkeys(user_ids)))
        user_map = {user.id: user for user in users}

        responses: list[GroupResponse] = []
        for group in groups:
            owner = _user_brief(user_map.get(group.owner_id))
            created_by_user = _user_brief(user_map.get(group.created_by))
            member_preview: list[GroupMemberPreview] = []
            for user_id in preview_ids_by_group.get(group.id, []):
                user = user_map.get(user_id)
                if user is None:
                    continue
                member_preview.append(
                    GroupMemberPreview(
                        id=user.id,
                        name=user.full_name or user.username,
                        avatar_url=user.avatar_url,
                    )
                )
            actor_member = actor_by_group.get(group.id)
            response = GroupResponse(
                id=group.id,
                workspace_id=group.workspace_id,
                name=group.name,
                slug=group.slug,
                description=group.description,
                avatar_url=group.avatar_url,
                group_type=group.group_type,
                created_by=group.created_by,
                owner_id=group.owner_id,
                visibility=group.visibility,
                join_mode=group.join_mode,
                settings=group.settings,
                is_active=group.is_active,
                created_at=group.created_at,
                updated_at=group.updated_at,
            )
            responses.append(
                response.model_copy(
                    update={
                        "created_by_user": created_by_user,
                        "owner": owner,
                        "member_count": member_counts.get(group.id, 0),
                        "member_preview": member_preview,
                        "my_status": actor_member.status if actor_member else None,
                        "my_role": actor_member.role if actor_member else None,
                    }
                )
            )
        return responses

    async def delete_group(
        self,
        workspace_id: UUID,
        group_id: UUID,
        actor_user_id: UUID,
    ) -> None:
        """删除群组，仅群组 owner 或工作区群组管理员 可操作；已停用的群组也允许删除。"""
        group = await self.require_group(workspace_id, group_id)
        workspace_member = await self.workspace_service.require_active_membership(
            workspace_id,
            actor_user_id,
        )
        group_member = await self.member_repo.get(group.id, actor_user_id)
        is_group_owner = (
            group_member is not None
            and group_member.joined_at is not None
            and group_member.role == "owner"
        )
        if not await self.authz.allows_member(workspace_id, workspace_member.id, Permission.GROUP_MANAGE) and not is_group_owner:
            raise AgentException.message("只有群组或工作区群组管理员 可以删除群组", status_code=403)
        await self.repo.soft_delete(group)

    async def invite_member(
        self,
        workspace_id: UUID,
        group_id: UUID,
        actor_user_id: UUID,
        target_user_id: UUID,
        role: Literal["admin", "member"] = "member",
    ) -> GroupMemberRecord:
        """管理员邀请工作区内的有效成员，被邀请人直接加入，无需审批。"""
        group, _, _ = await self._require_group_manager(
            workspace_id,
            group_id,
            actor_user_id,
        )
        await self.workspace_service.require_active_user_ids(workspace_id, [target_user_id])
        # 并发加入同一用户时两边都查不到对方，后到者插入撞 MEMBER_INDEX，由写入操作转成 409。
        try:
            async with self.db.begin_nested():
                member = await self.member_repo.create_or_restore(
                    group_id=group.id,
                    user_id=target_user_id,
                    role=role,
                    invited_by=actor_user_id,
                    joined_at=datetime.now(UTC),
                )
        except IntegrityError as exc:
            if violated_constraint(exc) != MEMBER_INDEX:
                raise
            raise _invited_member_exists(target_user_id) from exc
        if member is None:
            raise _invited_member_exists(target_user_id)
        return member

    async def invite_members(
        self,
        workspace_id: UUID,
        group_id: UUID,
        actor_user_id: UUID,
        target_user_ids: list[UUID],
        role: Literal["admin", "member"],
    ) -> GroupMemberBatchInviteResponse:
        """按用户返回结果，个别用户业务失败不回滚其他邀请。"""
        group, _, _ = await self._require_group_manager(workspace_id, group_id, actor_user_id)
        user_ids = list(dict.fromkeys(target_user_ids))
        active_user_ids = set(
            await self.workspace_service.list_active_member_user_ids(
                workspace_id, department_id=None, candidate_user_ids=user_ids
            )
        )
        results: dict[UUID, GroupMemberBatchInviteItem] = {}
        # 按固定顺序修改成员行，避免相互重叠的邀请因请求顺序不同而互相等待。
        for user_id in sorted(user_ids):
            if user_id not in active_user_ids:
                error = ErrorBody(
                    error_code="WORKSPACE_MEMBER_TARGET_INVALID",
                    message="只能邀请当前工作区的有效成员",
                    details={"user_id": user_id},
                )
                results[user_id] = GroupMemberBatchInviteItem(user_id=user_id, error=error)
                continue
            try:
                # 并发加入触发唯一索引时只回滚该用户。其他数据库异常继续向外抛出。
                async with self.db.begin_nested():
                    member = await self.member_repo.create_or_restore(
                        group_id=group.id,
                        user_id=user_id,
                        role=role,
                        invited_by=actor_user_id,
                        joined_at=datetime.now(UTC),
                    )
            except IntegrityError as exc:
                if violated_constraint(exc) != MEMBER_INDEX:
                    raise
                member = None
            if member is None:
                conflict = _invited_member_exists(user_id)
                error = ErrorBody(
                    error_code=conflict.error_code,
                    message=conflict.message,
                    details=conflict.details,
                )
                results[user_id] = GroupMemberBatchInviteItem(user_id=user_id, error=error)
            else:
                results[user_id] = GroupMemberBatchInviteItem(
                    user_id=user_id,
                    member=GroupJoinResponse.model_validate(member),
                )
        return GroupMemberBatchInviteResponse(results=[results[user_id] for user_id in user_ids])

    async def join_group(
        self,
        workspace_id: UUID,
        group_id: UUID,
        actor_user_id: UUID,
    ) -> GroupMemberRecord:
        await self.workspace_service.require_active_membership(workspace_id, actor_user_id)
        group = await self.require_active_group(workspace_id, group_id)
        if group.visibility == "private":
            raise AgentException.message(
                "私有群组只能通过邀请加入",
                status_code=409,
                error_code="GROUP_PRIVATE_INVITE_ONLY",
            )
        if group.join_mode == "invite":
            raise AgentException.message(
                "该群组仅支持邀请加入",
                status_code=409,
                error_code="GROUP_INVITE_ONLY",
            )
        # open 模式立即加入；approval 模式先留空 joined_at，等待管理员审批。
        joined_at = datetime.now(UTC) if group.join_mode == "open" else None
        try:
            async with self.db.begin_nested():
                member = await self.member_repo.create_or_restore(
                    group_id=group.id,
                    user_id=actor_user_id,
                    role="member",
                    invited_by=None,
                    joined_at=joined_at,
                )
        except IntegrityError as exc:
            if violated_constraint(exc) != MEMBER_INDEX:
                raise
            raise _already_joined() from exc
        if member is None:
            raise _already_joined()
        return member

    async def approve_member(
        self,
        workspace_id: UUID,
        group_id: UUID,
        user_id: UUID,
        actor_user_id: UUID,
    ) -> GroupMemberRecord:
        group, _, _ = await self._require_group_manager(
            workspace_id,
            group_id,
            actor_user_id,
        )
        member = await self._require_group_member(group.id, user_id)
        if member.joined_at is not None:
            raise AgentException.message(
                "该成员已经加入群组",
                status_code=409,
                error_code="GROUP_MEMBER_ALREADY_JOINED",
            )
        member.joined_at = datetime.now(UTC)
        return await self.member_repo.update(member)

    async def reject_member(
        self,
        workspace_id: UUID,
        group_id: UUID,
        user_id: UUID,
        actor_user_id: UUID,
    ) -> None:
        group, _, _ = await self._require_group_manager(
            workspace_id,
            group_id,
            actor_user_id,
        )
        member = await self._require_group_member(group.id, user_id)
        if member.joined_at is not None:
            raise AgentException.message(
                "只能拒绝待审批申请",
                status_code=409,
                error_code="GROUP_MEMBER_NOT_PENDING",
            )
        await self.member_repo.soft_delete(member)

    async def remove_member(
        self,
        workspace_id: UUID,
        group_id: UUID,
        user_id: UUID,
        actor_user_id: UUID,
    ) -> None:
        """移除群组成员；actor 与 user 相同时表示本人退出群组。"""
        group = await self.require_active_group(workspace_id, group_id)
        target = await self._require_group_member(group.id, user_id)
        if target.joined_at is None:
            raise AgentException.message(
                "待审批成员应使用拒绝操作",
                status_code=409,
                error_code="GROUP_MEMBER_PENDING",
            )
        if target.role == "owner" or group.owner_id == user_id:
            raise AgentException.message(
                "请先转让群组负责人",
                status_code=409,
                error_code="GROUP_OWNER_TRANSFER_REQUIRED",
            )
        # 本人退出无需管理权限；移除他人时，群组 admin 只能移除普通成员。
        if actor_user_id != user_id:
            _, actor_group_member, workspace_member = await self._require_group_manager(
                workspace_id,
                group_id,
                actor_user_id,
            )
            if (
                target.role == "admin"
                and not await self.authz.allows_member(workspace_id, workspace_member.id, Permission.GROUP_MANAGE)
                and actor_group_member is not None
                and actor_group_member.role != "owner"
            ):
                raise AgentException.message("群组管理员不能移除其他管理员", status_code=403)
        await self.member_repo.soft_delete(target)

    async def update_member_role(
        self,
        workspace_id: UUID,
        group_id: UUID,
        user_id: UUID,
        role: Literal["admin", "member"],
        actor_user_id: UUID,
    ) -> GroupMemberRecord:
        group = await self.require_active_group(workspace_id, group_id)
        await self._require_group_owner(workspace_id, group, actor_user_id)
        member = await self._require_group_member(group.id, user_id)
        if member.joined_at is None:
            raise AgentException.message(
                "待审批成员不能设置角色",
                status_code=409,
                error_code="GROUP_MEMBER_PENDING",
            )
        if member.role == "owner":
            raise AgentException.message(
                "不能通过角色接口变更群组负责人",
                status_code=409,
                error_code="GROUP_OWNER_ROLE_IMMUTABLE",
            )
        member.role = role
        return await self.member_repo.update(member)

    async def transfer_owner(
        self,
        workspace_id: UUID,
        group_id: UUID,
        new_owner_user_id: UUID,
        actor_user_id: UUID,
    ) -> GroupRecord:
        """转让群组负责人，原负责人降为 admin。"""
        # 先锁群组行并重读，串行化并发转让以及工作区移除成员时的负责人检查。
        group = await self.repo.get_for_update(workspace_id, group_id)
        if group is None:
            raise AgentException.message(
                "群组不存在",
                status_code=404,
                error_code="GROUP_NOT_FOUND",
            )
        if not group.is_active:
            raise AgentException.message(
                "群组已停用",
                status_code=409,
                error_code="GROUP_INACTIVE",
            )
        await self._require_group_owner(workspace_id, group, actor_user_id)
        new_owner = await self._require_group_member(group.id, new_owner_user_id)
        if new_owner.joined_at is None:
            raise AgentException.message(
                "待审批成员不能成为群组负责人",
                status_code=409,
                error_code="GROUP_MEMBER_PENDING",
            )
        current_owner = await self._require_group_member(group.id, group.owner_id)
        # 转给现任负责人本人时不做任何修改。
        if current_owner.id == new_owner.id:
            return group
        current_owner.role = "admin"
        new_owner.role = "owner"
        group.owner_id = new_owner.user_id
        await self.member_repo.update(current_owner)
        await self.member_repo.update(new_owner)
        return await self.repo.update(group)

    async def list_members(
        self,
        workspace_id: UUID,
        group_id: UUID,
        actor_user_id: UUID,
        *,
        include_pending: bool = False,
    ) -> list[tuple[GroupMemberRecord, dict[str, object]]]:
        """列出群组成员及其用户摘要；查看待审批申请需要管理权限。"""
        group = await self.get_group(workspace_id, group_id, actor_user_id)
        if include_pending:
            await self._require_group_manager(workspace_id, group.id, actor_user_id)
        members = await self.member_repo.list_by_group(
            group.id,
            include_pending=include_pending,
        )
        users = await self.user_service.list_users_by_ids([item.user_id for item in members])
        user_map = {user.id: user for user in users}
        result: list[tuple[GroupMemberRecord, dict[str, object]]] = []
        for member in members:
            # 用户已被软删除时查不到摘要，直接跳过该成员。
            user = user_map.get(member.user_id)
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

    async def list_user_groups(
        self,
        workspace_id: UUID,
        user_id: UUID,
    ) -> list[GroupRecord]:
        await self.workspace_service.require_active_membership(workspace_id, user_id)
        return await self.list_groups_for_active_member(workspace_id, user_id)

    async def list_visible_member_user_ids(
        self,
        workspace_id: UUID,
        group_id: UUID,
        actor_user_id: UUID,
    ) -> list[UUID]:
        """按调用方已校验的工作区角色筛选可见群组中已加入的用户。"""
        return await self.member_repo.list_visible_member_user_ids(
            workspace_id, group_id, actor_user_id, include_private=True
        )

    async def list_groups_for_active_member(
        self,
        workspace_id: UUID,
        user_id: UUID,
    ) -> list[GroupRecord]:
        """调用方已校验工作区成员时，返回其当前有效群组。"""
        return await self.member_repo.list_groups_for_user(workspace_id, user_id)

    async def list_member_user_ids(
        self,
        workspace_id: UUID,
        group_id: UUID,
    ) -> list[UUID]:
        """返回指定群组中已加入成员的用户 ID，供组织成员筛选使用。"""
        group = await self.repo.get(workspace_id, group_id)
        if group is None or not group.is_active:
            return []
        return await self.member_repo.list_member_user_ids(workspace_id, group_id)

    async def list_group_summaries_for_users(
        self,
        workspace_id: UUID,
        user_ids: list[UUID],
    ) -> dict[UUID, list[dict[str, UUID | str]]]:
        """批量返回成员所属群组摘要，调用方无需直接访问群组仓储。"""
        rows = await self.member_repo.list_group_summaries_for_users(workspace_id, user_ids)
        summaries: dict[UUID, list[dict[str, UUID | str]]] = {}
        for user_id, group_id, name in rows:
            summaries.setdefault(user_id, []).append({"id": group_id, "name": name})
        return summaries

    async def require_active_group_ids(
        self,
        workspace_id: UUID,
        group_ids: list[UUID],
    ) -> list[GroupRecord]:
        """校验共享目标群组均存在且启用，一次性报告全部无效的群组 ID。"""
        groups: list[GroupRecord] = []
        missing: list[UUID] = []
        for group_id in group_ids:
            group = await self.repo.get(workspace_id, group_id)
            if group is None or not group.is_active:
                missing.append(group_id)
            else:
                groups.append(group)
        if missing:
            raise AgentException.message(
                "共享目标包含无效群组",
                {"group_ids": missing},
                status_code=400,
                error_code="GROUP_TARGET_INVALID",
            )
        return groups

    async def is_user_in_groups(
        self,
        workspace_id: UUID,
        user_id: UUID,
        group_ids: list[UUID],
    ) -> bool:
        return await self.member_repo.is_user_in_groups(workspace_id, user_id, group_ids)

    async def remove_user_from_workspace_groups(
        self,
        workspace_id: UUID,
        user_id: UUID,
    ) -> None:
        """工作区移除成员时同步清理群组关系，调用方已经完成成员权限校验。"""
        # 锁住相关群组后再检查负责人，避免与并发的负责人转让交错。
        user_groups = await self.member_repo.list_user_groups_for_update(workspace_id, user_id)
        owned = [group for group in user_groups if group.owner_id == user_id]
        if owned:
            raise AgentException.message(
                "该成员仍负责群组，请先转让负责人",
                {"group_ids": [group.id for group in owned]},
                status_code=409,
                error_code="GROUP_OWNER_TRANSFER_REQUIRED",
            )
        await self.member_repo.soft_delete_by_workspace_user(workspace_id, user_id)

    async def _require_group_member(
        self,
        group_id: UUID,
        user_id: UUID,
    ) -> GroupMemberRecord:
        member = await self.member_repo.get(group_id, user_id)
        if member is None:
            raise AgentException.message(
                "群组成员或申请不存在",
                status_code=404,
                error_code="GROUP_MEMBER_NOT_FOUND",
            )
        return member

    async def _require_group_manager(
        self,
        workspace_id: UUID,
        group_id: UUID,
        actor_user_id: UUID,
    ) -> tuple[GroupRecord, GroupMemberRecord | None, WorkspaceMemberRecord]:
        """要求 actor 是工作区群组管理员，或已加入群组的 owner/admin。

        工作区群组管理员 不必是群组成员，此时返回的群组成员记录可能为 None。
        """
        group = await self.require_group(workspace_id, group_id)
        if not group.is_active:
            raise AgentException.message(
                "群组已停用",
                status_code=409,
                error_code="GROUP_INACTIVE",
            )
        workspace_member = await self.workspace_service.require_active_membership(
            workspace_id,
            actor_user_id,
        )
        group_member = await self.member_repo.get(group.id, actor_user_id)
        if await self.authz.allows_member(workspace_id, workspace_member.id, Permission.GROUP_MANAGE):
            return group, group_member, workspace_member
        if (
            group_member is None
            or group_member.joined_at is None
            or group_member.role not in {"owner", "admin"}
        ):
            raise AgentException.message("无权管理该群组", status_code=403)
        return group, group_member, workspace_member

    async def _require_group_owner(
        self,
        workspace_id: UUID,
        group: GroupRecord,
        actor_user_id: UUID,
    ) -> None:
        workspace_member = await self.workspace_service.require_active_membership(
            workspace_id,
            actor_user_id,
        )
        if await self.authz.allows_member(workspace_id, workspace_member.id, Permission.GROUP_MANAGE):
            return
        group_member = await self.member_repo.get(group.id, actor_user_id)
        if group_member is None or group_member.joined_at is None or group_member.role != "owner":
            raise AgentException.message("只有群组或工作区群组管理员 可以执行该操作", status_code=403)


# ---------- 数据库操作：HTTP 接口经 AsyncSession 直接执行，交回值对象 ----------

type MemberRole = Literal["admin", "member"]


def _user_brief(user: Any | None) -> UserBrief | None:
    if user is None:
        return None
    return UserBrief(
        id=user.id,
        name=user.full_name or user.username,
        email=user.email,
        avatar_url=user.avatar_url,
    )


def _member_response(
    member: GroupMemberRecord, user_info: dict[str, object]
) -> GroupMemberResponse:
    """把成员记录和用户摘要拼成响应；GroupMemberResponse 未开启 from_attributes。"""
    member_data = {
        "id": member.id,
        "group_id": member.group_id,
        "user_id": member.user_id,
        "username": str(user_info["username"]),
        "email": str(user_info["email"]),
        "full_name": user_info["full_name"],
        "avatar_url": user_info["avatar_url"],
        "role": member.role,
        "status": member.status,
        "invited_by": member.invited_by,
        "joined_at": member.joined_at,
        "created_at": member.created_at,
    }
    return GroupMemberResponse.model_validate(member_data)


async def create_group(
    db: AsyncSession, workspace_id: UUID, actor_user_id: UUID, values: dict[str, Any]
) -> GroupResponse:
    """建群组；标识在工作区内已被占用（含并发建同一标识）返回 409。"""
    values = dict(values)
    if not values.get("slug"):
        values["slug"] = _default_group_slug(str(values["name"]))
    with unique_conflicts({SLUG_INDEX: _slug_taken(values["slug"])}):
        service = GroupService(db)
        group = await service.create_group(workspace_id, actor_user_id, **values)
    return (await service.build_group_responses([group], actor_user_id))[0]


async def list_groups(
    db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    group_type: str | None,
    search: str | None,
    include_inactive: bool = True,
    *,
    created_from: datetime | None = None,
    created_to: datetime | None = None,
    limit: int = 50,
    offset: int = 0,
) -> PageResponse[GroupResponse]:
    service = GroupService(db)
    groups, total = await service.list_groups(
        workspace_id,
        actor_user_id,
        include_inactive=include_inactive,
        group_type=group_type,
        search=search,
        created_from=created_from,
        created_to=created_to,
        limit=limit,
        offset=offset,
    )
    items = await service.build_group_responses(groups, actor_user_id)
    return PageResponse(items=items, total=total, limit=limit, offset=offset)


async def read_group(
    db: AsyncSession,
    workspace_id: UUID,
    group_id: UUID,
    actor_user_id: UUID,
) -> GroupResponse:
    service = GroupService(db)
    group = await service.get_group(workspace_id, group_id, actor_user_id)
    return (await service.build_group_responses([group], actor_user_id))[0]


async def update_group(
    db: AsyncSession,
    workspace_id: UUID,
    group_id: UUID,
    actor_user_id: UUID,
    changes: dict[str, Any],
) -> GroupResponse:
    """部分更新群组；changes 只含客户端显式提交的字段，改成别的群组已用的标识返回 409。"""
    with unique_conflicts({SLUG_INDEX: _slug_taken(changes.get("slug"))}):
        service = GroupService(db)
        group = await service.update_group(workspace_id, group_id, actor_user_id, changes)
    return (await service.build_group_responses([group], actor_user_id))[0]


async def delete_group(
    db: AsyncSession,
    workspace_id: UUID,
    group_id: UUID,
    actor_user_id: UUID,
) -> None:
    await GroupService(db).delete_group(workspace_id, group_id, actor_user_id)


async def list_group_members(
    db: AsyncSession,
    workspace_id: UUID,
    group_id: UUID,
    actor_user_id: UUID,
    include_pending: bool,
) -> list[GroupMemberResponse]:
    members = await GroupService(db).list_members(
        workspace_id, group_id, actor_user_id, include_pending=include_pending
    )
    return [_member_response(member, info) for member, info in members]


async def invite_member(
    db: AsyncSession,
    workspace_id: UUID,
    group_id: UUID,
    actor_user_id: UUID,
    target_user_id: UUID,
    role: MemberRole,
) -> GroupJoinResponse:
    """邀请成员直接加入；对方已有成员或申请记录（含并发加入）返回 409。"""
    with unique_conflicts({MEMBER_INDEX: _invited_member_exists(target_user_id)}):
        member = await GroupService(db).invite_member(
            workspace_id, group_id, actor_user_id, target_user_id, role
        )
    return GroupJoinResponse.model_validate(member)


async def invite_members(
    db: AsyncSession,
    workspace_id: UUID,
    group_id: UUID,
    actor_user_id: UUID,
    target_user_ids: list[UUID],
    role: MemberRole,
) -> GroupMemberBatchInviteResponse:
    return await GroupService(db).invite_members(
        workspace_id, group_id, actor_user_id, target_user_ids, role
    )


async def join_group(
    db: AsyncSession, workspace_id: UUID, group_id: UUID, actor_user_id: UUID
) -> GroupJoinResponse:
    """加入公开群组，或对需要审批的群组提交申请；已加入或已申请（含并发提交）返回 409。"""
    with unique_conflicts({MEMBER_INDEX: _already_joined()}):
        member = await GroupService(db).join_group(workspace_id, group_id, actor_user_id)
    return GroupJoinResponse.model_validate(member)


async def approve_member(
    db: AsyncSession, workspace_id: UUID, group_id: UUID, user_id: UUID, actor_user_id: UUID
) -> GroupJoinResponse:
    member = await GroupService(db).approve_member(workspace_id, group_id, user_id, actor_user_id)
    return GroupJoinResponse.model_validate(member)


async def reject_member(
    db: AsyncSession, workspace_id: UUID, group_id: UUID, user_id: UUID, actor_user_id: UUID
) -> None:
    await GroupService(db).reject_member(workspace_id, group_id, user_id, actor_user_id)


async def remove_member(
    db: AsyncSession, workspace_id: UUID, group_id: UUID, user_id: UUID, actor_user_id: UUID
) -> None:
    """移除成员；user_id 与 actor_user_id 相同即退出群组。"""
    await GroupService(db).remove_member(workspace_id, group_id, user_id, actor_user_id)


async def update_member_role(
    db: AsyncSession,
    workspace_id: UUID,
    group_id: UUID,
    user_id: UUID,
    role: MemberRole,
    actor_user_id: UUID,
) -> GroupJoinResponse:
    member = await GroupService(db).update_member_role(
        workspace_id, group_id, user_id, role, actor_user_id
    )
    return GroupJoinResponse.model_validate(member)


async def transfer_owner(
    db: AsyncSession,
    workspace_id: UUID,
    group_id: UUID,
    new_owner_user_id: UUID,
    actor_user_id: UUID,
) -> GroupResponse:
    service = GroupService(db)
    group = await service.transfer_owner(
        workspace_id, group_id, new_owner_user_id, actor_user_id
    )
    return (await service.build_group_responses([group], actor_user_id))[0]


async def list_my_groups(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
) -> list[GroupResponse]:
    service = GroupService(db)
    groups = await service.list_user_groups(workspace_id, user_id)
    return await service.build_group_responses(groups, user_id)


def _slug_taken(slug: object) -> AgentException:
    return AgentException.message(
        "群组标识已被占用，请换一个标识",
        {"field": "slug", "slug": slug},
        status_code=409,
        error_code="GROUP_SLUG_CONFLICT",
    )


def _default_group_slug(name: str) -> str:
    """按群组名称生成稳定的 URL 标识；无法转成 ASCII 时使用通用前缀加随机后缀。"""
    normalized = re.sub(r"[^a-z0-9]+", "-", name.casefold()).strip("-")
    if not normalized:
        normalized = "group"
    return f"{normalized[:48].rstrip('-')}-{uuid4().hex[:8]}"


def _invited_member_exists(user_id: UUID) -> AgentException:
    return AgentException.message(
        "用户已经有群组成员或申请记录",
        {"user_id": user_id},
        status_code=409,
        error_code="GROUP_MEMBER_EXISTS",
    )


def _already_joined() -> AgentException:
    return AgentException.message(
        "已经加入或申请过该群组",
        status_code=409,
        error_code="GROUP_MEMBER_EXISTS",
    )
