"""用户域的数据层；模块末尾是 HTTP 接口经 AsyncSession 直接执行的数据库操作。"""

from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from core.passwords import hash_password, needs_password_rehash, verify_password
from database.integrity import unique_conflicts
from user.models import UserRecord
from user.repository import UserRepository
from user.schemas import (
    UserBrief,
    UserChangePasswordRequest,
    UserCreateRequest,
    UserListRequest,
    UserResponse,
)


class _Unset:
    """参数哨兵：区分“未传”与“显式传 None”，便于 PATCH 语义把字段清空。"""


UNSET = _Unset()
# 用户名与邮箱的唯一索引（含已软删除的用户）：注册与管理员建用户按它识别冲突（含并发），不靠先查后插。
USERNAME_INDEX = "ix_users_username"
EMAIL_INDEX = "ix_users_email"


class UserService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = UserRepository(db)

    def _hash_password(self, password: str) -> str:
        """使用当前安全哈希格式保存密码。"""
        return hash_password(password)

    def _verify_password(self, password: str, hashed_password: str) -> bool:
        """验证密码"""
        return verify_password(password, hashed_password)

    async def ensure_initial_platform_admin(
        self,
        *,
        username: str,
        email: str,
        password: str,
    ) -> UUID | None:
        """仅在用户表为空时创建平台管理员，锁与插入必须处于同一事务。"""
        if not await self.lock_and_check_first_user():
            return None

        user = await self.repo.create(
            username=username,
            email=str(email),
            password=self._hash_password(password),
            full_name="系统管理员",
            is_platform_admin=True,
        )
        return user.id

    async def create_user(
        self,
        username: str,
        email: str,
        password: str,
        full_name: str | None = None,
    ) -> UserRecord:
        """管理员创建用户。

        用户名和邮箱是否被占用只由唯一索引判定（见 USERNAME_INDEX、EMAIL_INDEX），flush 抛 IntegrityError，
        由写入操作 create_user 转成 409。
        """
        hashed_password = self._hash_password(password)
        user = await self.repo.create(
            username=username,
            email=email,
            password=hashed_password,
            full_name=full_name,
        )
        return user

    async def lock_and_check_first_user(self) -> bool:
        """判断即将注册的用户是否为平台首个用户，是则应设为平台管理员。

        必须在注册事务里、插入新用户之前调用。先取咨询锁再查表：并发注册会在锁上排队，
        后到者拿到锁时先到者已提交，能查到对方的用户，不会两人都被判成首个用户。
        软删除的用户也算已有用户，平台管理员不会因为删号而转给后来者。
        """
        await self.repo.lock_first_user_check()
        has_user = await self.repo.has_any_user()
        return not has_user

    async def get_user(self, user_id: UUID) -> UserRecord:
        """获取用户详情"""
        user = await self.repo.get_by_id(user_id)
        if not user or user.is_deleted:
            raise AgentException.message(
                "用户不存在",
                status_code=404,
                error_code="USER_NOT_FOUND",
            )
        return user

    async def get_user_by_email(self, email: str) -> UserRecord | None:
        """按邮箱查询有效用户，供其他业务域通过 Service 调用。"""
        user = await self.repo.get_by_email(email)
        if user is None or user.is_deleted:
            return None
        return user

    async def list_users(
        self,
        query: UserListRequest,
        *,
        workspace_id: UUID,
        actor_user_id: UUID,
        include_platform_directory: bool,
    ) -> list[UserRecord]:
        """按当前工作区的组织关系与用户资料筛选，再按用户 ID 倒序分页。"""
        from department.service import DepartmentService
        from group.service import GroupService
        from workspace.service import WorkspaceService

        department_id = query.department_id
        if department_id is not None and not await DepartmentService(self.db).has_department(
            workspace_id, department_id
        ):
            return []

        group_user_ids = None
        if query.group_id is not None:
            group_user_ids = await GroupService(self.db).list_visible_member_user_ids(
                workspace_id, query.group_id, actor_user_id
            )
            if not group_user_ids:
                return []

        user_ids = None
        if not include_platform_directory or department_id is not None or group_user_ids is not None:
            user_ids = await WorkspaceService(self.db).list_active_member_user_ids(
                workspace_id, department_id=department_id, candidate_user_ids=group_user_ids
            )
            if not user_ids:
                return []

        return await self.repo.list_all(
            limit=query.limit,
            offset=query.offset,
            username=query.username,
            phone=query.phone,
            user_ids=user_ids,
        )

    async def list_users_by_ids(self, user_ids: list[UUID]) -> list[UserRecord]:
        """批量获取有效用户，供跨域编排使用。"""
        return await self.repo.list_by_ids(user_ids)

    async def list_user_briefs_by_ids(self, user_ids: list[UUID]) -> list[UserBrief]:
        """批量获取用户摘要，供其他业务域组装响应。"""
        users = await self.repo.list_by_ids(user_ids)
        return [
            UserBrief(
                id=user.id,
                name=user.full_name or user.username,
                email=user.email,
                avatar_url=user.avatar_url,
            )
            for user in users
        ]

    async def list_user_ids_by_keyword(self, keyword: str) -> list[UUID]:
        """按姓名、用户名或邮箱返回匹配用户 ID，供组织成员分页筛选。"""
        normalized = keyword.strip()
        if not normalized:
            return []
        return await self.repo.list_ids_by_keyword(normalized)

    async def update_user(
        self,
        user_id: UUID,
        full_name: str | None | _Unset = UNSET,
        avatar_url: str | None | _Unset = UNSET,
        phone: str | None | _Unset = UNSET,
        preferences: dict[str, Any] | None | _Unset = UNSET,
    ) -> UserRecord:
        """更新用户资料：未传的字段保持不变，显式传 None 表示清空。"""
        user = await self.get_user(user_id)

        if not isinstance(full_name, _Unset):
            user.full_name = full_name
        if not isinstance(avatar_url, _Unset):
            user.avatar_url = avatar_url
        if not isinstance(phone, _Unset):
            user.phone = phone
        if not isinstance(preferences, _Unset):
            # preferences 列不允许为空，清空时存成空字典。
            user.preferences = preferences or {}

        await self.repo.update(user)
        return user

    async def change_password(
        self, user_id: UUID, old_password: str, new_password: str
    ) -> UserRecord:
        """修改密码，必须先校验旧密码；管理员代改他人密码时同样要求旧密码。"""
        user = await self.get_user(user_id)

        if not self._verify_password(old_password, user.password):
            raise AgentException.message(
                "旧密码错误",
                status_code=400,
                error_code="USER_OLD_PASSWORD_INVALID",
            )

        user.password = self._hash_password(new_password)
        await self.repo.update(user)
        return user

    async def delete_user(self, user_id: UUID) -> None:
        """删除用户（软删除）"""
        user = await self.get_user(user_id)
        from workspace.service import WorkspaceService

        await WorkspaceService(self.db).ensure_user_removable(user_id)
        await self.repo.delete(user)

    async def authenticate(self, username: str, password: str) -> UserRecord | None:
        """按用户名和密码认证：用户不存在、密码错误或已删除返回 None，密码正确但已停用则报错。"""
        user = await self.repo.get_by_username(username)
        # 先验密码再查状态：不知道密码的人只能拿到 None，无法探测用户名是否存在或已停用。
        if not user or not self._verify_password(password, user.password):
            return None

        # 全局软删除过滤下查不到已删除用户，此分支正常走不到；保留作纵深防御。
        if user.is_deleted:
            return None

        if user.suspended:
            raise AgentException.message(
                "用户已被禁用",
                status_code=403,
                error_code="USER_SUSPENDED",
            )

        if needs_password_rehash(user.password):
            user.password = self._hash_password(password)
            await self.repo.update(user)

        return user


# ---------- 数据库操作：HTTP 接口经 AsyncSession 直接执行，交回值对象 ----------


async def create_user(db: AsyncSession, payload: UserCreateRequest) -> UserResponse:
    """管理员建用户；用户名或邮箱已被占用（含并发建同一用户名或邮箱）返回 409。"""
    conflicts = {
        USERNAME_INDEX: AgentException.message(
            "用户名已被占用，请换一个用户名",
            {"field": "username"},
            status_code=409,
            error_code="USER_USERNAME_CONFLICT",
        ),
        EMAIL_INDEX: AgentException.message(
            "邮箱已被注册，请换一个邮箱",
            {"field": "email"},
            status_code=409,
            error_code="USER_EMAIL_CONFLICT",
        ),
    }
    with unique_conflicts(conflicts):
        user = await UserService(db).create_user(
            username=payload.username,
            email=payload.email,
            password=payload.password,
            full_name=payload.full_name,
        )
    return UserResponse.model_validate(user)


async def list_users(
    db: AsyncSession,
    query: UserListRequest,
    *,
    workspace_id: UUID,
    actor_user_id: UUID,
    include_platform_directory: bool,
) -> list[UserResponse]:
    users = await UserService(db).list_users(
        query,
        workspace_id=workspace_id,
        actor_user_id=actor_user_id,
        include_platform_directory=include_platform_directory,
    )
    return [UserResponse.model_validate(user) for user in users]


async def read_user(
    db: AsyncSession, user_id: UUID, *, workspace_id: UUID | None
) -> UserResponse:
    if workspace_id is not None:
        from workspace.service import WorkspaceService

        member = await WorkspaceService(db).get_membership(workspace_id, user_id)
        if member is None:
            raise AgentException.message("工作区成员不存在", status_code=404)
    return UserResponse.model_validate(await UserService(db).get_user(user_id))


async def update_user(db: AsyncSession, user_id: UUID, changes: dict[str, Any]) -> UserResponse:
    """部分更新用户资料；changes 只含客户端显式提交的字段。"""
    return UserResponse.model_validate(await UserService(db).update_user(user_id=user_id, **changes))


async def change_password(
    db: AsyncSession,
    user_id: UUID,
    payload: UserChangePasswordRequest,
) -> UserResponse:
    user = await UserService(db).change_password(
        user_id=user_id,
        old_password=payload.old_password,
        new_password=payload.new_password,
    )
    return UserResponse.model_validate(user)


async def delete_user(db: AsyncSession, user_id: UUID) -> None:
    await UserService(db).delete_user(user_id)
