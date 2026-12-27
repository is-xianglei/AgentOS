"""认证的数据层：注册、登录、换发、切换工作区与请求鉴权的用户与成员校验。

模块末尾是 HTTP 接口经 AsyncSession 直接执行的数据库操作，交回值对象；签发与校验 JWT 在动作层 auth/actions.py。
"""

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from auth.repository import RefreshSessionRepository
from auth.schemas import LoginRequest, RegisterRequest, UserInfo
from core.errors import AgentException
from core.passwords import hash_password, needs_password_rehash, verify_password
from database.integrity import unique_conflicts
from user.models import UserRecord
from user.repository import UserRepository
from user.schemas import UserResponse
from user.service import EMAIL_INDEX, USERNAME_INDEX, UserService
from workspace import service as workspace_scripts
from workspace.models import WorkspaceRecord
from workspace.service import (
    JOIN_REQUEST_PENDING_INDEX,
    WORKSPACE_IDENTIFIER_INDEXES,
    WorkspaceService,
)


def _pick_default_workspace(workspaces: list[WorkspaceRecord]) -> WorkspaceRecord | None:
    """未指定工作区时的默认选择：优先个人工作区，否则取第一个；没有工作区返回 None。"""
    for workspace in workspaces:
        if workspace.workspace_type == "personal":
            return workspace
    if workspaces:
        return workspaces[0]
    return None


@dataclass(frozen=True)
class SignInAccount:
    """签发 Token 所需的数据：用户与 Token 绑定的工作区（None 表示签发不带工作区的 Token）。"""

    user: UserRecord
    workspace_id: UUID | None


class AuthService:
    """认证的数据层：注册、登录、换发与切换工作区时的用户与成员校验。

    只返回用户与工作区，不碰令牌：签发与校验 JWT 在动作层 auth/actions.py。
    """

    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = UserRepository(db)

    def _hash_password(self, password: str) -> str:
        """使用当前安全哈希格式保存密码。"""
        return hash_password(password)

    def _verify_password(self, password: str, hashed_password: str) -> bool:
        """验证密码"""
        return verify_password(password, hashed_password)

    async def register(
        self,
        email: str,
        username: str,
        password: str,
        full_name: str | None = None,
        invitation_token: str | None = None,
    ) -> SignInAccount:
        """首位用户初始化平台，其他注册用户通过有效注册链接创建待审核申请。"""
        # 平台首个注册用户自动成为平台管理员。判定规则属于 user 域，
        # 方法内会加咨询锁，必须在插入用户之前调用。
        is_first_user = await UserService(self.db).lock_and_check_first_user()
        invitation_target = None
        if not is_first_user:
            if invitation_token is None:
                raise AgentException.message(
                    "注册需要有效的工作区邀请链接",
                    status_code=400,
                    error_code="INVITATION_TOKEN_REQUIRED",
                )
            invitation_target = await WorkspaceService(self.db).resolve_invitation_token(
                invitation_token
            )

        hashed_password = self._hash_password(password)
        user = await self.repo.create(
            username=username,
            email=email,
            password=hashed_password,
            full_name=full_name,
            is_platform_admin=is_first_user,
        )
        if invitation_target is not None:
            await workspace_scripts.create_join_request(self.db, invitation_target, user.id)
            return SignInAccount(user=user, workspace_id=None)
        workspaces = WorkspaceService(self.db)
        workspace = await workspaces.create_personal_workspace(user.id, username, full_name)
        return SignInAccount(user=user, workspace_id=workspace.id)

    async def login(self, email: str, password: str) -> SignInAccount:
        """邮箱密码登录，Token 绑定默认工作区（优先个人工作区）；没有有效工作区时不绑定。"""
        user = await self.repo.get_by_email(email)
        # 先验密码再查状态：不知道密码的人只能拿到同一句报错，无法探测邮箱是否注册或已停用。
        if not user or not self._verify_password(password, user.password):
            raise AgentException.message("用户名或密码错误")
        # 全局软删除过滤下查不到已删除用户，此分支正常走不到；保留作纵深防御。
        if user.is_deleted:
            raise AgentException.message("账号已被删除")
        if user.suspended:
            raise AgentException.message("账号已被禁用")

        if needs_password_rehash(user.password):
            user.password = self._hash_password(password)

        # 只改实体字段，随登录脚本（login_account）的事务提交。
        user.last_login_at = datetime.now(UTC)

        workspace_service = WorkspaceService(self.db)
        user_workspaces = await workspace_service.list_user_workspaces(user.id)
        default_workspace = _pick_default_workspace(user_workspaces)
        workspace_id = None
        if default_workspace is not None:
            workspace_id = default_workspace.id
        return SignInAccount(user=user, workspace_id=workspace_id)

    async def require_active_user(self, user_id: UUID) -> UserRecord:
        """Token 验签后查用户：不存在、已删除或已停用一律拒绝。"""
        user = await self.repo.get_by_id(user_id)
        if not user or user.is_deleted or user.suspended:
            raise AgentException.message("用户不存在或已被禁用")
        return user

    async def refresh_account(self, user_id: UUID, workspace_id: UUID | None) -> SignInAccount:
        """Refresh Token 换发前的校验：workspace_id 是 Refresh Token 里的工作区 claim。"""
        user = await self.require_active_user(user_id)
        if workspace_id is not None:
            # 签发时的成员关系可能已失效，换发前重新校验。
            await WorkspaceService(self.db).require_active_member(workspace_id, user.id)
            return SignInAccount(user=user, workspace_id=workspace_id)
        # 兼容升级前签发的 refresh token：只从实时有效成员关系中选择工作区。
        workspaces = await WorkspaceService(self.db).list_user_workspaces(user.id)
        selected = _pick_default_workspace(workspaces)
        return SignInAccount(
            user=user,
            workspace_id=selected.id if selected is not None else None,
        )

    async def switch_workspace(self, user_id: UUID, workspace_id: UUID) -> SignInAccount:
        """切换工作区前的校验。

        Token 的 workspace_id 是后续请求的可信作用域来源，签发前必须确认成员身份，
        否则任意登录用户都能凭任意 workspace_id 换到该工作区的访问权。
        成员与工作区状态校验由数据所属的 workspace 域负责。
        """
        user = await self.require_active_user(user_id)
        await WorkspaceService(self.db).require_active_member(workspace_id, user_id)
        return SignInAccount(user=user, workspace_id=workspace_id)


# ---------- 数据库操作：认证接口与鉴权依赖经 AsyncSession 直接执行，交回值对象 ----------


@dataclass(frozen=True)
class SignedInUser:
    """签发 Token 所需的值对象：用户信息与 Token 绑定的工作区（None 表示签发不带工作区的 Token）。"""

    user: UserInfo
    workspace_id: UUID | None


@dataclass(frozen=True)
class AuthenticatedUser:
    """鉴权读取操作交回的当前用户：请求后续按 id 与平台管理员标记鉴权，/users/me 直接返回 profile。"""

    id: UUID
    is_deleted: bool
    suspended: bool
    is_platform_admin: bool
    profile: UserResponse


def _signed_in(account: SignInAccount) -> SignedInUser:
    return SignedInUser(
        user=UserInfo.model_validate(account.user),
        workspace_id=account.workspace_id,
    )


async def register_account(db: AsyncSession, payload: RegisterRequest) -> SignedInUser:
    """注册的组合脚本：首个用户及初始工作区在同一事务创建，中途失败整体回滚，不留孤儿用户。

    邮箱、用户名或个人工作区标识（随用户名生成）已被占用时由唯一索引识别、转成 409：并发注册同一邮箱或用户名
    在咨询锁上排队，后到者插入时撞上先到者已提交的行，同样落到这里。
    """
    with unique_conflicts(_registration_conflicts(payload)):
        account = await AuthService(db).register(
            email=payload.email,
            username=payload.username,
            password=payload.password,
            full_name=payload.full_name,
            invitation_token=payload.invitation_token,
        )
    return _signed_in(account)


def _registration_conflicts(payload: RegisterRequest) -> dict[str, AgentException]:
    """注册能撞上的唯一索引 → 409 业务错误；其他完整性错误原样抛出。"""
    username = {"username": payload.username}
    workspace_taken = AgentException.message(
        "个人工作区标识已被占用（由用户名生成），请换一个用户名重新注册", username, status_code=409
    )
    return {
        EMAIL_INDEX: AgentException.message(
            "邮箱已被注册，请换一个邮箱重新注册", {"email": payload.email}, status_code=409
        ),
        USERNAME_INDEX: AgentException.message(
            "用户名已被占用，请换一个用户名重新注册", username, status_code=409
        ),
        **dict.fromkeys(WORKSPACE_IDENTIFIER_INDEXES, workspace_taken),
        JOIN_REQUEST_PENDING_INDEX: AgentException.message(
            "已有一条待审核的工作区申请",
            status_code=409,
            error_code="WORKSPACE_JOIN_REQUEST_PENDING",
        ),
    }


async def login_account(db: AsyncSession, payload: LoginRequest) -> SignedInUser:
    """登录：校验密码与账号状态，记下登录时间，选出 Token 绑定的默认工作区。"""
    return _signed_in(await AuthService(db).login(email=payload.email, password=payload.password))


async def refresh_account(db: AsyncSession, user_id: UUID, workspace_id: UUID | None) -> SignedInUser:
    """换发前的读校验：用户仍可用，Refresh Token 里的工作区仍是有效成员关系。"""
    return _signed_in(await AuthService(db).refresh_account(user_id, workspace_id))


async def switch_account_workspace(db: AsyncSession, user_id: UUID, workspace_id: UUID) -> SignedInUser:
    """切换工作区前的读校验：签发前确认成员身份。"""
    return _signed_in(await AuthService(db).switch_workspace(user_id, workspace_id))


async def authenticate(db: AsyncSession, user_id: UUID) -> AuthenticatedUser:
    """鉴权读取操作：Access Token 验签之后查用户，不存在、已删除或已停用一律拒绝。"""
    user = await AuthService(db).require_active_user(user_id)
    return AuthenticatedUser(
        id=user.id,
        is_deleted=user.is_deleted,
        suspended=user.suspended,
        is_platform_admin=user.is_platform_admin,
        profile=UserResponse.model_validate(user),
    )


# ---------- Refresh Token 会话：摘要落库、轮换与撤销 ----------


def refresh_token_hash(token: str) -> str:
    """计算 Refresh Token 的 SHA-256 摘要，数据库不保存原始令牌。"""
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


async def create_refresh_session(
    db: AsyncSession,
    *,
    token: str,
    user_id: UUID,
    workspace_id: UUID | None,
    expires_at: datetime,
) -> None:
    """为新签发的 Refresh Token 建立会话记录。"""
    await RefreshSessionRepository(db).add(
        user_id=user_id,
        workspace_id=workspace_id,
        token_hash=refresh_token_hash(token),
        expires_at=expires_at,
    )


async def rotate_refresh_session(
    db: AsyncSession,
    *,
    previous_token: str,
    replacement_token: str,
    user_id: UUID,
    previous_workspace_id: UUID | None,
    workspace_id: UUID | None,
    expires_at: datetime,
) -> None:
    """校验并轮换 Refresh Token；旧会话在同一事务内立即失效。"""
    repository = RefreshSessionRepository(db)
    previous = await repository.get_by_token_hash(
        refresh_token_hash(previous_token),
        for_update=True,
    )
    if previous is None:
        raise AgentException.message("无效的 Refresh Token", status_code=401)
    now = datetime.now(UTC)
    if previous.revoked_at is not None:
        raise AgentException.message("Refresh Token 已失效", status_code=401)
    if previous.expires_at <= now:
        raise AgentException.message("Refresh Token 已过期", status_code=401)
    if previous.user_id != user_id or previous.workspace_id != previous_workspace_id:
        raise AgentException.message("无效的 Refresh Token", status_code=401)

    replacement = await repository.add(
        user_id=user_id,
        workspace_id=workspace_id,
        token_hash=refresh_token_hash(replacement_token),
        expires_at=expires_at,
    )
    await repository.revoke(previous, replaced_by_id=replacement.id)


async def revoke_refresh_session(db: AsyncSession, token: str) -> bool:
    """撤销指定 Refresh Token；登出时找不到旧会话也按幂等成功处理。"""
    token_hash = refresh_token_hash(token)
    return await RefreshSessionRepository(db).revoke_by_token_hash(token_hash)
