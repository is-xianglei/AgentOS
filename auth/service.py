"""认证的数据层：注册、登录、换发、切换工作区与请求鉴权的用户与成员校验（docs/short-transaction-design.md §5.6）。

模块末尾是 HTTP 接口经工作单元网关执行的事务脚本，交回值对象；签发与校验 JWT 在动作层 auth/actions.py。
"""

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from auth.schemas import LoginRequest, RegisterRequest, UserInfo
from core.errors import AgentException
from user.models import UserRecord
from user.repository import UserRepository
from user.schemas import UserResponse
from user.service import USERNAME_INDEX, UserService
from workspace.models import WorkspaceRecord
from workspace.service import WORKSPACE_IDENTIFIER_INDEXES, WorkspaceService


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
    workspace_id: int | None


class AuthService:
    """认证的数据层：注册、登录、换发与切换工作区时的用户与成员校验。

    只返回用户与工作区，不碰令牌：签发与校验 JWT 在动作层 auth/actions.py。
    """

    def __init__(self, db: Session):
        self.db = db
        self.repo = UserRepository(db)

    def _hash_password(self, password: str) -> str:
        """密码哈希（MD5）"""
        return hashlib.md5(password.encode("utf-8")).hexdigest()

    def _verify_password(self, password: str, hashed_password: str) -> bool:
        """验证密码"""
        return self._hash_password(password) == hashed_password

    def register(
        self,
        email: str,
        username: str,
        password: str,
        full_name: str | None = None,
    ) -> SignInAccount:
        """用户注册：创建用户和个人工作区，Token 绑定该工作区。"""
        existing_email = self.repo.get_by_email(email)
        if existing_email:
            raise AgentException.message("邮箱已被注册")

        # 平台首个注册用户自动成为平台管理员。判定规则属于 user 域，
        # 方法内会加咨询锁，必须在插入用户之前调用。
        is_first_user = UserService(self.db).lock_and_check_first_user()

        hashed_password = self._hash_password(password)
        user = self.repo.create(
            username=username,
            email=email,
            password=hashed_password,
            full_name=full_name,
            is_platform_admin=is_first_user,
        )
        # 不在此提交：user 的 INSERT 已由 repo.create 内的 flush 落到事务中，user.id 可用；
        # 与下面的工作区创建同一个注册脚本（register_account）、同一个事务，工作区创建失败则 user 一并回滚。
        workspaces = WorkspaceService(self.db)
        workspace = workspaces.create_personal_workspace(user.id, username, full_name)
        return SignInAccount(user=user, workspace_id=workspace.id)

    def login(self, email: str, password: str) -> SignInAccount:
        """邮箱密码登录，Token 绑定默认工作区（优先个人工作区）；没有有效工作区时不绑定。"""
        user = self.repo.get_by_email(email)
        # 先验密码再查状态：不知道密码的人只能拿到同一句报错，无法探测邮箱是否注册或已停用。
        if not user or not self._verify_password(password, user.password):
            raise AgentException.message("用户名或密码错误")
        # 全局软删除过滤下查不到已删除用户，此分支正常走不到；保留作纵深防御。
        if user.is_deleted:
            raise AgentException.message("账号已被删除")
        if user.suspended:
            raise AgentException.message("账号已被禁用")

        # 只改实体字段，随登录脚本（login_account）的事务提交。
        user.last_login_at = datetime.now(UTC)

        workspace_service = WorkspaceService(self.db)
        user_workspaces = workspace_service.list_user_workspaces(user.id)
        default_workspace = _pick_default_workspace(user_workspaces)
        workspace_id = None
        if default_workspace is not None:
            workspace_id = default_workspace.id
        return SignInAccount(user=user, workspace_id=workspace_id)

    def require_active_user(self, user_id: int) -> UserRecord:
        """Token 验签后查用户：不存在、已删除或已停用一律拒绝。"""
        user = self.repo.get_by_id(user_id)
        if not user or user.is_deleted or user.suspended:
            raise AgentException.message("用户不存在或已被禁用")
        return user

    def refresh_account(self, user_id: int, workspace_id: int | None) -> SignInAccount:
        """Refresh Token 换发前的校验：workspace_id 是 Refresh Token 里的工作区 claim。"""
        user = self.require_active_user(user_id)
        if workspace_id is not None:
            # 签发时的成员关系可能已失效，换发前重新校验。
            WorkspaceService(self.db).require_active_member(workspace_id, user.id)
            return SignInAccount(user=user, workspace_id=workspace_id)
        # 兼容升级前签发的 refresh token：只从实时有效成员关系中选择工作区。
        workspaces = WorkspaceService(self.db).list_user_workspaces(user.id)
        selected = _pick_default_workspace(workspaces)
        return SignInAccount(
            user=user,
            workspace_id=selected.id if selected is not None else None,
        )

    def switch_workspace(self, user_id: int, workspace_id: int) -> SignInAccount:
        """切换工作区前的校验。

        Token 的 workspace_id 是后续请求的可信作用域来源，签发前必须确认成员身份，
        否则任意登录用户都能凭任意 workspace_id 换到该工作区的访问权。
        成员与工作区状态校验由数据所属的 workspace 域负责。
        """
        user = self.require_active_user(user_id)
        WorkspaceService(self.db).require_active_member(workspace_id, user_id)
        return SignInAccount(user=user, workspace_id=workspace_id)


# ---------- 事务脚本：认证接口与鉴权依赖经工作单元网关执行，交回值对象 ----------


@dataclass(frozen=True)
class SignedInUser:
    """签发 Token 所需的值对象：用户信息与 Token 绑定的工作区（None 表示签发不带工作区的 Token）。"""

    user: UserInfo
    workspace_id: int | None


@dataclass(frozen=True)
class AuthenticatedUser:
    """鉴权读脚本交回的当前用户：请求后续按 id 与平台管理员标记鉴权，/users/me 直接返回 profile。"""

    id: int
    is_deleted: bool
    suspended: bool
    is_platform_admin: bool
    profile: UserResponse


def _signed_in(account: SignInAccount) -> SignedInUser:
    return SignedInUser(
        user=UserInfo.model_validate(account.user),
        workspace_id=account.workspace_id,
    )


def register_account(db: Session, payload: RegisterRequest) -> SignedInUser:
    """注册的组合脚本：建用户、个人工作区与 owner 成员在同一事务，中途失败整体回滚，不留孤儿用户。

    用户名或个人工作区标识（随用户名生成）已被占用时由唯一索引识别、转成 409：并发注册同一用户名在咨询锁上
    排队，后到者插入时撞上先到者已提交的行，同样落到这里。
    """
    try:
        account = AuthService(db).register(
            email=payload.email,
            username=payload.username,
            password=payload.password,
            full_name=payload.full_name,
        )
    except IntegrityError as exc:
        conflict = _registration_conflict(exc, payload.username)
        if conflict is None:
            raise
        raise conflict from exc
    return _signed_in(account)


def _registration_conflict(exc: IntegrityError, username: str) -> AgentException | None:
    """注册撞上的唯一索引 → 409 业务错误；其他完整性错误返回 None，由调用方原样抛出。"""
    constraint = getattr(getattr(exc.orig, "diag", None), "constraint_name", None)
    if constraint == USERNAME_INDEX:
        return AgentException.message(
            "用户名已被占用，请换一个用户名重新注册", {"username": username}, status_code=409
        )
    if constraint in WORKSPACE_IDENTIFIER_INDEXES:
        return AgentException.message(
            "个人工作区标识已被占用（由用户名生成），请换一个用户名重新注册",
            {"username": username},
            status_code=409,
        )
    return None


def login_account(db: Session, payload: LoginRequest) -> SignedInUser:
    """登录：校验密码与账号状态，记下登录时间，选出 Token 绑定的默认工作区。"""
    return _signed_in(AuthService(db).login(email=payload.email, password=payload.password))


def refresh_account(db: Session, user_id: int, workspace_id: int | None) -> SignedInUser:
    """换发前的读校验：用户仍可用，Refresh Token 里的工作区仍是有效成员关系。"""
    return _signed_in(AuthService(db).refresh_account(user_id, workspace_id))


def switch_account_workspace(db: Session, user_id: int, workspace_id: int) -> SignedInUser:
    """切换工作区前的读校验：签发前确认成员身份。"""
    return _signed_in(AuthService(db).switch_workspace(user_id, workspace_id))


def authenticate(db: Session, user_id: int) -> AuthenticatedUser:
    """鉴权读脚本：Access Token 验签之后查用户，不存在、已删除或已停用一律拒绝。"""
    user = AuthService(db).require_active_user(user_id)
    return AuthenticatedUser(
        id=user.id,
        is_deleted=user.is_deleted,
        suspended=user.suspended,
        is_platform_admin=user.is_platform_admin,
        profile=UserResponse.model_validate(user),
    )
