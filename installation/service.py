"""首次安装时创建平台管理员，工作区由管理员登录后创建。"""

import secrets
from dataclasses import dataclass, field

from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from user.service import UserService


@dataclass(frozen=True)
class InstallationResult:
    """仅首次创建成功时向启动入口返回初始密码。"""

    created: bool
    admin_email: str | None = None
    admin_username: str | None = None
    initial_password: str | None = field(default=None, repr=False)


class InstallationService:
    """编排首次安装步骤，不直接访问 Repository 或 ORM。"""

    def __init__(self, db: AsyncSession) -> None:
        self.db = db

    async def ensure_initial_installation(self) -> InstallationResult:
        """用户表为空时，在当前事务内创建初始管理员。"""
        initial_password = secrets.token_urlsafe(24)
        admin_user_id = await UserService(self.db).ensure_initial_platform_admin(
            username=settings.bootstrap_admin_username,
            email=str(settings.bootstrap_admin_email),
            password=initial_password,
        )
        if admin_user_id is None:
            return InstallationResult(created=False)

        return InstallationResult(
            created=True,
            admin_email=str(settings.bootstrap_admin_email),
            admin_username=settings.bootstrap_admin_username,
            initial_password=initial_password,
        )
