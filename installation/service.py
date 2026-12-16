"""首次安装时创建管理员和示例工作区。"""

import secrets
from dataclasses import dataclass

from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from user.service import UserService
from workspace.service import WorkspaceService

WORKSPACE_NAME = "示例工作区"
WORKSPACE_SLUG = "example-workspace"


@dataclass(frozen=True)
class InstallationResult:
    """首次安装结果；初始密码只在本次新建时返回给启动入口输出一次。"""

    created: bool
    admin_email: str | None = None
    admin_username: str | None = None
    initial_password: str | None = None


class InstallationService:
    """编排首次安装步骤，不直接访问 Repository 或 ORM。"""

    def __init__(self, db: AsyncSession) -> None:
        self.db = db

    async def ensure_initial_installation(self) -> InstallationResult:
        """用户表为空时，在当前事务内创建初始管理员和示例工作区。"""
        initial_password = secrets.token_urlsafe(24)
        admin_user_id = await UserService(self.db).ensure_initial_platform_admin(
            username=settings.bootstrap_admin_username,
            email=str(settings.bootstrap_admin_email),
            password=initial_password,
        )
        if admin_user_id is None:
            return InstallationResult(created=False)

        await WorkspaceService(self.db).create_workspace(
            creator_user_id=admin_user_id,
            name=WORKSPACE_NAME,
            slug=WORKSPACE_SLUG,
            display_name=WORKSPACE_NAME,
            workspace_type="team",
        )
        return InstallationResult(
            created=True,
            admin_email=str(settings.bootstrap_admin_email),
            admin_username=settings.bootstrap_admin_username,
            initial_password=initial_password,
        )
