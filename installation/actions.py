"""首次安装时交付平台管理员的初始密码。"""

import logging
from contextlib import ExitStack
from pathlib import Path
from tempfile import NamedTemporaryFile

from sqlalchemy.ext.asyncio import AsyncSession

from installation.service import InstallationService

logger = logging.getLogger(__name__)


async def initialize_admin(db: AsyncSession) -> None:
    """先安全写入初始密码再提交，避免文件写入失败后留下无法登录的管理员。"""
    result = await InstallationService(db).ensure_initial_installation()
    if result.initial_password is None:
        await db.commit()
        return

    # 临时文件由服务账号独占创建，写入或提交失败时一并清理。
    with ExitStack() as cleanup:
        with NamedTemporaryFile(mode="w", prefix="agentos-admin-", delete=False) as password_file:
            path = Path(password_file.name)
            cleanup.callback(path.unlink, missing_ok=True)
            password_file.write(result.initial_password)
        await db.commit()
        cleanup.pop_all()

    context = {
        "admin_email": result.admin_email,
        "admin_username": result.admin_username,
        "password_file": str(path),
    }
    logger.warning(
        "首次安装已创建平台管理员，请从指定文件读取初始密码，登录后修改密码并创建工作区",
        extra=context,
    )
