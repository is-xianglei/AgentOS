"""用户目录查询，供组织和授权服务读取账号。"""

from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from user.models import UserRecord
from user.repository import UserRepository
from user.schemas import UserBrief


class UserDirectoryService:
    def __init__(self, db: AsyncSession) -> None:
        self.db = db
        self.repo = UserRepository(db)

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
