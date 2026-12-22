from typing import Any
from uuid import UUID

from sqlalchemy import any_, func, literal, or_, select
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.ext.asyncio import AsyncSession

from user.models import UserRecord

# 首个用户判定的咨询锁，即 pg_advisory_xact_lock(int4, int4) 的两个键：
# 第一个键是命名空间（ASCII "USER"），第二个键固定为 1。
# 部门树锁用的是 "DEPT" 命名空间，两者互不阻塞；新增咨询锁要另选命名空间。
FIRST_USER_LOCK_NAMESPACE = 0x55534552
FIRST_USER_LOCK_ID = 1


class UserRepository:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def create(
        self,
        username: str,
        email: str,
        password: str,
        full_name: str | None = None,
        phone: str | None = None,
        auth_provider: str = "local",
        provider_user_id: str | None = None,
        preferences: dict[str, Any] | None = None,
        is_platform_admin: bool = False,
    ) -> UserRecord:
        user = UserRecord(
            username=username,
            email=email,
            password=password,
            full_name=full_name,
            phone=phone,
            email_verified=False,
            suspended=False,
            is_platform_admin=is_platform_admin,
            auth_provider=auth_provider,
            provider_user_id=provider_user_id,
            preferences=preferences or {},
        )
        self.db.add(user)
        await self.db.flush()
        await self.db.refresh(user)
        return user

    async def lock_first_user_check(self) -> None:
        """加事务级咨询锁，锁在事务提交或回滚时自动释放。"""
        await self.db.execute(
            select(func.pg_advisory_xact_lock(FIRST_USER_LOCK_NAMESPACE, FIRST_USER_LOCK_ID))
        )

    async def has_any_user(self) -> bool:
        """users 表里是否已有任意一行，软删除的也算。"""
        stmt = select(UserRecord.id).limit(1).execution_options(include_deleted=True)
        return await self.db.scalar(stmt) is not None

    async def get_by_id(self, user_id: UUID) -> UserRecord | None:
        return await self.db.get(UserRecord, user_id)

    async def get_by_username(self, username: str) -> UserRecord | None:
        stmt = select(UserRecord).where(UserRecord.username == username)
        return (await self.db.scalars(stmt)).first()

    async def get_by_email(self, email: str) -> UserRecord | None:
        stmt = select(UserRecord).where(UserRecord.email == email)
        return (await self.db.scalars(stmt)).first()

    async def list_all(
        self,
        limit: int = 100,
        offset: int = 0,
        *,
        username: str | None = None,
        phone: str | None = None,
        user_ids: list[UUID] | None = None,
    ) -> list[UserRecord]:
        stmt = select(UserRecord).where(UserRecord.is_deleted.is_(False))
        if username is not None:
            stmt = stmt.where(UserRecord.username.icontains(username, autoescape=True))
        if phone is not None:
            stmt = stmt.where(UserRecord.phone == phone)
        if user_ids is not None:
            # 整组 ID 绑定为一个数组，避免成员较多时超出数据库参数数量上限。
            eligible_ids = literal(user_ids, type_=ARRAY(PGUUID(as_uuid=True)))
            stmt = stmt.where(UserRecord.id == any_(eligible_ids))
        stmt = stmt.order_by(UserRecord.id.desc()).limit(limit).offset(offset)
        return list(await self.db.scalars(stmt))

    async def list_by_ids(self, user_ids: list[UUID]) -> list[UserRecord]:
        """批量查询有效用户，供其他域通过 UserService 获取用户摘要。"""
        if not user_ids:
            return []
        stmt = select(UserRecord).where(UserRecord.id.in_(user_ids)).order_by(UserRecord.id)
        return list(await self.db.scalars(stmt))

    async def list_ids_by_keyword(self, keyword: str) -> list[UUID]:
        """按姓名、用户名或邮箱匹配用户 ID，供组织域组合分页筛选。"""
        pattern = f"%{keyword.strip()}%"
        stmt = select(UserRecord.id).where(
            UserRecord.is_deleted.is_(False),
            or_(
                UserRecord.full_name.ilike(pattern),
                UserRecord.username.ilike(pattern),
                UserRecord.email.ilike(pattern),
            ),
        )
        return list(await self.db.scalars(stmt))

    async def update(self, user: UserRecord) -> UserRecord:
        """持久化调用方已在实体上做的修改，并刷新 updated_at 等数据库生成的列。"""
        await self.db.flush()
        await self.db.refresh(user)
        return user

    async def delete(self, user: UserRecord) -> None:
        """软删除用户"""
        user.is_deleted = True
        await self.db.flush()
