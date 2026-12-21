from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, EmailStr, Field


class UserListRequest(BaseModel):
    limit: int = Field(default=100, ge=1, le=1000, description="每页返回的用户数")
    offset: int = Field(default=0, ge=0, description="跳过的匹配用户数")
    department_id: UUID | None = Field(default=None, description="当前工作区的直属部门 ID")
    group_id: UUID | None = Field(default=None, description="当前工作区的群组 ID")
    username: str | None = Field(
        default=None, min_length=1, max_length=64, description="用户名包含的文本，不区分大小写"
    )
    phone: str | None = Field(default=None, min_length=1, max_length=32, description="完整手机号")


class UserBrief(BaseModel):
    id: UUID = Field(description="用户ID")
    name: str = Field(description="显示名称")
    email: str = Field(description="邮箱")
    avatar_url: str | None = Field(default=None, description="头像URL")


class UserCreateRequest(BaseModel):
    username: str = Field(min_length=3, max_length=64, description="用户名")
    email: EmailStr = Field(description="邮箱")
    password: str = Field(min_length=6, max_length=128, description="密码")
    full_name: str | None = Field(default=None, max_length=128, description="全名")


class UserPreferences(BaseModel):
    """校验按工作区保存的模型引用，其余客户端偏好原样保留。"""

    model_config = ConfigDict(extra="allow")

    model_defaults_by_workspace: dict[UUID, UUID | None] = Field(
        default_factory=dict, description="各工作区默认对话模型的供应商 ID"
    )


class UserUpdateRequest(BaseModel):
    full_name: str | None = Field(default=None, max_length=128, description="真实姓名")
    avatar_url: str | None = Field(default=None, max_length=512, description="头像URL")
    phone: str | None = Field(default=None, max_length=32, description="手机号")
    preferences: UserPreferences | None = Field(default=None, description="用户偏好设置")


class UserChangePasswordRequest(BaseModel):
    old_password: str = Field(min_length=6, max_length=128, description="旧密码")
    new_password: str = Field(min_length=6, max_length=128, description="新密码")


class UserResponse(BaseModel):
    id: UUID = Field(description="用户ID")
    username: str = Field(description="用户名")
    email: str = Field(description="邮箱")
    full_name: str | None = Field(default=None, description="真实姓名")
    avatar_url: str | None = Field(default=None, description="头像URL")
    phone: str | None = Field(default=None, description="手机号")
    email_verified: bool = Field(default=False, description="邮箱是否验证")
    suspended: bool = Field(default=False, description="是否被暂停使用")
    # 只读：任何请求 Schema 都不接收这个字段，前端据此决定是否显示审核页。
    is_platform_admin: bool = Field(default=False, description="是否平台管理员")
    auth_provider: str = Field(default="local", description="认证提供商")
    preferences: dict[str, Any] = Field(default_factory=dict, description="用户偏好设置")
    last_login_at: datetime | None = Field(default=None, description="最后登录时间")
    created_at: datetime = Field(description="创建时间")
    updated_at: datetime = Field(description="更新时间")

    model_config = {"from_attributes": True}
