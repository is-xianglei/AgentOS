"""供角色管理页面和工作区成员接口使用的契约。"""

from datetime import datetime
from typing import Annotated
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

type RoleName = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=100)]


class PermissionResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    code: str = Field(description="业务权限编码")
    name: str = Field(description="权限名称")
    category: str = Field(description="权限分组")
    delegable: bool = Field(description="是否可授予自定义角色")


class PermissionEndpointResponse(BaseModel):
    method: str = Field(description="HTTP 请求方法")
    path: str = Field(description="接口路径模板")


class PermissionDetailResponse(PermissionResponse):
    endpoints: list[PermissionEndpointResponse] = Field(description="关联的工作区接口")


class RoleSummary(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: UUID
    code: str
    name: str
    is_system: bool


class RoleMemberPreview(BaseModel):
    id: UUID
    name: str
    avatar_url: str | None = None


class RoleMemberResponse(RoleMemberPreview):
    email: str


class RoleResponse(RoleSummary):
    workspace_id: UUID
    description: str
    permission_codes: tuple[str, ...]
    member_count: int = 0
    member_preview: list["RoleMemberPreview"] = Field(default_factory=list)
    created_at: datetime
    updated_at: datetime


class _RoleFields(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: RoleName
    description: str = Field(default="", max_length=500)


class RoleCreateRequest(_RoleFields):
    permission_codes: list[str] = Field(default_factory=list, max_length=200)
    user_ids: list[UUID] = Field(
        default_factory=list, max_length=5000, description="创建时一并分配的工作区成员用户ID"
    )


class RoleUpdateRequest(_RoleFields):
    """覆盖角色的可编辑字段和权限集合。"""

    permission_codes: list[str] = Field(max_length=200)


class MemberRolesUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    role_ids: list[UUID] = Field(
        max_length=200, description="覆盖成员角色列表，空数组撤销全部角色"
    )


class RoleMembersUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    user_ids: list[UUID] = Field(
        default_factory=list,
        max_length=5000,
        description="覆盖该角色的工作区成员用户ID集合",
    )
