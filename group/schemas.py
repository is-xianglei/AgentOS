from collections.abc import Mapping
from datetime import datetime
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, BeforeValidator, Field, model_validator

from core.responses import ErrorBody

GroupType = Literal["team", "community", "region", "custom"]
GroupVisibility = Literal["workspace", "private", "public"]
GroupJoinMode = Literal["invite", "open", "approval"]
GroupMemberStatus = Literal["joined", "pending"]


def _parse_created_at(value: object) -> datetime:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value)
        except ValueError as exc:
            raise ValueError("请输入带时区的 ISO 8601 日期时间") from exc
    raise ValueError("请输入带时区的 ISO 8601 日期时间")


GroupCreatedAt = Annotated[AwareDatetime, BeforeValidator(_parse_created_at)]


class GroupMemberPreview(BaseModel):
    """群组成员列表中的轻量用户摘要。"""

    id: UUID
    name: str
    avatar_url: str | None = None


class UserBrief(GroupMemberPreview):
    """群组负责人或创建人的用户摘要。"""

    email: str


class GroupCreateRequest(BaseModel):
    name: str = Field(min_length=1, max_length=128, description="群组名称")
    slug: str | None = Field(
        default=None,
        min_length=1,
        max_length=64,
        pattern=r"^[a-z0-9][a-z0-9-]*$",
        description="群组标识，不填时由后端自动生成",
    )
    description: str | None = Field(default=None, description="群组描述")
    avatar_url: str | None = Field(default=None, max_length=512, description="群组头像URL")
    group_type: GroupType = Field(default="team", description="群组类型")
    visibility: GroupVisibility = Field(default="workspace", description="可见性")
    join_mode: GroupJoinMode = Field(default="invite", description="加入方式")
    settings: dict[str, Any] = Field(default_factory=dict, description="群组设置")


class GroupUpdateRequest(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=128)
    slug: str | None = Field(
        default=None,
        min_length=1,
        max_length=64,
        pattern=r"^[a-z0-9][a-z0-9-]*$",
    )
    description: str | None = Field(default=None, description="群组描述")
    avatar_url: str | None = Field(default=None, max_length=512, description="群组头像URL")
    group_type: GroupType | None = Field(default=None, description="群组类型")
    visibility: GroupVisibility | None = Field(default=None, description="可见性")
    join_mode: GroupJoinMode | None = Field(default=None, description="加入方式")
    settings: dict[str, Any] | None = Field(default=None, description="群组设置")
    is_active: bool | None = Field(default=None, description="是否启用")


class GroupResponse(BaseModel):
    id: UUID
    workspace_id: UUID
    name: str
    slug: str
    description: str | None = None
    avatar_url: str | None = None
    group_type: str
    created_by: UUID
    owner_id: UUID
    created_by_user: UserBrief | None = None
    owner: UserBrief | None = None
    member_count: int = 0
    member_preview: list[GroupMemberPreview] = Field(default_factory=list)
    my_status: Literal["joined", "pending"] | None = None
    my_role: Literal["owner", "admin", "member"] | None = None
    visibility: str
    join_mode: str
    settings: dict[str, Any] = Field(default_factory=dict)
    is_active: bool
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}


class GroupMemberInviteRequest(BaseModel):
    user_id: UUID = Field(description="被邀请用户ID")
    role: Literal["admin", "member"] = Field(default="member", description="群组角色")

    @model_validator(mode="before")
    @classmethod
    def reject_batch_field(cls, value: Any) -> Any:
        if isinstance(value, Mapping) and "user_ids" in value:
            raise ValueError("user_id 与 user_ids 只能提供其中一个")
        return value


class GroupMemberBatchInviteRequest(BaseModel):
    user_ids: list[UUID] = Field(min_length=1, max_length=100, description="被邀请用户ID列表")
    role: Literal["admin", "member"] = Field(default="member", description="统一设置的群组角色")

    model_config = {"extra": "forbid"}


class GroupMemberRoleUpdateRequest(BaseModel):
    role: Literal["admin", "member"] = Field(description="新的群组角色")


class GroupOwnerTransferRequest(BaseModel):
    user_id: UUID = Field(description="新负责人用户ID")


class GroupMemberResponse(BaseModel):
    id: UUID
    group_id: UUID
    user_id: UUID
    username: str
    email: str
    full_name: str | None = None
    avatar_url: str | None = None
    role: str
    status: GroupMemberStatus
    invited_by: UUID | None = None
    joined_at: datetime | None = None
    created_at: datetime


class GroupJoinResponse(BaseModel):
    group_id: UUID
    user_id: UUID
    role: str
    status: GroupMemberStatus
    joined_at: datetime | None = None

    model_config = {"from_attributes": True}


class GroupMemberBatchInviteItem(BaseModel):
    user_id: UUID
    member: GroupJoinResponse | None = None
    error: ErrorBody | None = None


class GroupMemberBatchInviteResponse(BaseModel):
    results: list[GroupMemberBatchInviteItem]
