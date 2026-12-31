from datetime import datetime
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    EmailStr,
    Field,
    StringConstraints,
    ValidationInfo,
    field_validator,
)

from authorization.schemas import RoleSummary
from core.responses import PageResponse


class WorkspaceCreateRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)

    name: str = Field(min_length=1, max_length=255, description="工作区名称")
    slug: str = Field(min_length=1, max_length=64, description="工作区标识(URL友好)")
    display_name: str = Field(min_length=1, max_length=255, description="显示名称")
    description: str | None = Field(default=None, max_length=500, description="工作区描述")
    logo_url: str | None = Field(default=None, max_length=512, description="Logo URL")
    workspace_type: Literal["personal", "team", "enterprise"] = Field(
        default="team", description="工作区类型: personal/team/enterprise"
    )
    industry: str | None = Field(default=None, max_length=64, description="所属行业")
    company_size: str | None = Field(default=None, max_length=32, description="公司规模")
    billing_email: str | None = Field(default=None, max_length=255, description="账单邮箱")


class WorkspaceUpdateRequest(BaseModel):
    display_name: str | None = Field(default=None, max_length=255, description="显示名称")
    logo_url: str | None = Field(default=None, max_length=512, description="Logo URL")
    industry: str | None = Field(default=None, max_length=64, description="所属行业")
    company_size: str | None = Field(default=None, max_length=32, description="公司规模")
    billing_email: str | None = Field(default=None, max_length=255, description="账单邮箱")
    settings: dict[str, Any] | None = Field(default=None, description="工作区设置")


class WorkspaceMemorySettings(BaseModel):
    """管理员整份替换记忆策略，禁止用缺失字段的默认值意外开启清理。"""

    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)

    recall_enabled: bool = Field(description="对话时召回相关记忆")
    extraction_enabled: bool = Field(description="轮次完成后自动提取长期记忆")
    dream_enabled: bool = Field(description="自动整理已提取的记忆")
    retention_enabled: bool = Field(description="定期清理过期的归档记忆和终态任务")
    archived_item_retention_days: int = Field(ge=0, le=36_500, description="归档记忆保留天数")
    terminal_job_retention_days: int = Field(ge=0, le=36_500, description="终态任务保留天数")

    @field_validator("dream_enabled")
    @classmethod
    def require_extraction_for_dream(cls, value: bool, info: ValidationInfo) -> bool:
        # 整理由提取成功触发，关闭自动提取时一并关闭整理。
        if not info.data.get("extraction_enabled"):
            return False
        return value


DEFAULT_MEMORY_SETTINGS = WorkspaceMemorySettings(
    recall_enabled=True,
    extraction_enabled=True,
    dream_enabled=True,
    retention_enabled=True,
    archived_item_retention_days=90,
    terminal_job_retention_days=30,
)


class WorkspaceResponse(BaseModel):
    id: UUID = Field(description="工作区ID")
    name: str = Field(description="工作区名称")
    slug: str = Field(description="工作区标识")
    display_name: str = Field(description="显示名称")
    logo_url: str | None = Field(default=None, description="Logo URL")
    workspace_type: str = Field(description="工作区类型")
    suspended: bool = Field(description="是否被暂停")
    industry: str | None = Field(default=None, description="所属行业")
    company_size: str | None = Field(default=None, description="公司规模")
    billing_email: str | None = Field(default=None, description="账单邮箱")
    plan: str = Field(description="订阅计划")
    quotas: dict[str, Any] = Field(default_factory=dict, description="配额配置")
    settings: dict[str, Any] = Field(default_factory=dict, description="工作区设置")
    roles: list[RoleSummary] = Field(default_factory=list)
    permission_codes: list[str] = Field(default_factory=list)
    created_at: datetime = Field(description="创建时间")
    updated_at: datetime = Field(description="更新时间")

    model_config = {"from_attributes": True}

    @field_validator("settings")
    @classmethod
    def public_settings(cls, value: dict[str, Any]) -> dict[str, Any]:
        """工作区列表、详情和更新回执都不返回管理员专属策略。"""
        return {key: item for key, item in value.items() if key != "memory"}


# ===== 工作区成员相关 Schema =====


class WorkspaceMemberInviteRequest(BaseModel):
    email: EmailStr = Field(description="被邀请用户的邮箱")
    model_config = {"extra": "forbid"}


class WorkspaceMemberResponse(BaseModel):
    id: UUID = Field(description="成员记录ID")
    workspace_id: UUID = Field(description="工作区ID")
    user_id: UUID = Field(description="用户ID")
    roles: list[RoleSummary] = Field(default_factory=list)
    department_id: UUID | None = Field(default=None, description="所属部门ID")
    job_title: str | None = Field(default=None, description="职位/岗位")
    invited_by: UUID | None = Field(default=None, description="邀请人用户ID")
    invited_at: datetime | None = Field(default=None, description="邀请时间")
    joined_at: datetime | None = Field(default=None, description="加入时间")
    created_at: datetime = Field(description="创建时间")
    updated_at: datetime = Field(description="更新时间")

    model_config = {"from_attributes": True}


class WorkspaceMemberGroupSummary(BaseModel):
    """成员所属群组的轻量摘要。"""

    id: UUID = Field(description="群组ID")
    name: str = Field(description="群组名称")


class WorkspaceMemberDetailResponse(BaseModel):
    """包含用户详细信息的成员响应"""

    id: UUID = Field(description="成员记录ID")
    workspace_id: UUID = Field(description="工作区ID")
    user_id: UUID = Field(description="用户ID")
    username: str = Field(description="用户名")
    email: str = Field(description="邮箱")
    full_name: str | None = Field(default=None, description="全名")
    avatar_url: str | None = Field(default=None, description="头像URL")
    groups: list[WorkspaceMemberGroupSummary] = Field(
        default_factory=list,
        description="已加入的群组摘要",
    )
    status: Literal["joined", "pending"] = Field(description="成员状态")
    roles: list[RoleSummary] = Field(default_factory=list)
    department_id: UUID | None = Field(default=None, description="所属部门ID")
    job_title: str | None = Field(default=None, description="职位/岗位")
    invited_by: UUID | None = Field(default=None, description="邀请人用户ID")
    invited_at: datetime | None = Field(default=None, description="邀请时间")
    joined_at: datetime | None = Field(default=None, description="加入时间")
    created_at: datetime = Field(description="创建时间")
    updated_at: datetime = Field(description="最近更新时间")

    model_config = {"from_attributes": True}


WorkspaceMemberPageResponse = PageResponse[WorkspaceMemberDetailResponse]


class WorkspaceInvitationCreateRequest(BaseModel):
    expires_at: datetime = Field(description="邀请链接失效时间，使用 UTC 时区")
    model_config = {"extra": "forbid"}


class WorkspaceInvitationTokenRequest(BaseModel):
    token: str = Field(min_length=32, max_length=256, description="邀请链接 token")
    model_config = {"extra": "forbid"}


class WorkspaceInvitationCreatedResponse(BaseModel):
    id: UUID = Field(description="邀请链接ID")
    token: str = Field(description="邀请链接 token")
    expires_at: datetime = Field(description="链接失效时间")
    created_at: datetime = Field(description="创建时间")


class WorkspaceInvitationEmailRequest(WorkspaceInvitationCreateRequest):
    email: EmailStr = Field(description="接收 Hyperreal 注册邀请的邮箱")
    recipient_name: Annotated[
        str, StringConstraints(strip_whitespace=True, max_length=128)
    ] | None = Field(default=None, description="收件人姓名，用于邮件称呼")


class WorkspaceInvitationEmailResponse(BaseModel):
    invitation: WorkspaceInvitationCreatedResponse = Field(description="已保存的邀请链接")
    registration_url: str = Field(description="可供收件人使用的完整注册链接")
    email_status: Literal["sent", "failed"] = Field(description="SMTP 提交结果")


class WorkspaceInvitationLinkResponse(BaseModel):
    id: UUID = Field(description="邀请链接ID")
    workspace_id: UUID = Field(description="工作区ID")
    created_by_user_id: UUID | None = Field(default=None, description="创建人用户ID")
    token: str | None = Field(default=None, description="邀请链接 token，历史数据可能为空")
    expires_at: datetime = Field(description="链接失效时间")
    status: Literal["active", "expired"] = Field(description="链接状态")
    applicant_count: int = Field(ge=0, description="通过此链接申请的不同用户数")
    created_at: datetime = Field(description="创建时间")


WorkspaceInvitationLinkPageResponse = PageResponse[WorkspaceInvitationLinkResponse]


class WorkspaceInvitationPreviewResponse(BaseModel):
    workspace_name: str = Field(description="工作区显示名称")
    expires_at: datetime = Field(description="链接失效时间")


class WorkspaceJoinRequestResponse(BaseModel):
    id: UUID = Field(description="加入申请ID")
    workspace_id: UUID = Field(description="工作区ID")
    user_id: UUID = Field(description="申请人用户ID")
    username: str = Field(description="申请人用户名")
    email: EmailStr = Field(description="申请人邮箱")
    full_name: str | None = Field(default=None, description="申请人姓名")
    invitation_link_id: UUID | None = Field(default=None, description="来源邀请链接ID")
    status: Literal["pending", "approved", "rejected"] = Field(description="审核状态")
    created_at: datetime = Field(description="申请时间")
    reviewed_by_user_id: UUID | None = Field(default=None, description="审核人用户ID")
    reviewed_at: datetime | None = Field(default=None, description="审核时间")
    review_note: str | None = Field(default=None, description="审核意见")


class WorkspaceJoinRequestSelfResponse(WorkspaceJoinRequestResponse):
    workspace_name: str = Field(description="工作区显示名称")


WorkspaceJoinRequestPageResponse = PageResponse[WorkspaceJoinRequestResponse]


class WorkspaceJoinRequestReviewRequest(BaseModel):
    review_note: str | None = Field(default=None, max_length=1000, description="审核意见")
    model_config = {"extra": "forbid"}
