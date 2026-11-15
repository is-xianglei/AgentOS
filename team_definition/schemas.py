from datetime import datetime
from typing import Annotated

from pydantic import BaseModel, Field, field_validator, model_validator

from team_definition.models import RESERVED_MEMBER_NAMES

PositiveId = Annotated[int, Field(gt=0)]


class TeamDefinitionMemberItem(BaseModel):
    agent_id: PositiveId = Field(description="成员对应的自建Agent ID")
    name: str = Field(min_length=1, max_length=120, description="成员名，Team内唯一")
    role: str = Field(min_length=1, max_length=120, description="成员角色说明")
    sort_order: int = Field(default=0, ge=0, description="展示与预建顺序，越小越靠前")

    model_config = {"extra": "forbid"}

    @field_validator("name")
    @classmethod
    def normalize_name(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("成员名不能为空")
        if value in RESERVED_MEMBER_NAMES:
            raise ValueError("成员名不能是 lead 或 *")
        return value

    @field_validator("role")
    @classmethod
    def normalize_role(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("成员角色不能为空")
        return value


def _require_unique_names(items: list[TeamDefinitionMemberItem]) -> list[TeamDefinitionMemberItem]:
    """请求层先拒绝重名成员（返回 422），Service 层仍会再校验一次；同一 Agent 出现多次是允许的。"""
    seen: set[str] = set()
    duplicated: list[str] = []
    for item in items:
        if item.name in seen:
            duplicated.append(item.name)
        seen.add(item.name)
    if duplicated:
        raise ValueError(f"成员名重复: {sorted(set(duplicated))}")
    return items


def _normalize_definition_name(value: str) -> str:
    value = value.strip()
    if not value:
        raise ValueError("Team名称不能为空")
    return value


class TeamDefinitionCreateRequest(BaseModel):
    name: str = Field(min_length=1, max_length=128, description="Team名称")
    description: str | None = Field(default=None, description="Team用途说明")
    is_enabled: bool = Field(default=True, description="是否启用")
    members: list[TeamDefinitionMemberItem] = Field(min_length=1, description="成员名单，至少1个")

    model_config = {"extra": "forbid"}

    @field_validator("name")
    @classmethod
    def normalize_name(cls, value: str) -> str:
        return _normalize_definition_name(value)

    @field_validator("members")
    @classmethod
    def validate_members(
        cls,
        value: list[TeamDefinitionMemberItem],
    ) -> list[TeamDefinitionMemberItem]:
        return _require_unique_names(value)


class TeamDefinitionUpdateRequest(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=128, description="Team名称")
    description: str | None = Field(default=None, description="Team用途说明")
    is_enabled: bool | None = Field(default=None, description="是否启用")
    members: list[TeamDefinitionMemberItem] | None = Field(
        default=None,
        min_length=1,
        description="成员名单，提供时整体替换，至少1个",
    )

    model_config = {"extra": "forbid"}

    @field_validator("name")
    @classmethod
    def normalize_name(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _normalize_definition_name(value)

    @field_validator("members")
    @classmethod
    def validate_members(
        cls,
        value: list[TeamDefinitionMemberItem] | None,
    ) -> list[TeamDefinitionMemberItem] | None:
        if value is None:
            return None
        return _require_unique_names(value)

    @model_validator(mode="after")
    def validate_changes(self) -> TeamDefinitionUpdateRequest:
        if not self.model_fields_set:
            raise ValueError("至少需要提供一个待更新字段")
        # 这几个字段只能不传，不能显式传 null；members 传 null 也不表示清空名单。
        for field_name in ("name", "is_enabled", "members"):
            if field_name in self.model_fields_set and getattr(self, field_name) is None:
                raise ValueError(f"{field_name} 不能设置为空")
        return self


class TeamDefinitionMemberResponse(BaseModel):
    agent_id: int = Field(description="成员对应的自建Agent ID")
    agent_name: str | None = Field(default=None, description="成员Agent名称，Agent被删除后为空")
    name: str = Field(description="成员名")
    role: str = Field(description="成员角色说明")
    sort_order: int = Field(description="展示与预建顺序，越小越靠前")

    model_config = {"from_attributes": True}


class TeamDefinitionResponse(BaseModel):
    id: int = Field(description="Team定义ID")
    workspace_id: int = Field(description="所属工作区ID")
    name: str = Field(description="Team名称")
    description: str | None = Field(default=None, description="Team用途说明")
    is_enabled: bool = Field(description="是否启用")
    created_by_user_id: int = Field(description="创建者用户ID")
    members: list[TeamDefinitionMemberResponse] = Field(
        default_factory=list,
        description="成员名单，按 sort_order 升序，相同时按添加先后",
    )
    created_at: datetime = Field(description="创建时间")
    updated_at: datetime = Field(description="更新时间")

    model_config = {"from_attributes": True}


class TeamDefinitionListResponse(BaseModel):
    items: list[TeamDefinitionResponse] = Field(description="当前页Team定义")
    total: int = Field(description="Team定义总数")
    limit: int = Field(description="分页大小")
    offset: int = Field(description="分页偏移")


class TeamDefinitionDeleteResult(BaseModel):
    deleted: bool = Field(description="是否已删除")
