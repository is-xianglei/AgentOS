from __future__ import annotations

from datetime import datetime
from typing import Annotated
from uuid import UUID

from pydantic import BaseModel, Field, field_validator, model_validator

from core.responses import PageResponse


class _AgentFields(BaseModel):
    name: str = Field(min_length=1, max_length=128, description="Agent名称")
    description: str | None = Field(default=None, description="Agent描述")
    system_prompt: str = Field(min_length=1, description="系统提示词")
    model_provider_id: UUID | None = Field(default=None, description="工作区模型ID")
    model_name: str | None = Field(default=None, max_length=128, description="模型名称")
    is_enabled: bool = Field(default=True, description="是否启用")

    model_config = {"extra": "forbid"}

    @field_validator("name")
    @classmethod
    def normalize_name(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("Agent名称不能为空")
        return value

    @field_validator("model_name")
    @classmethod
    def normalize_model_name(cls, value: str | None) -> str | None:
        # 空白字符串视为未指定模型，存为 None 使用系统默认模型。
        if value is None:
            return None
        value = value.strip()
        return value or None


class AgentMcpBindingItem(BaseModel):
    server_id: UUID = Field(description="MCP server ID，只能是本工作区已启用的共享 server")
    tool_names: list[Annotated[str, Field(min_length=1)]] | None = Field(
        default=None,
        description="MCP 原名白名单；null 表示该 server 的全部工具，不允许空列表",
    )

    model_config = {"extra": "forbid"}


class AgentCreateRequest(_AgentFields):
    tool_ids: list[UUID] = Field(default_factory=list, description="绑定工具ID")
    skill_ids: list[UUID] = Field(default_factory=list, description="绑定Skill ID")
    mcp_servers: list[AgentMcpBindingItem] = Field(
        default_factory=list,
        description="绑定的 MCP server 及工具白名单",
    )


class AgentUpdateRequest(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=128, description="Agent名称")
    description: str | None = Field(default=None, description="Agent描述")
    system_prompt: str | None = Field(default=None, min_length=1, description="系统提示词")
    model_provider_id: UUID | None = Field(default=None, description="工作区模型ID")
    model_name: str | None = Field(default=None, max_length=128, description="模型名称")
    is_enabled: bool | None = Field(default=None, description="是否启用")
    skill_ids: list[UUID] | None = Field(
        default=None,
        description="Skill 绑定全集；传空数组表示解除全部绑定",
    )
    mcp_servers: list[AgentMcpBindingItem] | None = Field(
        default=None,
        description="MCP server 绑定全集；传空数组表示解除全部绑定",
    )

    model_config = {"extra": "forbid"}

    @field_validator("name")
    @classmethod
    def normalize_name(cls, value: str | None) -> str | None:
        if value is None:
            return None
        value = value.strip()
        if not value:
            raise ValueError("Agent名称不能为空")
        return value

    @field_validator("model_name")
    @classmethod
    def normalize_model_name(cls, value: str | None) -> str | None:
        if value is None:
            return None
        value = value.strip()
        return value or None

    @model_validator(mode="after")
    def validate_changes(self) -> AgentUpdateRequest:
        if not self.model_fields_set:
            raise ValueError("至少需要提供一个待更新字段")
        # 这几个字段对应非空列，只能不传，不能显式传 null。
        for field_name in ("name", "system_prompt", "is_enabled", "skill_ids", "mcp_servers"):
            if field_name in self.model_fields_set and getattr(self, field_name) is None:
                raise ValueError(f"{field_name} 不能设置为空")
        return self


class AgentToolBindingsRequest(BaseModel):
    tool_ids: list[UUID] = Field(default_factory=list, description="工具ID全集")

    model_config = {"extra": "forbid"}


class AgentSkillBindingsRequest(BaseModel):
    skill_ids: list[UUID] = Field(default_factory=list, description="Skill ID全集")

    model_config = {"extra": "forbid"}


class AgentMcpBindingsRequest(BaseModel):
    servers: list[AgentMcpBindingItem] = Field(
        default_factory=list,
        description="MCP server 绑定全集；空列表表示解除全部绑定",
    )

    model_config = {"extra": "forbid"}


class AgentMcpBindingResponse(BaseModel):
    server_id: UUID = Field(description="MCP server ID")
    tool_names: list[str] | None = Field(
        default=None,
        description="MCP 原名白名单，null 表示该 server 的全部工具",
    )


class AgentOwnerResponse(BaseModel):
    id: UUID
    name: str
    email: str
    avatar_url: str | None = None


class AgentResponse(BaseModel):
    id: UUID = Field(description="Agent ID")
    workspace_id: UUID = Field(description="所属工作区ID")
    name: str = Field(description="Agent名称")
    description: str | None = Field(default=None, description="Agent描述")
    system_prompt: str = Field(description="系统提示词")
    model_provider_id: UUID | None = Field(default=None, description="工作区模型ID")
    model_name: str | None = Field(default=None, description="模型名称")
    is_enabled: bool = Field(description="是否启用")
    created_by_user_id: UUID = Field(description="创建者用户ID")
    owner: AgentOwnerResponse | None = Field(default=None, description="负责人")
    tool_ids: list[UUID] = Field(default_factory=list, description="绑定工具ID")
    skill_ids: list[UUID] = Field(default_factory=list, description="绑定Skill ID")
    mcp_servers: list[AgentMcpBindingResponse] = Field(
        default_factory=list,
        description="绑定的 MCP server 与工具白名单，按 server_id 排序",
    )
    created_at: datetime = Field(description="创建时间")
    updated_at: datetime = Field(description="更新时间")

    model_config = {"from_attributes": True}


AgentListResponse = PageResponse[AgentResponse]


class AgentDeleteResult(BaseModel):
    deleted: bool = Field(description="是否已删除")
