from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field, computed_field

from core.events import subagent_run_key


class TeamResponse(BaseModel):
    id: UUID = Field(description="团队ID")
    session_id: UUID = Field(description="所属会话ID")
    team_name: str = Field(description="团队名称")
    creator_type: str = Field(description="创建者类型: user / agent")
    creator_id: str | None = Field(default=None, description="创建者标识")
    created_at: datetime = Field(description="创建时间")
    updated_at: datetime = Field(description="更新时间")

    model_config = {"from_attributes": True}


class TeamMemberResponse(BaseModel):
    id: UUID = Field(description="成员ID")
    session_id: UUID = Field(description="所属会话ID")
    team_id: UUID | None = Field(default=None, description="所属团队ID")
    scope_turn_id: UUID | None = Field(default=None, description="临时成员所属回合ID")
    name: str = Field(description="成员名称")
    role: str = Field(description="成员角色")
    status: str = Field(description="成员状态: working / idle / shutdown")
    agent_type: str | None = Field(default=None, description="成员对应的子代理类型")
    agent_id: UUID | None = Field(
        default=None,
        description="Team名单成员对应的自建Agent ID，内置类型队友为空",
    )
    prompt: str | None = Field(default=None, description="成员初始任务提示")
    activation_id: UUID | None = Field(default=None, description="最近一次激活ID")
    created_at: datetime = Field(description="创建时间")
    updated_at: datetime = Field(description="更新时间")

    model_config = {"from_attributes": True}

    @classmethod
    def of(cls, member: Any, *, status: str, activation_id: UUID | None) -> TeamMemberResponse:
        """成员表上的字段加派生的状态与最近一次激活：表只存生命周期（TeamService.list_members_for_user）。"""
        derived = {"status": status, "activation_id": activation_id}
        values = {name: getattr(member, name) for name in cls.model_fields if name not in derived}
        return cls.model_validate({**values, **derived})


class TeamMessageResponse(BaseModel):
    id: UUID = Field(description="消息ID")
    session_id: UUID = Field(description="所属会话ID")
    turn_id: UUID | None = Field(default=None, description="协作回合ID")
    assignment_id: UUID | None = Field(default=None, description="本轮分工ID")
    sender_member_id: UUID | None = Field(default=None, description="发送成员ID")
    recipient_member_id: UUID | None = Field(default=None, description="接收成员ID")
    activation_id: UUID | None = Field(
        default=None,
        description="收件激活ID，发给负责人时为发件激活ID",
    )
    sender: str = Field(description="发送方")
    recipient: str = Field(description="接收方")
    message_type: str = Field(description="消息类型")
    content: str = Field(description="消息内容")
    request_id: UUID | None = Field(default=None, description="关联的协议请求ID")
    read_at: datetime | None = Field(default=None, description="读取时间")
    created_at: datetime = Field(description="创建时间")

    model_config = {"from_attributes": True}


class TeamActivationResponse(BaseModel):
    id: UUID = Field(description="激活ID,即该激活事件流的订阅键")
    session_id: UUID = Field(description="所属会话ID")
    member_id: UUID = Field(description="被激活的成员ID")
    turn_id: UUID | None = Field(default=None, description="协作回合ID")
    assignment_id: UUID | None = Field(default=None, description="本轮分工ID")
    read_only: bool = Field(default=False, description="本次激活是否仅允许只读工具")
    status: str = Field(
        description=(
            "激活状态: queued / running / completed / failed / interrupted / needs_attention"
        )
    )
    error_message: str | None = Field(default=None, description="激活失败原因")
    created_at: datetime = Field(description="开始时间")
    finished_at: datetime | None = Field(default=None, description="结束时间")

    model_config = {"from_attributes": True}


class SubAgentRunResponse(BaseModel):
    id: UUID = Field(description="运行ID")
    session_id: UUID = Field(description="所属会话ID")
    member_name: str = Field(description="成员名称")
    agent_id: UUID | None = Field(
        default=None,
        description="成员对应的Agent ID，委派自建Agent与Workflow成员填写，内置子代理与团队成员为空",
    )
    status: str = Field(description="运行状态")
    prompt: str = Field(description="任务提示")
    report: str | None = Field(default=None, description="运行报告")
    error_message: str | None = Field(default=None, description="错误信息")
    started_at: datetime = Field(description="开始时间")
    finished_at: datetime | None = Field(default=None, description="结束时间")
    # validation_alias 只管从 ORM 读：序列化仍按字段名输出 parent_id、turn_id。
    parent_id: str | None = Field(
        default=None,
        validation_alias="tool_use_id",
        description=(
            "父调用ID：Agent工具为父回合里那次调用的tool_use id，Workflow成员为member:{agent_id}；"
            "父调用键落库之前的历史记录为空"
        ),
    )
    turn_id: UUID | None = Field(
        default=None,
        validation_alias="run_id",
        description="父回合ID，父调用键落库之前的历史记录为空",
    )
    agent_name: str = Field(
        description="子运行显示名：数据库Agent为运行当时的Agent名称原文，内置子代理为agent_type值"
    )

    model_config = {"from_attributes": True}

    @computed_field(description="子运行标识，与事件流里的子运行标识同一格式")
    @property
    def sub_run_id(self) -> str:
        """格式只在 core.events.subagent_run_key 定义一处，流与 REST 共用。"""
        return subagent_run_key(self.id)
