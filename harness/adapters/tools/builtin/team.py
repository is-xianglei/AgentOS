"""团队协作工具（邮箱机制，见 docs/team-mailbox-design.md）

- TeamCreate   建团队
- TeamSpawn    派生持久队友(teammate)，派生后它在自己的激活里独立工作
- TeamList     列成员
- SendMessage  发消息 / 广播 / 关停握手 / 计划批复(聚合于此)
- ListMessages 列出本会话所有消息

收件不需要工具：lead 每轮开始、队友每个轮次边界，未读消息自动注入上下文。
全部是事务型工具（docs/short-transaction-design.md §7.3）：在调用方的工作单元里执行，写入与调用记录、结果
同一次提交；收件人的唤醒以提示随 Outcome 交回，提交后交给本进程调度器，工具里不等任何唤醒。
本模块属数据层（R1～R8）。
"""

import json
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, Field, field_validator
from sqlalchemy.orm import Session

from harness.app.uow_port import Outcome
from harness.domain.roles.subagent import AgentType
from harness.domain.tool import (
    LEAD_AND_TEAM,
    LEAD_ONLY,
    ReplayPolicy,
    ToolContext,
    ToolOutput,
    TransactionalTool,
    tool_policy,
)
from team.schemas import TeamMemberResponse, TeamMessageResponse, TeamResponse
from team.service import Delivery, TeamService


def _json(data: Any) -> ToolOutput:
    return ToolOutput.ok(json.dumps(data, ensure_ascii=False))


def _delivered(data: Any, delivery: Delivery) -> Outcome[ToolOutput]:
    """投递的结果：唤醒提示（新建的激活、收到消息的 lead）在提交之后交给调度器。"""
    return Outcome(_json(data), wake=delivery.wake)


# ----- TeamCreate -----


class TeamCreateInput(BaseModel):
    team_name: str | None = Field(default=None, description="团队名称,可选,缺省为 default")
    creator_id: str | None = Field(
        default=None,
        description="兼容字段,系统使用当前运行身份,忽略调用方提交的值",
    )


class TeamCreateTool(TransactionalTool):
    name = "TeamCreate"
    description = (
        "为当前会话创建(或获取已存在的)团队。团队与会话 1:1,TeamSpawn 会自动建团队,"
        "只想先给团队起名时才需要单独调用。"
    )
    input_model = TeamCreateInput
    # 控制平面能力，只属于主 Agent/Orchestrator。
    policy = tool_policy(
        "TeamCreate",
        "orchestration",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=LEAD_ONLY,
        replay=ReplayPolicy.SAFE,
    )

    def apply(self, db: Session, args: BaseModel, ctx: ToolContext) -> Outcome[ToolOutput]:
        parsed = TeamCreateInput.model_validate(args)
        team = TeamService(db).get_or_create_team(
            ctx.session_id,
            team_name=parsed.team_name or "default",
            creator_type="agent",
            creator_id=ctx.principal_name or "lead",
        )
        return Outcome(_json(TeamResponse.model_validate(team).model_dump(mode="json")))


# ----- TeamSpawn -----


_TEAMMATE_AGENT_TYPES: tuple[str, ...] = tuple(item.value for item in AgentType)


class TeamSpawnInput(BaseModel):
    name: str = Field(description="队友名称,会话内唯一,不能是 lead 或 *")
    role: str = Field(description="队友角色描述")
    prompt: str = Field(description="队友的初始任务")
    agent_type: str = Field(
        default="general-purpose",
        description=f"队友对应的子代理类型,可选: {', '.join(_TEAMMATE_AGENT_TYPES)}",
    )

    @field_validator("agent_type")
    @classmethod
    def check_agent_type(cls, value: str) -> str:
        """激活队友时按内置 AgentType 解析,派生时就校验,避免非法值落库后在激活时才失败。"""
        if value not in _TEAMMATE_AGENT_TYPES:
            allowed = "、".join(_TEAMMATE_AGENT_TYPES)
            raise ValueError(f"队友子代理类型无效:{value}。可选值(区分大小写):{allowed}")
        return value


class TeamSpawnTool(TransactionalTool):
    name = "TeamSpawn"
    description = (
        "派生一个持久的队友(teammate):它在自己的循环里独立工作,不占用你的回合。"
        "完成手头的工作后它会转为空闲,并把结论作为消息发给你;之后给它发消息会再唤醒它。"
        "同名队友空闲或已关停时会复活并接收新任务,仍在工作时请改用 SendMessage 追加任务。"
    )
    input_model = TeamSpawnInput
    # 控制平面能力，只属于主 Agent/Orchestrator。
    policy = tool_policy(
        "TeamSpawn",
        "orchestration",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=LEAD_ONLY,
        replay=ReplayPolicy.SAFE,
    )

    def apply(self, db: Session, args: BaseModel, ctx: ToolContext) -> Outcome[ToolOutput]:
        parsed = TeamSpawnInput.model_validate(args)
        member, delivery = TeamService(db).spawn_member(
            ctx.session_id,
            name=parsed.name,
            role=parsed.role,
            prompt=parsed.prompt,
            agent_type=parsed.agent_type,
            creator_type="agent",
            creator_id=ctx.principal_name or "lead",
        )
        data = TeamMemberResponse.model_validate(member).model_dump(mode="json")
        return _delivered(data, delivery)


# ----- TeamList -----


class TeamListInput(BaseModel):
    pass


class TeamListTool(TransactionalTool):
    name = "TeamList"
    description = (
        "列出当前会话团队的所有成员(含状态、角色、子代理类型)。"
        "状态:working 正在工作或等待开工,idle 空闲等消息,shutdown 已关停。"
    )
    input_model = TeamListInput
    # 团队消息只允许专门的 teammate 上下文或主编排者使用。
    policy = tool_policy(
        "TeamList",
        "team_message",
        bindable_profiles=LEAD_AND_TEAM,
        callable_profiles=LEAD_AND_TEAM,
        replay=ReplayPolicy.SAFE,
    )

    def apply(self, db: Session, args: BaseModel, ctx: ToolContext) -> Outcome[ToolOutput]:
        members = TeamService(db).list_members(ctx.session_id)
        data = [TeamMemberResponse.model_validate(m).model_dump(mode="json") for m in members]
        return Outcome(_json(data))


# ----- SendMessage(聚合:普通消息 / 广播 / 关停握手 / 计划批复) -----

_MessageType = Literal[
    "message",
    "shutdown_request",
    "shutdown_response",
    "plan_approval_response",
]


class SendMessageInput(BaseModel):
    sender: str = Field(description="兼容字段,系统使用当前运行身份作为发送方,忽略调用方提交的值")
    recipient: str = Field(
        description='接收方名称:队友名或 lead;特殊值 "*" 表示广播给除自己外的全体队友'
    )
    content: str = Field(description="消息内容(或关停原因 / 关停回应说明 / 计划批复内容)")
    type: _MessageType = Field(
        default="message",
        description=(
            "消息类型:message=普通消息(默认);"
            "shutdown_request=lead 请求队友收尾关停;"
            "shutdown_response=队友回应关停请求,须带 request_id 与 approve;"
            "plan_approval_response=对计划的批复。"
            '握手类型(非 message)不支持广播(recipient 不能为 "*")。'
        ),
    )
    request_id: UUID | None = Field(
        default=None,
        description="回应关停请求时填写收到的 request_id,其余类型不填",
    )
    approve: bool | None = Field(
        default=None,
        description="回应关停请求时填写:true 同意关停,false 拒绝并在 content 里说明原因",
    )


class SendMessageTool(TransactionalTool):
    name = "SendMessage"
    description = (
        "给团队成员发消息,对方收到后会被唤醒处理。一个工具聚合四种场景:\n"
        "- 普通消息:recipient 填对方名(队友名或 lead),type=message(默认)。\n"
        '- 广播:recipient="*",发给除自己外的全体队友(仅支持 type=message)。\n'
        "- 关停握手:lead 发 type=shutdown_request;队友用 type=shutdown_response 回应,"
        "带上 request_id 与 approve,同意后它会在本周期结束后关停。\n"
        "- 计划批复:type=plan_approval_response。\n"
        "发给你的消息会自动出现在你的对话里,不需要主动读取;查看全会话消息流用 ListMessages。"
    )
    input_model = SendMessageInput
    # 团队消息只允许专门的 teammate 上下文或主编排者使用。
    policy = tool_policy(
        "SendMessage",
        "team_message",
        bindable_profiles=LEAD_AND_TEAM,
        callable_profiles=LEAD_AND_TEAM,
        replay=ReplayPolicy.SAFE,
    )

    def apply(self, db: Session, args: BaseModel, ctx: ToolContext) -> Outcome[ToolOutput]:
        parsed = SendMessageInput.model_validate(args)
        delivery = TeamService(db).send(
            ctx.session_id,
            sender=ctx.principal_name or "lead",
            recipient=parsed.recipient,
            content=parsed.content,
            message_type=parsed.type,
            request_id=parsed.request_id,
            approve=parsed.approve,
        )
        if parsed.recipient == "*":
            data: Any = {"delivered": len(delivery.messages)}
        else:
            data = TeamMessageResponse.model_validate(delivery.messages[0]).model_dump(
                mode="json"
            )
        return _delivered(data, delivery)


# ----- ListMessages -----


class ListMessagesInput(BaseModel):
    pass


class ListMessagesTool(TransactionalTool):
    name = "ListMessages"
    description = (
        "列出当前会话的全部团队消息(不区分收件人、不改读取状态),用于审视整个协作消息流;"
        "发给你的新消息会自动出现在对话里。"
    )
    input_model = ListMessagesInput
    # 团队消息只允许专门的 teammate 上下文或主编排者使用。
    policy = tool_policy(
        "ListMessages",
        "team_message",
        bindable_profiles=LEAD_AND_TEAM,
        callable_profiles=LEAD_AND_TEAM,
        replay=ReplayPolicy.SAFE,
    )

    def apply(self, db: Session, args: BaseModel, ctx: ToolContext) -> Outcome[ToolOutput]:
        messages = TeamService(db).list_messages(ctx.session_id)
        data = [TeamMessageResponse.model_validate(m).model_dump(mode="json") for m in messages]
        return Outcome(_json(data))
