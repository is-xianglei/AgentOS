"""团队协作工具（邮箱机制，见 docs/team-mailbox-design.md）

- TeamCreate   建团队
- TeamSpawn    派生持久队友(teammate)，派生后它在自己的激活里独立工作
- TeamList     列成员
- SendMessage  发消息 / 广播 / 关停握手 / 计划批复(聚合于此)
- ListMessages 列出本会话所有消息

收件不需要工具：lead 每轮开始、队友每个轮次边界，未读消息自动注入上下文。
写入经 ``ctx.write`` 走一次短事务，脚本在事务里把记录序列化成 dict，交回的只能是值对象；
收件人的唤醒以提示随值对象交回，写入提交之后交给本进程调度器，工具里不等任何唤醒。
"""

import json
from dataclasses import dataclass
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, Field, field_validator
from sqlalchemy.orm import Session

from core.wake import WakeHint
from harness.domain.roles.subagent import AgentType
from harness.domain.tool import (
    LEAD_AND_TEAM,
    LEAD_ONLY,
    PydanticTool,
    ReplayPolicy,
    ToolContext,
    tool_policy,
)
from team.schemas import TeamMessageResponse, TeamResponse
from team.service import TeamService


def _json(data: Any) -> str:
    return json.dumps(data, ensure_ascii=False)


@dataclass(frozen=True)
class _Delivered:
    """写脚本交回的结果：已序列化的响应，与提交后要交给调度器的唤醒提示。"""

    data: Any
    wakes: tuple[WakeHint, ...]


def _wake(ctx: ToolContext, wakes: tuple[WakeHint, ...]) -> None:
    """写入已经提交，把唤醒提示交给本进程调度器；没有提示时不要求出口。"""
    if wakes:
        ctx.require_wake()(wakes)


# ----- 写脚本：事务里只做 SQL 与业务规则，交回值对象 -----


def create_team(db: Session, session_id: int, team_name: str, creator_id: str) -> dict[str, Any]:
    team = TeamService(db).get_or_create_team(
        session_id,
        team_name=team_name,
        creator_type="agent",
        creator_id=creator_id,
    )
    return TeamResponse.model_validate(team).model_dump(mode="json")


def spawn_member(
    db: Session,
    session_id: int,
    name: str,
    role: str,
    prompt: str,
    agent_type: str,
    creator_id: str,
) -> _Delivered:
    team = TeamService(db)
    member, delivery = team.spawn_member(
        session_id,
        name=name,
        role=role,
        prompt=prompt,
        agent_type=agent_type,
        creator_type="agent",
        creator_id=creator_id,
    )
    data = team.member_responses([member])[0].model_dump(mode="json")
    return _Delivered(data, delivery.wake)


def list_members(db: Session, session_id: int) -> list[dict[str, Any]]:
    team = TeamService(db)
    members = team.member_responses(team.list_members(session_id))
    return [member.model_dump(mode="json") for member in members]


def send_message(
    db: Session,
    session_id: int,
    sender: str,
    recipient: str,
    content: str,
    message_type: str,
    request_id: UUID | None,
    approve: bool | None,
) -> _Delivered:
    delivery = TeamService(db).send(
        session_id,
        sender=sender,
        recipient=recipient,
        content=content,
        message_type=message_type,
        request_id=request_id,
        approve=approve,
    )
    if recipient == "*":
        data: Any = {"delivered": len(delivery.messages)}
    else:
        data = TeamMessageResponse.model_validate(delivery.messages[0]).model_dump(mode="json")
    return _Delivered(data, delivery.wake)


def list_messages(db: Session, session_id: int) -> list[dict[str, Any]]:
    messages = TeamService(db).list_messages(session_id)
    return [TeamMessageResponse.model_validate(m).model_dump(mode="json") for m in messages]


# ----- TeamCreate -----


class TeamCreateInput(BaseModel):
    team_name: str | None = Field(default=None, description="团队名称,可选,缺省为 default")
    creator_id: str | None = Field(
        default=None,
        description="兼容字段,系统使用当前运行身份,忽略调用方提交的值",
    )


class TeamCreateTool(PydanticTool):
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

    async def run(self, args: TeamCreateInput, ctx: ToolContext) -> str:
        data = await ctx.require_write()(
            create_team,
            ctx.session_id,
            args.team_name or "default",
            ctx.principal_name or "lead",
        )
        return _json(data)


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


class TeamSpawnTool(PydanticTool):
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

    async def run(self, args: TeamSpawnInput, ctx: ToolContext) -> str:
        spawned = await ctx.require_write()(
            spawn_member,
            ctx.session_id,
            args.name,
            args.role,
            args.prompt,
            args.agent_type,
            ctx.principal_name or "lead",
        )
        _wake(ctx, spawned.wakes)
        return _json(spawned.data)


# ----- TeamList -----


class TeamListInput(BaseModel):
    pass


class TeamListTool(PydanticTool):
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

    async def run(self, args: TeamListInput, ctx: ToolContext) -> str:
        members = await ctx.require_read()(list_members, ctx.session_id)
        return _json(members)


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


class SendMessageTool(PydanticTool):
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

    async def run(self, args: SendMessageInput, ctx: ToolContext) -> str:
        sent = await ctx.require_write()(
            send_message,
            ctx.session_id,
            ctx.principal_name or "lead",
            args.recipient,
            args.content,
            args.type,
            args.request_id,
            args.approve,
        )
        _wake(ctx, sent.wakes)
        return _json(sent.data)


# ----- ListMessages -----


class ListMessagesInput(BaseModel):
    pass


class ListMessagesTool(PydanticTool):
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

    async def run(self, args: ListMessagesInput, ctx: ToolContext) -> str:
        messages = await ctx.require_read()(list_messages, ctx.session_id)
        return _json(messages)
