"""团队协作工具（邮箱机制）

- TeamCreate   建团队
- TeamSpawn    派生持久队友(teammate)，派生后它在自己的激活里独立工作
- TeamList     列成员
- TeamDelegate 负责人按需向本轮名单提交正式分工
- TeamWait     负责人等待本轮邮箱新交付或来信
- SendMessage  发消息 / 广播 / 关停握手 / 计划批复(聚合于此)
- ListMessages 列出本会话所有消息

收件不需要工具：lead 每轮开始、队友每个轮次边界，未读消息自动注入上下文。
工具直接拿执行器开的会话调用 TeamService；收件人的唤醒以提示交给 ctx.wake，
由执行器登记到事务上，提交成功后才交给本进程调度器。
"""

import json
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

from core.errors import AgentException
from harness.domain.collaboration import Collaboration, TeamPlan
from harness.domain.prompts.team import render_team_progress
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

# ----- TeamCreate -----


class TeamCreateInput(BaseModel):
    team_name: str | None = Field(default=None, description="团队名称,可选,缺省为 default")
    creator_id: str | None = Field(
        default=None,
        description="兼容字段,系统使用当前运行身份,忽略调用方提交的值",
    )


class TeamCreateTool(PydanticTool[TeamCreateInput]):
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
        team = await TeamService(ctx.require_db()).get_or_create_team(
            ctx.session_id,
            team_name=args.team_name or "default",
            creator_type="agent",
            creator_id=ctx.principal_name or "lead",
        )
        return json.dumps(
            TeamResponse.model_validate(team).model_dump(mode="json"), ensure_ascii=False
        )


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


class TeamSpawnTool(PydanticTool[TeamSpawnInput]):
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
        team = TeamService(ctx.require_db())
        member, delivery = await team.spawn_member(
            ctx.session_id,
            name=args.name,
            role=args.role,
            prompt=args.prompt,
            agent_type=args.agent_type,
            creator_type="agent",
            creator_id=ctx.principal_name or "lead",
        )
        members = await team.member_responses([member])
        data = members[0].model_dump(mode="json")
        if delivery.wake:
            ctx.require_wake()(delivery.wake)
        return json.dumps(data, ensure_ascii=False)


# ----- TeamList -----


def _unassigned_team(ctx: ToolContext) -> Collaboration | None:
    """首次分工前只读本轮冻结名单，避免临时团队误查常驻邮箱。"""
    if ctx.team_snapshot is None:
        return None
    if ctx.profile != "lead" or not ctx.is_context_lead:
        raise AgentException.message("仅当前团队的负责人可以查看本轮名单", status_code=403)
    snapshot = ctx.team_snapshot()
    if snapshot.phase == "lead_only":
        return snapshot
    return None


class TeamListInput(BaseModel):
    pass


class TeamListTool(PydanticTool[TeamListInput]):
    name = "TeamList"
    description = (
        "查询本轮团队成员。首次分工前返回冻结名单与席位，分工后返回实际成员和状态。"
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
        snapshot = _unassigned_team(ctx)
        if snapshot is not None:
            roster = []
            for seat, member in enumerate(snapshot.members, 1):
                entry = {
                    "seat": seat,
                    "agent_id": str(member.agent_id),
                    "name": member.name,
                    "role": member.role,
                    "status": member.status,
                }
                roster.append(entry)
            return json.dumps(roster, ensure_ascii=False)
        team = TeamService(ctx.require_db())
        members = await team.member_responses(await team.list_members(ctx.session_id, call=ctx.call))
        return json.dumps(
            [member.model_dump(mode="json") for member in members], ensure_ascii=False
        )


class TeamDelegateTool(PydanticTool[TeamPlan]):
    """只有当前 Team 的负责人能把分工交给本轮 Mailbox 执行。"""

    name = "TeamDelegate"
    description = (
        "需要协作时，按名单席位通过 Mailbox 异步派发任务。投递后继续自己的工作，"
        "可多次调用以追加任务。每批每个席位最多一项，忙碌成员用 SendMessage 补充说明。"
        "work 为执行任务，需要独立复核时可安排 review。"
        "仅当用户要求修改且委派了修改任务时设 requires_changes 为 true。"
        "单独审查填 false，应用草稿由负责人统一保存。"
    )
    input_model = TeamPlan
    policy = tool_policy(
        "TeamDelegate",
        "orchestration",
        bindable_profiles=frozenset({"lead"}),
        callable_profiles=frozenset({"lead"}),
        replay=ReplayPolicy.NEVER,
    )

    async def run(self, args: TeamPlan, ctx: ToolContext) -> str:
        if ctx.profile != "lead" or not ctx.is_context_lead or ctx.team_delegate is None:
            raise AgentException.message("仅当前团队的负责人可以派发分工", status_code=403)
        return await ctx.team_delegate(args)


class TeamWaitInput(BaseModel):
    model_config = ConfigDict(extra="forbid")


class TeamWaitTool(PydanticTool[TeamWaitInput]):
    """仅允许当前团队负责人等待本轮成员的邮箱回信。"""

    name = "TeamWait"
    description = (
        "没有其他工作可做、仍需成员结果时，等待本轮 Mailbox 的新交付或来信。"
        "返回时可能仍有成员在工作，根据新进展决定下一步。"
    )
    input_model = TeamWaitInput
    policy = tool_policy(
        "TeamWait",
        "orchestration",
        bindable_profiles=frozenset({"lead"}),
        callable_profiles=frozenset({"lead"}),
        replay=ReplayPolicy.NEVER,
    )

    async def run(self, args: TeamWaitInput, ctx: ToolContext) -> str:
        if ctx.profile != "lead" or not ctx.is_context_lead or ctx.team_wait is None:
            raise AgentException.message("仅当前团队的负责人可以等待成员回信", status_code=403)
        return await ctx.team_wait()


# ----- SendMessage(聚合:普通消息 / 广播 / 关停握手 / 计划批复) -----

_MessageType = Literal[
    "message",
    "shutdown_request",
    "shutdown_response",
    "plan_approval_response",
]


class SendMessageInput(BaseModel):
    sender: str = Field(default="", description="兼容字段,系统使用当前运行身份作为发送方,忽略调用方提交的值")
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


class SendMessageTool(PydanticTool[SendMessageInput]):
    name = "SendMessage"
    description = (
        "给团队成员发消息,对方收到后会被唤醒处理。一个工具聚合四种场景:\n"
        "- 普通消息:recipient 填对方名(队友名或 lead),type=message(默认)。\n"
        '- 广播:recipient="*",发给除自己外的全体队友(仅支持 type=message)。\n'
        "- 关停握手:lead 发 type=shutdown_request;队友用 type=shutdown_response 回应,"
        "带上 request_id 与 approve,同意后它会在本周期结束后关停。\n"
        "- 计划批复:type=plan_approval_response。\n"
        "发给你的消息会自动出现在你的对话里,不需要主动读取;用 ListMessages 查看当前团队可见的邮件。"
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
        delivery = await TeamService(ctx.require_db()).send(
            ctx.session_id,
            sender=ctx.principal_name or "lead",
            recipient=args.recipient,
            content=args.content,
            message_type=args.type,
            request_id=args.request_id,
            approve=args.approve,
            call=ctx.call,
        )
        if args.recipient == "*":
            data: Any = {"delivered": len(delivery.messages)}
        else:
            data = TeamMessageResponse.model_validate(delivery.messages[0]).model_dump(mode="json")
        if delivery.wake:
            ctx.require_wake()(delivery.wake)
        return json.dumps(data, ensure_ascii=False)


# ----- ListMessages -----


class ListMessagesInput(BaseModel):
    previous_task: bool = Field(
        default=False,
        description="负责人查询同一上下文上次用户任务的协作实绩时设为 true，不派发新任务。",
    )


class ListMessagesTool(PydanticTool[ListMessagesInput]):
    name = "ListMessages"
    description = (
        "列出当前团队可见的邮件(不区分收件人、不改读取状态),用于审视整个协作消息流;"
        "发给你的新消息会自动出现在对话里。"
        "负责人可用 previous_task=true 查询上次任务的实际参与情况、进度和验收结论。"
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
        if args.previous_task:
            if ctx.profile != "lead" or not ctx.is_context_lead or ctx.turn_id is None:
                raise AgentException.message("仅当前团队的负责人可以查看上次分工", status_code=403)
            team = TeamService(ctx.require_db())
            previous = await team.previous_collaboration(ctx.session_id, ctx.turn_id)
            return render_team_progress(previous)
        if _unassigned_team(ctx) is not None:
            return "[]"
        messages = await TeamService(ctx.require_db()).list_messages(ctx.session_id, call=ctx.call)
        items = [
            TeamMessageResponse.model_validate(message).model_dump(mode="json")
            for message in messages
        ]
        return json.dumps(items, ensure_ascii=False)
