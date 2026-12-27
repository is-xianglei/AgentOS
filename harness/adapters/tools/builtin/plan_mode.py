from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from core.errors import AgentException
from harness.domain.tool import LEAD_ONLY, PydanticTool, ToolContext, tool_policy


class EnterPlanModeInput(BaseModel):
    model_config = ConfigDict(extra="forbid")


class AllowedPrompt(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    tool: Literal["Bash"] = Field(description="语义权限对应的工具，目前仅支持Bash声明")
    prompt: str = Field(
        min_length=1,
        max_length=1000,
        description="动作类别的语义描述，不是具体命令",
    )


class ExitPlanModeInput(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    allowed_prompts: list[AllowedPrompt] | None = Field(
        default=None,
        alias="allowedPrompts",
        max_length=64,
        description="实现计划可能需要的语义权限声明；仅展示和持久化，不自动授权",
    )


class EnterPlanModeTool(PydanticTool[EnterPlanModeInput]):
    name = "EnterPlanMode"
    description = (
        "在执行复杂或需求不明确的实现任务前，请求用户允许进入只读的计划模式。"
    )
    input_model = EnterPlanModeInput
    # 控制平面能力，只属于主 Agent/Orchestrator；不经执行路径而是挂起等人，重放策略取默认 never。
    policy = tool_policy(
        "EnterPlanMode",
        "interaction",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=LEAD_ONLY,
    )

    async def run(self, args: BaseModel, ctx: ToolContext) -> str:
        raise AgentException.message("EnterPlanMode必须由主运行时的人工交互流程处理")


class ExitPlanModeTool(PydanticTool[ExitPlanModeInput]):
    name = "ExitPlanMode"
    description = (
        "向用户展示已持久化的计划以供审批，并请求允许退出计划模式。"
        "仅可在计划编写完成后调用。"
    )
    input_model = ExitPlanModeInput
    # 控制平面能力，只属于主 Agent/Orchestrator；不经执行路径而是挂起等人，重放策略取默认 never。
    policy = tool_policy(
        "ExitPlanMode",
        "interaction",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=LEAD_ONLY,
    )

    async def run(self, args: BaseModel, ctx: ToolContext) -> str:
        raise AgentException.message("ExitPlanMode必须由主运行时的人工交互流程处理")
