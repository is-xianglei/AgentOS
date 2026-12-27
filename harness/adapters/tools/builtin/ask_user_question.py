from pydantic import BaseModel

from core.errors import AgentException
from harness.domain.tool import LEAD_ONLY, PydanticTool, ToolContext, tool_policy
from interaction.schemas import AskUserQuestionRequestPayload

AskUserQuestionInput = AskUserQuestionRequestPayload


class AskUserQuestionTool(PydanticTool[AskUserQuestionInput]):
    name = "AskUserQuestion"
    description = (
        "提出 1 至 4 个选择题，澄清需要用户决定的需求或取舍。用户也可自填答案。"
        "放在本批末尾，答复后再生成后续调用。规划模式的退出必须通过专门的计划审批。"
    )
    input_model = AskUserQuestionInput
    # 控制平面能力，只属于主 Agent/Orchestrator；不经执行路径而是挂起等人，重放策略取默认 never。
    policy = tool_policy(
        "AskUserQuestion",
        "interaction",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=LEAD_ONLY,
    )

    async def run(self, args: BaseModel, ctx: ToolContext) -> str:
        raise AgentException.message("AskUserQuestion必须由主运行时的人工交互流程处理")
