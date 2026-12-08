"""WritePlan：计划写入经 ``ctx.write`` 走一次短事务，计划行的锁只持续这一次写。"""

from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.orm import Session

from harness.domain.tool import (
    LEAD_ONLY,
    PydanticTool,
    ReplayPolicy,
    ToolContext,
    tool_policy,
)
from plan.service import PlanService


class WritePlanInput(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    plan: str = Field(
        min_length=1,
        max_length=500_000,
        description="完整的Markdown计划正文；每次调用替换当前版本",
    )


def write_plan(db: Session, session_id: int, content: str) -> str:
    plan = PlanService(db).write(session_id, content)
    return f"计划已保存，版本={plan.version}，字符数={len(plan.content)}。"


class WritePlanTool(PydanticTool):
    name = "WritePlan"
    description = (
        "创建或完整替换已持久化的 Markdown 实施计划。"
        "这是计划模式生效期间唯一允许的写操作。"
    )
    input_model = WritePlanInput
    # 控制平面能力，只属于主 Agent/Orchestrator。
    policy = tool_policy(
        "WritePlan",
        "interaction",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=LEAD_ONLY,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: WritePlanInput, ctx: ToolContext) -> str:
        return await ctx.require_write()(write_plan, ctx.session_id, args.plan)
