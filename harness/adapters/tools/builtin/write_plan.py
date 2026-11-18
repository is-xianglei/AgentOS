"""WritePlan：事务型（docs/short-transaction-design.md §7.3），计划写入在调用方的工作单元里执行，
与调用记录、结果同一次提交，计划行的锁只持续这一次写。本模块属数据层（R1～R8）。"""

from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.orm import Session

from harness.app.uow_port import Outcome
from harness.domain.tool import (
    LEAD_ONLY,
    ReplayPolicy,
    ToolContext,
    ToolOutput,
    TransactionalTool,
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


class WritePlanTool(TransactionalTool):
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

    def apply(self, db: Session, args: BaseModel, ctx: ToolContext) -> Outcome[ToolOutput]:
        parsed = WritePlanInput.model_validate(args)
        plan = PlanService(db).write(ctx.session_id, parsed.plan)
        return Outcome(
            ToolOutput.ok(f"计划已保存，版本={plan.version}，字符数={len(plan.content)}。")
        )
