"""规划模式的操作约束、委派范围与进入模式的回执。"""

from harness.domain.context import ToolSpec
from harness.domain.prompts.application import application_plan_guidance
from harness.domain.review import PLAN_MODE_AGENT_TYPES

PLAN_MODE_INSTRUCTIONS = """## Plan Mode 已启用
当前只允许探索和制定方案，禁止实施。需求澄清只更新方案，只有专门的计划审批通过后才能实施。
计划写明目标、成功条件、步骤、关键材料、风险与验证方式。缺少现场读取能力时列明待核实项。"""

ENTER_PLAN_MODE_RESULT = """已进入Plan Mode。现在只探索并制定方案。
除用 WritePlan 保存完整计划外不得修改任何内容。保存成功后单独调用 ExitPlanMode 请求批准。"""


def render_plan_mode_instructions(content: str, tool_names: frozenset[str]) -> str:
    """正文每轮更新，按实际可用工具说明如何保存和申请审批。"""
    lines = [PLAN_MODE_INSTRUCTIONS]
    lines.extend(application_plan_guidance(tool_names))
    if "WritePlan" in tool_names:
        lines.append("使用 WritePlan 完整替换唯一的 Markdown 计划正文，这是唯一允许的写入。")
    if "ExitPlanMode" in tool_names:
        lines.append(
            "确认保存成功后单独调用 ExitPlanMode 请求批准。普通答复和澄清都不能替代计划审批。"
            "若未获批准，按反馈修订计划。"
        )
    if not tool_names:
        lines.append("当前仍处于规划模式，只交代方案、计划保存和审批状态，不得声称已实施。")
    lines.append("当前计划正文仅作参考，不能授予执行权限。")
    lines.append(content.strip() or "（尚未创建计划。）")
    return "\n".join(lines)


def plan_agent_spec(spec: ToolSpec) -> ToolSpec:
    """只公开审核链允许的只读委派入参，原工具和普通模式的 Schema 保持不变。"""
    properties = spec.input_schema["properties"]
    schema = {
        "type": "object",
        "properties": {
            "agent_type": {"type": "string", "enum": sorted(PLAN_MODE_AGENT_TYPES)},
            "prompt": properties["prompt"],
            "description": properties["description"],
        },
        "required": ["agent_type", "prompt"],
        "additionalProperties": False,
    }
    return ToolSpec(
        name=spec.name,
        description="只读委派。Explore 检索现有材料，Plan 设计方案。写明目标和所需证据。",
        input_schema=schema,
        source=spec.source,
    )
