"""运行（lead / Workflow 回合、队友激活）共用的纯值：执行阶段与终态原因。

两张运行表（session_turns、team_activations）的执行列同形，取值在这里定义一份，由各自的 ORM 渲染约束。
"""

# 执行阶段；awaiting_interaction 用于已批准后的回合恢复。
RUN_PHASES = ("queued", "preparing", "model", "tools", "finalizing", "awaiting_interaction")
# 终态原因（§6.1）。
RUN_END_REASONS = (
    "completed",
    "user_cancelled",
    "interaction_cancelled",
    "failed",
    "needs_attention",
)
