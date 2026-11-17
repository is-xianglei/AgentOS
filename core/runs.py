"""运行（lead / Workflow 回合、队友激活）共用的纯值：执行阶段与终态原因（docs/short-transaction-design.md §6）。

两张运行表（session_turns、team_activations）的执行列同形，取值在这里定义一份，由各自的 ORM 渲染约束。
"""

# 最后提交的执行阶段，孤儿回收据此决定续跑或收尾（§6.2、§6.3）。
RUN_PHASES = ("queued", "preparing", "model", "tools", "finalizing", "awaiting_interaction")
# 终态原因（§6.1）。
RUN_END_REASONS = (
    "completed",
    "user_cancelled",
    "interaction_cancelled",
    "failed",
    "crash_loop",
    "needs_attention",
)
