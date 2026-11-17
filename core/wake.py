"""运行种类与唤醒提示：数据层与应用层共用的纯值（docs/short-transaction-design.md §5.1、§9）。

写脚本把唤醒提示放进 Outcome.wake 交回，网关提交后交给本进程调度器的提示口；
提示只表示「这个运行可能有活可干」，丢了只多一个轮询周期的延迟。
"""

from dataclasses import dataclass
from typing import Literal
from uuid import UUID

# 持有执行租约的两类运行：lead / Workflow 回合在 session_turns，队友激活在 team_activations。
type RunKind = Literal["turn", "activation"]
RUN_KINDS: tuple[RunKind, ...] = ("turn", "activation")


@dataclass(frozen=True)
class WakeHint:
    """唤醒提示：某个运行可能有待认领的工作。"""

    kind: RunKind
    run_id: UUID

    def __post_init__(self) -> None:
        if self.kind not in RUN_KINDS:
            raise ValueError(f"未知的运行种类: {self.kind}")
