"""运行种类与唤醒提示：数据层与应用层共用的纯值。

写入操作把唤醒提示作为返回值交回，提交后由本进程启动对应执行。
"""

from dataclasses import dataclass
from typing import Literal
from uuid import UUID

# 两类后台执行：lead / Workflow 回合与队友激活。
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
