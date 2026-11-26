"""应用层端口：记忆 Provider。

主循环只认识「召回」和「回合结束写入」两个动作，记忆怎么存、怎么检索由实现决定。
内置实现包装 memory 域（harness.adapters.memory.builtin_provider），以后接外部记忆框架时
新增一个实现即可，不改主循环。端口与模型端口互不相关，单独成模块，不并入 ports.py。

事务约定（docs/short-transaction-design.md §12）：调用方不持有数据库会话。recall、inherited 自管——
内置实现经工作单元网关执行读脚本，模型调用在事务之外，冻结写带调用方给的轮次围栏；on_turn_completed
是同步的，在回合终态脚本的事务里执行、属数据层（外部实现在这里登记 outbox 行，保证可靠投递）；
after_commit 在终态提交之后执行，自己管理事务。
"""

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING

from harness.app.uow_port import RunFence
from harness.domain.memory import MemoryRecall, MemoryWriteTicket, TurnRef

if TYPE_CHECKING:
    # 仅作类型标注：on_turn_completed 收终态脚本的同步会话，应用层加载期不导入 SQLAlchemy。
    from sqlalchemy.orm import Session


class MemoryProvider(ABC):
    """记忆来源：为回合召回记忆，回合完成时写入记忆。

    调用方负责何时召回、何时写入的取舍（如队友消息触发的自动回合不写入），实现只管记忆本身。
    """

    @abstractmethod
    async def recall(self, turn: TurnRef, fence: RunFence) -> MemoryRecall | None:
        """为主 Agent 的本轮召回记忆；同一回合多次调用返回相同结果（首次召回即冻结，续跑幂等）。

        自管事务：读已冻结结果与选择器输入 → 事务外选择 → 带 fence（本轮次的围栏）的冻结写，冻结写一经提交，
        子代理与队友在各自的读里即可继承。返回 None 表示本轮没有记忆（灰度未命中、功能关闭等）。
        召回失败直接抛出，调用方按本轮失败处理。
        """

    @abstractmethod
    async def inherited(self, turn: TurnRef) -> MemoryRecall | None:
        """子代理继承父回合已冻结的召回结果；turn 指父回合，会话取子代理所在的会话。

        只读、自管事务；父回合没有冻结结果时返回 None，绝不触发新的召回。
        """

    @abstractmethod
    def on_turn_completed(self, db: Session, turn: TurnRef) -> MemoryWriteTicket | None:
        """回合完成时写入记忆（内置实现为登记提取任务），在回合终态脚本的事务里、提交之前调用。

        同步、属数据层：只能经 db 做数据库读写，不得有其他 I/O。写入失败不得影响回合终态：实现自行隔离失败
        （内置实现用 SAVEPOINT 包住入队，失败只回滚 SAVEPOINT 并记日志），不向上抛出。返回的回执由调用方
        在提交之后交给 after_commit；返回 None 表示本轮没有写入。
        """

    @abstractmethod
    async def after_commit(self, ticket: MemoryWriteTicket) -> None:
        """调用方提交回合终态之后执行写入的后续动作（内置实现为就地运行提取任务）。

        不使用调用方的事务，需要数据库时自行开启；失败只记日志，除取消外不向上抛出。
        """
