from __future__ import annotations

"""应用层端口：记忆 Provider。

主循环只认识「召回」和「回合结束写入」两个动作，记忆怎么存、怎么检索由实现决定。
内置实现包装 memory 域（harness.adapters.memory.builtin_provider），以后接外部记忆框架时
新增一个实现即可，不改主循环。端口与模型端口互不相关，单独成模块，不并入 ports.py。

recall、inherited 与回合结束处理共享调用方提供的异步会话；after_commit 在会话提交之后执行。
"""

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING

from harness.domain.memory import MemoryRecall, MemoryWriteTicket, TurnRef

if TYPE_CHECKING:
    # 仅作类型标注：on_turn_completed 收终态操作的同步会话，应用层加载期不导入 SQLAlchemy。
    from sqlalchemy.ext.asyncio import AsyncSession


class MemoryProvider(ABC):
    """记忆来源：为回合召回记忆，回合完成时写入记忆。

    调用方负责何时召回、何时写入的取舍（如队友消息触发的自动回合不写入），实现只管记忆本身。
    """

    @abstractmethod
    async def recall(
        self,
        db: AsyncSession,
        turn: TurnRef,
    ) -> MemoryRecall | None:
        """为主 Agent 的本轮召回记忆；返回 None 表示本轮没有记忆。"""

    @abstractmethod
    async def inherited(self, db: AsyncSession, turn: TurnRef) -> MemoryRecall | None:
        """子代理继承父回合已冻结的召回结果；turn 指父回合，会话取子代理所在的会话。

        只读、自管事务；父回合没有冻结结果时返回 None，绝不触发新的召回。
        """

    @abstractmethod
    async def on_turn_completed(self, db: AsyncSession, turn: TurnRef) -> MemoryWriteTicket | None:
        """回合完成时写入记忆（内置实现为登记提取任务），在回合终态操作的事务里、提交之前调用。

        同步、属数据层：只能经 db 做数据库读写，不得有其他 I/O。写入失败不得影响回合终态：实现自行隔离失败
        （内置实现用 SAVEPOINT 包住入队，失败只回滚 SAVEPOINT 并记日志），不向上抛出。返回的回执由调用方
        在提交之后交给 after_commit；返回 None 表示本轮没有写入。
        """

    @abstractmethod
    async def after_commit(self, ticket: MemoryWriteTicket) -> None:
        """调用方提交回合终态之后执行写入的后续动作（内置实现为就地运行提取任务）。

        不使用调用方的事务，需要数据库时自行开启；失败只记日志，除取消外不向上抛出。
        """
