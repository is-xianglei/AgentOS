"""memory 域的动作层（docs/short-transaction-design.md §3.1）：自管会话与事务边界的导出。

数据部分（成员校验、导出读取与版本复核）在 MemoryService / WorkspaceService，同步执行；这里打开独立会话、
设定 REPEATABLE READ 快照并负责结束事务。第 2 步经 run_sync 调用数据层，第 10 步改走网关的读脚本（§18）。
"""

from database.engine import AsyncSessionLocal
from memory.service import MemoryExportResult, MemoryService
from workspace.service import WorkspaceService


class MemoryExportRunner:
    """在独立 REPEATABLE READ 快照中生成用户可见导出。"""

    def __init__(self, *, session_factory=AsyncSessionLocal) -> None:
        self.session_factory = session_factory

    async def export(self, workspace_id: int, user_id: int) -> MemoryExportResult:
        async with self.session_factory() as db:
            try:
                connection = await db.connection(
                    execution_options={"isolation_level": "REPEATABLE READ"}
                )
                isolation_level = (await connection.get_isolation_level()).upper()
                if isolation_level != "REPEATABLE READ":
                    raise RuntimeError("Memory导出必须运行在REPEATABLE READ事务")
                await db.run_sync(
                    lambda sync_db: WorkspaceService(sync_db).require_active_member(
                        workspace_id,
                        user_id,
                    )
                )
                result = await db.run_sync(
                    lambda sync_db: MemoryService(sync_db).export_memories(workspace_id, user_id)
                )
                # rollback 会过期 Session 内的 ORM 状态，先分离已加载的导出投影，
                # 使请求层在快照事务释放后仍可安全完成 Schema 转换。
                db.expunge_all()
                await db.rollback()
                return result
            except Exception:
                await db.rollback()
                raise
