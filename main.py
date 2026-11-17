import asyncio
import contextlib
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware

from api.router import api_router
from core.config import settings
from core.error_handlers import (
    agent_error_handler,
    unhandled_error_handler,
    validation_error_handler,
)
from core.errors import AgentException
from core.logging import request_context_middleware, setup_logging
from core.run_events import check_run_event_store, close_run_event_store
from database.base import Base
from database.engine import AsyncSessionLocal, engine
from harness.bootstrap import close_mcp_runtime, default_harness, platform_tool_set
from hooks.builtin import register_builtin_hooks
from market.actions import sync_official_presets
from memory.jobs.actions import start_memory_worker, stop_memory_worker
from runtime.execution import shutdown_executions, stop_accepting_executions
from runtime.recovery import reap_orphan_activations, reap_orphan_turns, run_reaper_loop
from runtime.team import wait_pending_wakes
from tools.service import ToolCatalogService


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 模型可由工作区设置维护；启动不依赖环境模型，聊天准入时校验实际配置。
    if settings.create_tables:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
    # 启动阶段不经过 get_db，内置工具目录同步自行提交；失败则回滚并中止启动。
    async with AsyncSessionLocal() as db:
        try:
            tool_set = platform_tool_set()
            await db.run_sync(lambda sync_db: ToolCatalogService(sync_db).sync_builtins(tool_set))
            await db.commit()
        except Exception:
            await db.rollback()
            raise
    # 官方预置同步要校验 tool_key，必须排在工具目录同步之后；同样自行提交，失败则回滚并中止启动。
    async with AsyncSessionLocal() as db:
        try:
            await sync_official_presets(db)
            await db.commit()
        except Exception:
            await db.rollback()
            raise
    # run 事件流自检:Redis 缺配置或不可达时启动即失败,不静默降级到本地后端。
    await check_run_event_store()
    # 启动时回收一次:含已过期租约,以及遗留的 running 且无租约的轮次与队友激活。
    await reap_orphan_turns(include_unleased_running=True)
    await reap_orphan_activations(include_unleased_running=True)
    # 周期回收之后执行团队兜底:重新认领被中断的队友,为有未读消息的空闲 lead 起自动回合。
    reaper = asyncio.create_task(run_reaper_loop(default_harness().team_runtime().sweep))
    # 每个进程各跑一个 Memory Worker:Job 靠 SKIP LOCKED 认领,保留清理靠 Redis 周期锁只跑一份。
    start_memory_worker()
    try:
        yield
    finally:
        reaper.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await reaper
        # 先停止接收新执行(收尾中的执行体可能还会唤醒队友或 lead),再取消本进程执行,
        # 让它们走取消路径收尾并清除租约,之后才关闭连接池。
        stop_accepting_executions()
        await shutdown_executions()
        # 团队工具留下的后台唤醒限时等完，超时取消；消息已在收件箱里，由其他进程或重启后的兜底补上。
        await wait_pending_wakes()
        # 回合已全部收尾,不会再唤醒 Worker;限时等在途 Job,未完成的交还队列。
        await stop_memory_worker()
        # 执行已全部收尾、不会再借 MCP 连接;运行时没创建过就不创建。
        await close_mcp_runtime()
        await close_run_event_store()


def create_app() -> FastAPI:
    setup_logging()
    register_builtin_hooks()
    app = FastAPI(title="AgentOS API", version="0.1.0", lifespan=lifespan)
    # 后注册的中间件在外层：请求先经 request_context_middleware 生成 request_id，再进入 CORS。
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.middleware("http")(request_context_middleware)
    app.add_exception_handler(AgentException, agent_error_handler)
    app.add_exception_handler(RequestValidationError, validation_error_handler)
    app.add_exception_handler(Exception, unhandled_error_handler)
    app.include_router(api_router)
    return app


# 模块级 app 供 `uvicorn main:app` 和测试导入；直接运行本文件时用它启动开发服务。
app = create_app()

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)
