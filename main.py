import asyncio
import sys
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware

from api.router import api_router
from core.error_handlers import (
    agent_error_handler,
    database_timeout_handler,
    unhandled_error_handler,
    validation_error_handler,
)
from core.errors import AgentException, DatabaseTimeoutError
from core.logging import request_context_middleware, setup_logging
from core.run_events import check_run_event_store, close_run_event_store
from dataset.actions import start_dataset_workers, stop_dataset_workers
from dataset.assets.actions import start_file_cleanup, stop_file_cleanup
from dataset.tasks.actions import run_executor, start_task_scheduler, stop_task_scheduler
from harness.bootstrap import (
    close_mcp_runtime,
    close_sandbox_driver,
    default_harness,
    platform_tool_set,
    run_scheduler,
    sandbox_config,
    sandbox_driver,
    sandbox_maintenance,
)
from hooks.builtin import register_builtin_hooks
from market.actions import sync_official_presets
from memory.jobs.actions import start_memory_worker, stop_memory_worker
from ontology_runtime.actions import start_ontology_workers, stop_ontology_workers
from runtime.execution import shutdown_executions, stop_accepting_executions
from tools.service import sync_builtin_tools


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 模型可由工作区设置维护；启动不依赖环境模型，聊天准入时校验实际配置。
    # 表结构只由 Alembic 迁移建立（uv run alembic upgrade head），启动不建表。
    # 启动阶段的两次同步各是一个写脚本，经不属于任何执行的网关提交；失败即回滚并中止启动。
    uow = default_harness().detached_uow()
    await uow.write(sync_builtin_tools, platform_tool_set())
    # 官方预置同步要校验 tool_key，必须排在工具目录同步之后。
    await sync_official_presets(uow)
    # run 事件流自检:Redis 缺配置或不可达时启动即失败,不静默降级到本地后端。
    await check_run_event_store()
    # 每个进程一个调度器:等唤醒提示或轮询,认领并启动 queued 与租约过期的回合、激活
    # (过期的按最后提交的阶段续跑,遗留的无租约回合与恢复中途失联的交互就地收尾)。
    scheduler = run_scheduler()
    scheduler.start(default_harness().team_runtime())
    # 每个进程各跑一个 Memory Worker:Job 靠 SKIP LOCKED 认领,保留清理靠 Redis 周期锁只跑一份;
    # 每段经不属于任何执行的网关提交,模型解析器由组装根给出。
    harness = default_harness()
    start_memory_worker(harness.detached_uow(), harness.model_resolver())
    # 本体的 CDC Worker 与扫描 Worker（docs/ontology-design.html D8）：outbox 靠 SKIP LOCKED 认领，多进程安全。
    start_ontology_workers(harness.detached_uow())
    # 数据集导入消费者（docs/data-integration-design.html）：配置了 NATS 才起，连不上时后台退避重连。
    start_dataset_workers(harness.detached_uow())
    # 流水线附件的过期清理（docs/data-integration-design.html N4）：每 5 分钟删一批过期文件。
    start_file_cleanup(harness.detached_uow())
    # 数据任务调度（docs/data-integration-design.html T2）：到点只发 NATS 消息，执行在独立进程；另挂对账。
    await start_task_scheduler(harness.detached_uow())
    # 会话沙箱的配置与驱动必填:缺配置或驱动取值不认识时启动即失败,不回落到本机执行。
    # 维护循环每进程一个:看护后台命令(SKIP LOCKED 认领)、执行销毁 outbox、孤儿对账。
    sandbox_config()
    sandbox_driver()
    maintenance = sandbox_maintenance()
    maintenance.start()
    try:
        yield
    finally:
        # 先停认领,再停止接收新执行,再取消本进程执行:没走到终态的 lead 回合与队友激活都只交还租约,
        # 其他进程的调度器 1 个轮询周期内接手(或重启后续跑),之后才关闭连接池。
        await scheduler.stop()
        await maintenance.stop()
        stop_accepting_executions()
        await shutdown_executions()
        # 回合已全部收尾,不会再唤醒 Worker;限时等在途 Job,未完成的交还队列。
        await stop_memory_worker()
        await stop_ontology_workers()
        stop_task_scheduler()
        await stop_dataset_workers()
        await stop_file_cleanup()
        # 执行已全部收尾、不会再借 MCP 连接;运行时没创建过就不创建。
        await close_mcp_runtime()
        await close_sandbox_driver()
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
    app.add_exception_handler(DatabaseTimeoutError, database_timeout_handler)
    app.add_exception_handler(RequestValidationError, validation_error_handler)
    app.add_exception_handler(Exception, unhandled_error_handler)
    app.include_router(api_router)
    return app


async def pipeline_executor() -> int:
    """数据任务执行进程（docs/data-integration-design.html T2）：只消费 NATS 执行消息，不起 HTTP 服务。"""
    setup_logging()
    try:
        return await run_executor(default_harness().detached_uow())
    finally:
        await close_sandbox_driver()


# 模块级 app 供 `uvicorn main:app` 和测试导入；直接运行本文件时用它启动开发服务，
# `python main.py pipeline-executor` 启动数据任务执行进程。
app = create_app()

if __name__ == "__main__":
    if sys.argv[1:2] == ["pipeline-executor"]:
        sys.exit(asyncio.run(pipeline_executor()))
    uvicorn.run(app, host="0.0.0.0", port=8000)
