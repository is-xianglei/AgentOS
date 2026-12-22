import asyncio
import logging
import sys
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware

from api.router import api_router
from application.build_logs import (
    check_application_build_log_store,
    close_application_build_log_store,
)
from application.commands import close_application_commands
from application.service import ApplicationService
from application.worker import application_build_worker
from core import task_queue
from core.error_handlers import (
    agent_error_handler,
    database_timeout_handler,
    unhandled_error_handler,
    validation_error_handler,
)
from core.errors import AgentException, DatabaseTimeoutError
from core.logging import request_context_middleware, setup_logging
from core.run_events import check_run_event_store, close_run_event_store
from database.bootstrap import initialize_database
from database.engine import AsyncSessionLocal, engine
from dataset.actions import dataset_consumers
from dataset.assets.actions import start_file_cleanup, stop_file_cleanup
from dataset.tasks.actions import run_executor, start_task_scheduler, stop_task_scheduler
from dataset.version_consumer import version_consumers
from harness.bootstrap import (
    close_mcp_runtime,
    close_sandbox_driver,
    default_harness,
    platform_tool_set,
    sandbox_config,
    sandbox_driver,
    sandbox_maintenance,
)
from hooks.builtin import register_builtin_hooks
from installation.service import InstallationService
from market.actions import sync_official_presets
from memory.jobs.actions import memory_consumers, start_memory_worker, stop_memory_worker
from ontology_runtime.actions import (
    ontology_consumers,
    start_ontology_workers,
    stop_ontology_workers,
)
from runtime.execution import shutdown_executions, stop_accepting_executions
from tools.service import sync_builtin_tools

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await initialize_database(engine)
    # 模型可由工作区设置维护；启动不依赖环境模型，聊天准入时校验实际配置。
    # 工具目录先提交，官方预置再读取已提交的工具键并单独提交。
    async with AsyncSessionLocal() as db:
        await sync_builtin_tools(db, platform_tool_set())
        await db.commit()
    # 官方预置同步要校验 tool_key，必须排在工具目录同步之后。
    async with AsyncSessionLocal() as db:
        await sync_official_presets(db)
        await db.commit()
    # 首次安装只创建管理员与示例工作区；后续资源由示例内容包功能补充。
    async with AsyncSessionLocal() as db:
        installation = await InstallationService(db).ensure_initial_installation()
        await db.commit()
    if installation.created:
        logger.warning(
            "首次安装已创建管理员与示例工作区，初始密码=%s，请登录后立即修改",
            installation.initial_password,
            extra={
                "admin_email": installation.admin_email,
                "admin_username": installation.admin_username,
                "workspace_name": "示例工作区",
            },
        )
    # run 事件流自检:Redis 缺配置或不可达时启动即失败,不静默降级到本地后端。
    await check_run_event_store()
    # 应用构建 Console 使用独立 Redis Stream，即使 run 事件配置为单进程模式也必须检查。
    await check_application_build_log_store()
    sandbox_config()
    sandbox_driver()
    application_worker = application_build_worker()
    maintenance = sandbox_maintenance()
    start_memory_worker(default_harness().model_resolver())
    try:
        # 同一连接上一次性注册全部持久消费者，独立的流水线执行进程只注册自己的主题。
        consumers = [
            *dataset_consumers(),
            *version_consumers(),
            *memory_consumers(),
            *ontology_consumers(),
            *application_worker.consumers(),
            *maintenance.consumers(),
        ]
        task_queue.start_consumers(consumers)
        start_ontology_workers()
        start_file_cleanup()
        await start_task_scheduler()
        maintenance.start()
        application_worker.start()
        yield
    finally:
        stop_accepting_executions()
        stop_task_scheduler()
        await shutdown_executions()
        # 先停止拉取并等在途消息结束，再交还租约和关闭外部资源。
        try:
            await task_queue.stop_consumers()
            await application_worker.stop()
            await maintenance.stop()
            await stop_memory_worker()
            await stop_ontology_workers()
            await stop_file_cleanup()
        finally:
            await task_queue.close_connection()
        # 执行已全部收尾、不会再借 MCP 连接;运行时没创建过就不创建。
        await close_mcp_runtime()
        await close_sandbox_driver()
        await close_application_commands()
        await close_application_build_log_store()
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
        allow_credentials=True,
    )
    app.middleware("http")(request_context_middleware)
    app.add_exception_handler(AgentException, agent_error_handler)
    app.add_exception_handler(DatabaseTimeoutError, database_timeout_handler)
    app.add_exception_handler(RequestValidationError, validation_error_handler)
    app.add_exception_handler(Exception, unhandled_error_handler)
    app.include_router(api_router)
    return app


async def pipeline_executor() -> int:
    """数据任务执行进程：只消费 NATS 执行消息，不起 HTTP 服务。"""
    setup_logging()
    try:
        await initialize_database(engine)
        return await run_executor()
    finally:
        await close_sandbox_driver()


async def register_application_template() -> None:
    """在部署时把模板源码归档、校验同版本清单并登记发布版。"""
    async with AsyncSessionLocal() as db:
        template_id, source_id = await ApplicationService(db).register_deployment_template()
        await db.commit()
    logger.info(
        "应用模板已登记",
        extra={"template_release_id": template_id, "source_artifact_id": source_id},
    )


# 模块级 app 供 `uvicorn main:app` 和测试导入；直接运行本文件时用它启动开发服务，
# `python main.py pipeline-executor` 启动数据任务执行进程。
app = create_app()

if __name__ == "__main__":
    if sys.argv[1:2] == ["pipeline-executor"]:
        sys.exit(asyncio.run(pipeline_executor()))
    if sys.argv[1:2] == ["register-application-template"]:
        sys.exit(asyncio.run(register_application_template()))
    uvicorn.run(app, host="0.0.0.0", port=8000, access_log=False)
