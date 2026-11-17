"""事务脚本静态规则 R1～R8 的现状白名单与第 2 步过渡写法的登记（docs/short-transaction-design.md §3.2、§18）。

TRANSACTION_RULE_ALLOWLIST：键是规则编号，值是「模块 → 违规计数」，由 tests/test_import_isolation.py 的
同名检查器统计。计数只许减少：实际计数小于白名单时测试要求同步下调，防止回涨；§18 第 10 步清零。

RUN_SYNC_TRANSITION_CALLS：网关（database/uow.py）以外 ``.run_sync(`` 调用点的「模块 → 个数」。
第 2 步数据层改同步后，async 调用方在原事务里 ``await db.run_sync(...)`` 过渡调用同步代码；
登记数必须与实际相等，增减都要同步修改，§18 第 10 步清零。
"""

TRANSACTION_RULE_ALLOWLIST: dict[str, dict[str, int]] = {
    # 第三方只许 sqlalchemy（不含 ext.asyncio、util）与 pydantic
    "R1": {
        "skill.parser": 1,
        "team.repository": 1,
        "team.service": 1,
        "team.subagent_run_repository": 1,
    },
    # 不得导入事件循环、线程、进程、网络、文件与动态导入的标准库
    "R2": {},
    # 不得导入引擎、网关、运行时、适配层、Hook、事件总线与动作层
    "R3": {
        "team.service": 1,
    },
    # 不得做文件 I/O、阻塞等待、另开会话、取连接或自行提交
    "R4": {},
    # 不得捕获 BaseException、CancelledError、GeneratorExit 或裸 except
    "R5": {},
    # 只有网关可以导入 sqlalchemy.ext.asyncio 与 database.engine
    "R6": {
        "agent.api": 1,
        "api.deps": 2,
        "auth.api": 1,
        "department.api": 1,
        "group.api": 1,
        "harness.adapters.memory.builtin_provider": 1,
        "harness.adapters.models.resolver": 1,
        "harness.bootstrap": 1,
        "harness.domain.tool": 1,
        "interaction.actions": 1,
        "interaction.api": 1,
        "main": 1,
        "market.actions": 1,
        "market.api": 1,
        "mcp_server.actions": 1,
        "memory.actions": 1,
        "memory.jobs.actions": 2,
        "memory.recall.actions": 1,
        "model_service.actions": 1,
        "model_service.api": 1,
        "permission.actions": 1,
        "permission.api": 1,
        "plan.actions": 1,
        "plan.api": 1,
        "runtime.agent": 1,
        "runtime.execution": 2,
        "runtime.interaction_flow": 1,
        "runtime.lead_loop": 1,
        "runtime.recovery": 1,
        "runtime.subagent": 1,
        "runtime.team": 1,
        "runtime.turn_config": 1,
        "runtime.turn_follow": 1,
        "runtime.workflow": 1,
        "session.actions": 1,
        "session.api": 1,
        "skill.actions": 1,
        "skill.api": 1,
        "task.actions": 1,
        "task.api": 1,
        "team.api": 1,
        "team.repository": 1,
        "team.service": 1,
        "team.subagent_run_repository": 1,
        "team_definition.api": 1,
        "tools.actions": 1,
        "tools.api": 1,
        "user.api": 1,
        "workflow.api": 1,
        "workspace.api": 1,
    },
    # 数据层没有 async def、await、async for、async with
    "R7": {
        "team.repository": 59,
        "team.service": 134,
        "team.subagent_run_repository": 11,
    },
    # 交给网关的脚本返回注解不含 ORM 实体，写脚本返回 Outcome
    "R8": {},
}

RUN_SYNC_TRANSITION_CALLS: dict[str, int] = {
    "agent.api": 8,
    "api.deps": 3,
    "auth.api": 4,
    "department.api": 10,
    "group.api": 15,
    "harness.adapters.memory.builtin_provider": 1,
    "harness.adapters.models.resolver": 1,
    "harness.adapters.tools.builtin.agent": 1,
    "harness.adapters.tools.builtin.plan_mode": 1,
    "harness.adapters.tools.builtin.skill": 3,
    "harness.adapters.tools.builtin.task": 4,
    "interaction.actions": 9,
    "interaction.api": 4,
    # 1 处是建表开关的 create_all（第 2 步之前就有），其余是批次 A 的过渡写法。
    "main": 2,
    "market.actions": 1,
    "market.api": 15,
    "mcp_server.actions": 19,
    "memory.actions": 2,
    "memory.api": 9,
    "memory.jobs.actions": 9,
    "memory.recall.actions": 5,
    "model_service.actions": 6,
    "model_service.api": 8,
    "permission.actions": 2,
    "permission.api": 7,
    "plan.actions": 5,
    "plan.api": 3,
    "runtime.agent": 2,
    "runtime.interaction_flow": 1,
    "runtime.lead_loop": 1,
    "runtime.turn_config": 2,
    "runtime.workflow": 3,
    "session.actions": 32,
    "session.api": 15,
    "skill.actions": 1,
    "skill.api": 10,
    "task.actions": 1,
    "task.api": 1,
    "team.service": 15,
    "team_definition.api": 5,
    "tools.actions": 9,
    "tools.api": 2,
    "user.api": 10,
    "workflow.api": 5,
    "workspace.api": 11,
}
