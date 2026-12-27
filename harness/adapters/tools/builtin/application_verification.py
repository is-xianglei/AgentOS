"""仅向本轮的内置验收子代理授予已保存草稿副本和应用开发规范的读取权限。"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from typing import Any
from uuid import UUID

from pydantic import BaseModel

from application.context import APPLICATION_DEVELOPMENT_CONTEXT_KIND, APPLICATION_DEVELOPMENT_KIND
from application.development import DevelopmentError
from application.service import ApplicationDevelopmentContext, ApplicationService
from application.verification import VerificationSandbox, verification_sandbox
from core.errors import AgentException
from database.engine import AsyncSessionLocal
from harness.adapters.tools.builtin.application_development import (
    ApplicationDiskTool,
    _development_target,
)
from harness.adapters.tools.builtin.bash import BashTool
from harness.adapters.tools.builtin.glob import GlobTool
from harness.adapters.tools.builtin.grep import GrepTool
from harness.adapters.tools.builtin.read import ReadTool
from harness.adapters.tools.builtin.skill import context_skill_tools
from harness.domain.prompts.subagents import (
    APPLICATION_VERIFICATION_HINT,
    APPLICATION_VERIFICATION_RESOURCE_HINT,
    APPLICATION_VERIFICATION_SKILL_HINT,
)
from harness.domain.roles.subagent import AgentType, SubAgentSpec
from harness.domain.sandbox import SandboxError
from harness.domain.tool import PydanticTool, ScopedGrant, ToolContext, require_verification_call
from sandbox.service import SandboxService


class ApplicationVerificationTool(ApplicationDiskTool):
    """沿用开发工具参数和前台约束，但不能打开开发卷或会话沙箱。"""

    def __init__(
        self, tool: PydanticTool[Any], sandbox: VerificationSandbox, turn_id: UUID,
    ) -> None:
        super().__init__(tool, write=isinstance(tool, BashTool))
        self.sandbox = sandbox
        self.turn_id = turn_id
        self.policy = replace(
            self.policy, bindable_profiles=frozenset(), callable_profiles=frozenset({"subagent"})
        )

    async def run(self, args: BaseModel, ctx: ToolContext) -> str:
        call = require_verification_call(ctx, self.turn_id)
        disk = self.sandbox.disk(call)
        try:
            # 结束命令时会清理同一身份的子进程，搜索程序也不能与命令清场并发。
            async with self.sandbox.lock:
                if self.sandbox.interrupted:
                    raise AgentException.message("验收命令已中断，请结束本次验收")
                return await self.tool.run(args, replace(ctx, disk=disk, sandbox=None))
        except SandboxError as exc:
            raise AgentException.message("验收副本操作失败，请检查文件路径或沙箱状态") from exc


async def _clean_target(ctx: ToolContext) -> ApplicationDevelopmentContext:
    _, target = await _development_target(ctx, write=False)
    if await ApplicationService(ctx.require_db()).workspace_dirty(target.application_version_id):
        raise AgentException.message(
            "应用工程有未保存的改动，请先保存草稿再派发验收",
            status_code=409,
            error_code="application_workspace_dirty",
        )
    return target


@asynccontextmanager
async def verification_scope(
    ctx: ToolContext, spec: SubAgentSpec,
) -> AsyncIterator[tuple[SubAgentSpec, ScopedGrant, frozenset[str]]]:
    if (
        not ctx.is_context_lead
        or ctx.turn_id is None
        or ctx.user_id is None
        or ctx.workspace_id is None
        or ctx.plan_mode
        or spec.agent_type is not AgentType.VERIFICATION
        or spec.agent_id is not None
    ):
        raise AgentException.message("仅应用开发主线可派发独立验收", status_code=403)
    visible = ctx.allowed_tool_names or frozenset()
    if ctx.round_tool_names is not None:
        visible = visible & ctx.round_tool_names
    visible = visible.difference(spec.effective_denied_tools())
    allowed = visible.intersection(spec.allowed_tools or ())
    if "application_describe_draft" not in visible or "Bash" not in allowed:
        raise AgentException.message("本轮工具权限不允许执行应用验收", status_code=403)

    # 只授予本轮上下文的只读实例，不能把同名平台工具加入验收规格或继承工作区技能。
    skill_names = frozenset({"application-development"}).intersection(
        APPLICATION_DEVELOPMENT_CONTEXT_KIND.builtin_skills
    )
    if ctx.allowed_skill_names is not None or ctx.profile != "lead":
        skill_names = skill_names.intersection(ctx.allowed_skill_names or ())
    readers = context_skill_tools(APPLICATION_DEVELOPMENT_KIND, verification_turn_id=ctx.turn_id)
    skill_tools = tuple(tool for tool in readers if skill_names and tool.name in visible)
    if not skill_tools:
        skill_names = frozenset()

    target = await _clean_target(ctx)
    snapshot = await ApplicationService(ctx.require_db()).verification_snapshot(
        ctx.workspace_id, ctx.user_id, target
    )
    try:
        driver, config = await ctx.require_sandbox().development_resources()
        async with verification_sandbox(
            driver, config, snapshot, workspace_id=ctx.workspace_id, turn_id=ctx.turn_id
        ) as sandbox:
            disk_tools = tuple(
                ApplicationVerificationTool(tool, sandbox, ctx.turn_id)
                for tool in (ReadTool(), GlobTool(), GrepTool(), BashTool())
                if tool.name in allowed
            )
            tools = (*disk_tools, *skill_tools)
            grant = ScopedGrant(tools, frozenset(tool.name for tool in tools))
            reminder = f"{spec.critical_reminder}\n{APPLICATION_VERIFICATION_HINT}"
            if "Skill" in grant.visible:
                reminder += f"\n{APPLICATION_VERIFICATION_SKILL_HINT}"
            if "SkillResource" in grant.visible:
                reminder += f"\n{APPLICATION_VERIFICATION_RESOURCE_HINT}"
            yield replace(spec, critical_reminder=reminder), grant, skill_names
    except DevelopmentError as exc:
        raise AgentException.message(exc.message, status_code=503) from exc
    except SandboxError as exc:
        raise AgentException.message("无法准备应用验收沙箱，请检查配置或状态", status_code=503) from exc

    # 独立事务重读，防止同一会话的 ORM 身份映射把验收期间的并发保存隐藏起来。
    async with AsyncSessionLocal() as db:
        current = await _clean_target(replace(ctx, db=db))
    if (
        current.application_version_id != target.application_version_id
        or current.edit_sequence != target.edit_sequence
    ):
        raise AgentException.message("验收期间草稿已变化，请核对后重新验收", status_code=409)
    await SandboxService(ctx.require_db()).record_verification(
        ctx.session_id, ctx.workspace_id, ctx.user_id, sandbox.ref, config.spec, sandbox.commands
    )
