"""Skill 工具层(PRD §14):三个工具经模型原生 tool-calling 暴露。

- SkillTool(Skill):加载指定 skill 的正文 + 附属文件清单。
- SkillResourceTool(SkillResource):读取单个资源文件(文本内联,二进制只给描述)。
- SkillRunTool(SkillRun):在会话沙箱里执行 scripts/ 下脚本,返回退出码 + 有界的 stdout/stderr。

均继承 harness.domain.tool.PydanticTool,run async 返回 str;读 Skill 直接拿执行器开的会话调
skill.service 的读取操作与 skill.actions 的解析辅助(正文要按 YAML 解析、MIME 要读系统文件推断,属动作层),
脚本经 ctx.sandbox 在会话沙箱里执行。领域错误在 run 内捕获转可读中文文本,不抛给框架。
禁用的 skill 由 SkillService 拒绝访问,与不存在报同一条错误。
"""

import posixpath
import shlex
from dataclasses import dataclass, replace
from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field

from core.config import settings
from core.errors import AgentException
from harness.adapters.tools.builtin.bash import reconcile_command, sandbox_error_text
from harness.domain.roles.subagent import require_verification_call
from harness.domain.sandbox import (
    CommandState,
    CommandView,
    SandboxError,
    render_backgrounded,
    render_status,
)
from harness.domain.tool import (
    ALL_PROFILES_AND_DELEGATE,
    CONTEXT_LEADS,
    PydanticTool,
    Reconcilable,
    Reconciliation,
    ReplayPolicy,
    ToolContext,
    ToolProfile,
    tool_policy,
)
from session.contexts import require_context_kind
from session.service import SessionService
from skill.actions import guess_mime, load_builtin_skills, parse_skill_md, prepare_script
from skill.service import SkillService

# Skill 工具由已绑定 Skill 自动注入；不允许普通 Agent 伪造基础工具绑定。
_SKILL_BINDABLE_PROFILES: frozenset[ToolProfile] = frozenset(
    {"lead", "orchestrator", "workflow_node", "subagent", "teammate"}
)


def _human_size(n: int) -> str:
    """字节数转人类可读(供资源清单展示,如 8.4KB)。"""
    if n < 1024:
        return f"{n}B"
    # 逐级除以 1024,直到不足 1024 或已到最大单位 GB。
    size = n / 1024
    for unit in ("KB", "MB"):
        if size < 1024:
            return f"{size:.1f}{unit}"
        size /= 1024
    return f"{size:.1f}GB"


def _can_access_skill(name: str, ctx: ToolContext) -> bool:
    # 直接调用工具时 profile=None 仅为兼容旧测试和内部目录操作；正式运行时
    # ToolExecutor 会注入 profile，所有非 lead 身份都必须使用显式白名单。
    if ctx.profile is None or ctx.profile == "lead":
        return True
    return ctx.allowed_skill_names is not None and name in ctx.allowed_skill_names


@dataclass(frozen=True)
class _SkillReadScope:
    """由服务端装配，普通工具只查工作区。验收授权只读本轮平台包。"""

    context_kind: str | None = None
    verification_turn_id: UUID | None = None

    async def reader(self, name: str, ctx: ToolContext) -> SkillService:
        db = ctx.require_db()
        if self.context_kind is None:
            return SkillService(db)
        names = require_context_kind(self.context_kind).builtin_skills
        if self.verification_turn_id is None:
            permitted = ctx.is_context_lead
        else:
            require_verification_call(ctx, self.verification_turn_id)
            permitted = name in names
        if not permitted or ctx.turn_id is None or ctx.user_id is None or ctx.workspace_id is None:
            raise AgentException.message("当前身份无权使用本轮技能工具", status_code=403)
        if name not in names:
            return SkillService(db)
        await SessionService(db).require_turn_context(
            ctx.session_id, ctx.turn_id, ctx.user_id, ctx.workspace_id, self.context_kind, lock=False
        )
        return SkillService(db, builtin_skills=load_builtin_skills(names))


# ---------------------------------------------------------------------------
# SkillTool:加载正文
# ---------------------------------------------------------------------------
class SkillInput(BaseModel):
    name: str = Field(description="要加载的 skill 名称(取自系统提示中的可用 skill 清单)")


class SkillTool(PydanticTool[SkillInput]):
    name = "Skill"
    description = (
        "加载指定 skill 的完整说明并注入上下文。"
        "当任务匹配某个可用 skill 时,先调用它取回正文再执行。"
    )
    input_model = SkillInput
    policy = tool_policy(
        "Skill",
        "leaf",
        bindable_profiles=_SKILL_BINDABLE_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
        requires_bound_skill=True,
        replay=ReplayPolicy.SAFE,
    )

    def __init__(self, scope: _SkillReadScope = _SkillReadScope()) -> None:
        self.scope = scope

    async def run(self, args: SkillInput, ctx: ToolContext) -> str:
        if ctx.workspace_id is None or not _can_access_skill(args.name, ctx):
            return f"错误:skill '{args.name}' 不存在或已禁用。"
        reader = await self.scope.reader(args.name, ctx)
        try:
            content, resources = await reader.read_instructions(ctx.workspace_id, args.name)
            body = parse_skill_md(content).body
        except AgentException as exc:
            # skill 不存在、已禁用等领域错误统一转可读文本(不抛)。
            return f"错误:{exc.message}"

        entry = f'<skill name="{args.name}">\n{body}\n</skill>'
        visible = ctx.allowed_tool_names
        if ctx.round_tool_names is not None:
            visible = ctx.round_tool_names if visible is None else visible & ctx.round_tool_names
        can_read = visible is None or "SkillResource" in visible
        can_run = args.name not in reader.builtin_skills and (
            visible is None or "SkillRun" in visible
        )
        if not can_read and not can_run:
            return entry
        lines = [
            f"- {r.relative_path} ({guess_mime(r.relative_path)}, {_human_size(r.size)})"
            for r in resources
        ]
        resource_block = "\n".join(lines) if lines else "(无附属资源)"
        resource_hint = "以下资源可用 SkillResource 工具按 relative_path 读取:\n" if can_read else "\n"
        script_hint = ""
        if can_run:
            script_hint = (
                "如需运行 scripts/ 下的脚本，使用 SkillRun 工具"
                "(在会话沙箱里执行,受执行期限与输出上限约束)。\n"
            )
        return (
            f"{entry}\n"
            f'<skill_resources base="{args.name}">\n'
            f"此 skill 的相对路径以 {args.name}/ 为基准。"
            f"{resource_hint}"
            f"{resource_block}\n"
            f"{script_hint}"
            f"</skill_resources>"
        )


# ---------------------------------------------------------------------------
# SkillResourceTool:读资源
# ---------------------------------------------------------------------------
class SkillResourceInput(BaseModel):
    skill_name: str = Field(description="skill 名称")
    relative_path: str = Field(description="资源相对路径,如 references/cli.md")


class SkillResourceTool(PydanticTool[SkillResourceInput]):
    name = "SkillResource"
    description = "按 Skill 返回的资源清单和相对路径读取单个文件。"
    input_model = SkillResourceInput
    policy = tool_policy(
        "SkillResource",
        "leaf",
        bindable_profiles=_SKILL_BINDABLE_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
        requires_bound_skill=True,
        replay=ReplayPolicy.SAFE,
    )

    def __init__(self, scope: _SkillReadScope = _SkillReadScope()) -> None:
        self.scope = scope

    async def run(self, args: SkillResourceInput, ctx: ToolContext) -> str:
        if ctx.workspace_id is None or not _can_access_skill(args.skill_name, ctx):
            return f"错误:skill '{args.skill_name}' 不存在或已禁用。"
        reader = await self.scope.reader(args.skill_name, ctx)
        try:
            resource = await reader.read_resource(
                ctx.workspace_id, args.skill_name, args.relative_path
            )
        except AgentException as exc:
            return f"错误:{exc.message}"
        if resource.text is not None:
            return resource.text
        # 二进制类不内联,只返回描述(不塞 base64 进上下文)。
        return (
            f"[二进制资源 {resource.relative_path},{guess_mime(resource.relative_path)},"
            f"{resource.size} 字节,暂不支持内联展示]"
        )


def context_skill_tools(
    context_kind: str, *, verification_turn_id: UUID | None = None,
) -> tuple[SkillTool, SkillResourceTool]:
    """将同一可信范围同时用于技能正文和附属资源。"""
    scope = _SkillReadScope(context_kind, verification_turn_id)
    readers = SkillTool(scope), SkillResourceTool(scope)
    profiles: frozenset[ToolProfile] = (
        CONTEXT_LEADS if verification_turn_id is None else frozenset({"subagent"})
    )
    for tool in readers:
        tool.policy = replace(tool.policy, bindable_profiles=frozenset(), callable_profiles=profiles)
    return readers


# ---------------------------------------------------------------------------
# SkillRunTool:执行脚本
# ---------------------------------------------------------------------------
class SkillRunInput(BaseModel):
    skill_name: str = Field(description="skill 名称")
    relative_path: str = Field(description="脚本相对路径,须在 scripts/ 下")
    args: list[str] | None = Field(default=None, description="传给脚本的命令行参数")
    stdin: str | None = Field(default=None, description="写入脚本标准输入的文本")


class SkillRunTool(PydanticTool[SkillRunInput], Reconcilable):
    name = "SkillRun"
    description = (
        "在会话沙箱里执行指定 skill 的脚本(scripts/ 下),返回退出码与 stdout/stderr。"
        "工作目录是会话工作区,技能目录只读,受执行期限与输出上限约束。"
    )
    input_model = SkillRunInput
    policy = tool_policy(
        "SkillRun",
        "mutation",
        # 运行时会在用户 Agent 绑定 Skill 后自动补齐 SkillRun；直接
        # 把 SkillRun 填进 tool_ids 则拒绝，避免绕过 Skill 资产边界。
        bindable_profiles=_SKILL_BINDABLE_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
        requires_approval=True,
        requires_bound_skill=True,
        # 命令 ID 由账本键推导，与 Bash 一样按 ID 查沙箱对账。
        replay=ReplayPolicy.RECONCILE,
    )

    def __init__(self, *, readonly_skills: tuple[str, ...] = ()) -> None:
        self.readonly_skills = readonly_skills

    def _require_runnable(self, name: str) -> None:
        if name in self.readonly_skills:
            raise AgentException.message("平台内置技能只读，不能运行同名工作区脚本", status_code=403)

    def normalize_arguments(self, arguments: dict[str, Any]) -> dict[str, Any]:
        normalized = super().normalize_arguments(arguments)
        self._require_runnable(normalized["skill_name"])
        return normalized

    async def run(self, args: SkillRunInput, ctx: ToolContext) -> str:
        # 恢复调用和 Hook 改写后，也要按最终名称核对脚本来源。
        self._require_runnable(args.skill_name)
        if ctx.workspace_id is None or not _can_access_skill(args.skill_name, ctx):
            return f"错误:skill '{args.skill_name}' 不存在或已禁用。"
        try:
            script = await prepare_script(
                ctx.require_db(), ctx.workspace_id, args.skill_name, args.relative_path
            )
        except AgentException as exc:
            return f"错误:{exc.message}"
        sandbox = ctx.require_sandbox()
        try:
            root = await sandbox.ensure_skill(script.name, script.files)
            entry = posixpath.join(root, script.relative_path)
            command = shlex.join([*script.interpreter, entry, *(args.args or [])])
            view = await sandbox.run_command(
                command,
                cwd=None,
                timeout_seconds=settings.skill_exec_timeout,
                background=False,
                stdin=None if args.stdin is None else args.stdin.encode("utf-8"),
                env={"SKILL_DIR": root},
            )
        except SandboxError as exc:
            return sandbox_error_text(exc)
        return render_skill_result(view, ctx)

    async def reconcile(self, arguments: dict[str, Any], ctx: ToolContext) -> Reconciliation:
        return await reconcile_command(ctx)


def render_skill_result(view: CommandView, ctx: ToolContext | None = None) -> str:
    """脚本结果：执行状态、省略说明与两个流；超窗转后台时给后台说明。"""
    if not view.state.terminal:
        return render_backgrounded(view, ctx)
    if view.state is CommandState.TIMED_OUT:
        status = "超时被终止"
    elif view.state is CommandState.EXITED:
        status = f"退出码 {view.exit_code}"
    else:
        status = render_status(view)
    parts = [f"执行结果:{status}"]
    if view.omitted_bytes > 0:
        parts.append(f"(已省略较早的输出 {view.omitted_bytes} 字节)")
    parts.append(f"--- stdout ---\n{view.stdout}")
    parts.append(f"--- stderr ---\n{view.stderr}")
    return "\n".join(parts)
