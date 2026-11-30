"""Skill 工具层(PRD §14):三个工具经模型原生 tool-calling 暴露。

- SkillTool(Skill):加载指定 skill 的正文 + 附属文件清单。
- SkillResourceTool(SkillResource):读取单个资源文件(文本内联,二进制只给描述)。
- SkillRunTool(SkillRun):在会话沙箱里执行 scripts/ 下脚本,返回退出码 + 有界的 stdout/stderr。

均继承 harness.domain.tool.PydanticTool,run async 返回 str;读 Skill 经 ctx.read 执行 skill.service 的
读脚本(只读短事务,不持有调用方的会话),正文解析、MIME 推断与脚本准备经动作层
skill.actions(load_body、guess_mime、prepare_script),脚本经 ctx.sandbox 在会话沙箱里执行。正文要按 YAML 解析、MIME 要读系统文件推断,都属动作层,
所以三个工具都是 I/O 型而不是事务型(docs/short-transaction-design.md §7.2);
领域错误在 run 内捕获转可读中文文本,不抛给框架。
禁用的 skill 由 SkillService 拒绝访问,与不存在报同一条错误。
"""

import posixpath
import shlex
from typing import Any

from pydantic import BaseModel, Field

from core.config import settings
from core.errors import AgentException
from harness.adapters.tools.builtin.bash import reconcile_command, sandbox_error_text
from harness.domain.sandbox import (
    CommandState,
    CommandView,
    SandboxError,
    render_backgrounded,
    render_status,
)
from harness.domain.tool import (
    ALL_PROFILES_AND_DELEGATE,
    PydanticTool,
    Reconcilable,
    Reconciliation,
    ReplayPolicy,
    ToolContext,
    ToolProfile,
    tool_policy,
)
from skill.actions import guess_mime, load_body, prepare_script
from skill.service import read_skill_resource, read_skill_resources

# Skill 工具由已绑定 Skill 自动注入；不允许普通 Agent 伪造基础工具绑定。
_SKILL_BINDABLE_PROFILES: frozenset[ToolProfile] = frozenset(
    {"lead", "orchestrator", "workflow_node", "subagent", "teammate"}
)


def _unknown_skill(name: str) -> str:
    return f"错误:skill '{name}' 不存在或已禁用。"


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


# ---------------------------------------------------------------------------
# SkillTool:加载正文
# ---------------------------------------------------------------------------
class SkillInput(BaseModel):
    name: str = Field(description="要加载的 skill 名称(取自系统提示中的可用 skill 清单)")


class SkillTool(PydanticTool):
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

    async def run(self, args: SkillInput, ctx: ToolContext) -> str:
        if ctx.workspace_id is None or not _can_access_skill(args.name, ctx):
            return _unknown_skill(args.name)
        try:
            read = ctx.require_read()
            body = await load_body(read, ctx.workspace_id, args.name)
            resources = await read(read_skill_resources, ctx.workspace_id, args.name)
        except AgentException as exc:
            # skill 不存在、已禁用等领域错误统一转可读文本(不抛)。
            return f"错误:{exc.message}"

        lines = [
            f"- {r.relative_path} ({guess_mime(r.relative_path)}, {_human_size(r.size)})"
            for r in resources
        ]
        resource_block = "\n".join(lines) if lines else "(无附属资源)"
        return (
            f'<skill name="{args.name}">\n'
            f"{body}\n"
            f"</skill>\n"
            f'<skill_resources base="{args.name}">\n'
            f"此 skill 的相对路径以 {args.name}/ 为基准。"
            f"以下资源可用 SkillResource 工具按 relative_path 读取:\n"
            f"{resource_block}\n"
            f"脚本(scripts/)可读取查看;如需运行,使用 SkillRun 工具"
            f"(在会话沙箱里执行,受执行期限与输出上限约束)。\n"
            f"</skill_resources>"
        )


# ---------------------------------------------------------------------------
# SkillResourceTool:读资源
# ---------------------------------------------------------------------------
class SkillResourceInput(BaseModel):
    skill_name: str = Field(description="skill 名称")
    relative_path: str = Field(description="资源相对路径,如 references/cli.md")


class SkillResourceTool(PydanticTool):
    name = "SkillResource"
    description = "读取指定 skill 的某个资源文件(references/scripts/assets),返回其内容。"
    input_model = SkillResourceInput
    policy = tool_policy(
        "SkillResource",
        "leaf",
        bindable_profiles=_SKILL_BINDABLE_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
        requires_bound_skill=True,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: SkillResourceInput, ctx: ToolContext) -> str:
        if ctx.workspace_id is None or not _can_access_skill(args.skill_name, ctx):
            return _unknown_skill(args.skill_name)
        try:
            resource = await ctx.require_read()(
                read_skill_resource,
                ctx.workspace_id,
                args.skill_name,
                args.relative_path,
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


# ---------------------------------------------------------------------------
# SkillRunTool:执行脚本
# ---------------------------------------------------------------------------
class SkillRunInput(BaseModel):
    skill_name: str = Field(description="skill 名称")
    relative_path: str = Field(description="脚本相对路径,须在 scripts/ 下")
    args: list[str] | None = Field(default=None, description="传给脚本的命令行参数")
    stdin: str | None = Field(default=None, description="写入脚本标准输入的文本")


class SkillRunTool(PydanticTool, Reconcilable):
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

    async def run(self, args: SkillRunInput, ctx: ToolContext) -> str:
        if ctx.workspace_id is None or not _can_access_skill(args.skill_name, ctx):
            return _unknown_skill(args.skill_name)
        try:
            script = await prepare_script(
                ctx.require_read(), ctx.workspace_id, args.skill_name, args.relative_path
            )
        except AgentException as exc:
            return f"错误:{exc.message}"
        sandbox = ctx.require_sandbox()
        try:
            root = await sandbox.ensure_skill(script.name, script.files)
            command = shlex.join(
                [*script.interpreter, posixpath.join(root, script.relative_path), *(args.args or [])]
            )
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
        return render_skill_result(view)

    async def reconcile(self, arguments: dict[str, Any], ctx: ToolContext) -> Reconciliation:
        return await reconcile_command(ctx)


def render_skill_result(view: CommandView) -> str:
    """脚本结果：执行状态、省略说明与两个流；超窗转后台时给后台说明。"""
    if not view.state.terminal:
        return render_backgrounded(view)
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
