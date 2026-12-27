"""Bash 与后台命令工具：命令在会话沙箱里执行（docs/sandbox-design.md 8.1、8.2 节）。

- Bash：先做 shell_policy 静态校验，再经 ctx.sandbox 启动；等待窗口内结束给输出，超窗转后台，完成后通知。
  命令 ID 由账本键推导，所以重放策略是 reconcile：按 ID 查一次沙箱就能判断这次调用是否已经执行。
- BashOutput、BashStop、BashList：查看、停止、列出本会话的命令；都只碰本会话的命令，重放没有副作用。

沙箱暂时不可用、容量已满这类基础设施错误以错误文本返回，回合继续；不回落到本机执行。
"""

import logging
from dataclasses import replace
from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field

from harness.adapters.tools.builtin.shell_policy import check_shell_command
from harness.domain.prompts.sandbox import (
    BACKGROUND_COMMAND_HEADER,
    BASH_BACKGROUND_OPTION,
    BASH_DESCRIPTION,
    background_guidance,
)
from harness.domain.sandbox import (
    CommandNotFound,
    CommandState,
    CommandView,
    OutputCursor,
    SandboxError,
    notice_recipient,
    render_output,
)
from harness.domain.tool import (
    PydanticTool,
    Reconcilable,
    Reconciliation,
    ReplayPolicy,
    ToolContext,
    ToolOutput,
    ToolProfile,
    tool_policy,
)

logger = logging.getLogger(__name__)

# Shell 是高风险能力，普通用户 Agent 必须由更高层 profile 显式授予；旧绑定在运行时也会再次被拒绝。
SHELL_BINDABLE_PROFILES: frozenset[ToolProfile] = frozenset(
    {"lead", "orchestrator", "workflow_node", "subagent", "teammate"}
)
SHELL_CALLABLE_PROFILES: frozenset[ToolProfile] = frozenset({*SHELL_BINDABLE_PROFILES, "delegate"})


def render_backgrounded(view: CommandView, ctx: ToolContext | None = None) -> str:
    """按命令登记时相同的规则说明通知去向。恢复时缺少工具名单就不推荐具体工具。"""
    caller_key = None
    recipient = None
    tools: frozenset[str] = frozenset()
    if ctx is not None:
        caller_key = ctx.call.caller_key if ctx.call is not None else None
        recipient = notice_recipient(caller_key, ctx.profile)
        tools = ctx.allowed_tool_names or frozenset()
        if ctx.round_tool_names is not None:
            tools = tools.intersection(ctx.round_tool_names)
    lines = [] if view.notice is None else [view.notice]
    lines += [
        BACKGROUND_COMMAND_HEADER.format(command_id=view.command_id),
        background_guidance(recipient, caller_key, tools),
    ]
    if view.stdout or view.stderr:
        lines.append(render_output(replace(view, notice=None)))
    return "\n".join(lines)


def render_command(view: CommandView, ctx: ToolContext | None = None) -> str:
    """Bash 的结果：已结束给输出，仍在运行给后台说明。"""
    if view.state.terminal:
        return render_output(view)
    return render_backgrounded(view, ctx)


def sandbox_error_text(exc: SandboxError, ctx: ToolContext | None = None) -> str:
    """会话沙箱沿用文本回执，开发卷错误交回工作区统一处理，防止账本误记成功。"""
    if ctx is not None and ctx.disk is not None:
        raise exc
    return f"error: {exc.message}"


async def reconcile_command(ctx: ToolContext) -> Reconciliation:
    """命令类工具的对账（8.1 节，只读）：账本里没有命令行 → 没执行；终态 → 按行补结果；
    沙箱里没有这条命令 → 没执行（重新执行仍用同一个 ID，助手保证至多启动一次）；仍在运行 → 按已转后台补结果，
    看护进程按孤儿前台命令接手；沙箱已不存在或查不到 → 判断不了。"""
    try:
        view = await ctx.require_sandbox().inspect_call()
    except SandboxError:
        return Reconciliation.unknown()
    if view is None or view.state is CommandState.LAUNCHING:
        return Reconciliation.not_applied()
    return Reconciliation.applied(ToolOutput.ok(render_command(view, ctx)))


class BashInput(BaseModel):
    command: str = Field(description="要执行的 shell 命令")
    timeout: int | None = Field(
        default=None,
        ge=1,
        description="执行期限(秒);省略时取系统默认值,超过上限按上限。到期命令被终止",
    )
    run_in_background: bool = Field(default=False, description=BASH_BACKGROUND_OPTION)
    cwd: str | None = Field(
        default=None, description="会话沙箱内的工作目录,默认会话工作区;相对路径按工作区解析"
    )


class BashTool(PydanticTool[BashInput], Reconcilable):
    name = "Bash"
    description = BASH_DESCRIPTION
    input_model = BashInput
    policy = tool_policy(
        "Bash",
        "mutation",
        bindable_profiles=SHELL_BINDABLE_PROFILES,
        callable_profiles=SHELL_CALLABLE_PROFILES,
        requires_approval=True,
        replay=ReplayPolicy.RECONCILE,
    )

    async def run(self, args: BashInput, ctx: ToolContext) -> str:
        # 只读约束在命令进入沙箱之前强制，给模型可读的拒绝理由；沙箱内的用户身份是第二道关。
        verdict = check_shell_command(args.command, ctx.shell_access, tmp_root=ctx.shell_tmp_root)
        if not verdict.allowed:
            logger.warning(
                "shell 命令被访问策略拒绝,会话 ID=%s 级别=%s 原因=%s",
                ctx.session_id,
                ctx.shell_access.value,
                verdict.reason,
                extra={"session_id": ctx.session_id, "shell_access": ctx.shell_access.value},
            )
            return f"error: {verdict.reason}"
        try:
            view = await ctx.require_disk().run_command(
                args.command,
                cwd=args.cwd,
                timeout_seconds=args.timeout,
                background=args.run_in_background,
            )
        except SandboxError as exc:
            return sandbox_error_text(exc, ctx)
        return render_command(view, ctx)

    async def reconcile(self, arguments: dict[str, Any], ctx: ToolContext) -> Reconciliation:
        return await reconcile_command(ctx)


def _parse_command_id(raw: str) -> UUID | str:
    """命令 ID 不合法时返回错误文本（与命令不存在报同一类错误）。"""
    try:
        return UUID(raw)
    except ValueError:
        return f"error: 命令不存在: {raw}"


class BashOutputInput(BaseModel):
    command_id: str = Field(description="Bash 返回的命令 ID")
    stdout_offset: int | None = Field(
        default=None, ge=0, description="从标准输出的这个字节位置起读增量;省略时只看两个流的尾部"
    )
    stderr_offset: int | None = Field(
        default=None, ge=0, description="从标准错误的这个字节位置起读增量;省略时只看两个流的尾部"
    )
    wait_seconds: int = Field(
        default=0, ge=0, le=30, description="最多等待几秒(0～30),命令先结束就提前返回"
    )


class BashOutputTool(PydanticTool[BashOutputInput]):
    name = "BashOutput"
    description = (
        "查看会话沙箱里某条命令的状态与输出。不带偏移时返回两个流的尾部;"
        "带上次结果里的偏移时返回之后的新增输出。可以短暂等待命令结束。"
    )
    input_model = BashOutputInput
    policy = tool_policy(
        "BashOutput",
        "leaf",
        bindable_profiles=SHELL_BINDABLE_PROFILES,
        callable_profiles=SHELL_CALLABLE_PROFILES,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: BashOutputInput, ctx: ToolContext) -> str:
        command_id = _parse_command_id(args.command_id)
        if isinstance(command_id, str):
            return command_id
        offset = None
        if args.stdout_offset is not None or args.stderr_offset is not None:
            offset = OutputCursor(args.stdout_offset or 0, args.stderr_offset or 0)
        try:
            view = await ctx.require_sandbox().command_output(
                command_id, offset=offset, wait_seconds=args.wait_seconds
            )
        except CommandNotFound as exc:
            return f"error: {exc.message}"
        except SandboxError as exc:
            return sandbox_error_text(exc)
        cursor = view.cursor
        return (
            f"{render_output(view)}\n"
            f"[偏移] stdout_offset={cursor.stdout} stderr_offset={cursor.stderr}"
        )


class BashStopInput(BaseModel):
    command_id: str = Field(description="要停止的命令 ID")


class BashStopTool(PydanticTool[BashStopInput]):
    name = "BashStop"
    description = "停止会话沙箱里正在运行的命令(先终止信号,宽限后强制结束整个进程组)。已结束的命令直接返回结果。"
    input_model = BashStopInput
    # 只能停本会话的命令，不需要审批。
    policy = tool_policy(
        "BashStop",
        "mutation",
        bindable_profiles=SHELL_BINDABLE_PROFILES,
        callable_profiles=SHELL_CALLABLE_PROFILES,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: BashStopInput, ctx: ToolContext) -> str:
        command_id = _parse_command_id(args.command_id)
        if isinstance(command_id, str):
            return command_id
        try:
            view = await ctx.require_sandbox().stop_command(command_id)
        except CommandNotFound as exc:
            return f"error: {exc.message}"
        except SandboxError as exc:
            return sandbox_error_text(exc)
        return render_output(view)


class BashListInput(BaseModel):
    pass


def _list_line(view: CommandView) -> str:
    command = " ".join(view.command.split())
    if len(command) > 80:
        command = f"{command[:77]}..."
    exit_part = "" if view.exit_code is None else f" 退出码={view.exit_code}"
    background = " 后台" if view.background else ""
    return f"{view.command_id} [{view.state.value}{exit_part}{background}] {command}"


class BashListTool(PydanticTool[BashListInput]):
    name = "BashList"
    description = "列出本会话运行中与最近结束的命令(命令 ID、状态、命令摘要)。"
    input_model = BashListInput
    policy = tool_policy(
        "BashList",
        "leaf",
        bindable_profiles=SHELL_BINDABLE_PROFILES,
        callable_profiles=SHELL_CALLABLE_PROFILES,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: BashListInput, ctx: ToolContext) -> str:
        try:
            views = await ctx.require_sandbox().list_commands()
        except SandboxError as exc:
            return sandbox_error_text(exc)
        if not views:
            return "本会话还没有命令"
        return "\n".join(_list_line(view) for view in views)
