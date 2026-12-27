"""会话沙箱的领域类型：沙箱规格、命令、出口策略、给模型的输出渲染与错误类型（docs/sandbox-design.md 第 4 节）。

全部是 frozen 值类型与纯函数，不读进程状态。端口与编排在 harness/app，实现在 harness/adapters/sandbox。
"""

import hashlib
import json
import posixpath
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from enum import StrEnum
from pathlib import Path
from uuid import UUID

from harness.domain.prompts.sandbox import BACKGROUND_COMMAND_HEADER, background_guidance
from harness.domain.tool import ShellAccess, ToolContext

# 沙箱内的约定路径：cube 模板按这几个路径建目录（deploy/cube-template）；host 驱动按自己的布局换算。
WORKSPACE_ROOT = "/workspace"
SANDBOX_VOLUME_ROOT = "/mnt/agentos"
# TMP_WRITABLE 档位的可写临时目录建在它下面（SubAgentSpec.shell_tmp_root）。
SANDBOX_TMP_ROOT = Path("/tmp")

class SandboxUser(StrEnum):
    """沙箱内运行命令的用户；值是模板里的用户名。"""

    # uid 1000，/workspace 的属主。
    AGENT = "agent"
    # uid 1001，只读档位：对 /workspace 只有读权限。
    AGENT_RO = "agent-ro"


def user_for(access: ShellAccess) -> SandboxUser:
    """档位落成沙箱内用户（D4）：FULL 以 agent 运行，READ_ONLY / TMP_WRITABLE 以 agent-ro 运行。"""
    if access is ShellAccess.FULL:
        return SandboxUser.AGENT
    return SandboxUser.AGENT_RO


@dataclass(frozen=True)
class EgressPolicy:
    """沙箱的出口网络策略。L7 规则与凭据注入是 S5 的扩展点，本期不带。"""

    allow_internet: bool
    # CIDR 或主机名。
    allow_out: tuple[str, ...] = ()
    deny_out: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, object]:
        return {
            "allow_internet": self.allow_internet,
            "allow_out": list(self.allow_out),
            "deny_out": list(self.deny_out),
        }


@dataclass(frozen=True)
class SandboxSpec:
    """建一台沙箱所需的规格；labels 写进沙箱 metadata，供孤儿对账识别归属。"""

    template_ref: str
    idle_pause_seconds: int
    egress: EgressPolicy
    labels: tuple[tuple[str, str], ...] = ()
    # 持久卷由服务端分配，仅在指定的沙箱中挂载。
    volume_id: str | None = None

    def fingerprint(self) -> str:
        """模板与出口策略的 sha256，存 sandboxes.spec_hash；labels 不参与（每台都不同）。"""
        payload = json.dumps(
            {"template": self.template_ref, "egress": self.egress.to_dict()},
            sort_keys=True,
            ensure_ascii=False,
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    def labelled(self, labels: Mapping[str, str]) -> SandboxSpec:
        """叠加标签后的规格；同名标签以新值为准。"""
        merged = dict(self.labels)
        merged.update(labels)
        return replace(self, labels=tuple(sorted(merged.items())))

    def label_map(self) -> dict[str, str]:
        return dict(self.labels)


@dataclass(frozen=True)
class SandboxRef:
    """驱动认得的沙箱句柄：驱动名、外部 ID，以及创建时签发的数据面令牌（可空，不进 repr）。"""

    driver: str
    external_id: str
    access_token: str | None = field(default=None, repr=False)


@dataclass(frozen=True)
class SandboxLayout:
    """沙箱内的目录布局：工作区、命令助手状态目录、技能目录、临时目录。"""

    workspace: str
    commands: str
    skills: str
    tmp: str

    def command_log(self, command_id: UUID, stream: str) -> str:
        """命令完整日志在沙箱内的路径；stream 取 stdout / stderr。"""
        return posixpath.join(self.commands, str(command_id), stream)


@dataclass(frozen=True)
class DriverCapabilities:
    """驱动声明自己支持什么；编排层用到没有声明的能力时直接报 SandboxUnsupported，不换做法。"""

    # 是否有隔离：host 驱动为 False，命令在后端所在机器上执行。
    isolated: bool
    pause: bool
    fs_snapshot: bool
    egress_update: bool
    inventory: bool
    # 能否以不同用户运行命令；不能时档位只剩静态校验一道关（host 驱动声明的限制）。
    user_switch: bool


@dataclass(frozen=True)
class SandboxInventoryItem:
    """驱动清单里的一台沙箱。"""

    external_id: str
    state: str
    labels: tuple[tuple[str, str], ...]

    def label(self, key: str) -> str | None:
        return dict(self.labels).get(key)


@dataclass(frozen=True)
class CommandSpec:
    """在沙箱里启动一条命令所需的全部信息。"""

    command_id: UUID
    script: str
    cwd: str
    run_as: SandboxUser
    timeout_seconds: int
    stdin: bytes | None = None
    env: tuple[tuple[str, str], ...] = ()


class CommandState(StrEnum):
    """命令状态；值写进 sandbox_commands.state，保持稳定。"""

    LAUNCHING = "launching"
    RUNNING = "running"
    EXITED = "exited"
    KILLED = "killed"
    TIMED_OUT = "timed_out"
    LOST = "lost"

    @property
    def terminal(self) -> bool:
        return self not in (CommandState.LAUNCHING, CommandState.RUNNING)


@dataclass(frozen=True)
class OutputCursor:
    """两个输出流的字节游标。"""

    stdout: int = 0
    stderr: int = 0


@dataclass(frozen=True)
class CommandProgress:
    """驱动报告的命令现状与一段输出；cursor 是这段输出之后的游标，omitted_bytes 是没返回的字节数。"""

    command_id: UUID
    state: CommandState
    exit_code: int | None
    stdout: str
    stderr: str
    cursor: OutputCursor
    omitted_bytes: int = 0
    # output_limit / timeout / requested
    stop_reason: str | None = None
    remaining_bytes: int = 0


@dataclass(frozen=True)
class ExecResult:
    """短调用（不进命令账本）的结果。"""

    exit_code: int
    stdout: str
    stderr: str


@dataclass(frozen=True)
class FileWrite:
    path: str
    data: bytes


def notice_recipient(caller_key: str | None, profile: str | None) -> str | None:
    """后台命令完成通知的接收方（9.2 节，D6）：队友通知自己；Workflow 不通知；lead 与子代理的通知回到 lead。

    子代理是一次性的，它结束后命令可能还在跑，所以通知会话的 lead。
    """
    if caller_key is None or profile == "workflow_node" or caller_key == "workflow":
        return None
    if caller_key.startswith("teammate:"):
        return caller_key
    return "lead"


def resolve_path(path: str, workspace: str) -> str:
    """沙箱内路径规范化：相对路径按工作区解析，折叠 . 与 ..；不越权检查，权限由沙箱内的用户身份决定。"""
    if not path or "\x00" in path:
        raise SandboxPathInvalid(f"路径不合法: {path!r}")
    joined = path if posixpath.isabs(path) else posixpath.join(workspace, path)
    return posixpath.normpath(joined)


# ---------- 给模型的输出渲染 ----------


@dataclass(frozen=True)
class CommandView:
    """一条命令给工具与模型看的样子：状态、退出码与有界的输出尾部。"""

    command_id: UUID
    command: str
    state: CommandState
    exit_code: int | None
    stop_reason: str | None
    background: bool
    timeout_seconds: int
    stdout: str = ""
    stderr: str = ""
    omitted_bytes: int = 0
    cursor: OutputCursor = OutputCursor()
    stdout_log: str | None = None
    stderr_log: str | None = None
    # 给模型的附加提醒（如沙箱刚丢失重建），渲染在最前面。
    notice: str | None = None


_STOP_REASONS = {
    "output_limit": "输出超过上限",
    "timeout": "超过执行期限",
    "requested": "被请求停止",
    "turn_cancelled": "回合已取消",
    "sandbox_lost": "沙箱已丢失",
}


def tail_text(text: str, limit: int) -> tuple[str, int]:
    """保留文本尾部 limit 个字符，返回（尾部，省略的字符数）。"""
    if limit <= 0:
        return "", len(text)
    if len(text) <= limit:
        return text, 0
    return text[-limit:], len(text) - limit


def render_status(view: CommandView) -> str:
    """命令状态的一行摘要。"""
    state = view.state
    if state is CommandState.EXITED:
        return f"[退出码: {view.exit_code}]"
    if state is CommandState.TIMED_OUT:
        return f"[命令超时被终止,超时设置: {view.timeout_seconds}s]"
    if state is CommandState.KILLED:
        reason = _STOP_REASONS.get(view.stop_reason or "", view.stop_reason or "未知原因")
        return f"[命令已停止: {reason}]"
    if state is CommandState.LOST:
        reason = _STOP_REASONS.get(view.stop_reason or "", "命令所在的沙箱已不可用")
        return f"[命令结果未知: {reason}]"
    return "[运行中]"


def render_output(view: CommandView) -> str:
    """命令输出的正文：提醒、状态行、省略说明、两个流；前台结束与 BashOutput 共用。"""
    parts = [] if view.notice is None else [view.notice]
    parts.append(render_status(view))
    if view.omitted_bytes > 0:
        log_hint = ""
        if view.stdout_log is not None:
            log_hint = f",完整日志: {view.stdout_log} / {view.stderr_log}"
        parts.append(f"[已省略较早的输出 {view.omitted_bytes} 字节{log_hint}]")
    if view.stdout:
        parts.append(f"=== stdout ===\n{view.stdout}")
    if view.stderr:
        parts.append(f"=== stderr ===\n{view.stderr}")
    if not view.stdout and not view.stderr:
        parts.append("(无输出)")
    return "\n".join(parts)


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


def render_notice(view: CommandView) -> str:
    """后台命令完成通知写进历史的样子（作为一条用户角色消息）。"""
    exit_attr = "" if view.exit_code is None else f' exit_code="{view.exit_code}"'
    body = render_output(view)
    return (
        f'<command-finished id="{view.command_id}" state="{view.state.value}"{exit_attr}>\n'
        f"{body}\n</command-finished>"
    )


# ---------- 错误类型 ----------


class SandboxError(Exception):
    """沙箱错误基类：属于基础设施故障，不继承 AgentException，免得被 except AgentException 当成业务结论吞掉。"""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


class SandboxUnavailable(SandboxError):
    """集群暂时不可达、超时、5xx。"""


class SandboxGone(SandboxError):
    """驱动确认沙箱已不存在。"""


class SandboxCapacityExceeded(SandboxError):
    """工作区配额、会话运行中命令数或集群容量已满。"""


class SandboxUnsupported(SandboxError):
    """用到了驱动没有声明的能力。"""


class SandboxMisconfigured(SandboxError):
    """模板不存在、鉴权失败、命令助手版本不符。"""


class SandboxFileTooLarge(SandboxError):
    """读取的文件超过上限。"""


class SandboxFileNotFound(SandboxError):
    """文件不存在，或不是普通文件。"""


class SandboxFileDenied(SandboxError):
    """运行身份没有权限访问该路径。"""


class SandboxPathInvalid(SandboxError):
    """路径不合法（空、含 NUL）。"""


class CommandNotFound(SandboxError):
    """命令 ID 不存在或不属于本会话：两种情况报同一条错误。"""

    def __init__(self, command_id: UUID | str) -> None:
        super().__init__(f"命令不存在: {command_id}")
