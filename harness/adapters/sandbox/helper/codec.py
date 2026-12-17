"""命令助手 agentos-cmd 的调用编解码：组装子命令参数、解析一行 JSON 结果（cube 与 host 驱动共用）。

协议见 agentos_cmd.py：每次调用在 stdout 打一行带 ``"v"`` 主版本的 JSON；只有助手自身出错时 ``ok`` 为 false。
主版本不一致说明沙箱模板里的助手过期了，直接报 SandboxMisconfigured，不尝试兼容。
"""

import base64
import json
from collections.abc import Sequence
from typing import Any
from uuid import UUID

from harness.domain.sandbox import (
    CommandProgress,
    CommandSpec,
    CommandState,
    OutputCursor,
    SandboxMisconfigured,
    SandboxUnavailable,
)

PROTOCOL_VERSION = 1
# 模板里安装助手的位置（deploy/cube-template/Dockerfile）。
HELPER_PATH = "/usr/local/bin/agentos-cmd"

_STATES = {
    "running": CommandState.RUNNING,
    "exited": CommandState.EXITED,
    "killed": CommandState.KILLED,
    "timed_out": CommandState.TIMED_OUT,
    "lost": CommandState.LOST,
}


def _b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def start_args(spec: CommandSpec, *, run_as: str | None, log_max_bytes: int) -> list[str]:
    """start 子命令的参数；run_as 为 None 表示不切换用户（host 驱动）。"""
    args = [
        "start",
        "--id",
        str(spec.command_id),
        "--cwd",
        spec.cwd,
        "--timeout",
        str(spec.timeout_seconds),
        "--script-b64",
        _b64(spec.script.encode("utf-8")),
        "--log-max-bytes",
        str(log_max_bytes),
    ]
    if run_as is not None:
        args += ["--run-as", run_as]
    if spec.stdin is not None:
        args += ["--stdin-b64", _b64(spec.stdin)]
    if spec.env:
        args += ["--env-b64", _b64(json.dumps(dict(spec.env)).encode("utf-8"))]
    return args


def poll_args(command_id: UUID, cursor: OutputCursor, *, max_bytes: int, tail: bool) -> list[str]:
    args = [
        "poll",
        "--id",
        str(command_id),
        "--out",
        str(cursor.stdout),
        "--err",
        str(cursor.stderr),
        "--max-bytes",
        str(max_bytes),
    ]
    if tail:
        args.append("--tail")
    return args


def stop_args(command_id: UUID, *, reason: str) -> list[str]:
    return ["stop", "--id", str(command_id), "--reason", reason]


def inspect_args(command_id: UUID) -> list[str]:
    return ["inspect", "--id", str(command_id)]


def gc_args(older_than_seconds: int) -> list[str]:
    return ["gc", "--older-than", str(older_than_seconds)]


def with_root(root: str, args: Sequence[str]) -> list[str]:
    """全局参数 --root 放在子命令之前。"""
    return ["--root", root, *args]


def parse(stdout: str) -> dict[str, Any]:
    """取最后一行非空输出按 JSON 解析（登录 shell 可能先打别的），核对协议版本与 ok。"""
    lines = [line for line in stdout.splitlines() if line.strip()]
    if not lines:
        raise SandboxUnavailable("命令助手没有返回结果")
    try:
        payload = json.loads(lines[-1])
    except json.JSONDecodeError as exc:
        raise SandboxUnavailable(f"命令助手返回的不是 JSON: {lines[-1][:200]}") from exc
    if not isinstance(payload, dict):
        raise SandboxUnavailable("命令助手返回的结果格式不对")
    version = payload.get("v")
    if version != PROTOCOL_VERSION:
        raise SandboxMisconfigured(
            f"沙箱模板里的命令助手协议版本为 {version}，后端要求 {PROTOCOL_VERSION}，请更新模板"
        )
    if not payload.get("ok"):
        raise SandboxUnavailable(f"命令助手报错: {payload.get('error') or '未知错误'}")
    return payload


def _decode(value: object) -> str:
    if not value:
        return ""
    return base64.b64decode(str(value)).decode("utf-8", errors="replace")


def progress(payload: dict[str, Any], command_id: UUID) -> CommandProgress | None:
    """inspect / poll / start / stop 的结果；沙箱里没有这条命令时为 None。"""
    if not payload.get("exists"):
        return None
    raw_state = payload.get("state")
    state = _STATES.get(str(raw_state))
    if state is None:
        raise SandboxMisconfigured(f"命令助手返回了未知的命令状态: {raw_state!r}")
    omitted = int(payload.get("stdout_omitted") or 0) + int(payload.get("stderr_omitted") or 0)
    stdout_offset = int(payload.get("stdout_offset") or 0)
    stderr_offset = int(payload.get("stderr_offset") or 0)
    remaining = max(0, int(payload.get("stdout_size") or 0) - stdout_offset) + max(
        0, int(payload.get("stderr_size") or 0) - stderr_offset
    )
    return CommandProgress(
        command_id=command_id,
        state=state,
        exit_code=payload.get("exit_code"),
        stdout=_decode(payload.get("stdout_b64")),
        stderr=_decode(payload.get("stderr_b64")),
        cursor=OutputCursor(stdout_offset, stderr_offset),
        omitted_bytes=omitted,
        stop_reason=payload.get("reason"),
        remaining_bytes=remaining,
    )
