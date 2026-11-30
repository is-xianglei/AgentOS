#!/usr/bin/env python3
"""AgentOS 命令助手 agentos-cmd：分离运行命令，状态落盘，按调用方给的 UUID 幂等，重启后可找回。

只用标准库并兼容 Python 3.8+：构建模板时复制成 /usr/local/bin/agentos-cmd，host 驱动在本机直接运行。
不得导入 AgentOS 仓库里的任何模块。

用法：agentos-cmd [--root DIR] {start,poll,stop,inspect,list,gc} ...

协议：每次调用向 stdout 打且只打一行 JSON，带协议主版本 "v" 与 "ok"。只有助手自身出错（参数、ID、
I/O）时 ok 为 false、附中文 "error"、退出码 2；命令自己的退出码只出现在结果字段里，助手照常退出 0。

状态目录 <root>/<id>/：spec.json、script.sh、stdin、supervisor.pid、pgid、stdout、stderr、stop、
exit.json。mkdir 是原子占位；JSON 与 PID 文件都先写临时文件再 rename，读到就是完整的。
"""

from __future__ import annotations

import argparse
import base64
import errno
import json
import math
import os
import pwd
import re
import resource
import shutil
import signal
import sys
import time
import traceback
from collections.abc import Callable
from typing import Any, NamedTuple, NoReturn

PROTOCOL_VERSION = 1
DEFAULT_ROOT = "/var/lib/agentos/cmd"
DEFAULT_LOG_MAX_BYTES = 64 * 1024 * 1024
TERMINAL_STATES = ("exited", "killed", "timed_out")

SHELL = "/bin/bash"
CHILD_PATH = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
CHILD_LANG = "C.UTF-8"
NOFILE_LIMIT = 4096
NPROC_LIMIT = 512

KILL_GRACE_SECONDS = 3.0
START_WAIT_SECONDS = 2.0
FINISH_WAIT_SECONDS = 2.0
# 刚占位、监护进程还没写下 PID 的目录在这段时间内按 running 报告，免得并发的调用方误判为 lost。
STARTUP_GRACE_SECONDS = 10.0
# 监看间隔也是日志上限的检查粒度：输出极快的命令会在两次检查之间多写一些才被停下。
WATCH_INTERVAL_SECONDS = 0.05
WAIT_INTERVAL_SECONDS = 0.02

SPAWN_FAILED_EXIT_CODE = 126
SHELL_NOT_FOUND_EXIT_CODE = 127

SPEC = "spec.json"
SCRIPT = "script.sh"
STDIN = "stdin"
SUPERVISOR_PID = "supervisor.pid"
PGID = "pgid"
STDOUT = "stdout"
STDERR = "stderr"
STOP = "stop"
EXIT = "exit.json"
SUPERVISOR_ERROR = "supervisor.err"

# 继承下来可能被忽略的信号：忽略态会跨 exec 保留，命令进程 exec 前一律恢复默认。
_RESET_SIGNALS = (
    "SIGPIPE",
    "SIGXFSZ",
    "SIGXFZ",
    "SIGHUP",
    "SIGINT",
    "SIGQUIT",
    "SIGTERM",
    "SIGTSTP",
    "SIGTTIN",
    "SIGTTOU",
    "SIGUSR1",
    "SIGUSR2",
    "SIGALRM",
    "SIGCHLD",
)

_ID_PATTERN = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
_REASON_PATTERN = re.compile(r"[a-z][a-z0-9_]{0,31}")
_ENV_NAME_PATTERN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


class HelperError(Exception):
    """助手自身的错误（参数非法、ID 非法、状态文件损坏），以 ok=false、退出码 2 报告。"""


class _Target(NamedTuple):
    """命令的运行身份；switch 为 False 时不切换身份，只取该用户的 HOME 与 USER。"""

    name: str
    uid: int
    gid: int
    home: str
    switch: bool


class _Parser(argparse.ArgumentParser):
    """参数错误改为抛 HelperError，由 main 统一打一行 JSON，而不是向 stderr 打用法后退出。"""

    def error(self, message: str) -> NoReturn:
        raise HelperError(f"参数错误：{message}")


# ---------------------------------------------------------------- 参数类型


def _command_id(value: str) -> str:
    # ID 会成为目录名，只收小写规范 UUID，杜绝路径穿越。
    if not _ID_PATTERN.fullmatch(value):
        raise argparse.ArgumentTypeError(f"命令 ID 必须是小写的规范 UUID：{value!r}")
    return value


def _non_negative_int(value: str) -> int:
    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"需要非负整数：{value!r}") from None
    if number < 0:
        raise argparse.ArgumentTypeError(f"需要非负整数：{value!r}")
    return number


def _positive_int(value: str) -> int:
    number = _non_negative_int(value)
    if number == 0:
        raise argparse.ArgumentTypeError(f"需要正整数：{value!r}")
    return number


def _seconds(value: str, allow_zero: bool) -> float:
    try:
        number = float(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"需要秒数：{value!r}") from None
    if not math.isfinite(number) or number < 0 or (number == 0 and not allow_zero):
        raise argparse.ArgumentTypeError(f"秒数超出范围：{value!r}")
    return number


def _positive_seconds(value: str) -> float:
    return _seconds(value, allow_zero=False)


def _non_negative_seconds(value: str) -> float:
    return _seconds(value, allow_zero=True)


def _b64_bytes(value: str) -> bytes:
    try:
        return base64.b64decode(value, validate=True)
    except ValueError:  # binascii.Error 是 ValueError 的子类
        raise argparse.ArgumentTypeError("不是合法的 base64") from None


def _env_mapping(value: str) -> dict[str, str]:
    try:
        env = json.loads(_b64_bytes(value).decode("utf-8"))
    except ValueError:  # 含 UnicodeDecodeError 与 JSONDecodeError
        raise argparse.ArgumentTypeError("解码后不是 UTF-8 JSON") from None
    if not isinstance(env, dict):
        raise argparse.ArgumentTypeError("必须是字符串到字符串的 JSON 对象")
    for name, text in env.items():
        if not _ENV_NAME_PATTERN.fullmatch(name):
            raise argparse.ArgumentTypeError(f"环境变量名非法：{name!r}")
        if not isinstance(text, str) or "\0" in text:
            raise argparse.ArgumentTypeError(f"环境变量 {name} 的值必须是不含 NUL 的字符串")
    return env


def _absolute_path(value: str) -> str:
    if not os.path.isabs(value):
        raise argparse.ArgumentTypeError(f"必须是绝对路径：{value!r}")
    return value


def _reason(value: str) -> str:
    if not _REASON_PATTERN.fullmatch(value):
        raise argparse.ArgumentTypeError(f"原因只能是小写字母、数字与下划线：{value!r}")
    return value


def _build_parser() -> _Parser:
    parser = _Parser(prog="agentos-cmd", add_help=False, allow_abbrev=False)
    parser.add_argument("--root", default=DEFAULT_ROOT)
    commands = parser.add_subparsers(dest="command", required=True, parser_class=_Parser)

    start = commands.add_parser("start", add_help=False, allow_abbrev=False)
    start.add_argument("--id", required=True, type=_command_id)
    start.add_argument("--cwd", required=True, type=_absolute_path)
    start.add_argument("--timeout", required=True, type=_positive_seconds)
    start.add_argument("--script-b64", required=True, type=_b64_bytes)
    start.add_argument("--run-as", default=None)
    start.add_argument("--stdin-b64", default=None, type=_b64_bytes)
    start.add_argument("--env-b64", default=None, type=_env_mapping)
    start.add_argument("--log-max-bytes", default=DEFAULT_LOG_MAX_BYTES, type=_positive_int)
    start.set_defaults(handler=_cmd_start)

    poll = commands.add_parser("poll", add_help=False, allow_abbrev=False)
    poll.add_argument("--id", required=True, type=_command_id)
    poll.add_argument("--out", default=0, type=_non_negative_int)
    poll.add_argument("--err", default=0, type=_non_negative_int)
    poll.add_argument("--max-bytes", required=True, type=_non_negative_int)
    poll.add_argument("--tail", action="store_true")
    poll.set_defaults(handler=_cmd_poll)

    stop = commands.add_parser("stop", add_help=False, allow_abbrev=False)
    stop.add_argument("--id", required=True, type=_command_id)
    stop.add_argument("--reason", default="requested", type=_reason)
    stop.set_defaults(handler=_cmd_stop)

    inspect = commands.add_parser("inspect", add_help=False, allow_abbrev=False)
    inspect.add_argument("--id", required=True, type=_command_id)
    inspect.set_defaults(handler=_cmd_inspect)

    listing = commands.add_parser("list", add_help=False, allow_abbrev=False)
    listing.set_defaults(handler=_cmd_list)

    gc = commands.add_parser("gc", add_help=False, allow_abbrev=False)
    gc.add_argument("--older-than", required=True, type=_non_negative_seconds)
    gc.set_defaults(handler=_cmd_gc)
    return parser


# ---------------------------------------------------------------- 子命令


def _cmd_start(root: str, args: argparse.Namespace) -> dict[str, Any]:
    """原子占位后起监护进程；同 ID 已占位则什么都不启动，只报告现状。"""
    target = _resolve_target(args.run_as)
    env = _child_env(target, args.env_b64 or {})
    directory = os.path.join(root, args.id)
    os.makedirs(root, mode=0o755, exist_ok=True)
    try:
        os.mkdir(directory, 0o755)
    except FileExistsError:
        _wait_for(lambda: _started(directory), START_WAIT_SECONDS)
        return _inspect(root, args.id)
    spec = {
        "cwd": args.cwd,
        "run_as": target.name if target is not None else None,
        "timeout": args.timeout,
        "has_stdin": args.stdin_b64 is not None,
        "log_max_bytes": args.log_max_bytes,
        "created_at": time.time(),
    }
    try:
        _write_bytes(os.path.join(directory, SCRIPT), args.script_b64)
        if args.stdin_b64 is not None:
            _write_bytes(os.path.join(directory, STDIN), args.stdin_b64)
        _write_json_atomic(os.path.join(directory, SPEC), spec)
    except BaseException:
        # 监护进程还没起：撤掉占位，同 ID 重试仍能启动。
        shutil.rmtree(directory, ignore_errors=True)
        raise
    _launch_supervisor(directory, spec, env, target)
    _wait_for(lambda: _started(directory), START_WAIT_SECONDS)
    return _inspect(root, args.id)


def _cmd_poll(root: str, args: argparse.Namespace) -> dict[str, Any]:
    """只读：返回状态与两个流从游标起的增量。"""
    info = _inspect(root, args.id)
    terminal = info["state"] in TERMINAL_STATES
    directory = os.path.join(root, args.id)
    for stream, cursor in ((STDOUT, args.out), (STDERR, args.err)):
        data, offset, size, omitted = _read_stream(
            os.path.join(directory, stream),
            cursor,
            args.max_bytes,
            args.tail,
            terminal,
        )
        info[stream + "_b64"] = base64.b64encode(data).decode("ascii")
        info[stream + "_offset"] = offset
        info[stream + "_size"] = size
        info[stream + "_omitted"] = omitted
    return info


def _cmd_stop(root: str, args: argparse.Namespace) -> dict[str, Any]:
    """写 stop 标记后向整组发 SIGTERM，宽限期后 SIGKILL，再等监护进程写下 exit.json。"""
    info = _inspect(root, args.id)
    if info["state"] != "running":
        # 不存在、已终态或 lost（监护进程已不在，pgid 可能已被复用）：不留任何副作用。
        return info
    directory = os.path.join(root, args.id)
    exit_path = os.path.join(directory, EXIT)
    stop_path = os.path.join(directory, STOP)
    if not os.path.exists(stop_path):
        _write_bytes_atomic(stop_path, (args.reason + "\n").encode("ascii"))
    _wait_for(lambda: _started(directory), START_WAIT_SECONDS)
    pgid = _read_pid(os.path.join(directory, PGID))
    if pgid is not None and not os.path.exists(exit_path):
        _signal_group(pgid, signal.SIGTERM)
        _wait_for(
            lambda: os.path.exists(exit_path) or not _group_alive(pgid),
            KILL_GRACE_SECONDS,
        )
        if not os.path.exists(exit_path) and _group_alive(pgid):
            _signal_group(pgid, signal.SIGKILL)
    _wait_for(lambda: os.path.exists(exit_path), FINISH_WAIT_SECONDS)
    return _inspect(root, args.id)


def _cmd_inspect(root: str, args: argparse.Namespace) -> dict[str, Any]:
    return _inspect(root, args.id)


def _cmd_list(root: str, args: argparse.Namespace) -> dict[str, Any]:
    return {"commands": [_inspect(root, command_id) for command_id in _command_ids(root)]}


def _cmd_gc(root: str, args: argparse.Namespace) -> dict[str, Any]:
    """删除已终态且结束时间早于 now - older_than 的目录；运行中与 lost 的不动。"""
    cutoff = time.time() - args.older_than
    removed = []
    for command_id in _command_ids(root):
        info = _inspect(root, command_id)
        finished_at = info["finished_at"]
        if info["state"] not in TERMINAL_STATES or finished_at is None or finished_at >= cutoff:
            continue
        try:
            shutil.rmtree(os.path.join(root, command_id))
        except FileNotFoundError:
            continue
        removed.append(command_id)
    return {"removed": removed}


# ---------------------------------------------------------------- 状态


def _inspect(root: str, command_id: str) -> dict[str, Any]:
    """按磁盘状态判定：有 exit.json 取其结论；否则监护进程活着为 running，不在了为 lost。"""
    directory = os.path.join(root, command_id)
    info = {
        "id": command_id,
        "exists": False,
        "state": None,
        "exit_code": None,
        "reason": None,
        "started_at": None,
        "finished_at": None,
    }
    try:
        directory_mtime = os.stat(directory).st_mtime
    except FileNotFoundError:
        return info
    info["exists"] = True
    spec = _read_json(os.path.join(directory, SPEC))
    if spec is not None:
        info["started_at"] = spec.get("created_at")
    exit_path = os.path.join(directory, EXIT)
    outcome = _read_json(exit_path)
    if outcome is None:
        if _live_state(directory, command_id, spec, directory_mtime) == "running":
            info["state"] = "running"
            return info
        # 监护进程写完 exit.json 才退出：判 lost 前再读一次，避开它恰好收尾的竞态。
        outcome = _read_json(exit_path)
        if outcome is None:
            info["state"] = "lost"
            return info
    info["state"] = outcome.get("state")
    info["exit_code"] = outcome.get("exit_code")
    info["reason"] = outcome.get("reason")
    info["finished_at"] = outcome.get("finished_at")
    return info


def _live_state(
    directory: str,
    command_id: str,
    spec: dict[str, Any] | None,
    directory_mtime: float,
) -> str:
    supervisor = _read_pid(os.path.join(directory, SUPERVISOR_PID))
    if spec is None or supervisor is None:
        born = spec.get("created_at", directory_mtime) if spec is not None else directory_mtime
        return "running" if time.time() - born < STARTUP_GRACE_SECONDS else "lost"
    return "running" if _supervisor_alive(supervisor, command_id) else "lost"


def _supervisor_alive(pid: int, command_id: str) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    # Linux 上再核对命令行带本命令 ID：VM 重启或快照恢复后，PID 可能已被别的进程复用。
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as handle:
            cmdline = handle.read()
    except OSError:
        return True
    if not cmdline:
        return True  # 僵尸进程读不到命令行，按存活处理
    return command_id.encode("ascii") in cmdline


def _started(directory: str) -> bool:
    return os.path.exists(os.path.join(directory, PGID)) or os.path.exists(
        os.path.join(directory, EXIT)
    )


def _command_ids(root: str) -> list[str]:
    try:
        names = os.listdir(root)
    except FileNotFoundError:
        return []
    return sorted(
        name
        for name in names
        if _ID_PATTERN.fullmatch(name) and os.path.isdir(os.path.join(root, name))
    )


def _read_stream(
    path: str,
    cursor: int,
    limit: int,
    tail: bool,
    terminal: bool,
) -> tuple[bytes, int, int, int]:
    """读一个日志流的增量，返回 (数据, 新游标, 文件大小, 跳过的字节数)。

    命令未结束时去掉末尾不完整的 UTF-8 序列，下一次从字符边界继续；头部模式被 limit 截断时同样处理。
    """
    try:
        with open(path, "rb") as handle:
            size = os.fstat(handle.fileno()).st_size
            position = min(cursor, size)
            if tail:
                start = max(position, size - limit)
                handle.seek(start)
                data = handle.read(size - start)
                if start > position:
                    # 尾部模式的起点可能落在多字节字符中间：跳过开头的续字节，计入 omitted。
                    skip = _leading_continuation_bytes(data)
                    data = data[skip:]
                    start += skip
                cut = False
            else:
                start = position
                cut = size - start > limit
                handle.seek(start)
                data = handle.read(min(limit, size - start))
    except FileNotFoundError:
        return b"", 0, 0, 0
    if not terminal or cut:
        keep = _complete_utf8_length(data)
        # limit 小于一个字符时照常返回，避免游标永远不前进。
        if keep > 0 or not cut:
            data = data[:keep]
    return data, start + len(data), size, start - position


def _complete_utf8_length(data: bytes) -> int:
    """去掉末尾不完整的 UTF-8 多字节序列后的长度；不是合法 UTF-8 的字节原样保留。"""
    end = len(data)
    index = end - 1
    while index >= 0 and index >= end - 4:
        byte = data[index]
        if (byte & 0xC0) != 0x80:
            if 0xC0 <= byte <= 0xDF:
                need = 2
            elif 0xE0 <= byte <= 0xEF:
                need = 3
            elif 0xF0 <= byte <= 0xF7:
                need = 4
            else:
                return end
            return index if end - index < need else end
        index -= 1
    return end


def _leading_continuation_bytes(data: bytes) -> int:
    count = 0
    while count < 3 and count < len(data) and (data[count] & 0xC0) == 0x80:
        count += 1
    return count


# ---------------------------------------------------------------- 身份与环境


def _resolve_target(run_as: str | None) -> _Target | None:
    """解析运行身份；非 root 的助手只能以自己的身份运行命令，占位之前就拒绝。"""
    if run_as is None:
        return None
    try:
        entry = pwd.getpwnam(run_as)
    except KeyError:
        raise HelperError(f"运行身份对应的用户不存在：{run_as}") from None
    euid = os.geteuid()
    if euid != 0 and entry.pw_uid != euid:
        raise HelperError(f"助手不是以 root 运行，不能切换到用户 {run_as}")
    return _Target(entry.pw_name, entry.pw_uid, entry.pw_gid, entry.pw_dir, euid == 0)


def _child_env(target: _Target | None, extra: dict[str, str]) -> dict[str, str]:
    """命令的环境变量只取白名单加调用方给的变量，从不继承助手自身的环境。"""
    if target is not None:
        home, user = target.home, target.name
    else:
        uid = os.geteuid()
        try:
            entry = pwd.getpwuid(uid)
            home, user = entry.pw_dir, entry.pw_name
        except KeyError:
            home, user = "/", str(uid)
    env = {"PATH": CHILD_PATH, "LANG": CHILD_LANG, "HOME": home, "USER": user}
    env.update(extra)
    return env


# ---------------------------------------------------------------- 监护进程


def _launch_supervisor(
    directory: str,
    spec: dict[str, Any],
    env: dict[str, str],
    target: _Target | None,
) -> None:
    """双 fork 起监护进程：中间进程 setsid 后立即退出，监护进程脱离调用方的会话与管道。"""
    sys.stdout.flush()
    sys.stderr.flush()
    pid = os.fork()
    if pid != 0:
        os.waitpid(pid, 0)
        return
    try:
        os.setsid()
        if os.fork() == 0:
            _detach_stdio()
            _supervise(directory, spec, env, target)
    except BaseException:  # noqa: BLE001  fork 出来的进程绝不能回到调用方的代码路径
        _record_supervisor_failure(directory)
    finally:
        os._exit(0)


def _detach_stdio() -> None:
    """0/1/2 接到 /dev/null 并关掉其余继承的描述符，start 一退出调用方的管道就关闭。"""
    os.chdir("/")
    null_fd = os.open(os.devnull, os.O_RDWR)
    for fd in (0, 1, 2):
        os.dup2(null_fd, fd)
    if null_fd > 2:
        os.close(null_fd)
    for listing in ("/proc/self/fd", "/dev/fd"):
        try:
            names = os.listdir(listing)
        except OSError:
            continue
        for name in names:
            if name.isdigit() and int(name) > 2:
                try:
                    os.close(int(name))
                except OSError:
                    pass
        return
    os.closerange(3, 65536)


def _supervise(
    directory: str,
    spec: dict[str, Any],
    env: dict[str, str],
    target: _Target | None,
) -> None:
    """拉起命令，按墙钟超时、日志上限与 stop 标记监看，回收子进程后原子写 exit.json。"""
    _write_bytes_atomic(os.path.join(directory, SUPERVISOR_PID), b"%d\n" % os.getpid())
    reason = _read_stop_reason(directory)
    if reason is not None:
        # 命令还没拉起就收到 stop。
        _finish(directory, "killed", None, reason)
        return
    out_fd = _open_log(os.path.join(directory, STDOUT))
    err_fd = _open_log(os.path.join(directory, STDERR))
    stdin_path = os.path.join(directory, STDIN) if spec["has_stdin"] else os.devnull
    in_fd = os.open(stdin_path, os.O_RDONLY)
    pid, failure = _spawn(directory, spec, env, target, in_fd, out_fd, err_fd)
    os.close(in_fd)
    if failure is not None:
        _write_all(err_fd, f"agentos-cmd: {failure}\n".encode("utf-8", "replace"))
        _, status = os.waitpid(pid, 0)
        _finish(directory, "exited", _exit_code(status), None)
        return
    _write_bytes_atomic(os.path.join(directory, PGID), b"%d\n" % pid)
    try:
        status, state, reason = _watch(directory, spec, pid, out_fd, err_fd)
    except BaseException:
        _signal_group(pid, signal.SIGKILL)
        raise
    _finish(directory, state, _exit_code(status), reason)


def _spawn(
    directory: str,
    spec: dict[str, Any],
    env: dict[str, str],
    target: _Target | None,
    in_fd: int,
    out_fd: int,
    err_fd: int,
) -> tuple[int, str | None]:
    """fork 出命令进程，经 CLOEXEC 管道得知 exec 是否成功；失败时返回中文原因。

    管道读到 EOF 时命令进程已 setsid，pgid 即其 PID，之后再写 pgid 文件不会与发信号竞态。
    """
    read_fd, write_fd = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(read_fd)
        _exec_child(directory, spec, env, target, in_fd, out_fd, err_fd, write_fd)
    os.close(write_fd)
    chunks = []
    while True:
        chunk = os.read(read_fd, 4096)
        if not chunk:
            break
        chunks.append(chunk)
    os.close(read_fd)
    if not chunks:
        return pid, None
    return pid, b"".join(chunks).decode("utf-8", "replace")


def _exec_child(
    directory: str,
    spec: dict[str, Any],
    env: dict[str, str],
    target: _Target | None,
    in_fd: int,
    out_fd: int,
    err_fd: int,
    report_fd: int,
) -> NoReturn:
    """命令进程：自成会话与进程组，限资源、降权后进工作目录，再 exec bash 跑脚本。"""
    step = "初始化命令进程"
    code = SPAWN_FAILED_EXIT_CODE
    try:
        os.setsid()
        signal.pthread_sigmask(signal.SIG_SETMASK, [])
        for name in _RESET_SIGNALS:
            number = getattr(signal, name, None)
            if number is not None:
                signal.signal(number, signal.SIG_DFL)
        step = "设置文件描述符上限"
        _cap_limit(resource.RLIMIT_NOFILE, NOFILE_LIMIT)
        if target is not None and target.switch:
            step = f"切换到用户 {target.name}"
            _cap_limit(resource.RLIMIT_NPROC, NPROC_LIMIT)
            os.initgroups(target.name, target.gid)
            os.setgid(target.gid)
            os.setuid(target.uid)
        # 降权之后才进工作目录：目录权限按目标用户核对，不借 root 的身份进到它进不去的地方。
        step = f"进入工作目录 {spec['cwd']}"
        os.chdir(spec["cwd"])
        step = "重定向标准流"
        os.dup2(in_fd, 0)
        os.dup2(out_fd, 1)
        os.dup2(err_fd, 2)
        step = f"启动 {SHELL}"
        os.execve(SHELL, [SHELL, os.path.join(directory, SCRIPT)], env)
    except BaseException as exc:  # noqa: BLE001  exec 之前的任何失败都只回报原因并退出
        if step.startswith("启动") and isinstance(exc, OSError) and exc.errno == errno.ENOENT:
            code = SHELL_NOT_FOUND_EXIT_CODE
        try:
            os.write(report_fd, f"{step}失败：{exc}".encode("utf-8", "replace"))
        except OSError:
            pass
    os._exit(code)


def _watch(
    directory: str,
    spec: dict[str, Any],
    pid: int,
    out_fd: int,
    err_fd: int,
) -> tuple[int, str, str | None]:
    """等命令结束，返回 (等待状态, state, reason)。

    正常退出不清理组内残留的后台进程（用户可能有意起守护进程）；超时、超限与 stop 停整组。
    """
    deadline = time.monotonic() + spec["timeout"]
    limit = spec["log_max_bytes"]
    while True:
        finished, status = os.waitpid(pid, os.WNOHANG)
        if finished:
            reason = _read_stop_reason(directory)
            if reason is None:
                return status, "exited", None
            return _terminate_group(pid, status), "killed", reason
        if time.monotonic() >= deadline:
            return _terminate_group(pid), "timed_out", "timeout"
        if os.fstat(out_fd).st_size > limit or os.fstat(err_fd).st_size > limit:
            return _terminate_group(pid), "killed", "output_limit"
        reason = _read_stop_reason(directory)
        if reason is not None:
            return _terminate_group(pid), "killed", reason
        time.sleep(WATCH_INTERVAL_SECONDS)


def _terminate_group(pgid: int, status: int | None = None) -> int:
    """SIGTERM 整组，宽限期内等组清空，仍有残留就 SIGKILL；返回命令进程的等待状态。

    命令进程即组长，回收之前组号不会被复用，所以总是先发信号、后回收。
    """
    _signal_group(pgid, signal.SIGTERM)
    deadline = time.monotonic() + KILL_GRACE_SECONDS
    while True:
        if status is None:
            finished, waited = os.waitpid(pgid, os.WNOHANG)
            if finished:
                status = waited
        if status is not None and not _group_alive(pgid):
            return status
        if time.monotonic() >= deadline:
            break
        time.sleep(0.05)
    _signal_group(pgid, signal.SIGKILL)
    if status is None:
        _, status = os.waitpid(pgid, 0)
    return status


def _finish(directory: str, state: str, exit_code: int | None, reason: str | None) -> None:
    outcome = {
        "state": state,
        "exit_code": exit_code,
        "reason": reason,
        "finished_at": time.time(),
    }
    _write_json_atomic(os.path.join(directory, EXIT), outcome)


def _record_supervisor_failure(directory: str) -> None:
    """监护进程自身出错时留下堆栈；没有 exit.json，状态随之判为 lost。"""
    try:
        with open(os.path.join(directory, SUPERVISOR_ERROR), "a", encoding="utf-8") as handle:
            handle.write(traceback.format_exc())
    except Exception:  # noqa: BLE001, S110  进程即将退出，记录失败也无处可报
        pass


# ---------------------------------------------------------------- 进程与文件工具


def _exit_code(status: int) -> int | None:
    if os.WIFEXITED(status):
        return os.WEXITSTATUS(status)
    if os.WIFSIGNALED(status):
        return 128 + os.WTERMSIG(status)
    return None


def _cap_limit(kind: int, value: int) -> None:
    _, hard = resource.getrlimit(kind)
    if hard != resource.RLIM_INFINITY:
        value = min(value, hard)
    resource.setrlimit(kind, (value, value))


def _signal_group(pgid: int, sig: int) -> None:
    try:
        os.killpg(pgid, sig)
    except ProcessLookupError:
        pass


def _group_alive(pgid: int) -> bool:
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _read_stop_reason(directory: str) -> str | None:
    try:
        with open(os.path.join(directory, STOP), "rb") as handle:
            text = handle.read().decode("ascii", "replace").strip()
    except FileNotFoundError:
        return None
    return text if _REASON_PATTERN.fullmatch(text) else "requested"


def _read_json(path: str) -> dict[str, Any] | None:
    try:
        with open(path, "rb") as handle:
            raw = handle.read()
    except FileNotFoundError:
        return None
    try:
        value = json.loads(raw.decode("utf-8"))
    except ValueError:
        raise HelperError(f"状态文件损坏：{path}") from None
    if not isinstance(value, dict):
        raise HelperError(f"状态文件损坏：{path}")
    return value


def _read_pid(path: str) -> int | None:
    """读 PID 或进程组号；缺失、非法或不大于 1（会误伤自身组或 init）时返回 None。"""
    try:
        with open(path, "rb") as handle:
            raw = handle.read()
    except FileNotFoundError:
        return None
    try:
        number = int(raw.strip() or b"0")
    except ValueError:
        return None
    return number if number > 1 else None


def _write_bytes(path: str, data: bytes) -> None:
    with open(path, "wb") as handle:
        handle.write(data)


def _write_bytes_atomic(path: str, data: bytes) -> None:
    """先写同目录临时文件并落盘，再 rename 覆盖：读者要么读不到，要么读到完整内容。"""
    temporary = f"{path}.{os.getpid()}.tmp"
    with open(temporary, "wb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)


def _write_json_atomic(path: str, value: dict[str, Any]) -> None:
    _write_bytes_atomic(path, json.dumps(value).encode("utf-8"))


def _write_all(fd: int, data: bytes) -> None:
    while data:
        written = os.write(fd, data)
        data = data[written:]


def _open_log(path: str) -> int:
    # O_APPEND：命令与它的后台子进程共享描述符写同一个文件，不会互相覆盖。
    return os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)


def _wait_for(predicate: Callable[[], bool], seconds: float) -> bool:
    deadline = time.monotonic() + seconds
    while not predicate():
        if time.monotonic() >= deadline:
            return False
        time.sleep(WAIT_INTERVAL_SECONDS)
    return True


def _emit(fields: dict[str, Any], code: int) -> int:
    payload = {"v": PROTOCOL_VERSION}
    payload.update(fields)
    sys.stdout.write(json.dumps(payload) + "\n")
    sys.stdout.flush()
    return code


def main(argv: list[str] | None = None) -> int:
    # 目录 0755、文件 0644：命令能读自己的日志，但改不了任何命令的状态。
    os.umask(0o022)
    try:
        args = _build_parser().parse_args(argv)
        result = args.handler(os.path.abspath(args.root), args)
    except HelperError as exc:
        return _emit({"ok": False, "error": str(exc)}, 2)
    except Exception as exc:  # noqa: BLE001  I/O 故障与助手缺陷同样只以一行 JSON 报告
        return _emit({"ok": False, "error": f"助手内部错误：{type(exc).__name__}: {exc}"}, 2)
    payload = {"ok": True}
    payload.update(result)
    return _emit(payload, 0)


if __name__ == "__main__":
    sys.exit(main())
