"""命令助手 agentos-cmd：以子进程在临时目录里运行，覆盖分离启动、幂等、游标、超时、超限与停止。"""

from __future__ import annotations

import ast
import base64
import importlib.util
import json
import os
import pwd
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

HELPER = (
    Path(__file__).resolve().parents[1]
    / "harness"
    / "adapters"
    / "sandbox"
    / "helper"
    / "agentos_cmd.py"
)
TERMINAL = {"exited", "killed", "timed_out"}
CHILD_PATH = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
# bash 自己会补的变量，不算从助手环境泄漏进来的。
BASH_OWN_VARS = {"PWD", "OLDPWD", "SHLVL", "_"}


def _b64(data: str | bytes) -> str:
    raw = data.encode("utf-8") if isinstance(data, str) else data
    return base64.b64encode(raw).decode("ascii")


def _stream(info: dict[str, Any], name: str) -> bytes:
    return base64.b64decode(info[f"{name}_b64"])


def _wait_until(predicate, timeout: float = 5.0, interval: float = 0.05) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline, "等待条件超时"
        time.sleep(interval)


def _pid_gone(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    return False


class Helper:
    """以子进程调用助手，并核对「一行 JSON、带协议版本」的输出契约。"""

    def __init__(self, root: Path, workdir: Path, python: str = sys.executable) -> None:
        self.root = root
        self.workdir = workdir
        self.python = python

    def call(self, *args: str, env: dict[str, str] | None = None) -> tuple[int, dict[str, Any]]:
        proc = subprocess.run(
            [self.python, str(HELPER), "--root", str(self.root), *args],
            capture_output=True,
            timeout=30,
            env=env,
            check=False,
        )
        lines = proc.stdout.decode("utf-8").splitlines()
        assert len(lines) == 1, (proc.stdout, proc.stderr)
        payload = json.loads(lines[0])
        assert payload["v"] == 1
        return proc.returncode, payload

    def ok(self, *args: str, env: dict[str, str] | None = None) -> dict[str, Any]:
        code, payload = self.call(*args, env=env)
        assert code == 0 and payload["ok"] is True, payload
        return payload

    def start(
        self,
        script: str | bytes,
        *,
        command_id: str | None = None,
        timeout: float = 30,
        cwd: Path | str | None = None,
        extra: tuple[str, ...] = (),
        env: dict[str, str] | None = None,
    ) -> tuple[str, dict[str, Any]]:
        command_id = command_id or str(uuid.uuid4())
        payload = self.ok(
            "start",
            "--id",
            command_id,
            "--cwd",
            str(cwd or self.workdir),
            "--timeout",
            str(timeout),
            "--script-b64",
            _b64(script),
            *extra,
            env=env,
        )
        return command_id, payload

    def inspect(self, command_id: str) -> dict[str, Any]:
        return self.ok("inspect", "--id", command_id)

    def poll(
        self,
        command_id: str,
        out: int = 0,
        err: int = 0,
        max_bytes: int = 1 << 20,
        tail: bool = False,
    ) -> dict[str, Any]:
        args = ["poll", "--id", command_id, "--out", str(out), "--err", str(err)]
        args += ["--max-bytes", str(max_bytes)]
        if tail:
            args.append("--tail")
        return self.ok(*args)

    def wait_terminal(self, command_id: str, timeout: float = 10.0) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        while True:
            info = self.inspect(command_id)
            if info["state"] in TERMINAL:
                return info
            assert time.monotonic() < deadline, info
            time.sleep(0.05)

    def stop_all(self) -> None:
        if not self.root.exists():
            return
        for info in self.ok("list")["commands"]:
            if info["state"] == "running":
                self.call("stop", "--id", info["id"])


@pytest.fixture
def helper(tmp_path: Path) -> Iterator[Helper]:
    workdir = tmp_path / "work"
    workdir.mkdir()
    instance = Helper(tmp_path / "cmd", workdir)
    yield instance
    # 收尾：停掉用例遗留的运行中命令，不让 sleep 之类的进程活过测试。
    instance.stop_all()


def test_start_returns_while_command_keeps_running(helper: Helper) -> None:
    began = time.monotonic()
    command_id, started = helper.start("sleep 30")
    assert time.monotonic() - began < 1.5
    assert started["exists"] is True and started["state"] == "running"
    assert started["exit_code"] is None and started["finished_at"] is None
    assert isinstance(started["started_at"], float)

    pgid = int((helper.root / command_id / "pgid").read_text())
    os.killpg(pgid, 0)  # 进程组仍在
    assert helper.inspect(command_id)["state"] == "running"

    stopped = helper.ok("stop", "--id", command_id)
    assert stopped["state"] == "killed" and stopped["reason"] == "requested"
    assert stopped["exit_code"] in (128 + signal.SIGTERM, 128 + signal.SIGKILL)
    assert (helper.root / command_id / "stop").read_text().strip() == "requested"
    _wait_until(lambda: _group_gone(pgid))


def _group_gone(pgid: int) -> bool:
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return True
    return False


def test_start_is_idempotent(helper: Helper) -> None:
    command_id, first = helper.start("echo run >> count.txt")
    _, second = helper.start("echo second >> count.txt", command_id=command_id)
    assert second["id"] == command_id and second["exists"] is True
    assert second["started_at"] == first["started_at"]

    finished = helper.wait_terminal(command_id)
    assert finished["state"] == "exited" and finished["exit_code"] == 0
    _, again = helper.start("echo third >> count.txt", command_id=command_id)
    assert again == finished
    assert (helper.workdir / "count.txt").read_text() == "run\n"
    assert (helper.root / command_id / "script.sh").read_text() == "echo run >> count.txt"


def test_concurrent_starts_claim_once(helper: Helper) -> None:
    command_id = str(uuid.uuid4())
    argv = [
        sys.executable,
        str(HELPER),
        "--root",
        str(helper.root),
        "start",
        "--id",
        command_id,
        "--cwd",
        str(helper.workdir),
        "--timeout",
        "30",
        "--script-b64",
        _b64("echo run >> count.txt"),
    ]
    racers = [
        subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE) for _ in range(4)
    ]
    for racer in racers:
        out, _ = racer.communicate(timeout=30)
        payload = json.loads(out)
        assert racer.returncode == 0 and payload["ok"] is True
        assert payload["state"] in {"running", "exited"}  # 落败方不会把启动中的命令报成 lost
    helper.wait_terminal(command_id)
    assert (helper.workdir / "count.txt").read_text() == "run\n"


def test_poll_head_and_tail_cursors(helper: Helper) -> None:
    command_id, _ = helper.start("printf 0123456789; printf abcdef >&2")
    helper.wait_terminal(command_id)

    head = helper.poll(command_id, max_bytes=4)
    assert _stream(head, "stdout") == b"0123" and _stream(head, "stderr") == b"abcd"
    assert (head["stdout_offset"], head["stdout_size"], head["stdout_omitted"]) == (4, 10, 0)
    assert (head["stderr_offset"], head["stderr_size"], head["stderr_omitted"]) == (4, 6, 0)

    rest = helper.poll(command_id, out=4, err=4, max_bytes=100)
    assert _stream(rest, "stdout") == b"456789" and rest["stdout_offset"] == 10
    assert _stream(rest, "stderr") == b"ef" and rest["stderr_offset"] == 6

    tail = helper.poll(command_id, out=2, max_bytes=3, tail=True)
    assert _stream(tail, "stdout") == b"789"
    assert (tail["stdout_offset"], tail["stdout_omitted"]) == (10, 5)
    assert _stream(tail, "stderr") == b"def" and tail["stderr_omitted"] == 3

    near_end = helper.poll(command_id, out=8, max_bytes=5, tail=True)
    assert _stream(near_end, "stdout") == b"89" and near_end["stdout_omitted"] == 0

    beyond = helper.poll(command_id, out=100, err=100, max_bytes=100)
    assert _stream(beyond, "stdout") == b"" and beyond["stdout_offset"] == 10
    assert beyond["stderr_offset"] == 6

    status_only = helper.poll(command_id, out=3, max_bytes=0)
    assert _stream(status_only, "stdout") == b"" and status_only["stdout_offset"] == 3
    assert status_only["state"] == "exited" and status_only["exit_code"] == 0


def test_poll_trims_incomplete_utf8_while_running(helper: Helper) -> None:
    # 「你」= E4 BD A0：只写出前两个字节后挂起。
    command_id, _ = helper.start("printf 'ab\\344\\275'; sleep 30")
    _wait_until(lambda: helper.poll(command_id, max_bytes=0)["stdout_size"] == 4)

    running = helper.poll(command_id)
    assert running["state"] == "running"
    assert _stream(running, "stdout") == b"ab" and running["stdout_offset"] == 2

    helper.ok("stop", "--id", command_id)
    finished = helper.poll(command_id, out=2)
    assert finished["state"] == "killed"
    assert _stream(finished, "stdout") == b"\xe4\xbd" and finished["stdout_offset"] == 4


def test_poll_keeps_character_boundaries_after_exit(helper: Helper) -> None:
    command_id, _ = helper.start("printf '\\344\\275\\240\\345\\245\\275'")  # 你好
    helper.wait_terminal(command_id)

    head = helper.poll(command_id, max_bytes=4)
    assert _stream(head, "stdout") == "你".encode() and head["stdout_offset"] == 3

    # limit 小于一个字符：照常返回原始字节，游标必须前进。
    tiny = helper.poll(command_id, max_bytes=2)
    assert _stream(tiny, "stdout") == b"\xe4\xbd" and tiny["stdout_offset"] == 2

    tail = helper.poll(command_id, max_bytes=4, tail=True)
    assert _stream(tail, "stdout") == "好".encode()
    assert (tail["stdout_offset"], tail["stdout_omitted"]) == (6, 3)


def test_timeout_kills_whole_process_group(helper: Helper) -> None:
    command_id, _ = helper.start("sleep 30 & echo $! > bg.pid; sleep 30", timeout=0.5)
    finished = helper.wait_terminal(command_id)
    assert finished["state"] == "timed_out" and finished["reason"] == "timeout"
    assert isinstance(finished["exit_code"], int)

    background = int((helper.workdir / "bg.pid").read_text())
    _wait_until(lambda: _pid_gone(background))


def test_timeout_escalates_to_sigkill(helper: Helper) -> None:
    # 忽略 SIGTERM 的整组（忽略态会被后台子进程继承）：宽限期过后必须 SIGKILL。
    command_id, _ = helper.start(
        "trap '' TERM; sleep 30 & echo $! > bg.pid; sleep 30",
        timeout=0.2,
    )
    finished = helper.wait_terminal(command_id, timeout=15)
    assert finished["state"] == "timed_out" and finished["reason"] == "timeout"
    assert finished["exit_code"] == 128 + signal.SIGKILL
    background = int((helper.workdir / "bg.pid").read_text())
    _wait_until(lambda: _pid_gone(background))


def test_normal_exit_leaves_background_processes(helper: Helper) -> None:
    command_id, _ = helper.start("sleep 30 & echo $! > bg.pid; exit 0")
    finished = helper.wait_terminal(command_id)
    assert finished["state"] == "exited" and finished["exit_code"] == 0
    background = int((helper.workdir / "bg.pid").read_text())
    try:
        os.kill(background, 0)  # 正常退出不清理组内的后台进程
    finally:
        os.kill(background, signal.SIGKILL)


def test_output_limit_kills_command(helper: Helper) -> None:
    command_id, _ = helper.start(
        "while :; do echo 0123456789abcdef; done",
        extra=("--log-max-bytes", "1000"),
    )
    finished = helper.wait_terminal(command_id)
    assert finished["state"] == "killed" and finished["reason"] == "output_limit"
    assert helper.poll(command_id, max_bytes=0)["stdout_size"] > 1000


def test_stop_on_finished_command_has_no_side_effect(helper: Helper) -> None:
    command_id, _ = helper.start("exit 0")
    helper.wait_terminal(command_id)
    directory = helper.root / command_id
    before = sorted(path.name for path in directory.iterdir())
    exit_bytes = (directory / "exit.json").read_bytes()

    stopped = helper.ok("stop", "--id", command_id)
    assert stopped["state"] == "exited" and stopped["reason"] is None
    assert sorted(path.name for path in directory.iterdir()) == before
    assert (directory / "exit.json").read_bytes() == exit_bytes

    missing = helper.ok("stop", "--id", str(uuid.uuid4()))
    assert missing["exists"] is False and missing["state"] is None


def test_stop_twice_keeps_first_result(helper: Helper) -> None:
    command_id, _ = helper.start("sleep 30")
    first = helper.ok("stop", "--id", command_id, "--reason", "session_closed")
    assert first["state"] == "killed" and first["reason"] == "session_closed"
    assert helper.ok("stop", "--id", command_id) == first


def test_exit_json_and_state_layout(helper: Helper) -> None:
    command_id, _ = helper.start("echo out; echo err >&2; exit 3", timeout=7)
    finished = helper.wait_terminal(command_id)
    assert finished["state"] == "exited" and finished["exit_code"] == 3
    assert finished["reason"] is None and finished["finished_at"] >= finished["started_at"]

    directory = helper.root / command_id
    outcome = json.loads((directory / "exit.json").read_text())
    assert set(outcome) == {"state", "exit_code", "reason", "finished_at"}
    assert outcome["state"] == "exited" and outcome["exit_code"] == 3

    spec = json.loads((directory / "spec.json").read_text())
    assert spec == {
        "cwd": str(helper.workdir),
        "run_as": None,
        "timeout": 7.0,
        "has_stdin": False,
        "log_max_bytes": 64 * 1024 * 1024,
        "created_at": finished["started_at"],
    }
    names = {path.name for path in directory.iterdir()}
    assert names == {
        "spec.json",
        "script.sh",
        "supervisor.pid",
        "pgid",
        "stdout",
        "stderr",
        "exit.json",
    }
    assert stat.S_IMODE(directory.stat().st_mode) == 0o755
    for name in names:
        assert stat.S_IMODE((directory / name).stat().st_mode) == 0o644, name
    assert (directory / "stdout").read_bytes() == b"out\n"
    assert (directory / "stderr").read_bytes() == b"err\n"


def test_stdin_passthrough(helper: Helper) -> None:
    command_id, _ = helper.start("cat; cat >&2 < /dev/null", extra=("--stdin-b64", _b64("hi\n")))
    helper.wait_terminal(command_id)
    assert _stream(helper.poll(command_id), "stdout") == b"hi\n"
    assert (helper.root / command_id / "stdin").read_bytes() == b"hi\n"

    without, _ = helper.start("cat")
    helper.wait_terminal(without)
    assert _stream(helper.poll(without), "stdout") == b""


def test_environment_is_whitelisted(helper: Helper) -> None:
    secret = "agentos-secret-" + uuid.uuid4().hex
    env = dict(os.environ, AGENTOS_TEST_SECRET=secret)
    command_id, _ = helper.start(
        "env",
        extra=("--env-b64", _b64(json.dumps({"FOO": "bar baz"}))),
        env=env,
    )
    helper.wait_terminal(command_id)
    output = _stream(helper.poll(command_id), "stdout").decode("utf-8")
    assert secret not in output

    seen = dict(line.split("=", 1) for line in output.splitlines())
    assert set(seen) - BASH_OWN_VARS == {"PATH", "LANG", "HOME", "USER", "FOO"}
    me = pwd.getpwuid(os.geteuid())
    assert seen["PATH"] == CHILD_PATH and seen["LANG"] == "C.UTF-8"
    assert seen["HOME"] == me.pw_dir and seen["USER"] == me.pw_name
    assert seen["FOO"] == "bar baz"
    assert "FOO" not in (helper.root / command_id / "spec.json").read_text()


def test_spawn_failure_is_reported_as_exit(helper: Helper, tmp_path: Path) -> None:
    command_id, _ = helper.start("echo never", cwd=tmp_path / "missing")
    finished = helper.wait_terminal(command_id)
    assert finished["state"] == "exited" and finished["exit_code"] == 126
    stderr = _stream(helper.poll(command_id), "stderr").decode("utf-8")
    assert "进入工作目录" in stderr and "missing" in stderr


@pytest.mark.parametrize(
    "args",
    [
        ("inspect", "--id", "../etc"),
        ("inspect", "--id", str(uuid.uuid4()).upper()),
        ("inspect", "--id", "not-a-uuid"),
        ("poll", "--id", str(uuid.uuid4()), "--out", "-1", "--max-bytes", "1"),
        ("start", "--id", str(uuid.uuid4()), "--cwd", "/", "--timeout", "1", "--script-b64", "@@"),
        ("start", "--id", str(uuid.uuid4()), "--cwd", "rel", "--timeout", "1", "--script-b64", ""),
        ("start", "--id", str(uuid.uuid4()), "--cwd", "/", "--timeout", "0", "--script-b64", ""),
        ("stop", "--id", str(uuid.uuid4()), "--reason", "Bad Reason"),
        ("bogus",),
        (),
    ],
)
def test_invalid_arguments_are_helper_errors(helper: Helper, args: tuple[str, ...]) -> None:
    code, payload = helper.call(*args)
    assert code == 2
    assert payload["ok"] is False and payload["error"]
    assert not helper.root.exists() or not any(helper.root.iterdir())


def test_lost_when_supervisor_is_gone(helper: Helper) -> None:
    probe = subprocess.Popen(["true"])
    probe.wait()
    dead_pid = probe.pid

    helper.root.mkdir()
    orphan = str(uuid.uuid4())
    directory = helper.root / orphan
    directory.mkdir()
    spec = {
        "cwd": "/",
        "run_as": None,
        "timeout": 5,
        "has_stdin": False,
        "log_max_bytes": 100,
        "created_at": time.time() - 100,
    }
    (directory / "spec.json").write_text(json.dumps(spec))
    (directory / "supervisor.pid").write_text(f"{dead_pid}\n")
    (directory / "pgid").write_text(f"{dead_pid}\n")
    info = helper.inspect(orphan)
    assert info["state"] == "lost" and info["exists"] is True

    # lost 的进程组号不可信：stop 不发信号、不留标记。
    assert helper.ok("stop", "--id", orphan)["state"] == "lost"
    assert not (directory / "stop").exists()

    half_claimed = str(uuid.uuid4())
    (helper.root / half_claimed).mkdir()
    assert helper.inspect(half_claimed)["state"] == "running"  # 占位后的启动宽限期内
    old = time.time() - 100
    os.utime(helper.root / half_claimed, (old, old))
    assert helper.inspect(half_claimed)["state"] == "lost"


def test_list_and_gc(helper: Helper) -> None:
    quick = [helper.start("true")[0] for _ in range(2)]
    slow, _ = helper.start("sleep 30")
    for command_id in quick:
        helper.wait_terminal(command_id)
    (helper.root / "not-a-command").mkdir()

    listed = {info["id"]: info["state"] for info in helper.ok("list")["commands"]}
    assert listed == {quick[0]: "exited", quick[1]: "exited", slow: "running"}

    assert helper.ok("gc", "--older-than", "3600")["removed"] == []
    removed = helper.ok("gc", "--older-than", "0")["removed"]
    assert sorted(removed) == sorted(quick)
    assert [info["id"] for info in helper.ok("list")["commands"]] == [slow]
    assert helper.inspect(quick[0])["exists"] is False


def test_list_on_missing_root(tmp_path: Path) -> None:
    lonely = Helper(tmp_path / "nowhere", tmp_path)
    assert lonely.ok("list")["commands"] == []
    assert lonely.ok("gc", "--older-than", "0")["removed"] == []


@pytest.mark.skipif(os.geteuid() == 0, reason="需要以非 root 身份运行")
def test_run_as_other_user_requires_root(helper: Helper) -> None:
    other = "root" if pwd.getpwuid(os.geteuid()).pw_name != "root" else "nobody"
    command_id = str(uuid.uuid4())
    base = ("start", "--id", command_id, "--cwd", "/", "--timeout", "5", "--script-b64", _b64("id"))
    code, payload = helper.call(*base, "--run-as", other)
    assert code == 2 and payload["ok"] is False
    code, payload = helper.call(*base, "--run-as", "agentos-no-such-user")
    assert code == 2 and payload["ok"] is False
    assert not (helper.root / command_id).exists()  # 占位之前就拒绝

    me = pwd.getpwuid(os.geteuid()).pw_name
    helper.start("id -un", command_id=command_id, extra=("--run-as", me))
    helper.wait_terminal(command_id)
    assert _stream(helper.poll(command_id), "stdout").decode().strip() == me
    spec = json.loads((helper.root / command_id / "spec.json").read_text())
    assert spec["run_as"] == me


@pytest.mark.skipif(os.geteuid() != 0, reason="切换用户需要 root")
def test_run_as_switches_user_and_limits() -> None:
    # 状态目录要让目标用户能读到 script.sh：放在全员可进入的临时目录。
    root = Path(tempfile.mkdtemp())
    root.chmod(0o755)
    try:
        instance = Helper(root / "cmd", Path("/"))
        nobody = pwd.getpwnam("nobody")
        command_id, _ = instance.start(
            'id -u; id -g; ulimit -u; ulimit -n; echo "$HOME $USER"',
            extra=("--run-as", "nobody"),
        )
        instance.wait_terminal(command_id)
        lines = _stream(instance.poll(command_id), "stdout").decode().split("\n")
        assert lines[:4] == [str(nobody.pw_uid), str(nobody.pw_gid), "512", "4096"]
        assert lines[4] == f"{nobody.pw_dir} nobody"

        # 工作目录在降权之后进入：root 能进、nobody 进不去的目录必须失败。
        private = root / "private"
        private.mkdir(mode=0o700)
        denied, _ = instance.start("pwd", cwd=private, extra=("--run-as", "nobody"))
        finished = instance.wait_terminal(denied)
        assert finished["exit_code"] == 126
        assert "进入工作目录" in _stream(instance.poll(denied), "stderr").decode()
    finally:
        shutil.rmtree(root, ignore_errors=True)


def test_helper_source_is_portable() -> None:
    source = HELPER.read_text(encoding="utf-8")
    assert source.startswith("#!/usr/bin/env python3\n")
    assert "from __future__ import annotations" in source
    tree = ast.parse(source, feature_version=(3, 8))
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0 and node.module is not None
            imported.add(node.module.split(".")[0])
    assert imported <= set(sys.stdlib_module_names)


def _load_helper_module():
    spec = importlib.util.spec_from_file_location("agentos_cmd_under_test", HELPER)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(
    ("data", "expected"),
    [
        (b"", 0),
        (b"abc", 3),
        ("你".encode(), 3),
        ("你".encode()[:2], 0),
        (b"a" + "你".encode()[:1], 1),
        (b"a" + "😀".encode()[:3], 1),
        (b"a" + "😀".encode(), 5),
        (b"\x80\x80\x80\x80", 4),
        (b"a\xff", 2),
    ],
)
def test_complete_utf8_length(data: bytes, expected: int) -> None:
    assert _load_helper_module()._complete_utf8_length(data) == expected


def _older_python() -> str | None:
    candidate = "/usr/bin/python3"
    if not os.path.exists(candidate):
        return None
    probe = subprocess.run(
        [candidate, "-c", "import sys; print(sys.version_info[1])"],
        capture_output=True,
        text=True,
        check=False,
    )
    if probe.returncode != 0 or int(probe.stdout) >= sys.version_info[1]:
        return None
    return candidate


def test_runs_under_older_python(tmp_path: Path) -> None:
    python = _older_python()
    if python is None:
        pytest.skip("本机没有更旧的 /usr/bin/python3")
    instance = Helper(tmp_path / "cmd", tmp_path, python=python)
    command_id, _ = instance.start("printf hi; exit 4")
    finished = instance.wait_terminal(command_id)
    assert finished["state"] == "exited" and finished["exit_code"] == 4
    assert _stream(instance.poll(command_id), "stdout") == b"hi"
