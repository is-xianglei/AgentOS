"""应用开发卷重挂、源码快照与前台命令的独立回归。"""

import ast
import asyncio
import hashlib
import importlib.util
import io
import json
import os
import subprocess
import sys
import zipfile
from collections.abc import Callable
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest

from application import actions, workspace_actions
from application.sandbox_assets import runtime_files
from core.errors import AgentException
from harness.adapters.tools.builtin.glob import GLOB_PROGRAM
from harness.adapters.tools.builtin.grep import GREP_PROGRAM
from harness.app.sandbox_port import SandboxDriver
from harness.domain.sandbox import (
    CommandProgress,
    CommandSpec,
    CommandState,
    ExecResult,
    OutputCursor,
    SandboxFileDenied,
    SandboxFileNotFound,
    SandboxFileTooLarge,
    SandboxMisconfigured,
    SandboxRef,
    SandboxUnavailable,
    SandboxUnsupported,
    SandboxUser,
)

REF = SandboxRef("cube", "test-development")
VERSION = uuid4()
SDK = b"test-sdk"
SDK_HASH = hashlib.sha256(SDK).hexdigest()
PROTECTED = ["deno.json", "vite.config.ts", "src/main.tsx"]


def _source() -> bytes:
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w") as package:
        package.writestr("package.json", "{}")
        package.writestr("src/App.tsx", "initial")
        for name in PROTECTED:
            package.writestr(name, "protected")
    return stream.getvalue()


@pytest.fixture
def helper(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    script = actions.TEMPLATE_ROOT / "development_workspace.py"
    spec = importlib.util.spec_from_file_location("development_workspace", script)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.CONTROL = tmp_path / "trusted"
    module.WORKSPACE = tmp_path / "workspace"
    module.VOLUME = tmp_path / "volume"
    module.MOUNTINFO = tmp_path / "mountinfo"
    module.MOUNTINFO.write_text(f"42 1 0:1 / {module.VOLUME} rw - test test rw\n")
    module.CONTROL.mkdir()
    module.CONTROL.chmod(0o755)
    module.WORKSPACE.mkdir()
    module.VOLUME.mkdir()
    (module.CONTROL / "development_workspace.py").write_bytes(script.read_bytes())
    (module.CONTROL / "application.py").write_bytes(
        (actions.TEMPLATE_ROOT / "application.py").read_bytes()
    )
    template = module._template()
    template.PROTECTED_FILES = module.CONTROL / "protected-files.txt"
    template.PROTECTED_FILES.write_text("\n".join(PROTECTED), encoding="utf-8")
    (module.CONTROL / "runtime-sdk.zip").write_bytes(SDK)
    (module.CONTROL / "source.zip").write_bytes(_source())
    template.install_runtime = Mock()
    module._template = lambda: template
    # 只验证测试目录内的权限位和重挂语义，不切换宿主机用户或写入模板安装目录。
    module.ROOT_UID = os.getuid()
    module.ROOT_GID = os.getgid() + 2
    accounts = {}
    for index, name in enumerate(("agent", "agent-ro")):
        accounts[name] = SimpleNamespace(
            pw_name=name,
            pw_uid=os.getuid() + index + 1,
            pw_gid=os.getgid() + index,
        )
    monkeypatch.setattr(module.pwd, "getpwnam", accounts.__getitem__)
    monkeypatch.setattr(module.os, "getgrouplist", lambda user, gid: [gid])
    monkeypatch.setattr(module.os, "chown", Mock())
    # 只模拟 bind 挂载及其目录身份，保留真实的路径检查和旧目录搬迁。
    samefile = os.path.samefile
    bindings: dict[Path, Path] = {}

    def bind_directory(source: Path, target: Path) -> None:
        assert source.is_dir() and not source.is_symlink()
        assert target.is_dir() and not target.is_symlink()
        assert source.stat().st_mode & 0o777 == 0o775
        assert target.stat().st_mode & 0o777 == 0o755
        assert not any(target.iterdir())
        mount_id = 42 + module._bind_directory.call_count
        with module.MOUNTINFO.open("a", encoding="utf-8") as mounts:
            mounts.write(f"{mount_id} 42 0:2 {source} {target} rw - overlay overlay rw\n")
        bindings[target] = source

    def mounted_samefile(first: Path, second: Path) -> bool:
        return samefile(bindings.get(first, first), bindings.get(second, second))

    module._bind_directory = Mock(side_effect=bind_directory)
    monkeypatch.setattr(module.os.path, "samefile", mounted_samefile)
    return module


@pytest.fixture
def driver(monkeypatch: pytest.MonkeyPatch) -> Mock:
    fake = Mock(spec=SandboxDriver)
    fake.name = "cube"
    fake.capabilities = SimpleNamespace(isolated=True, user_switch=True)
    fake.exec.return_value = ExecResult(0, "", "")
    monkeypatch.setattr(actions, "sdk_archive", lambda version: SDK)
    return fake


def test_workspace_remount_and_duplicate_initialization_preserve_unsaved_files(
    helper: ModuleType,
) -> None:
    helper.prepare(str(VERSION), "1.0.0", True)
    project = helper.WORKSPACE / "application"
    assert project.resolve() == (helper.VOLUME / "draft/project").resolve()
    assert (project / "src/main.tsx").stat().st_mode & 0o777 == 0o444
    assert (project / "src").stat().st_mode & 0o1777 == 0o1775
    assert (project / "src/App.tsx").stat().st_mode & 0o777 == 0o644
    assert (helper.CONTROL / "development_workspace.py").stat().st_mode & 0o777 == 0o444
    assert helper.WORKSPACE.stat().st_mode & 0o022 == 0
    (project / "src/App.tsx").unlink()
    (project / "src/new.ts").write_text("unsaved")
    (helper.CONTROL / "source.zip").write_bytes(_source())
    helper.prepare(str(VERSION), "1.0.0", True)
    project.unlink()
    helper.prepare(str(VERSION), "1.0.0", False)
    assert not (project / "src/App.tsx").exists()
    assert (project / "src/new.ts").read_text() == "unsaved"
    assert helper._template().install_runtime.call_count == 3
    with pytest.raises(RuntimeError, match="版本不符"):
        helper.prepare(str(uuid4()), "1.0.0", True)
    assert (project / "src/new.ts").read_text() == "unsaved"


def test_workspace_rejects_missing_mount_or_uninitialized_volume(helper: ModuleType) -> None:
    with pytest.raises(RuntimeError, match="缺少已初始化"):
        helper.prepare(str(VERSION), "1.0.0", False)
    (helper.VOLUME / "existing").write_text("unknown")
    with pytest.raises(RuntimeError, match="拒绝覆盖"):
        helper.prepare(str(VERSION), "1.0.0", True)
    helper.MOUNTINFO.write_text("")
    with pytest.raises(RuntimeError, match="未挂载"):
        helper.prepare(str(VERSION), "1.0.0", True)
    assert not (helper.VOLUME / "draft").exists()


def test_workspace_binds_only_generated_directories_once(helper: ModuleType) -> None:
    project = helper.VOLUME / "draft/project"
    generated = helper.WORKSPACE / "generated"
    names = {"node_modules", "dist", ".vite", ".deno"}
    assert helper._check_volume() == set()
    helper.prepare(str(VERSION), "1.0.0", True)
    assert helper._check_volume() == names
    helper.prepare(str(VERSION), "1.0.0", False)
    calls = helper._bind_directory.call_args_list
    assert len(calls) == len(names)
    assert {call.args for call in calls} == {(generated / name, project / name) for name in names}
    assert not list(project.parent.glob("previous-*"))


@pytest.fixture
def old_project(helper: ModuleType, monkeypatch: pytest.MonkeyPatch) -> Path:
    """旧实例回收后，卷上保留源码和旧产物。"""
    with monkeypatch.context() as old:
        old.setattr(helper, "_prepare_local_directories", Mock())
        helper.prepare(str(VERSION), "1.0.0", True)
    project = helper.VOLUME / "draft/project"
    (project / "src/App.tsx").write_text("unsaved")
    return project


def test_workspace_remount_moves_old_outputs_without_copying_or_losing_files(
    helper: ModuleType, old_project: Path,
) -> None:
    names = ("node_modules", "dist")
    inodes = {}
    for name in names:
        directory = old_project / name
        directory.mkdir()
        (directory / "keep").write_text(name)
        inodes[name] = directory.stat().st_ino
    helper.prepare(str(VERSION), "1.0.0", False)
    helper.prepare(str(VERSION), "1.0.0", False)
    for name in names:
        (backup,) = old_project.parent.glob(f"previous-{name}-*")
        assert backup.stat().st_ino == inodes[name]
        assert (backup / "keep").read_text() == name
        assert not any((old_project / name).iterdir())
    assert len(list(old_project.parent.glob("previous-*"))) == len(names)
    assert (old_project / "src/App.tsx").read_text() == "unsaved"


@pytest.mark.parametrize("kind", ["file", "symlink"])
def test_workspace_rejects_non_directory_mount_target(
    helper: ModuleType, old_project: Path, kind: str,
) -> None:
    target = old_project / "node_modules"
    if kind == "file":
        target.write_text("keep")
    else:
        target.symlink_to(old_project / "src", target_is_directory=True)
    with pytest.raises(RuntimeError):
        helper.prepare(str(VERSION), "1.0.0", False)
    assert (old_project / "src/App.tsx").read_text() == "unsaved"
    assert not list(old_project.parent.glob("previous-*"))
    if kind == "file":
        assert target.read_text() == "keep"
    else:
        assert target.is_symlink()


@pytest.mark.parametrize(
    "kind",
    ["duplicate", "readonly", "wrong_source", "nested", "extra", "duplicate_root", "readonly_root"],
)
def test_workspace_rejects_untrusted_mounts(
    helper: ModuleType, kind: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    helper.prepare(str(VERSION), "1.0.0", True)
    lines = helper.MOUNTINFO.read_text().splitlines()
    index = 0 if kind.endswith("_root") else -1
    if kind.startswith("duplicate"):
        lines.append(lines[index])
    elif kind.startswith("readonly"):
        lines[index] = lines[index].replace(" rw -", " ro -")
    elif kind == "wrong_source":
        monkeypatch.setattr(helper.os.path, "samefile", lambda source, target: False)
    else:
        name = "node_modules/nested" if kind == "nested" else "src"
        target = helper.VOLUME / "draft/project" / name
        lines.append(f"88 42 0:3 / {target} rw - test test rw")
    helper.MOUNTINFO.write_text("\n".join(lines) + "\n")
    with pytest.raises(RuntimeError):
        helper._check_volume()


def test_workspace_interrupted_mount_recovers_only_unmounted_paths(helper: ModuleType) -> None:
    bind = helper._bind_directory.side_effect

    def interrupt(source: Path, target: Path) -> None:
        if target.name == "dist":
            raise RuntimeError("绑定中断")
        bind(source, target)

    helper._bind_directory.side_effect = interrupt
    with pytest.raises(RuntimeError, match="绑定中断"):
        helper.prepare(str(VERSION), "1.0.0", True)
    assert helper._check_volume() == {"node_modules"}
    assert not (helper.CONTROL / "active-version").exists()
    helper._bind_directory.side_effect = bind
    helper.prepare(str(VERSION), "1.0.0", False)
    assert helper._check_volume() == set(helper.LOCAL_DIRECTORIES)
    targets = [call.args[1].name for call in helper._bind_directory.call_args_list]
    assert targets.count("node_modules") == 1 and targets.count("dist") == 2


def test_workspace_missing_local_mount_blocks_access_and_snapshot(
    initialized: ModuleType, tmp_path: Path,
) -> None:
    lines = initialized.MOUNTINFO.read_text().splitlines()
    initialized.MOUNTINFO.write_text("\n".join(lines[:-1]) + "\n")
    project = initialized.VOLUME / "draft/project"
    with pytest.raises(RuntimeError, match="挂载已丢失"):
        initialized.check_path(project / "src/App.tsx", True)
    output = tmp_path / "snapshot.zip"
    with pytest.raises(RuntimeError, match="挂载已丢失"):
        initialized.snapshot(output)
    assert not output.exists()


def test_juicefs_virtual_files_are_preserved_on_initialization(helper: ModuleType) -> None:
    modes = {".accesslog": 0o400, ".stats": 0o444, ".config": 0o400}
    for name, mode in modes.items():
        path = helper.VOLUME / name
        path.touch()
        path.chmod(mode)
    helper.prepare(str(VERSION), "1.0.0", True)
    for name, mode in modes.items():
        assert (helper.VOLUME / name).stat().st_mode & 0o777 == mode


@pytest.mark.parametrize("kind", ["writable", "symlink", "directory"])
def test_juicefs_reserved_name_cannot_hide_existing_files(helper: ModuleType, kind: str) -> None:
    path = helper.VOLUME / ".config"
    if kind == "writable":
        path.write_text("existing")
    elif kind == "symlink":
        path.symlink_to(helper.MOUNTINFO)
    else:
        path.mkdir()
    with pytest.raises(RuntimeError, match="拒绝覆盖"):
        helper.prepare(str(VERSION), "1.0.0", True)
    assert not (helper.VOLUME / "draft").exists()


def test_workspace_rejects_invalid_protection_on_remount(helper: ModuleType) -> None:
    helper.prepare(str(VERSION), "1.0.0", True)
    protected = helper.WORKSPACE / "application/src/main.tsx"
    protected.chmod(0o644)
    with pytest.raises(RuntimeError, match="保护文件权限"):
        helper.prepare(str(VERSION), "1.0.0", False)
    assert protected.stat().st_mode & 0o777 == 0o644


@pytest.mark.parametrize("kind", ["group", "root", "control"])
def test_workspace_refuses_shared_identity_or_untrusted_control(
    helper: ModuleType, kind: str,
) -> None:
    if kind == "group":
        helper.pwd.getpwnam("agent-ro").pw_gid = helper.pwd.getpwnam("agent").pw_gid
    elif kind == "root":
        helper.pwd.getpwnam("agent").pw_uid = helper.ROOT_UID
    else:
        helper.CONTROL.chmod(0o777)
    with pytest.raises(RuntimeError):
        helper.prepare(str(VERSION), "1.0.0", True)
    assert not (helper.VOLUME / "draft").exists()


@pytest.fixture
def initialized(helper: ModuleType, monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    helper.prepare(str(VERSION), "1.0.0", True)
    monkeypatch.setattr(helper.os, "geteuid", lambda: os.getuid() + 1)
    return helper


@pytest.fixture
def installer(helper: ModuleType) -> Mock:
    """只替换 Deno 进程，保留真实清单和标记文件。"""
    execute = Mock(return_value=SimpleNamespace(returncode=0))
    helper.subprocess = SimpleNamespace(run=execute, DEVNULL=subprocess.DEVNULL)
    return execute


def test_dependency_fingerprint_tracks_only_manifest_files(
    helper: ModuleType, tmp_path: Path,
) -> None:
    project = tmp_path / "project"
    project.mkdir()
    names = ("package.json", "deno.json", "deno.jsonc", "deno.lock", ".npmrc")
    for name in names:
        (project / name).write_bytes(b"{}")
    files, original = helper._dependency_inputs(project)
    assert files == {name: b"{}" for name in names}
    (project / "index.ts").write_text("export const answer = 42")
    assert helper._dependency_inputs(project)[1] == original
    for name in names:
        path = project / name
        path.write_bytes(b"[]")
        assert helper._dependency_inputs(project)[1] != original
        path.write_bytes(b"{}")
    (project / ".npmrc").unlink()
    assert helper._dependency_inputs(project)[1] != original


@pytest.mark.parametrize("offline", [True, False])
def test_dependency_install_stages_only_manifests_and_refreshes_on_changes(
    initialized: ModuleType, installer: Mock, offline: bool,
) -> None:
    project = initialized.VOLUME / "draft/project"
    modules = initialized.WORKSPACE / "generated/node_modules"
    lock = project / "deno.lock"
    lock.write_text("{}")
    (project / "package.json").write_text('{"dependencies":{"react":"19.2.9"}}')

    def install(command: list[str], *, cwd: Path, stdin: int) -> SimpleNamespace:
        expected = ["/usr/local/bin/deno", "install", "--frozen"]
        if offline:
            expected.append("--cached-only")
        assert command == expected
        assert stdin == subprocess.DEVNULL
        assert {p.name for p in cwd.iterdir()} == {
            "package.json", "deno.json", "deno.lock", "node_modules",
        }
        assert (cwd / "node_modules").resolve() == modules.resolve()
        (cwd / "node_modules/.deno").mkdir(exist_ok=True)
        (cwd / "deno.lock").write_text("changed in stage")
        return SimpleNamespace(returncode=0)

    installer.side_effect = install
    assert initialized.dependency_status() == "missing"
    initialized.main(["dependencies", "offline" if offline else "online"])
    assert not installer.call_args.kwargs["cwd"].exists()
    assert lock.read_text() == "{}"
    (project / "src/App.tsx").write_text("edited")
    assert initialized.dependency_status() == "ready"
    lock.write_text('{"version":"5"}')
    assert initialized.dependency_status() == "missing"
    initialized.install_dependencies(offline=offline)
    assert initialized.dependency_status() == "ready"
    assert installer.call_count == 2
    (modules / ".deno").rename(modules / "old-deno")
    assert initialized.dependency_status() == "missing"


def test_successful_zero_dependency_project_does_not_need_repeated_install(
    initialized: ModuleType, installer: Mock,
) -> None:
    initialized.install_dependencies(offline=True)
    assert initialized.dependency_status() == "ready"
    installer.assert_called_once()


@pytest.mark.parametrize("kind", ["marker_link", "marker_hardlink", "store_link"])
def test_dependency_links_cannot_make_cache_ready_or_redirect_installation(
    initialized: ModuleType, installer: Mock, kind: str, tmp_path: Path,
) -> None:
    modules = initialized.WORKSPACE / "generated/node_modules"
    initialized.install_dependencies(offline=True)
    marker = modules / ".agentos-dependencies"
    previous = marker.read_bytes()
    other = tmp_path / "previous"
    if kind == "store_link":
        store = modules / ".deno"
        store.rename(other)
        store.symlink_to(other, target_is_directory=True)
    elif kind == "marker_link":
        marker.rename(other)
        marker.symlink_to(other)
    else:
        other.hardlink_to(marker)
    assert initialized.dependency_status() == "missing"
    if kind == "store_link":
        with pytest.raises(ValueError, match="依赖目录"):
            initialized.install_dependencies(offline=True)
        installer.assert_called_once()
        assert not any(other.iterdir())
    else:
        (initialized.VOLUME / "draft/project/deno.lock").write_text("{}")
        initialized.install_dependencies(offline=True)
        assert not marker.is_symlink() and marker.stat().st_nlink == 1
        assert marker.read_bytes() != previous
        assert other.read_bytes() == previous
        assert initialized.dependency_status() == "ready"


@pytest.mark.parametrize("kind", ["missing", "link", "hardlink", "pipe", "large"])
def test_invalid_dependency_inputs_do_not_run_installer(
    initialized: ModuleType, installer: Mock, kind: str,
) -> None:
    project = initialized.VOLUME / "draft/project"
    manifest = project / "package.json"
    manifest.unlink()
    if kind == "link":
        manifest.symlink_to(project / "src/App.tsx")
    elif kind == "hardlink":
        manifest.hardlink_to(project / "src/App.tsx")
    elif kind == "pipe":
        os.mkfifo(manifest)
    elif kind == "large":
        manifest.write_bytes(b"x" * (initialized.MAX_FILE_BYTES + 1))
    assert initialized.dependency_status() == "invalid"
    with pytest.raises((FileNotFoundError, ValueError)):
        initialized.install_dependencies(offline=True)
    installer.assert_not_called()


def test_dependency_install_never_runs_as_root(helper: ModuleType, installer: Mock) -> None:
    with pytest.raises(PermissionError):
        helper.main(["dependencies", "online"])
    installer.assert_not_called()


def test_failed_install_or_concurrent_edit_invalidates_previous_marker(
    initialized: ModuleType, installer: Mock,
) -> None:
    project = initialized.VOLUME / "draft/project"
    (initialized.WORKSPACE / "generated/node_modules/.deno").mkdir()
    initialized.install_dependencies(offline=True)
    assert initialized.dependency_status() == "ready"
    installer.return_value.returncode = 1
    with pytest.raises(SystemExit) as exit_info:
        initialized.install_dependencies(offline=True)
    assert exit_info.value.code == 15
    assert initialized.dependency_status() == "missing"

    def change_lock(*args: object, **kwargs: object) -> SimpleNamespace:
        (project / "deno.lock").write_text("{}")
        return SimpleNamespace(returncode=0)

    installer.side_effect = change_lock
    with pytest.raises(BlockingIOError, match="清单发生变化"):
        initialized.install_dependencies(offline=True)
    assert initialized.dependency_status() == "missing"
    installer.side_effect = None
    installer.return_value.returncode = 0
    initialized.install_dependencies(offline=True)
    assert initialized.dependency_status() == "ready"


def test_failed_online_install_waits_only_for_unchanged_inputs(
    initialized: ModuleType, installer: Mock, monkeypatch: pytest.MonkeyPatch,
) -> None:
    installer.return_value.returncode = 1
    with pytest.raises(SystemExit):
        initialized.install_dependencies(offline=False)
    assert initialized.dependency_status() == "failed"
    manifest = initialized.VOLUME / "draft/project/package.json"
    manifest.write_bytes(b'{"name":"changed"}')
    assert initialized.dependency_status() == "missing"
    manifest.write_bytes(b"{}")
    marker = initialized.WORKSPACE / "generated/node_modules/.agentos-dependencies"
    retry_at = marker.stat().st_mtime + initialized.DEPENDENCY_RETRY_SECONDS
    monkeypatch.setattr(initialized, "time", SimpleNamespace(time=lambda: retry_at))
    assert initialized.dependency_status() == "missing"
    installer.return_value.returncode = 0
    initialized.install_dependencies(offline=False)
    assert initialized.dependency_status() == "ready"


def test_workspace_snapshot_keeps_source_and_skips_generated_directories(
    initialized: ModuleType, tmp_path: Path,
) -> None:
    project = initialized.WORKSPACE / "application"
    for name in ("node_modules", "dist", ".git", ".vite", ".deno", "src/node_modules"):
        (project / name).mkdir(exist_ok=True)
        (project / name / "skip").write_bytes(b"generated")
    (project / "src/App.tsx").write_text("edited")
    (project / "icon.png").write_bytes(b"\0image")
    output = tmp_path / "snapshot.zip"
    initialized.snapshot(output)
    normalized = actions.normalize_source(output.read_bytes(), _source(), PROTECTED)
    files = actions.read_editable_source(normalized, tuple(PROTECTED))
    assert files == {"package.json": b"{}", "src/App.tsx": b"edited", "icon.png": b"\0image"}


@pytest.mark.parametrize("kind", ["file_link", "dir_link", "hard_link", "large", "missing"])
def test_workspace_snapshot_rejects_unsafe_or_incomplete_files(
    initialized: ModuleType, tmp_path: Path, kind: str,
) -> None:
    project = initialized.WORKSPACE / "application"
    if kind == "file_link":
        (project / "escape").symlink_to(tmp_path / "mountinfo")
    elif kind == "dir_link":
        (project / "escape").symlink_to(tmp_path, target_is_directory=True)
    elif kind == "hard_link":
        (project / "escape").hardlink_to(tmp_path / "mountinfo")
    elif kind == "large":
        (project / "large.ts").write_bytes(b"a" * (actions.MAX_EDITABLE_FILE_BYTES + 1))
    else:
        (project / "package.json").unlink()
    output = tmp_path / "snapshot.zip"
    with pytest.raises(ValueError):
        initialized.snapshot(output)
    assert not output.exists()


def test_workspace_snapshot_refuses_concurrent_edit(
    initialized: ModuleType, tmp_path: Path,
) -> None:
    scan = initialized._scan

    def scan_with_edit(
        project: Path, template: ModuleType, consume: Callable[[str, bytes], None] | None,
    ) -> dict[str, tuple[int, ...]]:
        result = scan(project, template, consume)
        if consume is not None:
            (project / "src/App.tsx").write_text("concurrent")
        return result

    initialized._scan = scan_with_edit
    with pytest.raises(BlockingIOError):
        initialized.snapshot(tmp_path / "snapshot.zip")
    assert not (tmp_path / "snapshot.zip").exists()


def test_digest_hashes_source_names_and_bytes_but_skips_generated_files(
    initialized: ModuleType, tmp_path: Path,
) -> None:
    root = initialized.VOLUME / "draft/project"
    initial = initialized.digest()
    source = root / "src/App.tsx"
    source.touch()
    for name in ("node_modules", "dist", ".git", ".vite", ".deno", "src/node_modules"):
        (root / name).mkdir(exist_ok=True)
        (root / name / "skip").write_bytes(b"generated")
    (root / "empty").mkdir()
    (root / f".agentos-write-{uuid4().hex}.tmp").write_text("pending")
    assert initialized.digest() == initial
    source.write_text("changed")
    updated = initialized.digest()
    assert updated != initial
    moved = source.rename(root / "src/Renamed.tsx")
    assert initialized.digest() not in (initial, updated)
    moved.rename(source)
    source.write_text("initial")
    assert initialized.digest() == initial
    (root / "escape").symlink_to(tmp_path)
    with pytest.raises(ValueError):
        initialized.digest()


def test_digest_driver_uses_fixed_helper_and_never_transfers_files(driver: Mock) -> None:
    driver.exec.return_value = ExecResult(0, SDK_HASH + "\n", "")
    assert asyncio.run(workspace_actions.workspace_digest(driver, REF, timeout=20)) == SDK_HASH
    call = driver.exec.await_args
    assert call.kwargs["run_as"] is None
    assert call.args[1][1:3] == ["-I", "-S"]
    assert call.args[1][-1] == "digest"
    for code in (11, 12, 14):
        driver.exec.return_value = ExecResult(code, "", "internal")
        assert asyncio.run(workspace_actions.workspace_digest(driver, REF, timeout=20)) is None
    for code in (0, 13):
        driver.exec.return_value = ExecResult(code, "invalid", "internal")
        with pytest.raises(SandboxUnavailable):
            asyncio.run(workspace_actions.workspace_digest(driver, REF, timeout=20))
    driver.exec.side_effect = SandboxUnavailable("通信异常")
    with pytest.raises(SandboxUnavailable, match="通信异常"):
        asyncio.run(workspace_actions.workspace_digest(driver, REF, timeout=20))
    driver.read_file.assert_not_awaited()
    driver.write_files.assert_not_awaited()


@pytest.mark.parametrize("source", [None, _source()])
def test_prepare_uses_trusted_scripts_and_only_seeds_new_volume(
    driver: Mock, source: bytes | None,
) -> None:
    pending = workspace_actions.prepare_workspace(
        driver, REF, version_id=VERSION, source=source, sdk_version="1.0.0",
        sdk_hash=SDK_HASH, protected_files=tuple(PROTECTED), timeout=20,
    )
    asyncio.run(pending)
    args = driver.write_files.await_args
    files = {item.path: item.data for item in args.args[1]}
    assert args.kwargs["run_as"] is None
    assert files.get("/opt/agentos/source.zip") == source
    assert files["/opt/agentos/runtime-sdk.zip"] == SDK
    assert files["/opt/agentos/protected-files.txt"].decode().splitlines() == PROTECTED
    command = driver.exec.await_args.args[1]
    assert command[:4] == ["python3", "-I", "-S", "/opt/agentos/development_workspace.py"]
    assert command[-1] == ("restore" if source is None else "initialize")
    ast.parse(files[command[3]], feature_version=(3, 8))


def test_prepare_rejects_wrong_sdk_and_nonisolated_driver(driver: Mock) -> None:
    async def prepare() -> None:
        await workspace_actions.prepare_workspace(
            driver, REF, version_id=VERSION, source=None, sdk_version="1.0.0",
            sdk_hash="bad", protected_files=tuple(PROTECTED), timeout=10,
        )

    with pytest.raises(SandboxMisconfigured):
        asyncio.run(prepare())
    driver.capabilities.isolated = False
    with pytest.raises(SandboxUnsupported):
        asyncio.run(prepare())
    driver.write_files.assert_not_awaited()


@pytest.mark.parametrize(
    "names",
    [(), ("../private",), ("src/app\nother",), ("/absolute",), ("src//app",), ("src", "src")],
)
def test_bad_protection_manifest_is_rejected_before_upload(names: tuple[str, ...]) -> None:
    with pytest.raises(SandboxMisconfigured, match="保护"):
        runtime_files("1.0.0", SDK_HASH, names)


def test_transitional_sdk_uses_original_package_at_runtime_path() -> None:
    original_hash = "67c86b114284bf157740804becd0627d975c813330eee072c53385749fdf71c6"
    protected = tuple(PROTECTED)
    with pytest.raises(SandboxMisconfigured, match="不匹配"):
        runtime_files("1.1.0", original_hash, protected)
    driver = Mock(spec=SandboxDriver)
    driver.name = "cube"
    driver.capabilities = SimpleNamespace(isolated=True, user_switch=True)
    driver.exec.return_value = ExecResult(0, "", "")
    pending = workspace_actions.prepare_workspace(
        driver, REF, version_id=VERSION, source=None, sdk_version="1.0.1",
        sdk_hash=original_hash, protected_files=protected, timeout=20,
    )
    asyncio.run(pending)
    files = {item.path: item.data for item in driver.write_files.await_args.args[1]}
    assert hashlib.sha256(files["/opt/agentos/runtime-sdk.zip"]).hexdigest() == original_hash
    assert driver.exec.await_args.args[1][-2:] == ["1.1.0", "restore"]


@pytest.mark.parametrize("status", ["ready", "missing", "invalid", "failed"])
def test_workspace_status_accepts_only_known_helper_states(driver: Mock, status: str) -> None:
    driver.exec.return_value = ExecResult(0, f"{status}\n", "")
    assert asyncio.run(workspace_actions.workspace_status(driver, REF, timeout=12)) == status
    command = ["python3", "-I", "-S", "/opt/agentos/development_workspace.py", "status"]
    driver.exec.assert_awaited_once_with(
        REF, command, run_as=None, cwd="/", deadline_seconds=12,
    )


def test_legacy_helper_requires_confirmation_that_generated_directory_is_absent(
    driver: Mock,
) -> None:
    driver.exec.side_effect = [ExecResult(12, "", ""), ExecResult(0, "", "")]
    assert asyncio.run(workspace_actions.workspace_status(driver, REF, timeout=15)) == "legacy"
    _, probe = driver.exec.await_args_list
    assert probe.args == (REF, ["test", "!", "-e", "/workspace/generated"])
    assert probe.kwargs == {"run_as": None, "cwd": "/", "deadline_seconds": 15}


@pytest.mark.parametrize("code", [0, 12, 13])
def test_unknown_or_failed_status_cannot_be_mistaken_for_legacy_helper(
    driver: Mock, code: int,
) -> None:
    driver.exec.side_effect = [ExecResult(code, "legacy", "internal"), ExecResult(1, "", "")]
    with pytest.raises(SandboxUnavailable, match="无法核对") as caught:
        asyncio.run(workspace_actions.workspace_status(driver, REF, timeout=15))
    assert "internal" not in str(caught.value)
    assert driver.exec.await_count == (2 if code == 12 else 1)


@pytest.mark.parametrize(
    "offline,state,exit_code,expected",
    [
        (True, CommandState.EXITED, 0, True),
        (False, CommandState.EXITED, 0, True),
        (False, CommandState.EXITED, 15, False),
        (True, CommandState.TIMED_OUT, None, False),
    ],
)
def test_prepare_dependencies_uses_monitored_agent_command_and_cleans_up(
    driver: Mock, offline: bool, state: CommandState, exit_code: int | None, expected: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    def start(ref: SandboxRef, spec: CommandSpec) -> CommandProgress:
        assert ref == REF
        mode = "offline" if offline else "online"
        helper = "/opt/agentos/development_workspace.py"
        assert spec.script == f"python3 -I -S {helper} dependencies {mode}"
        assert spec.run_as == SandboxUser.AGENT
        assert spec.cwd == "/" and spec.timeout_seconds == 600
        progress = CommandProgress(
            spec.command_id, state, exit_code, "private output", "private error", OutputCursor(),
        )
        driver.poll_command.return_value = progress
        return progress

    driver.start_command.side_effect = start
    pending = workspace_actions.prepare_dependencies(driver, REF, offline=offline, timeout=600)
    assert asyncio.run(pending) is expected
    assert driver.exec.await_args.args[1][-2:] == ["cleanup", "agent"]
    driver.start_command.assert_awaited_once()
    driver.poll_command.assert_awaited_once()
    assert "private output" not in caplog.text and "private error" not in caplog.text


def test_prepare_dependencies_propagates_uncertain_command_state(driver: Mock) -> None:
    driver.start_command.side_effect = SandboxUnavailable("通信异常")
    pending = workspace_actions.prepare_dependencies(driver, REF, offline=False, timeout=600)
    with pytest.raises(SandboxUnavailable, match="通信异常"):
        asyncio.run(pending)
    command_id = driver.start_command.await_args.args[1].command_id
    driver.stop_command.assert_awaited_once_with(REF, command_id, reason="turn_cancelled")


def test_snapshot_driver_reads_as_agent_and_removes_temporary_zip(driver: Mock) -> None:
    driver.read_file.return_value = _source()
    data = asyncio.run(workspace_actions.snapshot_workspace(driver, REF, timeout=30))
    assert data == driver.read_file.return_value
    snapshot, discard = driver.exec.await_args_list
    assert snapshot.kwargs["run_as"] is discard.kwargs["run_as"] is None
    read = driver.read_file.await_args
    assert read.kwargs == {"run_as": SandboxUser.AGENT, "max_bytes": actions.MAX_SOURCE_BYTES}
    expected = f"/opt/agentos/workspace-input/{snapshot.args[1][-1]}.zip"
    assert read.args[1] == discard.args[1][-1] == expected


@pytest.mark.parametrize("code, status", [(11, 409), (12, 422)])
def test_failed_snapshot_does_not_read_partial_files(driver: Mock, code: int, status: int) -> None:
    driver.exec.return_value = ExecResult(code, "", "internal")
    with pytest.raises(AgentException) as caught:
        asyncio.run(workspace_actions.snapshot_workspace(driver, REF, timeout=30))
    assert caught.value.status_code == status
    assert "internal" not in str(caught.value)
    driver.read_file.assert_not_awaited()


@pytest.fixture
def command(driver: Mock) -> CommandSpec:
    spec = CommandSpec(uuid4(), "echo ok", "/workspace/application", SandboxUser.AGENT, 5)
    progress = CommandProgress(
        spec.command_id, CommandState.EXITED, 0, "output", "", OutputCursor(stdout=6),
    )
    driver.start_command.return_value = progress
    driver.poll_command.return_value = progress
    return spec


def test_foreground_command_cleans_children_before_return(
    driver: Mock, command: CommandSpec,
) -> None:
    pending = workspace_actions.run_workspace_command(driver, REF, command, output_limit=4)
    view = asyncio.run(pending)
    assert not view.background and view.exit_code == 0
    assert view.stdout == "tput" and view.omitted_bytes == 2
    cleanup = driver.exec.await_args
    assert cleanup.args[1][-2:] == ["cleanup", "agent"]
    assert cleanup.args[1][1:3] == ["-I", "-S"]
    assert cleanup.kwargs["cwd"] == "/"


def _mock_identity(helper: ModuleType, user: str) -> Mock:
    """模拟 Linux 用户切换，测试中禁用真实进程和身份操作。"""
    account = helper.pwd.getpwnam(user)
    system = Mock()
    system.geteuid.return_value = helper.ROOT_UID
    system.getresuid.return_value = (account.pw_uid,) * 3
    system.getresgid.return_value = (account.pw_gid,) * 3
    system.getgroups.return_value = []
    helper.os = system
    return system


@pytest.mark.parametrize(
    "command,user,operation",
    [
        ("check", "agent-ro", "check_path"),
        ("status", "agent", "dependency_status"),
        ("write", "agent", "write"),
        ("digest", "agent", "digest"),
        ("snapshot", "agent", "snapshot"),
    ],
)
def test_helper_drops_privileges_before_project_access(
    helper: ModuleType, command: str, user: str, operation: str,
) -> None:
    account = helper.pwd.getpwnam(user)
    system = _mock_identity(helper, user)

    def verify(*args: object) -> str:
        system.setgroups.assert_called_once_with([])
        system.setgid.assert_called_once_with(account.pw_gid)
        system.setuid.assert_called_once_with(account.pw_uid)
        system.getresuid.assert_called_once()
        system.getresgid.assert_called_once()
        return SDK_HASH

    target = Mock(side_effect=verify)
    setattr(helper, operation, target)
    helper.main([command, uuid4().hex, "read", "hash"])
    target.assert_called_once()


@pytest.mark.parametrize("kind", ["uid", "gid", "groups", "denied"])
def test_helper_refuses_source_access_if_privilege_drop_fails(
    helper: ModuleType, kind: str,
) -> None:
    system = _mock_identity(helper, "agent")
    if kind == "uid":
        system.getresuid.return_value = (helper.ROOT_UID,) * 3
    elif kind == "gid":
        system.getresgid.return_value = (helper.ROOT_GID,) * 3
    elif kind == "groups":
        system.getgroups.return_value = [helper.ROOT_GID]
    else:
        system.setuid.side_effect = PermissionError("未授权")
    helper.snapshot = Mock()
    with pytest.raises(PermissionError):
        helper.main(["snapshot", uuid4().hex])
    helper.snapshot.assert_not_called()


def test_discard_only_removes_private_temporary_files(helper: ModuleType) -> None:
    inbox = helper.CONTROL / "workspace-input"
    inbox.mkdir()
    staged = inbox / uuid4().hex
    staged.write_bytes(b"partial")
    system = _mock_identity(helper, "agent")
    helper.main(["discard", str(staged)])
    assert not staged.exists()
    system.setuid.assert_called_once_with(helper.pwd.getpwnam("agent").pw_uid)
    for other in (helper.MOUNTINFO, helper.CONTROL / "application.py", inbox / "unexpected"):
        with pytest.raises(ValueError):
            helper.main(["discard", str(other)])
    assert helper.MOUNTINFO.exists()
    assert (helper.CONTROL / "application.py").exists()


def test_cleanup_drops_privileges_and_only_targets_live_agent_processes(
    helper: ModuleType, tmp_path: Path,
) -> None:
    account = helper.pwd.getpwnam("agent")
    proc = tmp_path / "proc"
    proc.mkdir()
    system = _mock_identity(helper, "agent")
    system.getpid.return_value = 42
    helper.Path = Mock(return_value=proc)
    child = proc / "55"
    for pid, uid, state in (
        ("1", helper.ROOT_UID, "S"),
        ("42", account.pw_uid, "R"),
        ("55", account.pw_uid, "S"),
        ("56", account.pw_uid, "Z"),
    ):
        process = proc / pid
        process.mkdir()
        (process / "status").write_text(f"Uid:\t{uid}\t{uid}\nState:\t{state}\n")

    def stop(pid: int, sig: int) -> None:
        system.setgroups.assert_called_once_with([])
        system.setgid.assert_called_once_with(account.pw_gid)
        system.setuid.assert_called_once_with(account.pw_uid)
        assert pid == 55 and sig == helper.signal.SIGKILL
        (child / "status").write_text(f"Uid:\t{account.pw_uid}\nState:\tZ\n")

    system.kill.side_effect = stop
    helper.cleanup("agent")
    system.kill.assert_called_once_with(55, helper.signal.SIGKILL)


def test_foreground_command_propagates_cleanup_failure(driver: Mock, command: CommandSpec) -> None:
    driver.exec.return_value = ExecResult(13, "", "internal")
    with pytest.raises(SandboxUnavailable, match="后台进程"):
        asyncio.run(workspace_actions.run_workspace_command(driver, REF, command, output_limit=16))
    driver.poll_command.assert_not_awaited()


def test_foreground_command_requests_stop_on_cancellation(
    driver: Mock, command: CommandSpec,
) -> None:
    driver.start_command.side_effect = asyncio.CancelledError
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(workspace_actions.run_workspace_command(driver, REF, command, output_limit=16))
    driver.stop_command.assert_awaited_once_with(REF, command.command_id, reason="turn_cancelled")


def test_workspace_path_checks_parents_type_and_write_policy(
    initialized: ModuleType, tmp_path: Path,
) -> None:
    project = initialized.VOLUME / "draft/project"
    initialized.check_path(project, False)
    initialized.check_path(project / "src", False)
    initialized.check_path(project / "src/App.tsx", True)
    initialized.check_path(project / "src/main.tsx", False)
    initialized.check_path(project / "new/files/child.tsx", True)
    with pytest.raises(FileNotFoundError):
        initialized.check_path(project / "new/files/child.tsx", False)
    with pytest.raises(ValueError, match="保护文件"):
        initialized.check_path(project / "src/main.tsx", True)
    (project / "linked").symlink_to(tmp_path, target_is_directory=True)
    (project / "linked-file").symlink_to(tmp_path / "mountinfo")
    os.mkfifo(project / "pipe")
    for path in ("linked/other", "linked-file", "pipe", "../version", "node_modules/a", "dist"):
        for write in (False, True):
            with pytest.raises(ValueError):
                initialized.check_path(project / path, write)
    with pytest.raises(ValueError):
        initialized.check_path(tmp_path / "mountinfo", False)


def test_workspace_path_driver_uses_fixed_helper(driver: Mock) -> None:
    target = f"{workspace_actions.WORKSPACE_PROJECT}/src/App.tsx"
    for code, expected in ((14, SandboxFileNotFound), (12, SandboxFileDenied)):
        driver.exec.return_value = ExecResult(code, "", "")
        pending = workspace_actions.check_workspace_path(
            driver, REF, target, write=False, timeout=12
        )
        with pytest.raises(expected):
            asyncio.run(pending)
        check = driver.exec.await_args
        assert check.kwargs["run_as"] is None
        assert check.args[1][-3:] == ["check", target, "read"]


def test_workspace_atomic_write_creates_directories_and_replaces_existing(
    initialized: ModuleType,
) -> None:
    project = initialized.VOLUME / "draft/project"
    inbox = initialized.CONTROL / "workspace-input"
    assert inbox.stat().st_mode & 0o777 == 0o770
    token = uuid4().hex
    staged = inbox / token
    for data in (b"new\x00content", b""):
        staged.write_bytes(data)
        for name in ("src/App.tsx", "src/new/sub/file.tsx"):
            target = project / name
            previous = target.stat().st_ino if target.exists() else None
            initialized.write(target, token, hashlib.sha256(data).hexdigest())
            assert target.read_bytes() == data
            assert target.stat().st_mode & 0o777 == 0o644
            assert target.stat().st_ino != previous
            assert not list(target.parent.glob(".agentos-write-*.tmp"))
    assert (project / "src/new/sub").stat().st_mode & 0o777 == 0o755
    assert (project / "src").stat().st_mode & 0o1777 == 0o1775


def test_workspace_failed_write_preserves_original(
    initialized: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    project = initialized.VOLUME / "draft/project"
    target = project / "src/App.tsx"
    before = target.stat().st_ino
    token = uuid4().hex
    data = b"partial"
    digest = hashlib.sha256(data).hexdigest()
    (initialized.CONTROL / "workspace-input" / token).write_bytes(data)
    (project / "linked").symlink_to(tmp_path, target_is_directory=True)
    for name in ("src/main.tsx", "linked/new", "../version", "node_modules/a"):
        with pytest.raises(ValueError):
            initialized.write(project / name, token, digest)
    assert not (tmp_path / "new").exists()
    with pytest.raises(RuntimeError, match="上传不完整"):
        initialized.write(target, token, "incorrect")
    monkeypatch.setattr(initialized.os, "fsync", Mock(side_effect=OSError("同步失败")))
    with pytest.raises(OSError, match="同步失败"):
        initialized.write(target, token, digest)
    assert target.read_bytes() == b"initial"
    assert target.stat().st_ino == before
    assert not list(target.parent.glob(".agentos-write-*.tmp"))


@pytest.mark.parametrize("code", [0, 12, 13])
def test_workspace_driver_stages_file_as_agent_and_cleans_up(driver: Mock, code: int) -> None:
    driver.exec.side_effect = [ExecResult(code, "", "internal"), ExecResult(0, "", "")]
    target = f"{workspace_actions.WORKSPACE_PROJECT}/src/App.tsx"
    data = b"new"
    pending = workspace_actions.write_workspace_file(driver, REF, target, data, timeout=10)
    if code:
        with pytest.raises(SandboxFileDenied if code == 12 else SandboxUnavailable) as caught:
            asyncio.run(pending)
        assert "internal" not in str(caught.value)
    else:
        asyncio.run(pending)
    upload = driver.write_files.await_args
    write, discard = driver.exec.await_args_list
    assert upload.kwargs["run_as"] == SandboxUser.AGENT
    assert write.kwargs["run_as"] is discard.kwargs["run_as"] is None
    (staged,) = upload.args[1]
    assert staged.path == discard.args[1][-1] and staged.data == data
    assert Path(staged.path).parent == Path("/opt/agentos/workspace-input")
    assert write.args[1][1:3] == ["-I", "-S"]
    digest = hashlib.sha256(data).hexdigest()
    assert write.args[1][-4:] == ["write", target, Path(staged.path).name, digest]


def test_workspace_driver_refuses_oversized_upload(driver: Mock) -> None:
    target = f"{workspace_actions.WORKSPACE_PROJECT}/src/App.tsx"
    data = b"x" * (actions.MAX_EDITABLE_FILE_BYTES + 1)
    with pytest.raises(SandboxFileTooLarge):
        asyncio.run(workspace_actions.write_workspace_file(driver, REF, target, data, timeout=10))
    driver.write_files.assert_not_awaited()
    driver.exec.assert_not_awaited()


def _run_search(root: Path, program: str, *args: str) -> dict[str, object]:
    command = [sys.executable, "-I", "-S", "-c", program, *args]
    result = subprocess.run(command, cwd=root, check=True, capture_output=True, timeout=10)
    return json.loads(result.stdout)


def _grep_request(path: str, glob: str = "**/*") -> str:
    request = {
        "path": path,
        "pattern": "needle",
        "case_sensitive": True,
        "glob_pattern": glob,
        "max_results": 50,
        "context_lines": 0,
    }
    return json.dumps(request)


def test_workspace_abandoned_write_skipped_but_user_tmp_included(
    initialized: ModuleType, tmp_path: Path,
) -> None:
    root = initialized.VOLUME / "draft/project"
    pending = root / "src" / f".agentos-write-{uuid4().hex}.tmp"
    pending.write_text("needle")
    (root / "src/user.tmp").write_text("needle")
    with pytest.raises(ValueError, match="临时文件"):
        initialized.check_path(pending, True)
    package = tmp_path / "source.zip"
    initialized.snapshot(package)
    with zipfile.ZipFile(package) as archive:
        assert f"src/{pending.name}" not in archive.namelist()
        assert archive.read("src/user.tmp") == b"needle"
    glob = _run_search(root, GLOB_PROGRAM, ".", "**/*.tmp", "10", str(root))
    assert glob == {"total": 1, "matches": ["src/user.tmp"]}
    grep = _run_search(root, GREP_PROGRAM, _grep_request("."), str(root))
    assert grep["results"] == ["src/user.tmp:1:needle"]


def test_workspace_search_skips_dependencies_links_and_special_files(tmp_path: Path) -> None:
    root = tmp_path / "project"
    root.mkdir()
    (root / "main.tsx").write_text("needle")
    folders = ("src", "src/nested", "node_modules", ".git", ".deno", "dist", "src/node_modules")
    for folder in folders:
        (root / folder).mkdir()
        (root / folder / "x.tsx").write_text("needle")
    (tmp_path / "outside.tsx").write_text("needle")
    (root / "linked.tsx").symlink_to(tmp_path / "outside.tsx")
    (root / "linked").symlink_to(tmp_path, target_is_directory=True)
    (root / "hard.tsx").hardlink_to(tmp_path / "outside.tsx")
    os.mkfifo(root / "pipe.tsx")
    names = ["main.tsx", "src/nested/x.tsx", "src/x.tsx"]
    glob = _run_search(root, GLOB_PROGRAM, ".", "**/*.tsx", "20", str(root))
    assert glob == {"matches": names, "total": 3}
    matches = _run_search(root, GLOB_PROGRAM, "src", "*.tsx", "20", str(root))
    assert matches == {"matches": ["src/x.tsx"], "total": 1}
    grep = _run_search(root, GREP_PROGRAM, _grep_request("/workspace/application"), str(root))
    assert sorted(grep["results"]) == [f"{item}:1:needle" for item in names]
    grep = _run_search(root, GREP_PROGRAM, _grep_request("src/x.tsx"), str(root))
    assert grep["results"] == ["src/x.tsx:1:needle"]
    for base, mask in (("linked", "*"), (str(tmp_path), "*"), (".", "../*"), ("node_modules", "*")):
        assert "error" in _run_search(root, GLOB_PROGRAM, base, mask, "20", str(root))
        assert "error" in _run_search(root, GREP_PROGRAM, _grep_request(base, mask), str(root))


def test_search_without_application_keeps_absolute_paths(tmp_path: Path) -> None:
    file = tmp_path / "main.ts"
    file.write_text("needle")
    glob = _run_search(tmp_path, GLOB_PROGRAM, ".", "*.ts", "20")
    assert glob == {"matches": [str(file.resolve())], "total": 1}
    grep = _run_search(tmp_path, GREP_PROGRAM, _grep_request("."))
    assert grep["results"] == [f"{file.resolve()}:1:needle"]
