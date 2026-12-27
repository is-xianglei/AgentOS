#!/usr/bin/env python3
"""Cube 应用开发卷的初始化、源码快照和前台命令收尾。仅依赖 Python 3.8+ 标准库。"""

from __future__ import annotations

import hashlib
import importlib.util
import os
import pwd
import re
import signal
import stat
import subprocess
import sys
import tempfile
import time
import zipfile
from collections.abc import Callable
from pathlib import Path
from types import ModuleType
from uuid import UUID, uuid4

CONTROL = Path("/opt/agentos")
WORKSPACE = Path("/workspace")
VOLUME = Path("/mnt/agentos")
MOUNTINFO = Path("/proc/self/mountinfo")
ROOT_UID = 0
ROOT_GID = 0
MAX_FILE_BYTES = 2 * 1024 * 1024
SKIP_ROOT = {"dist", ".deno", ".vite", "application_dict"}
SKIP_ANYWHERE = {"node_modules", ".git"}
LOCAL_DIRECTORIES = ("node_modules", "dist", ".vite", ".deno")
DEPENDENCY_FILES = ("package.json", "deno.json", "deno.jsonc", "deno.lock", ".npmrc")
DEPENDENCY_RETRY_SECONDS = 60
JUICEFS_SYSTEM_FILES = {".accesslog": 0o400, ".stats": 0o444, ".config": 0o400}
PENDING_WRITE = re.compile(r"\.agentos-write-[0-9a-f]{32}\.tmp")


def _template() -> ModuleType:
    # 只加载服务端写在镜像管理目录的脚本，不能从工程中导入模块。
    spec = importlib.util.spec_from_file_location("workspace_template", CONTROL / "application.py")
    if spec is None or spec.loader is None:
        raise RuntimeError("找不到应用模板脚本")
    template = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(template)
    return template


def _check_volume() -> set[str]:
    """卷下只允许本实例管理的四个挂载，目录名和实际设备、inode 都必须匹配。"""
    mounted = False
    local = set()
    project = VOLUME / "draft/project"
    for line in MOUNTINFO.read_text(encoding="utf-8").splitlines():
        fields = line.split()
        if fields[4] == str(VOLUME):
            if mounted or "rw" not in fields[5].split(","):
                raise RuntimeError("应用持久卷重复挂载或不可写")
            mounted = True
        elif fields[4].startswith(str(VOLUME) + "/"):
            target = Path(fields[4])
            name = target.name
            source = WORKSPACE / "generated" / name
            if (
                target.parent != project
                or name not in LOCAL_DIRECTORIES
                or name in local
                or "rw" not in fields[5].split(",")
                or not stat.S_ISDIR(source.lstat().st_mode)
                or not stat.S_ISDIR(target.lstat().st_mode)
                or not os.path.samefile(source, target)
            ):
                raise RuntimeError("应用卷包含额外挂载或生成目录挂载不符")
            local.add(name)
    if not mounted or not stat.S_ISDIR(VOLUME.lstat().st_mode):
        raise RuntimeError("应用持久卷未挂载或不可写")
    return local


def _bind_directory(source: Path, target: Path) -> None:
    result = subprocess.run(
        ["/usr/bin/mount", "--bind", str(source), str(target)],
        env={"PATH": "/usr/bin:/bin"},
        check=False,
        stdin=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    if result.returncode:
        raise RuntimeError("无法绑定沙箱本地生成目录")


def _prepare_local_directories(draft: Path, group: int, mounted: set[str]) -> None:
    """只在独占初始化时绑定本地盘。旧卷上已有产物整目录移出源码树，保留供核对。"""
    generated = WORKSPACE / "generated"
    if not os.path.lexists(generated):
        generated.mkdir()
        generated.chmod(0o755)
    _check_directory(generated, 0o755)
    for name in LOCAL_DIRECTORIES:
        source = generated / name
        target = draft / "project" / name
        if not os.path.lexists(source):
            source.mkdir()
            os.chown(source, ROOT_UID, group)
            source.chmod(0o775)
        _check_directory(source, 0o775, group)
        if name in mounted:
            continue
        if os.path.lexists(target):
            info = target.lstat()
            if not stat.S_ISDIR(info.st_mode):
                raise RuntimeError("生成目录不能是文件或链接")
            if info.st_uid != ROOT_UID or any(target.iterdir()):
                target.rename(draft / f"previous-{name}-{uuid4().hex}")
        # 底层占位目录禁止普通用户写入，防止挂载丢失后向卷内写入依赖。
        if not os.path.lexists(target):
            target.mkdir()
            target.chmod(0o755)
        _check_directory(target, 0o755)
        _bind_directory(source, target)
    if _check_volume() != set(LOCAL_DIRECTORIES):
        raise RuntimeError("沙箱本地生成目录挂载不完整")


def _check_directory(directory: Path, mode: int, group: int | None = None) -> None:
    info = directory.lstat()
    if (
        not stat.S_ISDIR(info.st_mode)
        or info.st_uid != ROOT_UID
        or stat.S_IMODE(info.st_mode) != mode
        or (group is not None and info.st_gid != group)
    ):
        raise RuntimeError("应用目录权限不符")


def _check_protected_file(path: Path) -> None:
    info = path.lstat()
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_uid != ROOT_UID
        or stat.S_IMODE(info.st_mode) != 0o444
        or info.st_nlink != 1
    ):
        raise RuntimeError("应用保护文件权限不符")


def _verify_draft(draft: Path, version: str, group: int, template: ModuleType) -> None:
    _check_directory(draft, 0o755)
    marker = draft / "version"
    _check_protected_file(marker)
    if marker.stat().st_size != len(version) or marker.read_bytes() != version.encode("ascii"):
        raise RuntimeError("持久卷与草稿版本不符")
    project = draft / "project"
    _check_directory(project, 0o1775, group)
    for name in template.protected_names():
        path = project / name
        # 逐层检查，确认父目录不可替换后才访问子项。
        for parent in reversed(Path(name).parents):
            if parent != Path("."):
                _check_directory(project / parent, 0o1775, group)
        _check_protected_file(path)


def _drop_privileges(user: str) -> pwd.struct_passwd:
    """通过可信入口启动后，先清空附加组和管理身份，再处理任何工程路径。"""
    if os.geteuid() != ROOT_UID or user not in {"agent", "agent-ro"}:
        raise PermissionError("无效的开发沙箱身份")
    if sys.platform != "linux":
        raise PermissionError("开发沙箱仅支持在 Linux 上校验降权后的身份")
    account = pwd.getpwnam(user)
    if account.pw_uid == ROOT_UID or account.pw_gid == ROOT_GID:
        raise PermissionError("应用沙箱用户不能使用管理身份")
    os.setgroups([])
    os.setgid(account.pw_gid)
    os.setuid(account.pw_uid)
    if (
        os.getresuid() != (account.pw_uid,) * 3
        or os.getresgid() != (account.pw_gid,) * 3
        or os.getgroups()
    ):
        raise PermissionError("开发沙箱降权失败")
    return account


def prepare(version: str, sdk_version: str, initialize: bool) -> None:
    if os.geteuid() != ROOT_UID:
        raise PermissionError("开发卷初始化需要管理身份")
    mounted = _check_volume()
    for directory in (CONTROL.parent, CONTROL):
        info = directory.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != ROOT_UID or info.st_mode & 0o022:
            raise RuntimeError("开发沙箱管理目录不受保护")
    version = str(UUID(version))
    template = _template()
    agent = pwd.getpwnam("agent")
    reader = pwd.getpwnam("agent-ro")
    if (
        reader.pw_uid == agent.pw_uid
        or ROOT_UID in (agent.pw_uid, reader.pw_uid)
        or ROOT_GID in (agent.pw_gid, reader.pw_gid)
        or agent.pw_gid in os.getgrouplist("agent-ro", reader.pw_gid)
    ):
        raise RuntimeError("开发沙箱读写身份未隔离")
    template.install_runtime(sdk_version)
    draft = VOLUME / "draft"
    source = CONTROL / "source.zip"
    if not os.path.lexists(draft):
        if not initialize:
            raise RuntimeError("开发卷缺少已初始化的草稿")
        for entry in VOLUME.iterdir():
            if entry.name == "lost+found" or entry.name.startswith(".agentos-init-"):
                continue
            # JuiceFS 空卷也会展示这三个虚拟文件，只核对元数据，不打开管理文件。
            if entry.name in JUICEFS_SYSTEM_FILES:
                info = entry.lstat()
                if (
                    stat.S_ISREG(info.st_mode)
                    and info.st_uid == ROOT_UID
                    and stat.S_IMODE(info.st_mode) == JUICEFS_SYSTEM_FILES[entry.name]
                ):
                    continue
            raise RuntimeError("拒绝覆盖非空开发卷")
        os.chown(VOLUME, ROOT_UID, ROOT_GID)
        VOLUME.chmod(0o755)
        _check_directory(VOLUME, 0o755)
        # 只在私有临时目录里解压。版本标记和工程一起原子发布，中断重试不覆盖已编辑内容。
        with tempfile.TemporaryDirectory(dir=VOLUME, prefix=".agentos-init-") as temporary:
            stage = Path(temporary) / "draft"
            stage.mkdir()
            stage.chmod(0o755)
            project = stage / "project"
            template.restore(source, project)
            template.protect(project, agent.pw_uid, agent.pw_gid)
            marker = stage / "version"
            marker.write_text(version, encoding="ascii")
            marker.chmod(0o444)
            _verify_draft(stage, version, agent.pw_gid, template)
            stage.rename(draft)
    _check_directory(VOLUME, 0o755)
    _verify_draft(draft, version, agent.pw_gid, template)
    source.unlink(missing_ok=True)
    inbox = CONTROL / "workspace-input"
    inbox.mkdir(mode=0o700, exist_ok=True)
    if not stat.S_ISDIR(inbox.lstat().st_mode):
        raise RuntimeError("应用文件暂存目录无效")
    os.chown(inbox, ROOT_UID, agent.pw_gid)
    inbox.chmod(0o770)
    _check_directory(inbox, 0o770, agent.pw_gid)
    if not stat.S_ISDIR(WORKSPACE.lstat().st_mode):
        raise RuntimeError("应用工作目录无效")
    os.chown(WORKSPACE, ROOT_UID, ROOT_GID)
    WORKSPACE.chmod(0o755)
    _check_directory(WORKSPACE, 0o755)
    _prepare_local_directories(draft, agent.pw_gid, mounted)
    link = WORKSPACE / "application"
    if not os.path.lexists(link):
        link.symlink_to(draft / "project", target_is_directory=True)
    if link.lstat().st_uid != ROOT_UID or os.readlink(link) != str(draft / "project"):
        raise RuntimeError("应用工程入口不正确")
    active = CONTROL / "active-version"
    if not active.exists():
        active.write_text(version, encoding="ascii")
    elif active.read_text(encoding="ascii") != version:
        raise RuntimeError("开发沙箱已关联其他草稿")
    for path in (
        active,
        CONTROL / "application.py",
        CONTROL / "development_workspace.py",
        template.PROTECTED_FILES,
    ):
        path.chmod(0o444)


def _active_project(template: ModuleType) -> Path:
    draft = VOLUME / "draft"
    try:
        if _check_volume() != set(LOCAL_DIRECTORIES):
            raise RuntimeError("沙箱本地生成目录挂载已丢失")
        _check_directory(VOLUME, 0o755)
        version = (CONTROL / "active-version").read_text(encoding="ascii")
        _verify_draft(draft, version, pwd.getpwnam("agent").pw_gid, template)
    except FileNotFoundError as exc:
        raise RuntimeError("应用开发卷的版本标记或保护文件已丢失") from exc
    return draft / "project"


def _dependency_inputs(project: Path) -> tuple[dict[str, bytes], str]:
    """仅以 agent 读取清单。即使工程正在修复，也不能跟随链接或阻塞在特殊文件上。"""
    files = {}
    digest = hashlib.sha256()
    for name in DEPENDENCY_FILES:
        path = project / name
        try:
            info = path.lstat()
        except FileNotFoundError:
            if name == "package.json":
                raise
            continue
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("依赖清单必须是独立普通文件")
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            data = stream.read(MAX_FILE_BYTES + 1)
        if len(data) > MAX_FILE_BYTES:
            raise ValueError("依赖清单超过限制")
        files[name] = data
        digest.update(name.encode("ascii"))
        digest.update(len(data).to_bytes(8, "big"))
        digest.update(data)
    return files, digest.hexdigest()


def dependency_status() -> str:
    """标记只优化开发沙箱内的重复安装，正式构建始终从源码重新安装。"""
    project = _active_project(_template())
    try:
        _, digest = _dependency_inputs(project)
    except (ValueError, OSError):
        return "invalid"
    modules = WORKSPACE / "generated/node_modules"
    marker = modules / ".agentos-dependencies"
    try:
        info = marker.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            return "missing"
        fd = os.open(marker, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            value = stream.read(len(digest) + 2)
        if (
            value == b"!" + digest.encode("ascii")
            and 0 <= time.time() - info.st_mtime < DEPENDENCY_RETRY_SECONDS
        ):
            return "failed"
        if value == digest.encode("ascii") and stat.S_ISDIR((modules / ".deno").lstat().st_mode):
            return "ready"
    except OSError:
        return "missing"
    return "missing"


def _mark_dependencies(marker: Path, digest: str, *, failed: bool) -> None:
    """标记仅存在于本地盘，写坏或被删除时下次重新准备。"""
    with tempfile.NamedTemporaryFile(dir=marker.parent, delete=False) as pending:
        if failed:
            pending.write(b"!")
        pending.write(digest.encode("ascii"))
    os.replace(pending.name, marker)


def install_dependencies(offline: bool) -> None:
    """在本地临时副本中冻结安装，不运行工程任务，也不允许安装器改写源码卷。"""
    if os.geteuid() == ROOT_UID or os.geteuid() != pwd.getpwnam("agent").pw_uid:
        raise PermissionError("安装依赖需要 agent 身份")
    project = _active_project(_template())
    files, digest = _dependency_inputs(project)
    modules = WORKSPACE / "generated/node_modules"
    marker = modules / ".agentos-dependencies"
    marker.unlink(missing_ok=True)
    store = modules / ".deno"
    if os.path.lexists(store) and not stat.S_ISDIR(store.lstat().st_mode):
        raise ValueError("依赖目录不能是链接或文件")
    command = ["/usr/local/bin/deno", "install", "--frozen"]
    if offline:
        command.append("--cached-only")
    with tempfile.TemporaryDirectory() as temporary:
        stage = Path(temporary)
        for name, data in files.items():
            (stage / name).write_bytes(data)
        (stage / "node_modules").symlink_to(modules, target_is_directory=True)
        result = subprocess.run(command, cwd=stage, stdin=subprocess.DEVNULL, check=False)
        if result.returncode:
            # 离线未命中不影响联网补齐。联网失败后，避免排查期间每条 Bash 都等待同一次下载。
            if not offline:
                _mark_dependencies(marker, digest, failed=True)
            raise SystemExit(15)
    if _dependency_inputs(project)[1] != digest:
        raise BlockingIOError("准备依赖期间清单发生变化")
    # 空工程安装成功时 Deno 不一定创建存储目录，仍需能识别其后续丢失。
    store.mkdir(exist_ok=True)
    _mark_dependencies(marker, digest, failed=False)


def check_path(path: Path, write: bool) -> None:
    """文件服务另行打开目标，调用方须让校验和读写共享同一次独占访问。"""
    if os.geteuid() == ROOT_UID:
        raise PermissionError("文件检查不能使用管理身份")
    template = _template()
    project = _active_project(template)
    relative = path.relative_to(project)
    if not relative.parts and not write:
        return
    template.check_path(relative.as_posix())
    if relative.parts[0] in SKIP_ROOT:
        raise ValueError("不能直接访问构建产物")
    if any(PENDING_WRITE.fullmatch(part) for part in relative.parts):
        raise ValueError("不能直接访问写入临时文件")
    current = project
    for component in relative.parts:
        current = current / component
        try:
            info = current.lstat()
        except FileNotFoundError:
            if write:
                return
            raise
        if stat.S_ISDIR(info.st_mode) and (not write or current != path):
            continue
        if current != path or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("应用文件路径不允许链接、特殊文件或无效的父目录")
        if write and not (info.st_mode & stat.S_IWUSR):
            raise ValueError("不能修改应用保护文件")


def _open_parent(project: Path, relative: Path) -> int:
    """从不可替换的工程根逐级打开父目录，返回的描述符由调用方关闭。"""
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    parent = os.open(project, flags)
    try:
        for component in relative.parts[:-1]:
            try:
                child = os.open(component, flags, dir_fd=parent)
            except FileNotFoundError:
                os.mkdir(component, mode=0o755, dir_fd=parent)
                child = os.open(component, flags, dir_fd=parent)
                try:
                    os.fchmod(child, 0o755)
                except OSError:
                    os.close(child)
                    raise
            os.close(parent)
            parent = child
        return parent
    except BaseException:
        os.close(parent)
        raise


def write(path: Path, token: str, digest: str) -> None:
    """只替换完整写入且同步成功的临时文件。中途退出留下的文件不进入快照。"""
    agent = pwd.getpwnam("agent")
    if os.geteuid() == ROOT_UID or os.geteuid() != agent.pw_uid:
        raise PermissionError("写入源码需要 agent 身份")
    check_path(path, True)
    inbox = CONTROL / "workspace-input"
    _check_directory(inbox, 0o770, agent.pw_gid)
    staged = inbox / UUID(token).hex
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(staged, flags), "rb") as source:
        info = os.fstat(source.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > MAX_FILE_BYTES:
            raise ValueError("应用暂存文件无效")
        data = source.read(MAX_FILE_BYTES + 1)
        if len(data) != info.st_size or hashlib.sha256(data).hexdigest() != digest:
            raise RuntimeError("应用文件上传不完整")

    project = VOLUME / "draft/project"
    parent = _open_parent(project, path.relative_to(project))
    pending = ".agentos-write-" + uuid4().hex + ".tmp"
    try:
        flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW
        fd = os.open(pending, flags, 0o600, dir_fd=parent)
        try:
            with os.fdopen(fd, "wb") as output:
                output.write(data)
                output.flush()
                os.fchmod(fd, 0o644)
                os.fsync(fd)
            os.replace(pending, path.name, src_dir_fd=parent, dst_dir_fd=parent)
        except BaseException:
            os.unlink(pending, dir_fd=parent)
            raise
    finally:
        os.close(parent)


def _revision(info: os.stat_result) -> tuple[int, ...]:
    """同名替换、原地修改和目录项变化都要使本次快照失效。"""
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _scan_error(error: OSError) -> None:
    """fwalk 默认跳过访问失败的目录，保存时必须拒绝不完整的快照。"""
    raise error


def _scan(
    project: Path, template: ModuleType, consume: Callable[[str, bytes], None] | None,
) -> dict[str, tuple[int, ...]]:
    manifest = {}
    total = 0
    count = 0
    for root, directories, files, directory_fd in os.fwalk(project, onerror=_scan_error):
        relative = Path(root).relative_to(project)
        manifest[str(relative)] = _revision(os.fstat(directory_fd))
        for name in directories.copy():
            info = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
            if not stat.S_ISDIR(info.st_mode):
                raise ValueError("源码中禁止目录符号链接")
            if name in SKIP_ANYWHERE or (not relative.parts and name in SKIP_ROOT):
                directories.remove(name)
            elif not relative.parts and name == "package.json":
                raise ValueError("package.json 必须是文件")
        directories.sort()
        for name in sorted(files):
            path = (relative / name).as_posix()
            template.check_path(path)
            if path in SKIP_ROOT:
                raise ValueError("不能使用构建目录作为文件名")
            info = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise ValueError("只允许普通源码文件")
            if PENDING_WRITE.fullmatch(name):
                continue
            total += info.st_size
            count += 1
            if (
                info.st_size > MAX_FILE_BYTES
                or count > template.MAX_FILES
                or total > template.MAX_EXPANDED_BYTES
            ):
                raise ValueError("应用源码超过限制")
            manifest[path] = _revision(info)
            if consume is None:
                continue
            # 在已打开的父目录中取文件，不跟随替换进来的链接，也不阻塞于管道。
            flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
            fd = os.open(name, flags, dir_fd=directory_fd)
            with os.fdopen(fd, "rb") as stream:
                if _revision(os.fstat(fd)) != manifest[path]:
                    raise BlockingIOError("快照期间源码被替换")
                data = stream.read(info.st_size + 1)
                if len(data) != info.st_size or _revision(os.fstat(fd)) != manifest[path]:
                    raise BlockingIOError("快照期间源码被修改")
            consume(path, data)
    if "package.json" not in manifest:
        raise ValueError("工程缺少 package.json")
    return manifest


def _read_sources(template: ModuleType, consume: Callable[[str, bytes], None]) -> None:
    agent = pwd.getpwnam("agent")
    if os.geteuid() != agent.pw_uid or os.geteuid() == ROOT_UID:
        raise PermissionError("读取源码需要 agent 身份")
    project = _active_project(template)
    manifest = _scan(project, template, consume)
    if manifest != _scan(project, template, None):
        raise BlockingIOError("快照期间工程发生变化")


def digest() -> str:
    """与快照按同一顺序扫描，长度前缀保证路径与文件内容的边界明确。"""
    checksum = hashlib.sha256()

    def add(path: str, data: bytes) -> None:
        name = path.encode("utf-8")
        checksum.update(len(name).to_bytes(4, "big"))
        checksum.update(name)
        checksum.update(len(data).to_bytes(8, "big"))
        checksum.update(data)

    _read_sources(_template(), add)
    return checksum.hexdigest()


def snapshot(output: Path) -> None:
    template = _template()

    def add(path: str, data: bytes) -> None:
        entry = zipfile.ZipInfo(path)
        archive.writestr(entry, data, compress_type=zipfile.ZIP_DEFLATED)

    with tempfile.TemporaryDirectory(dir=output.parent) as temporary:
        package = Path(temporary) / "source.zip"
        with zipfile.ZipFile(package, "x") as archive:
            _read_sources(template, add)
        if package.stat().st_size > template.MAX_ZIP_BYTES:
            raise ValueError("应用源码 ZIP 超过限制")
        package.replace(output)


def cleanup(user: str) -> None:
    """专属沙箱内串行执行命令，交还写权限前清理已脱离原进程组的子进程。"""
    account = _drop_privileges(user)
    deadline = time.monotonic() + 3
    while True:
        found = False
        for entry in Path("/proc").iterdir():
            if not entry.name.isdecimal() or int(entry.name) == os.getpid():
                continue
            try:
                # 关掉内存转储的进程可能显示为 root 属主，按内核报告的实际 UID 判断。
                status = (entry / "status").read_bytes().splitlines()
                fields = {}
                for line in status:
                    key, _, value = line.partition(b":")
                    if key in {b"Uid", b"State"}:
                        fields[key] = value.split()[0]
                if int(fields[b"Uid"]) != account.pw_uid or fields[b"State"] == b"Z":
                    continue
                found = True
                os.kill(int(entry.name), signal.SIGKILL)
            except (FileNotFoundError, ProcessLookupError):
                continue
        if not found:
            return
        if time.monotonic() >= deadline:
            raise RuntimeError("应用后台进程尚未退出")
        time.sleep(0.05)


def main(args: list[str]) -> None:
    """只有新建沙箱的初始化需要管理权限，其余操作不从用户目录加载登录脚本。"""
    command = args[0]
    if command == "prepare":
        prepare(args[1], args[2], args[3] == "initialize")
        return
    if command == "cleanup":
        cleanup(args[1])
        return
    if command == "dependencies":
        install_dependencies(offline=args[1] == "offline")
        return
    if command == "check":
        _drop_privileges("agent-ro")
        check_path(Path(args[1]), args[2] == "write")
        return
    _drop_privileges("agent")
    inbox = CONTROL / "workspace-input"
    if command == "status":
        sys.stdout.write(dependency_status() + "\n")
    elif command == "write":
        write(Path(args[1]), args[2], args[3])
    elif command == "digest":
        sys.stdout.write(digest() + "\n")
    elif command == "snapshot":
        snapshot(inbox / (UUID(args[1]).hex + ".zip"))
    elif command == "discard":
        path = Path(args[1])
        if path.parent != inbox or not re.fullmatch(r"[0-9a-f]{32}(?:\.zip)?", path.name):
            raise ValueError("非法的开发沙箱临时文件")
        path.unlink(missing_ok=True)
    else:
        raise ValueError("未知的开发卷操作")


if __name__ == "__main__":
    try:
        main(sys.argv[1:])
    except BlockingIOError:
        sys.exit(11)
    except FileNotFoundError:
        sys.exit(14)
    except (ValueError, zipfile.BadZipFile):
        sys.exit(12)
    except (RuntimeError, OSError):
        sys.exit(13)
