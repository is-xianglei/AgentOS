#!/usr/bin/env python3
"""由后端下发的应用初始化与预览打包命令，仅依赖 Python 3.8+ 标准库。"""

from __future__ import annotations

import os
import pwd
import re
import shutil
import stat
import sys
import tempfile
import zipfile
from pathlib import Path
from uuid import UUID

CONTROL = Path(__file__).parent
WORKSPACE = Path("/workspace")
PROTECTED_FILES = CONTROL / "protected-files.txt"
ROOT_UID = 0
MAX_ZIP_BYTES = 32 * 1024 * 1024
MAX_EXPANDED_BYTES = 128 * 1024 * 1024
MAX_FILES = 10_000


def check_path(name: str) -> None:
    parts = name.split("/")
    if any(part in ("", ".", "..", "node_modules", ".git") for part in parts):
        raise ValueError("应用文件路径不合法")
    if "\\" in name or ":" in name or "\x00" in name:
        raise ValueError("应用文件路径不合法")


def restore(source: Path, project: Path) -> None:
    """只在新建的私有临时目录解包，忽略 ZIP 指定的权限和属主。"""
    metadata = source.lstat()
    if not stat.S_ISREG(metadata.st_mode) or metadata.st_size > MAX_ZIP_BYTES:
        raise ValueError("源码 ZIP 不合法或过大")
    project.mkdir()
    with zipfile.ZipFile(source) as archive:
        entries = archive.infolist()
        if len(entries) > MAX_FILES or sum(item.file_size for item in entries) > MAX_EXPANDED_BYTES:
            raise ValueError("源码 ZIP 解压后超出限制")
        for item in entries:
            name = item.orig_filename.rstrip("/")
            check_path(name)
            kind = stat.S_IFMT(item.external_attr >> 16)
            if kind and kind != (stat.S_IFDIR if item.is_dir() else stat.S_IFREG):
                raise ValueError("源码 ZIP 只允许普通文件和目录")
            destination = project / name
            if item.is_dir():
                destination.mkdir(parents=True, exist_ok=True)
                continue
            destination.parent.mkdir(parents=True, exist_ok=True)
            with archive.open(item) as reader, destination.open("xb") as writer:
                shutil.copyfileobj(reader, writer)
    if not (project / "package.json").is_file():
        raise ValueError("应用源码缺少 package.json")


def protected_names() -> list[str]:
    """初次解包和重挂校验都使用后端按工程版本下发的同一份清单。"""
    info = PROTECTED_FILES.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise ValueError("应用保护清单不是独立文件")
    names = PROTECTED_FILES.read_text(encoding="utf-8").splitlines()
    if not names or len(names) != len(set(names)) or any(not name.strip() for name in names):
        raise ValueError("应用保护清单为空或含重复文件")
    for name in names:
        check_path(name)
    return names


def protect(project: Path, uid: int, gid: int) -> None:
    """将固定基线中的平台文件设为只读，并限制父目录的替换权限。"""
    protected = set()
    directories = {project}
    for name in protected_names():
        target = project / name
        if not target.is_file() or target.is_symlink():
            raise ValueError("应用源码缺少固定基线中的受保护文件")
        protected.add(target)
        parent = target.parent
        while parent != project:
            directories.add(parent)
            parent = parent.parent

    for path in project.rglob("*"):
        if path.is_symlink():
            raise ValueError("应用工程中禁止符号链接")
        if path in protected:
            os.chown(path, ROOT_UID, 0)
            path.chmod(0o444)
        elif path not in directories:
            os.chown(path, uid, gid)
            path.chmod(0o755 if path.is_dir() else 0o644)
    for directory in directories:
        os.chown(directory, ROOT_UID, gid)
        directory.chmod(0o1775)


def _check_runtime_directory(directory: Path) -> None:
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != ROOT_UID or info.st_mode & 0o022:
        raise ValueError("运行 SDK 安装目录不受保护")


def install_runtime(version: str) -> None:
    """历史工程可能共用同名 SDK 路径，按后端校验过的归档完整安装。"""
    if os.geteuid() != ROOT_UID:
        raise PermissionError("运行 SDK 安装需要管理身份")
    if not re.fullmatch(r"[0-9]+[.][0-9]+[.][0-9]+", version):
        raise ValueError("运行 SDK 版本号无效")
    _check_runtime_directory(CONTROL.parent)
    _check_runtime_directory(CONTROL)
    root = CONTROL / "application-runtime-sdk"
    if not os.path.lexists(root):
        root.mkdir()
        root.chmod(0o755)
    _check_runtime_directory(root)
    destination = root / version
    installed = os.path.lexists(destination)
    if installed:
        _check_runtime_directory(destination)
    package = CONTROL / "runtime-sdk.zip"
    metadata = package.lstat()
    if (
        not stat.S_ISREG(metadata.st_mode)
        or metadata.st_nlink != 1
        or metadata.st_size > MAX_ZIP_BYTES
    ):
        raise ValueError("运行 SDK 压缩包无效")
    with zipfile.ZipFile(package) as archive:
        names = archive.namelist()
        if "mod.ts" not in names:
            raise ValueError("SDK 入口缺失")
        if len(names) != len(set(names)) or len(names) > MAX_FILES:
            raise ValueError("运行 SDK 文件重复或过多")
        if sum(item.file_size for item in archive.infolist()) > MAX_EXPANDED_BYTES:
            raise ValueError("运行 SDK 解压后超出限制")
        for item in archive.infolist():
            if not re.fullmatch(r"[A-Za-z0-9_-]+[.]ts", item.orig_filename):
                raise ValueError("SDK 文件名无效")
            if stat.S_IFMT(item.external_attr >> 16) not in (0, stat.S_IFREG):
                raise ValueError("SDK 只允许普通文件")
        # 沙箱初始化时尚未运行用户命令。先完整解压，再清理镜像内同名目录，失败可重试。
        with tempfile.TemporaryDirectory(dir=root) as stage:
            staged = Path(stage) / version
            staged.mkdir()
            for name in names:
                target = staged / name
                target.write_bytes(archive.read(name))
                target.chmod(0o444)
            staged.chmod(0o755)
            if installed:
                shutil.rmtree(destination)
            staged.rename(destination)


def prepare(application_id: str, version_id: str, sdk_version: str) -> None:
    install_runtime(sdk_version)
    agent = pwd.getpwnam("agent")
    version = WORKSPACE / str(UUID(application_id)) / str(UUID(version_id))
    destination = version / "application_source"
    version.mkdir(parents=True, exist_ok=False)
    os.chown(version, ROOT_UID, agent.pw_gid)
    version.chmod(0o1775)
    if destination.exists() or destination.is_symlink():
        raise FileExistsError("应用工作目录已存在")
    os.chown(WORKSPACE, ROOT_UID, agent.pw_gid)
    WORKSPACE.chmod(0o1775)
    source = CONTROL / "source.zip"
    with tempfile.TemporaryDirectory(dir=WORKSPACE) as stage:
        project = Path(stage) / "application"
        restore(source, project)
        protect(project, agent.pw_uid, agent.pw_gid)
        project.rename(destination)
    (CONTROL / "application.py").chmod(0o444)
    PROTECTED_FILES.chmod(0o444)
    # 每个构建独享沙箱，沙箱命令统一从固定入口进入本版本。
    (WORKSPACE / "application").symlink_to(destination, target_is_directory=True)
    source.unlink(missing_ok=True)


def pack() -> None:
    """仅打包本轮构建的普通文件，完整写入后再替换上次的预览包。"""
    if os.geteuid() != pwd.getpwnam("agent").pw_uid:
        raise PermissionError("预览打包需要 agent 身份")
    project = (WORKSPACE / "application").resolve(strict=True)
    dist = project / "dist"
    if dist.is_symlink() or not dist.is_dir():
        raise ValueError("缺少预览构建目录")
    with tempfile.TemporaryDirectory(dir=WORKSPACE) as stage:
        package = Path(stage) / "preview.zip"
        total = 0
        with zipfile.ZipFile(package, "x", compression=zipfile.ZIP_DEFLATED) as archive:
            for path in sorted(dist.rglob("*")):
                metadata = path.lstat()
                if stat.S_ISDIR(metadata.st_mode):
                    continue
                if not stat.S_ISREG(metadata.st_mode):
                    raise ValueError("预览目录只允许普通文件和目录")
                name = path.relative_to(dist).as_posix()
                check_path(name)
                total += metadata.st_size
                if total > MAX_EXPANDED_BYTES or len(archive.filelist) >= MAX_FILES:
                    raise ValueError("预览产物超出限制")
                archive.writestr(
                    zipfile.ZipInfo(name), path.read_bytes(), compress_type=zipfile.ZIP_DEFLATED
                )
            if "index.html" not in archive.namelist():
                raise ValueError("缺少预览入口")
            if not archive.getinfo("index.html").file_size:
                raise ValueError("缺少有效的预览入口")
        if package.stat().st_size > MAX_ZIP_BYTES:
            raise ValueError("预览 ZIP 超出限制")
        output = project.parent / "application_dict"
        if output.exists():
            shutil.rmtree(output)
        dist.rename(output)
        package.replace(WORKSPACE / "preview.zip")


if __name__ == "__main__":
    try:
        if len(sys.argv) == 5 and sys.argv[1] == "prepare":
            prepare(sys.argv[2], sys.argv[3], sys.argv[4])
        elif sys.argv[1:] == ["pack"]:
            pack()
        else:
            raise ValueError("未知的应用沙箱命令")
    except (OSError, ValueError, zipfile.BadZipFile) as error:
        raise SystemExit(f"应用沙箱操作失败：{error}") from error
