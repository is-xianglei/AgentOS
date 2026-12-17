#!/usr/bin/env python3
"""Cube 模板内的应用初始化与预览打包命令，仅依赖 Python 3.8+ 标准库。"""

import os
import pwd
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path
from uuid import UUID

WORKSPACE = Path("/workspace")
TEMPLATE = Path("/opt/agentos/frontend-template")
PROTECTED_FILES = Path("/opt/agentos/protected-files.txt")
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


def protect(project: Path, uid: int, gid: int, *, use_image_template: bool) -> None:
    """将固定基线中的平台文件设为只读，并限制父目录的替换权限。"""
    protected = set()
    directories = {project}
    for name in PROTECTED_FILES.read_text(encoding="utf-8").splitlines():
        if not name.strip():
            continue
        check_path(name)
        target = project / name
        if use_image_template:
            original = TEMPLATE / name
            if original.is_symlink() or not original.is_file():
                raise ValueError("保护清单中存在无效的模板文件")
            if not target.exists():
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(original, target)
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
            os.chown(path, 0, 0)
            path.chmod(0o444)
        elif path not in directories:
            os.chown(path, uid, gid)
            path.chmod(0o755 if path.is_dir() else 0o644)
    for directory in directories:
        os.chown(directory, 0, gid)
        directory.chmod(0o1775)


def install_runtime(version: str) -> None:
    """只接受平台传入的 SDK，校验镜像内已存在的同版本文件。"""
    if not re.fullmatch(r"[0-9]+[.][0-9]+[.][0-9]+", version):
        raise ValueError("运行 SDK 版本号无效")
    destination = Path("/opt/agentos/application-runtime-sdk") / version
    destination.mkdir(parents=True, exist_ok=True)
    package = WORKSPACE / "runtime-sdk.zip"
    with zipfile.ZipFile(package) as archive:
        if "mod.ts" not in archive.namelist():
            raise ValueError("SDK 入口缺失")
        for name in archive.namelist():
            if not re.fullmatch(r"[A-Za-z0-9_-]+[.]ts", name):
                raise ValueError("SDK 文件名无效")
            target = destination / name
            content = archive.read(name)
            if target.exists():
                if target.read_bytes() != content:
                    raise ValueError("沙箱镜像中的 SDK 与模板发布版不一致")
                continue
            target.write_bytes(content)
            target.chmod(0o444)
    package.unlink()


def prepare(application_id: str, version_id: str) -> None:
    if os.geteuid() != 0:
        raise PermissionError("应用初始化需要管理身份")
    agent = pwd.getpwnam("agent")
    version = WORKSPACE / str(UUID(application_id)) / str(UUID(version_id))
    destination = version / "application_source"
    version.mkdir(parents=True, exist_ok=False)
    os.chown(version, 0, agent.pw_gid)
    version.chmod(0o1775)
    if destination.exists() or destination.is_symlink():
        raise FileExistsError("应用工作目录已存在")
    os.chown(WORKSPACE, 0, agent.pw_gid)
    WORKSPACE.chmod(0o1775)
    source = WORKSPACE / "source.zip"
    with tempfile.TemporaryDirectory(dir=WORKSPACE) as stage:
        project = Path(stage) / "application"
        has_source_snapshot = source.exists() or source.is_symlink()
        if has_source_snapshot:
            restore(source, project)
        else:
            subprocess.run(["/usr/local/bin/agentos-frontend-init", str(project)], check=True)
        protect(project, agent.pw_uid, agent.pw_gid, use_image_template=not has_source_snapshot)
        project.rename(destination)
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
        command = Path(sys.argv[0]).name
        if command == "application.py":
            command = "agentos-application-" + sys.argv[1]
            del sys.argv[1]
        if command == "agentos-application-prepare":
            if len(sys.argv) != 4:
                raise ValueError("请指定应用、版本和 SDK 版本")
            install_runtime(sys.argv[3])
            prepare(sys.argv[1], sys.argv[2])
        elif command == "agentos-application-pack":
            pack()
        else:
            raise ValueError("未知的应用沙箱命令")
    except (OSError, ValueError, zipfile.BadZipFile, subprocess.CalledProcessError) as error:
        raise SystemExit(f"应用沙箱操作失败：{error}") from error
