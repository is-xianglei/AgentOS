"""Glob：在会话沙箱里按 glob 模式找文件。

查找在沙箱里由 python3 执行（模板与 host 驱动都有 python3），与原先本机 ``Path.glob`` 的语义一致；
以本次调用的运行身份执行，看不到的目录就找不到。
"""

import json

from pydantic import BaseModel, Field

from core.errors import AgentException
from harness.adapters.tools.builtin.bash import sandbox_error_text
from harness.domain.sandbox import SandboxError
from harness.domain.tool import (
    ALL_PROFILES,
    ALL_PROFILES_AND_DELEGATE,
    PydanticTool,
    ReplayPolicy,
    ToolContext,
    tool_policy,
)

# 应用沙箱在参数末尾追加物理工程根。共享受限遍历，避免先递归扫描依赖、链接再过滤。
WORKSPACE_SEARCH = r"""
import json, os, re, stat, sys
from fnmatch import fnmatchcase
from functools import lru_cache
from pathlib import Path

def reject_path():
    sys.stdout.write(json.dumps({"error": "应用源码路径不存在、越界或包含不允许的文件"}))
    sys.exit(0)

def excluded(relative):
    if re.fullmatch(r"\.agentos-write-[0-9a-f]{32}\.tmp", relative.name):
        return True
    return any(part in {".git", "node_modules"} for part in relative.parts) or (
        relative.parts and relative.parts[0] in {"dist", ".deno", ".vite", "application_dict"}
    )

@lru_cache(maxsize=1024)
def matches_path(parts, pattern):
    if not pattern:
        return not parts
    if pattern[0] == "**":
        return matches_path(parts, pattern[1:]) or (
            bool(parts) and matches_path(parts[1:], pattern)
        )
    return (
        bool(parts)
        and fnmatchcase(parts[0], pattern[0])
        and matches_path(parts[1:], pattern[1:])
    )

def read_source(name, directory_fd):
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(name, flags, dir_fd=directory_fd), "rb") as source:
        info = os.fstat(source.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise OSError("文件类型不允许")
        maximum = 2 * 1024 * 1024
        if info.st_size > maximum:
            raise OSError("文件过大")
        return source.read(maximum)

def workspace_files(directory, requested, pattern, read):
    root = Path(directory)
    base = Path(requested)
    mask = Path(pattern)
    if mask.is_absolute() or ".." in mask.parts or ".." in base.parts:
        reject_path()
    if base.is_absolute():
        try:
            base = base.relative_to(root)
        except ValueError:
            try:
                base = base.relative_to("/workspace/application")
            except ValueError:
                reject_path()
    if excluded(base):
        reject_path()
    current = root
    try:
        metadata = root.lstat()
        if not stat.S_ISDIR(metadata.st_mode):
            reject_path()
        for part in base.parts:
            current = current / part
            metadata = current.lstat()
            if stat.S_ISLNK(metadata.st_mode):
                reject_path()
    except (OSError, ValueError):
        reject_path()
    if stat.S_ISREG(metadata.st_mode):
        if not read or metadata.st_nlink != 1:
            reject_path()
        try:
            yield base.as_posix(), read_source(current, None)
        except OSError:
            reject_path()
        return
    if not stat.S_ISDIR(metadata.st_mode):
        reject_path()
    for folder, dirs, files, fd in os.fwalk(current, follow_symlinks=False):
        parent = Path(folder).relative_to(root)
        dirs[:] = sorted(name for name in dirs if not excluded(parent / name))
        for name in sorted(files):
            path = parent / name
            if excluded(path) or not matches_path(path.relative_to(base).parts, mask.parts):
                continue
            try:
                info = os.stat(name, dir_fd=fd, follow_symlinks=False)
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    continue
                data = read_source(name, fd) if read else None
                yield path.as_posix(), data
            except OSError:
                continue
"""

# 沙箱里执行的查找程序：参数为基准目录、模式、上限；输出一行 JSON。须兼容 Python 3.8。
GLOB_PROGRAM = WORKSPACE_SEARCH + """
pattern, limit = sys.argv[2], int(sys.argv[3])
if len(sys.argv) == 5:
    files = workspace_files(sys.argv[4], sys.argv[1], pattern, False)
    matches = sorted(name for name, _ in files)
else:
    base = Path(sys.argv[1]).resolve()
    if not base.exists():
        sys.stdout.write(json.dumps({"error": "基准目录不存在: %s" % base}))
        sys.exit(0)
    if not base.is_dir():
        sys.stdout.write(json.dumps({"error": "基准目录不是目录: %s" % base}))
        sys.exit(0)
    matches = sorted(str(m) for m in base.glob(pattern) if m.is_file())
sys.stdout.write(json.dumps({"total": len(matches), "matches": matches[:limit]}))
"""


class GlobInput(BaseModel):
    pattern: str = Field(description="glob 模式,如 '**/*.py' 或 'src/**/*.ts'")
    base_dir: str | None = Field(
        default=None, description="搜索基准目录(会话沙箱内),默认会话工作区"
    )
    max_results: int = Field(default=500, description="返回结果数量上限")


class GlobTool(PydanticTool[GlobInput]):
    name = "Glob"
    description = "在会话沙箱里按 glob 模式查找文件。支持 ** 递归通配符。"
    input_model = GlobInput
    policy = tool_policy(
        "Glob",
        "leaf",
        bindable_profiles=ALL_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: GlobInput, ctx: ToolContext) -> str:
        sandbox = ctx.require_disk()
        try:
            params = [args.base_dir or ".", args.pattern, str(args.max_results)]
            result = await sandbox.run_short(["python3", "-c", GLOB_PROGRAM, *params])
        except SandboxError as exc:
            return sandbox_error_text(exc, ctx)
        if result.exit_code != 0:
            raise AgentException.message(f"Glob 查找失败: {result.stderr.strip()[:500]}")
        payload = json.loads(result.stdout.strip().splitlines()[-1])
        if "error" in payload:
            raise AgentException.message(payload["error"])
        total, matches = payload["total"], payload["matches"]
        if total > args.max_results:
            return (
                f"找到 {total} 个文件,超过上限 {args.max_results},仅显示前 {args.max_results} 个:\n"
                + "\n".join(matches)
            )
        if not matches:
            return f"未找到匹配 '{args.pattern}' 的文件"
        return "\n".join(matches)
