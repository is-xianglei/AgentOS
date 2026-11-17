"""Skill 的动作层：把 bundle 物化到临时目录后执行 scripts/ 下的脚本（docs/short-transaction-design.md §3.1、F12）。

读 Skill 经同步数据层 SkillService；临时目录、写文件与子进程都在这里，不进数据层。
第 2 步过渡期仍持有调用方的 AsyncSession，在原事务里经 run_sync 读取，事务边界不变（§18 第 2 步）。
"""

import asyncio
import os
import shutil
import tempfile
from pathlib import Path

from sqlalchemy.ext.asyncio import AsyncSession

from core.config import SKILL_EXEC_INTERPRETERS, settings
from core.errors import AgentException
from core.executor import ExecResult, Executor
from skill.parser import SKILL_MD, decode_file, normalize_relative_path
from skill.service import SkillScriptSource, SkillService


async def run_script(
    db: AsyncSession,
    workspace_id: int,
    name: str,
    relative_path: str,
    args: list[str] | None = None,
    stdin_text: str | None = None,
    *,
    executor: Executor,
) -> ExecResult:
    """把整个 bundle 物化到临时目录后执行 scripts/ 下脚本,cwd 为 skill 根。"""
    if not settings.skill_exec_enabled:
        raise AgentException.message(
            "skill 脚本执行已被禁用(AGENTOS_SKILL_EXEC_ENABLED=false)"
        )
    rel = normalize_relative_path(relative_path)
    if not rel.startswith("scripts/"):
        raise AgentException.message(f"脚本路径必须位于 scripts/ 下: {relative_path!r}")
    _, ext = os.path.splitext(rel)
    interpreter = SKILL_EXEC_INTERPRETERS.get(ext)
    if not interpreter:
        raise AgentException.message(f"脚本扩展名 {ext!r} 不在解释器白名单内,拒绝执行")
    source = await db.run_sync(
        lambda sync_db: SkillService(sync_db).get_script_source(workspace_id, name, rel)
    )

    workdir = tempfile.mkdtemp(prefix="skillrun-")
    try:
        skill_root = await asyncio.to_thread(_materialize, Path(workdir).resolve(), source)
        argv = [*interpreter, str(skill_root / rel), *(args or [])]
        stdin_bytes = None
        if stdin_text is not None:
            stdin_bytes = stdin_text.encode("utf-8")
        # 最小 env 白名单:严禁下发 API Key、数据库连接串等敏感变量。
        env = {
            "PATH": os.environ.get("PATH", ""),
            "LANG": os.environ.get("LANG", "C.UTF-8"),
        }
        return await executor.run(
            workdir=str(skill_root),
            argv=argv,
            stdin=stdin_bytes,
            timeout=settings.skill_exec_timeout,
            env=env,
        )
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


def _materialize(workdir: Path, source: SkillScriptSource) -> Path:
    """把 bundle 解码写入 workdir/{name}/,返回 skill 根;写盘前逐个校验路径不越出根目录。"""
    root = (workdir / normalize_relative_path(source.name)).resolve()
    if not root.is_relative_to(workdir):
        raise AgentException.message(f"skill 名称非法: {source.name!r}")
    files: dict[str, bytes] = {SKILL_MD: source.content.encode("utf-8")}
    for rel, entry in source.extra_files.items():
        files[rel] = decode_file(entry)
    for rel, data in files.items():
        dest = (root / normalize_relative_path(rel)).resolve()
        if not dest.is_relative_to(root):
            raise AgentException.message(f"资源路径越出 skill 根目录: {rel!r}")
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(data)
    return root
