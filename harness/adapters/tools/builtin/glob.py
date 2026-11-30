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

# 沙箱里执行的查找程序：参数为基准目录、模式、上限；输出一行 JSON。须兼容 Python 3.8。
GLOB_PROGRAM = """
import json, sys
from pathlib import Path
base = Path(sys.argv[1]).resolve()
pattern, limit = sys.argv[2], int(sys.argv[3])
if not base.exists():
    print(json.dumps({"error": "基准目录不存在: %s" % base}))
elif not base.is_dir():
    print(json.dumps({"error": "基准目录不是目录: %s" % base}))
else:
    matches = sorted(str(m) for m in base.glob(pattern) if m.is_file())
    print(json.dumps({"total": len(matches), "matches": matches[:limit]}))
"""


class GlobInput(BaseModel):
    pattern: str = Field(description="glob 模式,如 '**/*.py' 或 'src/**/*.ts'")
    base_dir: str | None = Field(
        default=None, description="搜索基准目录(会话沙箱内),默认会话工作区"
    )
    max_results: int = Field(default=500, description="返回结果数量上限")


class GlobTool(PydanticTool):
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
        sandbox = ctx.require_sandbox()
        try:
            result = await sandbox.run_short(
                ["python3", "-c", GLOB_PROGRAM, args.base_dir or ".", args.pattern, str(args.max_results)]
            )
        except SandboxError as exc:
            return sandbox_error_text(exc)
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
