"""Grep：在会话沙箱里按正则搜索文件内容。

搜索在沙箱里由 python3 执行，输出格式与原先本机实现一致；以本次调用的运行身份执行，读不到的文件跳过。
"""

import json

from pydantic import BaseModel, Field

from core.errors import AgentException
from harness.adapters.tools.builtin.bash import sandbox_error_text
from harness.adapters.tools.builtin.glob import WORKSPACE_SEARCH
from harness.domain.sandbox import SandboxError
from harness.domain.tool import (
    ALL_PROFILES,
    ALL_PROFILES_AND_DELEGATE,
    PydanticTool,
    ReplayPolicy,
    ToolContext,
    tool_policy,
)

# 沙箱里执行的搜索程序：参数是一个 JSON（路径、模式、选项）；输出一行 JSON。须兼容 Python 3.8。
GREP_PROGRAM = WORKSPACE_SEARCH + """
args = json.loads(sys.argv[1])
def done(payload):
    sys.stdout.write(json.dumps(payload))
    sys.exit(0)
flags = 0 if args["case_sensitive"] else re.IGNORECASE
try:
    pattern = re.compile(args["pattern"], flags)
except re.error as exc:
    done({"error": "无效的正则表达式: %s" % exc})
if len(sys.argv) == 3:
    files = workspace_files(sys.argv[2], args["path"], args["glob_pattern"], True)
else:
    base = Path(args["path"]).resolve()
    if not base.exists():
        done({"error": "路径不存在: %s" % base})
    if base.is_file():
        files = [(base, None)]
    else:
        files = ((p, None) for p in base.glob(args["glob_pattern"]) if p.is_file())
limit, context_lines = args["max_results"], args["context_lines"]
results = []
for file_path, data in files:
    try:
        if data is None:
            data = file_path.read_bytes()
        lines = data.decode("utf-8", errors="ignore").splitlines()
    except OSError:
        continue
    for index, line in enumerate(lines):
        if pattern.search(line) is None:
            continue
        info = "%s:%d:%s" % (file_path, index + 1, line.rstrip())
        if context_lines > 0:
            start = max(0, index - context_lines)
            end = min(len(lines), index + context_lines + 1)
            context = []
            for at in range(start, end):
                prefix = ">" if at == index else " "
                context.append("%s %d: %s" % (prefix, at + 1, lines[at].rstrip()))
            info = "%s:\\n" % file_path + "\\n".join(context)
        results.append(info)
        if len(results) >= limit:
            break
    if len(results) >= limit:
        break
done({"results": results})
"""


class GrepInput(BaseModel):
    pattern: str = Field(description="搜索模式(支持正则表达式)")
    path: str | None = Field(
        default=None, description="搜索路径(会话沙箱内的文件或目录),默认会话工作区"
    )
    glob_pattern: str = Field(default="**/*", description="文件匹配模式,如 '**/*.py'")
    case_sensitive: bool = Field(default=True, description="是否大小写敏感")
    max_results: int = Field(default=200, description="返回结果数量上限")
    context_lines: int = Field(default=0, description="显示匹配行前后的上下文行数")


class GrepTool(PydanticTool[GrepInput]):
    name = "Grep"
    description = "在会话沙箱的文件中搜索匹配的内容,支持正则表达式和递归搜索。"
    input_model = GrepInput
    policy = tool_policy(
        "Grep",
        "leaf",
        bindable_profiles=ALL_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: GrepInput, ctx: ToolContext) -> str:
        request = {
            "path": args.path or ".",
            "pattern": args.pattern,
            "glob_pattern": args.glob_pattern,
            "case_sensitive": args.case_sensitive,
            "max_results": args.max_results,
            "context_lines": args.context_lines,
        }
        try:
            result = await ctx.require_disk().run_short(
                ["python3", "-c", GREP_PROGRAM, json.dumps(request)]
            )
        except SandboxError as exc:
            return sandbox_error_text(exc, ctx)
        if result.exit_code != 0:
            raise AgentException.message(f"Grep 搜索失败: {result.stderr.strip()[:500]}")
        payload = json.loads(result.stdout.strip().splitlines()[-1])
        if "error" in payload:
            raise AgentException.message(payload["error"])
        results = payload["results"]
        if not results:
            return f"未找到匹配 '{args.pattern}' 的内容"
        summary = f"找到 {len(results)} 个匹配项"
        if len(results) >= args.max_results:
            summary += f" (已达上限 {args.max_results})"
        return summary + ":\n" + "\n".join(results)
