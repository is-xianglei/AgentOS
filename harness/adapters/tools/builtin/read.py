from pydantic import BaseModel, Field

from core.errors import AgentException
from harness.adapters.tools.builtin.bash import sandbox_error_text
from harness.domain.sandbox import SandboxError, SandboxFileNotFound
from harness.domain.tool import (
    ALL_PROFILES,
    ALL_PROFILES_AND_DELEGATE,
    PydanticTool,
    ReplayPolicy,
    ToolContext,
    tool_policy,
)


class ReadInput(BaseModel):
    file_path: str = Field(description="要读取的文件路径(会话沙箱内;相对路径按会话工作区解析)")
    offset: int | None = Field(default=None, description="起始行号(从 1 开始)")
    limit: int | None = Field(default=None, description="读取的行数")


class ReadTool(PydanticTool[ReadInput]):
    name = "Read"
    description = "读取会话沙箱里的文件内容,带行号输出。支持按行偏移和限制读取行数。"
    input_model = ReadInput
    policy = tool_policy(
        "Read",
        "leaf",
        bindable_profiles=ALL_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: ReadInput, ctx: ToolContext) -> str:
        sandbox = ctx.require_disk()
        try:
            data = await sandbox.read_file(args.file_path)
        except SandboxFileNotFound as exc:
            if ctx.disk is not None:
                raise
            raise AgentException.message(exc.message) from exc
        except SandboxError as exc:
            return sandbox_error_text(exc, ctx)
        lines = data.decode("utf-8", errors="replace").splitlines(keepends=True)
        offset = (args.offset or 1) - 1
        limit = args.limit or len(lines)
        if offset < 0 or offset >= len(lines):
            raise AgentException.message(f"偏移量超出范围: {args.offset}")
        selected = lines[offset : offset + limit]
        numbered = [f"{offset + idx + 1}\t{line.rstrip()}" for idx, line in enumerate(selected)]
        notice = sandbox.reset_notice()
        text = "\n".join(numbered)
        return text if notice is None else f"{notice}\n{text}"
