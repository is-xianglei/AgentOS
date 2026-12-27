from pydantic import BaseModel, Field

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


class WriteInput(BaseModel):
    file_path: str = Field(description="要写入的文件路径(会话沙箱内;相对路径按会话工作区解析)")
    content: str = Field(description="要写入的内容")


class WriteTool(PydanticTool[WriteInput]):
    name = "Write"
    description = "在会话沙箱里创建或覆盖文件,写入指定内容;上级目录不存在时自动创建。"
    input_model = WriteInput
    # 有副作用的工具仍需经过 PermissionService 的调用级审批。
    policy = tool_policy(
        "Write",
        "mutation",
        bindable_profiles=ALL_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
        requires_approval=True,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: WriteInput, ctx: ToolContext) -> str:
        sandbox = ctx.require_disk()
        try:
            target = await sandbox.write_file(args.file_path, args.content.encode("utf-8"))
        except SandboxError as exc:
            return sandbox_error_text(exc, ctx)
        text = f"已写入文件: {target} ({len(args.content)} 字符)"
        notice = sandbox.reset_notice()
        return text if notice is None else f"{notice}\n{text}"
