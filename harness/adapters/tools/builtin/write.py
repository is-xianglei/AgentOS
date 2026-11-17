from pathlib import Path

from pydantic import BaseModel, Field

from core.errors import AgentException
from harness.domain.tool import (
    ALL_PROFILES,
    ALL_PROFILES_AND_DELEGATE,
    PydanticTool,
    ReplayPolicy,
    ToolContext,
    tool_policy,
)


class WriteInput(BaseModel):
    file_path: str = Field(description="要写入的文件路径(绝对路径)")
    content: str = Field(description="要写入的内容")


class WriteTool(PydanticTool):
    name = "Write"
    description = "创建或覆盖文件,写入指定内容。"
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
        try:
            path = Path(args.file_path).resolve()
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(args.content, encoding="utf-8")
            return f"已写入文件: {args.file_path} ({len(args.content)} 字符)"
        except Exception as exc:
            raise AgentException.message(f"写入文件失败: {exc}") from exc
