from typing import Any

from pydantic import BaseModel, Field, ValidationError

from core.errors import AgentException
from harness.adapters.tools.builtin.bash import sandbox_error_text
from harness.domain.sandbox import SandboxError, SandboxFileNotFound
from harness.domain.tool import (
    ALL_PROFILES,
    ALL_PROFILES_AND_DELEGATE,
    PydanticTool,
    Reconcilable,
    Reconciliation,
    ReplayPolicy,
    ToolContext,
    ToolOutput,
    tool_policy,
)


class EditInput(BaseModel):
    file_path: str = Field(description="要编辑的文件路径(会话沙箱内;相对路径按会话工作区解析)")
    old_string: str = Field(description="要替换的原字符串(必须完全匹配)")
    new_string: str = Field(description="替换后的新字符串")
    replace_all: bool = Field(default=False, description="是否替换所有匹配项")


class EditTool(PydanticTool[EditInput], Reconcilable):
    name = "Edit"
    description = (
        "精确字符串替换编辑会话沙箱里的文件。old_string 必须在文件中完全匹配且唯一(或 replace_all=true)。"
    )
    input_model = EditInput
    # 有副作用的工具仍需经过 PermissionService 的调用级审批。
    policy = tool_policy(
        "Edit",
        "mutation",
        bindable_profiles=ALL_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
        requires_approval=True,
        replay=ReplayPolicy.RECONCILE,
    )

    async def run(self, args: EditInput, ctx: ToolContext) -> str:
        sandbox = ctx.require_disk()
        try:
            content = (await sandbox.read_file(args.file_path)).decode("utf-8", errors="replace")
        except SandboxFileNotFound as exc:
            if ctx.disk is not None:
                raise
            raise AgentException.message(exc.message) from exc
        except SandboxError as exc:
            return sandbox_error_text(exc, ctx)
        if args.old_string not in content:
            raise AgentException.message(f"在文件中未找到匹配的字符串:\n{args.old_string[:100]}")
        count = content.count(args.old_string)
        if not args.replace_all and count > 1:
            raise AgentException.message(
                f"找到 {count} 个匹配项,但 replace_all=false。请设置 replace_all=true 或使用更精确的 old_string。"
            )
        if args.replace_all:
            new_content = content.replace(args.old_string, args.new_string)
        else:
            new_content = content.replace(args.old_string, args.new_string, 1)
        try:
            await sandbox.write_file(args.file_path, new_content.encode("utf-8"))
        except SandboxError as exc:
            return sandbox_error_text(exc, ctx)
        replaced = count if args.replace_all else 1
        return f"已编辑文件: {args.file_path} (替换了 {replaced} 处)"

    async def reconcile(self, arguments: dict[str, Any], ctx: ToolContext) -> Reconciliation:
        """按文件现状判断编辑是否已生效：只有 old_string 已不在、new_string 已在才算已生效。

        new_string 包含 old_string（如在原文后追加）或两者都不在（文件被别人改过）时判断不了，
        不重新执行：重复替换会把追加的内容写两遍。读不到文件同样判断不了。
        """
        try:
            args = EditInput.model_validate(arguments)
            data = await ctx.require_sandbox().read_file(args.file_path)
        except (ValidationError, SandboxError, AgentException):
            return Reconciliation.unknown()
        content = data.decode("utf-8", errors="replace")
        applied = Reconciliation.applied(
            ToolOutput.ok(f"已编辑文件: {args.file_path} (恢复时核对确认已生效)")
        )
        old_present = args.old_string in content
        # 删除（new_string 为空）只看 old_string 还在不在。
        if not args.new_string:
            return Reconciliation.not_applied() if old_present else applied
        new_present = args.new_string in content
        if not old_present and new_present:
            return applied
        if old_present and not new_present:
            return Reconciliation.not_applied()
        return Reconciliation.unknown()
