"""沙箱工具回执中由运行时生成的状态提示，供渲染和核对共用。"""

SANDBOX_RESET_NOTICE = "[注意] 会话沙箱已丢失并重建，工作区里的文件与运行中的命令都已不在。"
BACKGROUND_COMMAND_HEADER = "[已转后台] 命令 ID: {command_id}"
BASH_DESCRIPTION = (
    "在会话沙箱里执行 shell 命令，多次调用共享工作区。超过等待窗口仍在运行的命令会转入后台。"
    "记录命令 ID，核实终态和输出后再判断是否成功。"
)
BASH_BACKGROUND_OPTION = "设为 true 时不等待命令结束。转后台的回执会给出命令 ID。"


def background_guidance(
    recipient: str | None, caller_key: str | None, tools: frozenset[str],
) -> str:
    """通知投递和可操作工具彼此独立，按当前身份和本轮可见工具描述。"""
    parts = ["命令仍在运行，请保留命令 ID，不要重复启动。"]
    if recipient == "lead":
        parts.append("完成通知发给会话主代理。")
        if caller_key != recipient:
            parts.append("请在报告中交接命令 ID 和待核实项。")
    elif recipient is not None:
        parts.append("完成通知发给当前队友。")
    elif caller_key is not None:
        parts.append("本次没有自动完成通知。")
    if "BashOutput" in tools:
        parts.append("可用 BashOutput 查看状态和输出。")
    if "BashStop" in tools:
        parts.append("确需停止且已获授权时可用 BashStop。")
    return "".join(parts)
