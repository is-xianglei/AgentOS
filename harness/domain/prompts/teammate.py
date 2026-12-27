"""队友的提示文案：系统提示开头的身份头，以及历史首条的身份块。

身份头叠在子代理规格提示之上，不改规格本身；身份块是一条 user 消息，随成员历史落库，
每次唤醒前检查首条是否已是身份块，避免重复注入。
"""

from collections.abc import Collection
from uuid import UUID

IDENTITY_BLOCK_PREFIX = "<identity>"
IDENTITY_BLOCK_MARKER = "Continue your work."


def render_teammate_header(
    session_id: UUID,
    name: str,
    role: str,
    *,
    coordinated: bool = False,
    tool_names: Collection[str] = (),
) -> str:
    """单轮成员只接收本轮分工，常驻成员按实际可用工具处理会话任务和关停请求。"""
    if coordinated:
        lines = [f"你是本轮团队成员「{name}」，角色为{role}，只处理本轮邮箱分工。"]
    else:
        lines = [f"你是会话 {session_id} 的常驻团队成员「{name}」，角色为{role}。"]
    lines.append("负责人 lead 和队友的邮件会自动送达。")
    if "TeamList" in tool_names:
        lines.append("用 TeamList 查看名单。")
    if "ListMessages" in tool_names:
        lines.append("用 ListMessages 查看可见的邮件摘要。")
    if "SendMessage" in tool_names:
        lines.append("用 SendMessage 给 lead 或已参与的队友发信，recipient 填对方名字。")
    if coordinated:
        lines.append("完成分工后直接给出完整结论，系统会通过 Mailbox 交付给 lead，无需重复发信。")
    else:
        if "TaskUpdate" in tool_names:
            lines.append("系统会尝试为你认领本会话的待办任务，按实际进展用 TaskUpdate 更新。")
        if "SendMessage" in tool_names:
            lines.append(
                "收到 lead 的关停请求后，用 SendMessage 发送 shutdown_response，"
                "带上原 request_id 和 approve。"
            )
        lines.append("完成工作后直接给出结论，转为空闲时系统会将结论发给 lead。")
    return "\n".join(lines) + "\n"


def render_identity_block(session_id: UUID, name: str, role: str) -> str:
    """历史首条的身份块(对应 s11 的 make_identity_block)。"""
    return (
        f"<identity>You are '{name}', role: {role}, "
        f"team session {session_id}. Continue your work.</identity>"
    )
