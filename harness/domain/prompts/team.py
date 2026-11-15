"""团队的提示文案：团队消息注入上下文的文本，以及 Team 会话里 lead 系统提示中的成员名单。

队友每条消息注入为一条 user 消息；lead 把一批消息合并为一条 <team-inbox> 消息。
"""

from collections.abc import Sequence

_HEADINGS = {
    "message": "消息来自 {sender}",
    "broadcast": "广播来自 {sender}",
    "plan_approval_response": "计划批复来自 {sender}",
    "idle_notification": "{sender} 已转为空闲",
    "shutdown_request": "关停请求来自 {sender}，request_id={request_id}",
    "shutdown_response": "关停回应来自 {sender}，request_id={request_id}",
}

SHUTDOWN_REQUEST_HINT = (
    "请先收尾手头的工作，再用 SendMessage 回应："
    'type="shutdown_response"、recipient 填请求方、request_id 填上面的值，'
    "同意时 approve=true，拒绝时 approve=false 并在 content 里说明原因。"
)


def render_mail(sender: str, message_type: str, content: str, request_id: str | None) -> str:
    """一条团队消息的注入文本：方括号标头说明来源与类型，正文原样保留。"""
    heading = _HEADINGS.get(message_type, _HEADINGS["message"]).format(
        sender=sender,
        request_id=request_id or "",
    )
    text = f"[{heading}] {content}"
    if message_type == "shutdown_request":
        text = f"{text}\n{SHUTDOWN_REQUEST_HINT}"
    return text


def render_lead_inbox(mails: Sequence[str]) -> str:
    """lead 一次收到的全部团队消息合并为一条 user 消息。"""
    body = "\n\n".join(mails)
    return (
        f"<team-inbox>\n{body}\n</team-inbox>\n"
        "以上是队友发来的消息。需要回复或分派时用 SendMessage；队友都已完成时直接给出结论。"
    )


TEAM_ROSTER_HEADER = """\
## Team 成员名单
本会话绑定了 Team,你是 lead。以下成员已就位、初始空闲,给它们分派任务用 SendMessage
(recipient 填成员名,type=message),它们完成后会把结论发回给你;已关停的成员再收到你的普通消息会重新开工。
本会话的成员只有名单里这些,不能用 TeamCreate、TeamSpawn 新建团队或派生其他队友:"""


def render_team_roster(members: Sequence[tuple[str, str]]) -> str:
    """Team 会话的成员名单：每个成员一行，只列成员名与角色，不含状态，整个会话不变。"""
    lines: list[str] = []
    for name, role in members:
        # 角色可能含换行，压成一行，保证名单里一个成员只占一行。
        lines.append(f"- 成员名:{name} 角色:{' '.join(role.split())}")
    return "\n".join(lines)
