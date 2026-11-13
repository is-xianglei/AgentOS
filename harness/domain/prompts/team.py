"""团队收件箱的提示文案：把一条团队消息渲染成注入上下文的文本。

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
