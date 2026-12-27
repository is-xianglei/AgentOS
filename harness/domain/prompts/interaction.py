"""人工交互的决定翻译成回给模型的工具结果：提问的回答、要先讨论、结束规划访谈。

纯函数：只按已保存的请求载荷与用户的回答组织文本，由决定操作写进目标调用的结果。
"""

from typing import Any

AFTER_INTERACTION_NOT_RUN = (
    "本次调用未执行。它在提问或模式切换后预先生成，请根据实际答复和当前模式重新判断下一步。"
)


def format_question_answers(
    request_payload: dict[str, Any],
    answers: dict[str, str],
    annotations: dict[str, dict[str, str]],
) -> str:
    parts: list[str] = []
    for question in request_payload.get("questions", []):
        question_text = question["question"]
        answer = answers[question_text]
        answer_parts = [f'"{question_text}"="{answer}"']
        annotation = annotations.get(question_text) or {}
        if annotation.get("preview"):
            answer_parts.append(f"selected preview:\n{annotation['preview']}")
        if annotation.get("notes"):
            answer_parts.append(f"user notes: {annotation['notes']}")
        parts.append(" ".join(answer_parts))
    joined = ", ".join(parts)
    return (
        "User has answered your questions: "
        f"{joined}. You can now continue with the user's answers in mind."
    )


def format_question_discussion(
    request_payload: dict[str, Any],
    answers: dict[str, str],
    message: str | None,
) -> str:
    lines = ["用户希望先讨论这些问题。请先询问用户想澄清什么，再按需重写问题。"]
    for question in request_payload.get("questions", []):
        text = question["question"]
        lines.append(f'- "{text}": {answers.get(text, "（未回答）")}')
    if message:
        lines.append(f"用户补充：{message}")
    return "\n".join(lines)


def format_finish_plan_interview(
    request_payload: dict[str, Any],
    answers: dict[str, str],
    message: str | None,
) -> str:
    lines = ["用户表示规划访谈信息已经足够。停止继续澄清并完成计划。"]
    for question in request_payload.get("questions", []):
        text = question["question"]
        lines.append(f'- "{text}": {answers.get(text, "（未回答）")}')
    if message:
        lines.append(f"用户补充：{message}")
    return "\n".join(lines)
