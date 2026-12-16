"""应用开发上下文的主 Agent 提示片段。"""

from uuid import UUID


def render_application_development(application_name: str, application_id: UUID) -> str:
    """为主 Agent 提供当前应用开发目标与受控源码编辑方式。"""
    return (
        f"当前正在开发应用「{application_name}」（ID {application_id}）。"
        "先用应用开发文件工具检查源码，再通过批量文件变更提交修改。"
        "每批变更会保存不可变修订并排队构建候选预览。"
        "应用开发工具只允许修改项目源码，系统模板管理的文件不能修改。"
    )
