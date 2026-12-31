"""业务澄清 / 在线配置工作台（docs/ontology-exploration-design.html）。

只补探索领域：画布、澄清账本、需求文档与草稿；会话、消息、回合、工具执行、SSE、Task、Skill、
AskUserQuestion 全部复用现有运行时。
"""

EXPLORATION_KIND = "ontology_exploration"
TARGET_KIND = "ontology_draft_version"
EXPLORATION_TOOLS = (
    "get_canvas_elements",
    "get_canvas_diagnostics",
    "get_exploration_questions",
    "get_draft_detail",
    "upsert_elements",
    "remove_elements",
    "raise_questions",
    "resolve_questions",
    "generate_document",
    "show_diagram",
    "generate_draft",
    "apply_draft",
    "search_mapping_sources",
    "get_mapping_context",
    "preview_data_mappings",
    "apply_data_mappings",
    "run_mapping_trial",
)
