"""主 Agent 负责业务操作时，参与分析的成员只能使用已获授权的只读工具。"""

# leaf 工具也可能创建任务，MCP 的只读标注也不能作为授权依据。
CONSULTATION_READ_TOOLS = frozenset({
    "read_artifact",
    "Skill",
    "SkillResource",
    "TaskGet",
    "TaskList",
    "OntologyList",
    "OntologyDescribe",
    "OntologyQuery",
    "read_mapping_context",
    "suggest_mapping_connections",
})
