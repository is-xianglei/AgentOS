"""业务权限目录，角色只能引用已登记的权限。"""

from enum import StrEnum


class Permission(StrEnum):
    WORKSPACE_READ = "workspace.read"
    WORKSPACE_UPDATE = "workspace.update"
    WORKSPACE_DELETE = "workspace.delete"
    MEMBER_READ = "member.read"
    MEMBER_INVITE = "member.invite"
    MEMBER_REVIEW = "member.review"
    MEMBER_REMOVE = "member.remove"
    ROLE_MANAGE = "role.manage"
    DEPARTMENT_READ = "department.read"
    DEPARTMENT_WRITE = "department.write"
    DEPARTMENT_MANAGE = "department.manage"
    GROUP_READ = "group.read"
    GROUP_WRITE = "group.write"
    GROUP_MANAGE = "group.manage"
    SESSION_READ = "session.read"
    SESSION_WRITE = "session.write"
    ARTIFACT_READ = "artifact.read"
    ARTIFACT_WRITE = "artifact.write"
    MEMORY_READ = "memory.read"
    MEMORY_WRITE = "memory.write"
    MEMORY_MANAGE = "memory.manage"
    APPLICATION_READ = "application.read"
    APPLICATION_WRITE = "application.write"
    AGENT_READ = "agent.read"
    AGENT_WRITE = "agent.write"
    SKILL_READ = "skill.read"
    SKILL_WRITE = "skill.write"
    WORKFLOW_READ = "workflow.read"
    WORKFLOW_WRITE = "workflow.write"
    TEAM_DEFINITION_READ = "team_definition.read"
    TEAM_DEFINITION_WRITE = "team_definition.write"
    TOOL_READ = "tool.read"
    TOOL_RULE_SESSION = "tool_rule.session"
    TOOL_RULE_MANAGE = "tool_rule.manage"
    MCP_READ = "mcp.read"
    MCP_WRITE = "mcp.write"
    MCP_MANAGE = "mcp.manage"
    MODEL_READ = "model.read"
    MODEL_MANAGE = "model.manage"
    MAIL_MANAGE = "mail.manage"
    DATASET_READ = "dataset.read"
    DATASET_WRITE = "dataset.write"
    DATASET_EXPORT = "dataset.export"
    DATASET_SHARE = "dataset.share"
    DATASET_MANAGE = "dataset.manage"
    PIPELINE_READ = "pipeline.read"
    PIPELINE_WRITE = "pipeline.write"
    PIPELINE_RUN = "pipeline.run"
    DATASOURCE_READ = "datasource.read"
    DATASOURCE_MANAGE = "datasource.manage"
    DATASOURCE_USE = "datasource.use"
    ONTOLOGY_READ = "ontology.read"
    ONTOLOGY_WRITE = "ontology.write"
    ONTOLOGY_MANAGE = "ontology.manage"
    ONTOLOGY_EXECUTE = "ontology.execute"
    MARKET_READ = "market.read"
    MARKET_WRITE = "market.write"


# 空库初始化写入当前目录，已有库的权限变更由对应版本迁移处理。
PERMISSION_CATALOG: tuple[tuple[Permission, str, str, bool], ...] = (
    (Permission.WORKSPACE_READ, "工作区", "查看工作区", True),
    (Permission.WORKSPACE_UPDATE, "工作区", "编辑工作区", True),
    (Permission.WORKSPACE_DELETE, "工作区", "删除工作区", False),
    (Permission.MEMBER_READ, "成员", "查看成员", True),
    (Permission.MEMBER_INVITE, "成员", "邀请成员", True),
    (Permission.MEMBER_REVIEW, "成员", "审核工作区加入申请", True),
    (Permission.MEMBER_REMOVE, "成员", "移除成员", True),
    (Permission.ROLE_MANAGE, "成员", "管理角色及分配", False),
    (Permission.DEPARTMENT_READ, "部门", "查看部门", True),
    (Permission.DEPARTMENT_WRITE, "部门", "编辑负责的部门", True),
    (Permission.DEPARTMENT_MANAGE, "部门", "管理全部部门", True),
    (Permission.GROUP_READ, "群组", "查看可访问的群组", True),
    (Permission.GROUP_WRITE, "群组", "新建及操作可管理的群组", True),
    (Permission.GROUP_MANAGE, "群组", "管理全部群组和查看私有群组", True),
    (Permission.SESSION_READ, "会话", "读取可访问的会话", True),
    (Permission.SESSION_WRITE, "会话", "创建、运行及编辑自己的会话", True),
    (Permission.ARTIFACT_READ, "制品", "查看可访问的制品", True),
    (Permission.ARTIFACT_WRITE, "制品", "上传制品", True),
    (Permission.MEMORY_READ, "记忆", "读取记忆", True),
    (Permission.MEMORY_WRITE, "记忆", "维护记忆", True),
    (Permission.MEMORY_MANAGE, "记忆", "管理工作区长期记忆", False),
    (Permission.APPLICATION_READ, "应用", "查看应用与构建日志", True),
    (Permission.APPLICATION_WRITE, "应用", "开发及构建应用", True),
    (Permission.AGENT_READ, "Agent", "查看 Agent", True),
    (Permission.AGENT_WRITE, "Agent", "配置 Agent", True),
    (Permission.SKILL_READ, "技能", "查看技能", True),
    (Permission.SKILL_WRITE, "技能", "维护技能", True),
    (Permission.WORKFLOW_READ, "工作流", "查看工作流", True),
    (Permission.WORKFLOW_WRITE, "工作流", "配置工作流", True),
    (Permission.TEAM_DEFINITION_READ, "团队定义", "查看团队定义", True),
    (Permission.TEAM_DEFINITION_WRITE, "团队定义", "配置团队定义", True),
    (Permission.TOOL_READ, "工具", "查看工具目录", True),
    (Permission.TOOL_RULE_SESSION, "工具审批", "管理自己的会话工具规则", True),
    (Permission.TOOL_RULE_MANAGE, "工具审批", "管理工作区级工具规则", True),
    (Permission.MCP_READ, "MCP", "查看可访问的 MCP 服务", True),
    (Permission.MCP_WRITE, "MCP", "管理私有 MCP 服务", True),
    (Permission.MCP_MANAGE, "MCP", "管理共享 MCP 服务", True),
    (Permission.MODEL_READ, "模型", "查看和设置会话模型偏好", True),
    (Permission.MODEL_MANAGE, "模型", "管理工作区模型供应商与场景", False),
    (Permission.MAIL_MANAGE, "邮件", "管理工作区邮件服务", False),
    (Permission.DATASET_READ, "数据集", "查看数据集", True),
    (Permission.DATASET_WRITE, "数据集", "创建与维护数据集", True),
    (Permission.DATASET_EXPORT, "数据集", "导出数据集", True),
    (Permission.DATASET_SHARE, "数据集", "创建与维护外部分享", True),
    (Permission.DATASET_MANAGE, "数据集", "管理与审核数据集", True),
    (Permission.PIPELINE_READ, "流水线", "查看流水线及任务", True),
    (Permission.PIPELINE_WRITE, "流水线", "创建和配置流水线及任务", True),
    (Permission.PIPELINE_RUN, "流水线", "运行流水线、脚本与任务", True),
    (Permission.DATASOURCE_READ, "数据源", "查看外部数据库数据源", True),
    (Permission.DATASOURCE_MANAGE, "数据源", "管理外部数据库连接与授权", True),
    (Permission.DATASOURCE_USE, "数据源", "使用已授权的外部数据库连接", True),
    (Permission.ONTOLOGY_READ, "本体", "查看本体和运行数据", True),
    (Permission.ONTOLOGY_WRITE, "本体", "编辑本体与探索材料", True),
    (Permission.ONTOLOGY_MANAGE, "本体", "发布本体与管理运行态", True),
    (Permission.ONTOLOGY_EXECUTE, "本体", "试运行并执行本体动作", True),
    (Permission.MARKET_READ, "市场", "浏览市场", True),
    (Permission.MARKET_WRITE, "市场", "上架、安装与更新市场资源", True),
)

ADMIN_ROLE_CODE = "admin"
