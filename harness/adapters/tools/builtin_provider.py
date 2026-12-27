"""内置工具来源：取代原 build_tool_registry()，按固定顺序产出全部内置工具。"""

from collections.abc import Callable

from harness.adapters.tools.builtin import (
    AgentTool,
    ApplicationCatalogTool,
    ApplicationCreateTool,
    ApplicationDescribeDraftTool,
    ApplicationDevelopTool,
    ApplicationOntologyReleasesTool,
    ApplicationRuntimeGetPageContextTool,
    ApplicationRuntimeReadTool,
    ApplicationRuntimeRunActionTool,
    ApplicationSaveDraftTool,
    ApplicationUICommandTool,
    ApplyMappingPatchTool,
    AskUserQuestionTool,
    BashListTool,
    BashOutputTool,
    BashStopTool,
    BashTool,
    EditTool,
    EnterPlanModeTool,
    ExitPlanModeTool,
    GlobTool,
    GrepTool,
    ListMessagesTool,
    MappingContextTool,
    OntologyDescribeTool,
    OntologyListTool,
    OntologyQueryTool,
    OntologyRunActionTool,
    OntologySemanticWriteTool,
    OntologySentinelTool,
    ReadArtifactTool,
    ReadTool,
    SendMessageTool,
    SkillResourceTool,
    SkillRunTool,
    SkillTool,
    SuggestMappingConnectionsTool,
    TaskCreateTool,
    TaskGetTool,
    TaskListTool,
    TaskUpdateTool,
    TeamCreateTool,
    TeamDelegateTool,
    TeamListTool,
    TeamSpawnTool,
    TeamWaitTool,
    WritePlanTool,
    WriteTool,
)
from harness.app.ports import ModelResolver, ToolProvider
from harness.app.tool_set import ToolSet
from harness.domain.tool import Tool


class BuiltinToolProvider(ToolProvider):
    """内置工具来源。列表顺序就是发给模型的工具顺序，提示缓存依赖它，不要随意调整。"""

    def __init__(self, models: Callable[[], ModelResolver]) -> None:
        self._models = models

    def list_tools(self) -> list[Tool]:
        return [
            # 强制人工交互工具，仅主运行时处理，不进入普通 ToolExecutor 执行路径。
            AskUserQuestionTool(),
            EnterPlanModeTool(),
            ExitPlanModeTool(),
            WritePlanTool(),
            # 文件工具
            ReadTool(),
            ReadArtifactTool(),
            WriteTool(),
            EditTool(),
            GlobTool(),
            GrepTool(),
            # Shell 工具：命令在会话沙箱里执行，后三个查看、停止、列出后台命令
            BashTool(),
            BashOutputTool(),
            BashStopTool(),
            BashListTool(),
            # 任务工具
            TaskCreateTool(),
            TaskGetTool(),
            TaskUpdateTool(),
            TaskListTool(),
            # 团队工具
            TeamCreateTool(),
            TeamSpawnTool(),
            TeamListTool(),
            TeamDelegateTool(),
            TeamWaitTool(),
            SendMessageTool(),
            ListMessagesTool(),
            AgentTool(),
            # Skill 工具组:发现走系统提示注入(catalog),加载/读资源/执行走这三个工具。
            SkillTool(),
            SkillResourceTool(),
            SkillRunTool(),
            # 本体工具组（docs/ontology-design.html P6）：只绑定到自建 Agent 与 Workflow 节点。
            OntologyListTool(),
            OntologyDescribeTool(),
            OntologyQueryTool(),
            OntologyRunActionTool(),
            OntologySentinelTool(),
            OntologySemanticWriteTool(),
            # 数据映射工具。建议只读，补丁写入需要审批并校验草稿 revision。
            MappingContextTool(),
            SuggestMappingConnectionsTool(self._models),
            ApplyMappingPatchTool(self._models),
            # 普通主 Agent 可创建应用或选择草稿，源码和运行工具按会话上下文注入。
            ApplicationCatalogTool(),
            ApplicationOntologyReleasesTool(),
            ApplicationCreateTool(),
            ApplicationDevelopTool(),
            ApplicationDescribeDraftTool(),
            ApplicationSaveDraftTool(),
            ApplicationRuntimeGetPageContextTool(),
            ApplicationRuntimeReadTool(),
            ApplicationRuntimeRunActionTool(),
            ApplicationUICommandTool(),
        ]


def builtin_tool_set(models: Callable[[], ModelResolver]) -> ToolSet:
    """只含内置工具的工具集；目前全部调用方都只用内置工具，阶段 7 改由组装根装配。"""
    return ToolSet.from_providers(BuiltinToolProvider(models))
