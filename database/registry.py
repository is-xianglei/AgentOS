"""ORM 模型注册入口：导入所有实体，确保 Base.metadata 与映射关系完整。

Alembic autogenerate 与字符串式 relationship() 都依赖此处的副作用导入。
遗漏任一模块会导致自动迁移误判为删表，因此新增实体必须同步登记到这里。
"""

from agent.models import (  # noqa: F401
    AgentMcpServerRecord,
    AgentRecord,
    AgentSkillRecord,
    AgentToolRecord,
)
from department.models import DepartmentRecord  # noqa: F401
from group.models import GroupMemberRecord, GroupRecord  # noqa: F401
from interaction.models import InteractionRequestRecord, RuntimeSuspensionRecord  # noqa: F401
from market.models import (  # noqa: F401
    MarketInstallRecord,
    MarketListingRecord,
    MarketVersionRecord,
)
from memory.models import (  # noqa: F401
    MemoryItemRecord,
    MemoryJobRecord,
    MemoryRevisionRecord,
    MemorySourceRecord,
    MemorySpaceRecord,
    TurnMemoryContextRecord,
)
from mcp_server.models import (  # noqa: F401
    McpOAuthClientRecord,
    McpOAuthTokenRecord,
    McpServerRecord,
    McpServerSecretRecord,
)
from model_service.models import ModelProviderRecord, ModelRoleRecord  # noqa: F401
from permission.models import PermissionRuleRecord  # noqa: F401
from plan.models import SessionPlanRecord  # noqa: F401
from sandbox.models import (  # noqa: F401
    SandboxCommandRecord,
    SandboxRecord,
    SandboxReleaseRecord,
)
from session.models import (  # noqa: F401
    SessionInputRecord,
    SessionMessage,
    SessionRecord,
    SessionSnapshot,
    SessionTurnRecord,
)
from skill.models import SkillRecord  # noqa: F401
from task.models import TaskRecord  # noqa: F401
from team.models import (  # noqa: F401
    SubAgentRunRecord,
    TeamActivationRecord,
    TeamMemberMessageRecord,
    TeamMemberRecord,
    TeamMessageRecord,
    TeamRecord,
    TeamRequestRecord,
)
from team_definition.models import TeamDefinitionMemberRecord, TeamDefinitionRecord  # noqa: F401
from tools.models import ToolCallRecord, ToolRecord  # noqa: F401
from user.models import UserRecord  # noqa: F401
from workflow.models import WorkflowAgentRecord, WorkflowRecord, WorkflowTurnRecord  # noqa: F401
from workspace.models import WorkspaceMemberRecord, WorkspaceRecord  # noqa: F401
