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
from application.models import (  # noqa: F401
    ApplicationArtifactRecord,
    ApplicationBuildRecord,
    ApplicationDraftRevisionRecord,
    ApplicationRecord,
    ApplicationRuntimeRecord,
    ApplicationVersionRecord,
)
from artifact.models import ArtifactRecord  # noqa: F401
from authorization.models import (  # noqa: F401
    PermissionRecord,
    RolePermissionRecord,
    RoleRecord,
    WorkspaceMemberRoleRecord,
)
from dataset.models import (  # noqa: F401
    DatasetChangesetRecord,
    DatasetChangesetRowRecord,
    DatasetImportJobRecord,
    DatasetMigrationJobRecord,
    DatasetRecord,
    DatasetReviewEditRecord,
    DatasetShareChangeRecord,
    DatasetShareRecord,
    DatasetVersionEventRecord,
    DatasetVersionRecord,

    DatasetWriteLockRecord,
    PipelineFileAssetRecord,
    PipelineRecord,
    PipelineRunRecord,
    PipelineScriptVersionRecord,
    PipelineTaskRecord,
    PipelineVersionRecord,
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
from ontology.models import (  # noqa: F401
    OntologyDomainRecord,
    OntologyRecord,
    OntologyTrialLinkRecord,
    OntologyTrialObjectRecord,
    OntologyTrialRunRecord,
    OntologyVersionRecord,
)
from ontology.exploration.models import (  # noqa: F401
    OntologyExplorationDocumentRecord,
    OntologyExplorationDraftRecord,
    OntologyExplorationQuestionRecord,
)
from ontology_runtime.models import (  # noqa: F401
    OntologyActionLogRecord,
    OntologyActionRuntimeRecord,
    OntologyCdcOutboxRecord,
    OntologyDynamicSentinelRecord,
    OntologyFactRecord,
    OntologyLinkInstanceRecord,
    OntologyMappingSourceRecord,
    OntologyNotificationRecord,
    OntologyObjectInstanceRecord,
    OntologySentinelEventRecord,
    OntologySentinelFiringRecord,
    OntologySentinelMatchRecord,
    OntologySentinelPatternCursorRecord,
    OntologySentinelPatternStateRecord,
    OntologySentinelRuntimeRecord,
)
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

# 本体实例与关系的变更捕获监听（before_flush 写 CDC outbox，docs/ontology-design.html D8）：
# 与映射一起在这里登记，保证「能拿到会话就一定已挂上监听」。
import ontology_runtime.capture  # noqa: E402,F401
