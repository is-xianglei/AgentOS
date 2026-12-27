"""保存入队发言及实际执行回合的执行对象快照。"""

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

from alembic import op

revision = "0016_execution_targets"
down_revision = "0015_turn_context_usage"
branch_labels = None
depends_on = None

_SCHEMA = "runtime"
_DEFAULT_COMMENTS = {
    "agent_id": (
        "会话绑定的 Agent ID（关联 agents.id 主键），空表示使用默认 Agent",
        "会话默认自建 Agent ID（关联 agents.id 主键）",
    ),
    "workflow_id": (
        "会话锁定的 Workflow ID（关联 workflows.id 主键），空表示普通 Agent 会话",
        "会话默认 Workflow ID（关联 workflows.id 主键）",
    ),
    "team_definition_id": (
        "新建会话选用的 Team 定义ID（关联 team_definitions.id 主键），空表示未绑定 Team，名单已做快照",
        "会话默认 Team 定义ID（关联 team_definitions.id 主键），选用时保存成员名单快照",
    ),
}
_COMMENTS = {
    "session_inputs": (
        "发言执行快照，空为系统默认。id 和 default.id 按 type 关联 agent 的 agents.id、"
        "team 的 team_definitions.id 或 workflow 的 workflows.id，"
        "临时团队 members 中的 agent_id 关联 agents.id"
    ),
    "session_turns": (
        "回合执行快照，空为系统默认。id 按 type 关联 agent 的 agents.id、"
        "team 的 team_definitions.id 或 workflow 的 workflows.id，"
        "临时团队 members 中的 agent_id 关联 agents.id"
    ),
}


def upgrade() -> None:
    for name, (_, current) in _DEFAULT_COMMENTS.items():
        op.alter_column("sessions", name, schema=_SCHEMA, comment=current)
    for table, comment in _COMMENTS.items():
        column = sa.Column(
            "execution_target", JSONB(none_as_null=True), nullable=True, comment=comment,
        )
        op.add_column(table, column, schema=_SCHEMA)
        # 旧版本会话的执行对象不可切换，先固化历史，避免未来改默认值影响旧回合和队列。
        op.execute(
            f"""
            UPDATE {_SCHEMA}.{table} AS item
            SET execution_target = CASE
                WHEN s.agent_id IS NOT NULL
                    THEN jsonb_build_object('type', 'agent', 'id', s.agent_id)
                WHEN s.team_definition_id IS NOT NULL
                    THEN jsonb_build_object('type', 'team', 'id', s.team_definition_id)
                ELSE jsonb_build_object('type', 'workflow', 'id', s.workflow_id)
            END
            FROM {_SCHEMA}.sessions AS s
            WHERE s.id = item.session_id
              AND COALESCE(s.agent_id, s.team_definition_id, s.workflow_id) IS NOT NULL
            """
        )


def downgrade() -> None:
    for table in reversed(_COMMENTS):
        op.drop_column(table, "execution_target", schema=_SCHEMA)
    for name, (previous, _) in _DEFAULT_COMMENTS.items():
        op.alter_column("sessions", name, schema=_SCHEMA, comment=previous)
