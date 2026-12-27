"""保存每轮独立的团队任务、验收结果与审查基线。"""

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

from alembic import op

revision = "0017_turn_collaboration"
down_revision = "0016_execution_targets"
branch_labels = None
depends_on = None

_SCHEMA = "runtime"
_EXECUTION = {
    "session_inputs": "发言执行快照，空为系统默认。id 和 default.id 按 type 关联 agent 的 agents.id、",
    "session_turns": "回合执行快照，空为系统默认。id 按 type 关联 agent 的 agents.id、",
}
_TARGETS = "team 的 team_definitions.id 或 workflow 的 workflows.id，"
_MEMBERS = "团队 members 中的 agent_id 关联 agents.id"


def upgrade() -> None:
    column = sa.Column(
        "collaboration",
        JSONB(none_as_null=True),
        nullable=True,
        comment=(
            "本轮协作计划与交付回执，members.agent_id 关联 agents.id，"
            "members.assignment_id 为本轮任务标识，build_id 关联 application_builds.id"
        ),
    )
    op.add_column("session_turns", column, schema=_SCHEMA)
    for table, prefix in _EXECUTION.items():
        op.alter_column(
            table, "execution_target", schema=_SCHEMA, comment=prefix + _TARGETS + _MEMBERS,
        )


def downgrade() -> None:
    for table, prefix in _EXECUTION.items():
        op.alter_column(
            table, "execution_target", schema=_SCHEMA, comment=prefix + _TARGETS + "临时" + _MEMBERS,
        )
    op.drop_column("session_turns", "collaboration", schema=_SCHEMA)
