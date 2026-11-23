"""子运行显示名：subagent_runs 新增 agent_name（NOT NULL，回填存量行），改正 agent_id 列注释。

docs/stream-attribution-design.md §7.1、§8.3、§15.1 第 4 条：运行记录记下子运行当时的显示名，流与 REST 同源。
member_name 是带 wf- / delegate- 前缀、截断到 120 的内部运行标识，不能当显示名；按 agent_id 现查 agents.name
又会在 Agent 改名、删除后与当时的流不一致，内置子代理也没有 Agent 行，所以落列。
回填（迁移里只用 SQL，不导入 ORM）：
- agent_id 非空：取 agents.name（软删的 Agent 行仍在，照取）；
- agent_id 为空、member_name 以 wf- 或 delegate- 开头：Agent 已被物理删除（外键 SET NULL），去掉前缀；
- 其余（内置子代理）：取 member_name（即 agent_type 值）。
agent_id 列注释的旧值写的是「仅Workflow成员填写」，委派自建 Agent 也填，一并改正。

Revision ID: 0043_subagent_run_agent_name
Revises: 0042_client_input_id
"""

import sqlalchemy as sa

from alembic import op

revision = "0043_subagent_run_agent_name"
down_revision = "0042_client_input_id"
branch_labels = None
depends_on = None

# 先加可空列（不重写表）、回填、再改 NOT NULL（扫一遍表校验）；表只有子运行记录，持锁时间短。
# 等锁有上界，撞上运行中的后端时失败重试而不是挡住其他读写。
_LOCK_TIMEOUT = "SET LOCAL lock_timeout = '5s'"

_AGENT_NAME_COMMENT = "子运行显示名：数据库Agent为agents.name原文，内置子代理为agent_type值"
_AGENT_ID_COMMENT = "成员对应的Agent ID，委派自建Agent与Workflow成员填写，内置子代理与团队成员为空"
_AGENT_ID_COMMENT_OLD = "成员对应的Agent ID，仅Workflow成员填写，内置子代理与团队成员为空"

# 关联到 Agent 的取运行时现存的 agents.name（不经软删过滤）；关联不上的按 member_name 去掉运行标识前缀，
# 内置子代理的 member_name 就是 agent_type 值。
_BACKFILL = """
UPDATE subagent_runs AS r
SET agent_name = COALESCE(
    (SELECT a.name FROM agents AS a WHERE a.id = r.agent_id),
    CASE
        WHEN r.member_name LIKE 'wf-%' THEN substr(r.member_name, length('wf-') + 1)
        WHEN r.member_name LIKE 'delegate-%' THEN substr(r.member_name, length('delegate-') + 1)
        ELSE r.member_name
    END
)
"""


def upgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.add_column(
        "subagent_runs",
        sa.Column("agent_name", sa.String(length=128), nullable=True, comment=_AGENT_NAME_COMMENT),
    )
    op.execute(_BACKFILL)
    op.alter_column(
        "subagent_runs",
        "agent_name",
        existing_type=sa.String(length=128),
        nullable=False,
        existing_comment=_AGENT_NAME_COMMENT,
    )
    op.alter_column(
        "subagent_runs",
        "agent_id",
        existing_type=sa.Integer(),
        existing_nullable=True,
        comment=_AGENT_ID_COMMENT,
        existing_comment=_AGENT_ID_COMMENT_OLD,
    )


def downgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.alter_column(
        "subagent_runs",
        "agent_id",
        existing_type=sa.Integer(),
        existing_nullable=True,
        comment=_AGENT_ID_COMMENT_OLD,
        existing_comment=_AGENT_ID_COMMENT,
    )
    op.drop_column("subagent_runs", "agent_name")
