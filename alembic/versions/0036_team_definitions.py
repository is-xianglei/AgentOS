"""可复用 Team 定义：新增 team_definitions 与 team_definition_members，会话与运行时团队成员各加一列。

- team_definitions：工作区级的 Team 定义，未删除的定义在工作区内同名唯一；
- team_definition_members：定义的成员名单，成员名在 Team 内唯一（只算未删除的行），
  不能是 lead 或 *；同一个自建 Agent 可以用不同成员名出现多次；
- sessions：新增 team_definition_id（SET NULL），与 agent_id、workflow_id 互斥；
- team_members：新增 agent_id（SET NULL），Team 名单成员按自建 Agent 运行，与 agent_type 互斥。

Revision ID: 0036_team_definitions
Revises: 0035_team_mailbox
"""

import sqlalchemy as sa

from alembic import op

revision = "0036_team_definitions"
down_revision = "0035_team_mailbox"
branch_labels = None
depends_on = None


def _audit_columns() -> list[sa.Column]:
    # 注释与 database/base.py 中 Base 的审计字段保持一致，避免 autogenerate 报出注释差异。
    return [
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
            comment="创建时间",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
            comment="更新时间",
        ),
        sa.Column(
            "is_deleted",
            sa.Boolean(),
            nullable=False,
            server_default=sa.false(),
            comment="软删除标记: false 有效 / true 已删除",
        ),
        sa.Column(
            "deleted_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="软删除时间, 空表示未删除",
        ),
    ]


def upgrade() -> None:
    op.create_table(
        "team_definitions",
        sa.Column("id", sa.Integer(), primary_key=True, comment="Team定义ID"),
        sa.Column("workspace_id", sa.Integer(), nullable=False, comment="所属工作区ID"),
        sa.Column("name", sa.String(length=128), nullable=False, comment="Team名称"),
        sa.Column("description", sa.Text(), nullable=True, comment="Team用途说明"),
        sa.Column(
            "is_enabled",
            sa.Boolean(),
            nullable=False,
            server_default=sa.true(),
            comment="是否启用，停用后不能用于新建会话",
        ),
        sa.Column("created_by_user_id", sa.Integer(), nullable=False, comment="创建者用户ID"),
        *_audit_columns(),
        sa.ForeignKeyConstraint(
            ["workspace_id"],
            ["workspaces.id"],
            name="fk_team_definitions_workspace_id_workspaces",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["created_by_user_id"],
            ["users.id"],
            name="fk_team_definitions_created_by_user_id_users",
            ondelete="RESTRICT",
        ),
        comment="Team定义表",
    )
    for column in ("workspace_id", "is_enabled", "created_by_user_id", "is_deleted"):
        op.create_index(f"ix_team_definitions_{column}", "team_definitions", [column])
    op.create_index(
        "ix_team_definitions_workspace_enabled",
        "team_definitions",
        ["workspace_id", "is_enabled"],
    )
    op.create_index(
        "uq_team_definitions_active_workspace_name",
        "team_definitions",
        ["workspace_id", "name"],
        unique=True,
        postgresql_where=sa.text("is_deleted = false"),
    )

    op.create_table(
        "team_definition_members",
        sa.Column("id", sa.Integer(), primary_key=True, comment="成员ID"),
        sa.Column("definition_id", sa.Integer(), nullable=False, comment="所属Team定义ID"),
        sa.Column("agent_id", sa.Integer(), nullable=False, comment="成员对应的自建Agent ID"),
        sa.Column("name", sa.String(length=120), nullable=False, comment="成员名，Team内唯一"),
        sa.Column("role", sa.String(length=120), nullable=False, comment="成员角色说明"),
        sa.Column(
            "sort_order",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("0"),
            comment="展示与预建顺序，越小越靠前",
        ),
        *_audit_columns(),
        sa.ForeignKeyConstraint(
            ["definition_id"],
            ["team_definitions.id"],
            name="fk_team_definition_members_definition_id_team_definitions",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["agent_id"],
            ["agents.id"],
            name="fk_team_definition_members_agent_id_agents",
            ondelete="RESTRICT",
        ),
        sa.CheckConstraint(
            "name NOT IN ('lead', '*')",
            name="ck_team_definition_members_name_reserved",
        ),
        comment="Team定义成员表",
    )
    for column in ("definition_id", "agent_id", "is_deleted"):
        op.create_index(f"ix_team_definition_members_{column}", "team_definition_members", [column])
    op.create_index(
        "uq_team_definition_members_active_definition_name",
        "team_definition_members",
        ["definition_id", "name"],
        unique=True,
        postgresql_where=sa.text("is_deleted = false"),
    )

    op.add_column(
        "sessions",
        sa.Column(
            "team_definition_id",
            sa.Integer(),
            nullable=True,
            comment="新建会话时选用的Team定义ID，空表示未绑定Team；名单已快照进运行时团队",
        ),
    )
    op.create_foreign_key(
        "fk_sessions_team_definition_id_team_definitions",
        "sessions",
        "team_definitions",
        ["team_definition_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_index("ix_sessions_team_definition_id", "sessions", ["team_definition_id"])
    op.create_check_constraint(
        "ck_sessions_team_definition_exclusive",
        "sessions",
        "team_definition_id IS NULL OR (agent_id IS NULL AND workflow_id IS NULL)",
    )

    op.add_column(
        "team_members",
        sa.Column(
            "agent_id",
            sa.Integer(),
            nullable=True,
            comment="Team名单成员对应的自建Agent ID，内置类型队友为空",
        ),
    )
    op.create_foreign_key(
        "fk_team_members_agent_id_agents",
        "team_members",
        "agents",
        ["agent_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_index("ix_team_members_agent_id", "team_members", ["agent_id"])
    op.create_check_constraint(
        "ck_team_members_agent_source",
        "team_members",
        "agent_id IS NULL OR agent_type IS NULL",
    )


def downgrade() -> None:
    op.drop_constraint("ck_team_members_agent_source", "team_members", type_="check")
    op.drop_index("ix_team_members_agent_id", table_name="team_members")
    op.drop_constraint("fk_team_members_agent_id_agents", "team_members", type_="foreignkey")
    op.drop_column("team_members", "agent_id")

    op.drop_constraint("ck_sessions_team_definition_exclusive", "sessions", type_="check")
    op.drop_index("ix_sessions_team_definition_id", table_name="sessions")
    op.drop_constraint(
        "fk_sessions_team_definition_id_team_definitions", "sessions", type_="foreignkey"
    )
    op.drop_column("sessions", "team_definition_id")

    op.drop_index(
        "uq_team_definition_members_active_definition_name",
        table_name="team_definition_members",
    )
    for column in ("is_deleted", "agent_id", "definition_id"):
        op.drop_index(f"ix_team_definition_members_{column}", table_name="team_definition_members")
    op.drop_table("team_definition_members")

    op.drop_index("uq_team_definitions_active_workspace_name", table_name="team_definitions")
    op.drop_index("ix_team_definitions_workspace_enabled", table_name="team_definitions")
    for column in ("is_deleted", "created_by_user_id", "is_enabled", "workspace_id"):
        op.drop_index(f"ix_team_definitions_{column}", table_name="team_definitions")
    op.drop_table("team_definitions")
