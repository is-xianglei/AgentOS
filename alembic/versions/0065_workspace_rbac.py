"""建立工作区多角色授权，并合并原有的 owner 和 admin。"""

import sqlalchemy as sa

from alembic import op

revision = "0065_workspace_rbac"
down_revision = "0064_application_logs_redis"
branch_labels = None
depends_on = None

# 迁移保留创建时的权限快照。后续新增权限由新迁移登记，并同步授予系统 Admin。
_PERMISSIONS = (
    ("workspace.read", "工作区", "查看工作区", True),
    ("workspace.update", "工作区", "编辑工作区", True),
    ("workspace.delete", "工作区", "删除工作区", False),
    ("member.read", "成员", "查看成员", True),
    ("member.invite", "成员", "邀请成员", True),
    ("member.remove", "成员", "移除成员", True),
    ("role.manage", "成员", "管理角色及分配", False),
    ("department.read", "部门", "查看部门", True),
    ("department.write", "部门", "编辑负责的部门", True),
    ("department.manage", "部门", "管理全部部门", True),
    ("group.read", "群组", "查看可访问的群组", True),
    ("group.write", "群组", "新建及操作可管理的群组", True),
    ("group.manage", "群组", "管理全部群组和查看私有群组", True),
    ("session.read", "会话", "读取可访问的会话", True),
    ("session.write", "会话", "创建、运行及编辑自己的会话", True),
    ("artifact.read", "制品", "查看可访问的制品", True),
    ("artifact.write", "制品", "上传制品", True),
    ("memory.read", "记忆", "读取记忆", True),
    ("memory.write", "记忆", "维护记忆", True),
    ("application.read", "应用", "查看应用与构建日志", True),
    ("application.write", "应用", "开发及构建应用", True),
    ("agent.read", "Agent", "查看 Agent", True),
    ("agent.write", "Agent", "配置 Agent", True),
    ("skill.read", "技能", "查看技能", True),
    ("skill.write", "技能", "维护技能", True),
    ("workflow.read", "工作流", "查看工作流", True),
    ("workflow.write", "工作流", "配置工作流", True),
    ("team_definition.read", "团队定义", "查看团队定义", True),
    ("team_definition.write", "团队定义", "配置团队定义", True),
    ("tool.read", "工具", "查看工具目录", True),
    ("tool_rule.session", "工具审批", "管理自己的会话工具规则", True),
    ("tool_rule.manage", "工具审批", "管理工作区级工具规则", True),
    ("mcp.read", "MCP", "查看可访问的 MCP 服务", True),
    ("mcp.write", "MCP", "管理私有 MCP 服务", True),
    ("mcp.manage", "MCP", "管理共享 MCP 服务", True),
    ("model.read", "模型", "查看和设置会话模型偏好", True),
    ("model.manage", "模型", "管理工作区模型供应商与场景", True),
    ("dataset.read", "数据集", "查看数据集", True),
    ("dataset.write", "数据集", "创建与维护数据集", True),
    ("dataset.export", "数据集", "导出数据集", True),
    ("dataset.share", "数据集", "创建与维护外部分享", True),
    ("dataset.manage", "数据集", "管理与审核数据集", True),
    ("pipeline.read", "流水线", "查看流水线及任务", True),
    ("pipeline.write", "流水线", "创建和配置流水线及任务", True),
    ("pipeline.run", "流水线", "运行流水线、脚本与任务", True),
    ("ontology.read", "本体", "查看本体和运行数据", True),
    ("ontology.write", "本体", "编辑本体与探索材料", True),
    ("ontology.manage", "本体", "发布本体与管理运行态", True),
    ("ontology.execute", "本体", "试运行并执行本体动作", True),
    ("market.read", "市场", "浏览市场", True),
    ("market.write", "市场", "上架、安装与更新市场资源", True),
)


def _audit_columns() -> list[sa.Column]:
    return [
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False,
            server_default=sa.func.now(), comment="创建时间",
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), nullable=False,
            server_default=sa.func.now(), comment="更新时间",
        ),
        sa.Column(
            "is_deleted", sa.Boolean(), nullable=False, server_default=sa.false(),
            comment="软删除标记: false 有效 / true 已删除",
        ),
        sa.Column(
            "deleted_at", sa.DateTime(timezone=True), nullable=True,
            comment="软删除时间, 空表示未删除",
        ),
    ]


def upgrade() -> None:
    op.create_unique_constraint(
        "uq_workspace_members_workspace_id", "workspace_members", ["workspace_id", "id"]
    )
    op.create_table(
        "roles",
        sa.Column("id", sa.Integer(), primary_key=True, comment="角色ID"),
        sa.Column(
            "workspace_id", sa.Integer(), sa.ForeignKey("workspaces.id", ondelete="CASCADE"),
            nullable=False, comment="所属工作区ID（关联 workspaces.id 主键）",
        ),
        sa.Column("code", sa.String(64), nullable=False, comment="工作区内稳定角色编码"),
        sa.Column("name", sa.String(100), nullable=False, comment="角色名称"),
        sa.Column("description", sa.String(500), nullable=False, comment="角色描述"),
        sa.Column("is_system", sa.Boolean(), nullable=False, comment="是否为受保护的系统角色"),
        sa.Column(
            "created_by_user_id", sa.Integer(), sa.ForeignKey("users.id", ondelete="SET NULL"),
            comment="创建人用户ID（关联 users.id 主键；迁移生成时可为空）",
        ),
        *_audit_columns(),
        sa.UniqueConstraint("workspace_id", "id", name="uq_roles_workspace_id"),
        sa.UniqueConstraint("workspace_id", "code", name="uq_roles_workspace_code"),
        sa.CheckConstraint("is_system = (code = 'admin')", name="ck_roles_system_code"),
        comment="工作区角色",
    )
    op.create_index(
        "uq_roles_workspace_active_name", "roles", ["workspace_id", "name"],
        unique=True, postgresql_where=sa.text("NOT is_deleted"),
    )
    permissions = op.create_table(
        "permissions",
        sa.Column("id", sa.Integer(), primary_key=True, comment="权限点ID"),
        sa.Column("code", sa.String(100), nullable=False, unique=True, comment="唯一权限编码"),
        sa.Column("name", sa.String(100), nullable=False, comment="权限展示名"),
        sa.Column("category", sa.String(100), nullable=False, comment="管理页面的分组名称"),
        sa.Column("delegable", sa.Boolean(), nullable=False, comment="是否允许分配给自定义角色"),
        *_audit_columns(),
        comment="平台业务权限目录",
    )
    op.create_table(
        "role_permissions",
        sa.Column("id", sa.Integer(), primary_key=True, comment="角色权限关联ID"),
        sa.Column(
            "role_id", sa.Integer(), sa.ForeignKey("roles.id", ondelete="CASCADE"),
            nullable=False, comment="角色ID（关联 roles.id 主键）",
        ),
        sa.Column(
            "permission_id", sa.Integer(), sa.ForeignKey("permissions.id", ondelete="RESTRICT"),
            nullable=False, comment="权限点ID（关联 permissions.id 主键）",
        ),
        *_audit_columns(),
        sa.UniqueConstraint("role_id", "permission_id", name="uq_role_permissions_grant"),
        comment="角色持有的业务权限",
    )
    op.create_table(
        "workspace_member_roles",
        sa.Column("id", sa.Integer(), primary_key=True, comment="成员角色关联ID"),
        sa.Column(
            "workspace_id", sa.Integer(), nullable=False,
            comment="工作区ID（关联 workspaces.id 主键；成员与角色须同工作区）",
        ),
        sa.Column(
            "workspace_member_id", sa.Integer(), nullable=False,
            comment="成员记录ID（关联 workspace_members.id 主键）",
        ),
        sa.Column("role_id", sa.Integer(), nullable=False, comment="角色ID（关联 roles.id 主键）"),
        sa.Column(
            "assigned_by_user_id", sa.Integer(), sa.ForeignKey("users.id", ondelete="SET NULL"),
            comment="授权人用户ID（关联 users.id 主键；迁移生成时可为空）",
        ),
        *_audit_columns(),
        sa.ForeignKeyConstraint(
            ["workspace_id", "workspace_member_id"],
            ["workspace_members.workspace_id", "workspace_members.id"],
            name="fk_member_roles_workspace_member", ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["workspace_id", "role_id"], ["roles.workspace_id", "roles.id"],
            name="fk_member_roles_workspace_role", ondelete="CASCADE",
        ),
        sa.UniqueConstraint(
            "workspace_id", "workspace_member_id", "role_id", name="uq_workspace_member_roles_grant"
        ),
        comment="工作区成员的角色分配",
    )
    for table in ("roles", "permissions", "role_permissions", "workspace_member_roles"):
        op.create_index(f"ix_{table}_is_deleted", table, ["is_deleted"])
    op.create_index(
        "ix_workspace_member_roles_workspace_role", "workspace_member_roles",
        ["workspace_id", "role_id"],
    )
    rows = [
        {"code": code, "category": category, "name": name, "delegable": delegable}
        for code, category, name, delegable in _PERMISSIONS
    ]
    op.bulk_insert(permissions, rows)
    op.execute("""
        INSERT INTO roles (workspace_id, code, name, description, is_system)
        SELECT id, 'admin', 'Admin', '系统内置的工作区管理员', TRUE
        FROM workspaces WHERE NOT is_deleted
    """)
    op.execute("""
        INSERT INTO role_permissions (role_id, permission_id)
        SELECT roles.id, permissions.id FROM roles CROSS JOIN permissions
    """)
    op.execute("""
        INSERT INTO workspace_member_roles (workspace_id, workspace_member_id, role_id)
        SELECT member.workspace_id, member.id, roles.id
        FROM workspace_members AS member
        JOIN roles ON roles.workspace_id = member.workspace_id AND roles.code = 'admin'
        WHERE NOT member.is_deleted AND member.joined_at IS NOT NULL AND member.role IN ('owner', 'admin')
    """)
    # 若有效工作区没有可登录的管理员则整笔回滚，避免切换后无人可以授权。
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (
                SELECT 1 FROM workspaces w
                WHERE NOT w.is_deleted AND NOT w.suspended AND NOT EXISTS (
                    SELECT 1 FROM workspace_member_roles g
                    JOIN workspace_members m ON m.id = g.workspace_member_id
                    JOIN users u ON u.id = m.user_id
                    WHERE g.workspace_id = w.id AND NOT u.is_deleted AND NOT u.suspended
                )
            ) THEN
                RAISE EXCEPTION '存在无有效管理员的工作区，已中止迁移';
            END IF;
        END $$
    """)
    op.drop_index("ix_workspace_members_role", table_name="workspace_members")
    op.drop_constraint("ck_workspace_members_role", "workspace_members", type_="check")
    op.drop_column("workspace_members", "role")


def downgrade() -> None:
    """旧系统无法表示自定义角色。恢复单角色，并为每个工作区选一位有效 Admin 作为 owner。"""
    op.add_column(
        "workspace_members",
        sa.Column(
            "role", sa.String(32), server_default="member", nullable=False,
            comment="工作区角色: owner/admin/member",
        ),
    )
    op.execute("""
        UPDATE workspace_members AS member SET role = 'admin'
        FROM workspace_member_roles AS grant_row JOIN roles ON roles.id = grant_row.role_id
        WHERE grant_row.workspace_member_id = member.id
          AND NOT grant_row.is_deleted AND NOT roles.is_deleted AND roles.is_system
          AND NOT member.is_deleted
    """)
    op.execute("""
        WITH owners AS (
            SELECT DISTINCT ON (member.workspace_id) member.id
            FROM workspace_members AS member JOIN users ON users.id = member.user_id
            WHERE member.role = 'admin' AND member.joined_at IS NOT NULL
              AND NOT users.suspended AND NOT users.is_deleted
            ORDER BY member.workspace_id, member.id
        )
        UPDATE workspace_members SET role = 'owner' WHERE id IN (SELECT id FROM owners)
    """)
    op.create_check_constraint(
        "ck_workspace_members_role", "workspace_members", "role IN ('owner', 'admin', 'member')"
    )
    op.create_index("ix_workspace_members_role", "workspace_members", ["role"])
    for table in ("workspace_member_roles", "role_permissions", "permissions", "roles"):
        op.drop_table(table)
    op.drop_constraint("uq_workspace_members_workspace_id", "workspace_members", type_="unique")
