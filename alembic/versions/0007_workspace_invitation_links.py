"""增加工作区邀请链接和加入申请审核。"""

from uuid import uuid4

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID


revision = "0007_workspace_invitation_links"
down_revision = "0006_department_uniqueness"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "workspace_invitation_links",
        sa.Column("id", UUID(as_uuid=True), nullable=False, comment="邀请链接ID"),
        sa.Column(
            "workspace_id",
            UUID(as_uuid=True),
            nullable=False,
            comment="工作区ID（关联 workspaces.id 主键）",
        ),
        sa.Column(
            "created_by_user_id",
            UUID(as_uuid=True),
            nullable=True,
            comment="创建人用户ID（关联 users.id 主键）",
        ),
        sa.Column(
            "token_hash",
            sa.String(length=64),
            nullable=False,
            comment="邀请 token 的 SHA-256 摘要，不保存原始 token",
        ),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False, comment="链接失效时间"),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True, comment="撤销时间"),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
            comment="创建时间",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
            comment="更新时间",
        ),
        sa.Column(
            "is_deleted",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
            comment="软删除标记: false 有效 / true 已删除",
        ),
        sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True, comment="软删除时间"),
        sa.ForeignKeyConstraint(
            ["workspace_id"], ["organization.workspaces.id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(
            ["created_by_user_id"], ["organization.users.id"], ondelete="SET NULL"
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("token_hash", name="uq_workspace_invitation_links_token_hash"),
        schema="organization",
        comment="工作区邀请注册链接",
    )
    op.create_index(
        "ix_workspace_invitation_links_workspace_created",
        "workspace_invitation_links",
        ["workspace_id", "created_at"],
        schema="organization",
    )
    op.create_index(
        "ix_workspace_invitation_links_expires_at",
        "workspace_invitation_links",
        ["expires_at"],
        schema="organization",
    )

    op.create_table(
        "workspace_join_requests",
        sa.Column("id", UUID(as_uuid=True), nullable=False, comment="加入申请ID"),
        sa.Column(
            "workspace_id",
            UUID(as_uuid=True),
            nullable=False,
            comment="工作区ID（关联 workspaces.id 主键）",
        ),
        sa.Column(
            "user_id",
            UUID(as_uuid=True),
            nullable=False,
            comment="申请人用户ID（关联 users.id 主键）",
        ),
        sa.Column(
            "invitation_link_id",
            UUID(as_uuid=True),
            nullable=True,
            comment="邀请链接ID（关联 workspace_invitation_links.id 主键）",
        ),
        sa.Column(
            "status",
            sa.String(length=16),
            server_default="pending",
            nullable=False,
            comment="审核状态：pending 待审核 / approved 已批准 / rejected 已拒绝",
        ),
        sa.Column(
            "reviewed_by_user_id",
            UUID(as_uuid=True),
            nullable=True,
            comment="审核人用户ID（关联 users.id 主键）",
        ),
        sa.Column("reviewed_at", sa.DateTime(timezone=True), nullable=True, comment="审核时间"),
        sa.Column("review_note", sa.String(length=1000), nullable=True, comment="审核意见"),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
            comment="创建时间",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
            comment="更新时间",
        ),
        sa.Column(
            "is_deleted",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
            comment="软删除标记: false 有效 / true 已删除",
        ),
        sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True, comment="软删除时间"),
        sa.CheckConstraint(
            "status IN ('pending', 'approved', 'rejected')",
            name="ck_workspace_join_requests_status",
        ),
        sa.ForeignKeyConstraint(
            ["workspace_id"], ["organization.workspaces.id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(
            ["user_id"], ["organization.users.id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(
            ["invitation_link_id"],
            ["organization.workspace_invitation_links.id"],
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["reviewed_by_user_id"], ["organization.users.id"], ondelete="SET NULL"
        ),
        sa.PrimaryKeyConstraint("id"),
        schema="organization",
        comment="工作区邀请链接加入申请",
    )
    op.create_index(
        "uq_workspace_join_requests_pending_user",
        "workspace_join_requests",
        ["workspace_id", "user_id"],
        unique=True,
        schema="organization",
        postgresql_where=sa.text("status = 'pending' AND NOT is_deleted"),
    )
    op.create_index(
        "ix_workspace_join_requests_workspace_status",
        "workspace_join_requests",
        ["workspace_id", "status"],
        schema="organization",
    )
    op.create_index(
        "ix_workspace_join_requests_invitation_user",
        "workspace_join_requests",
        ["invitation_link_id", "user_id"],
        schema="organization",
    )

    bind = op.get_bind()
    bind.execute(
        sa.text(
            """INSERT INTO permission.permissions (id, code, category, name, delegable)
            VALUES (:id, 'member.review', '成员', '审核工作区加入申请', true)
            ON CONFLICT (code) DO NOTHING"""
        ),
        {"id": uuid4()},
    )
    permission_id = bind.scalar(
        sa.text("SELECT id FROM permission.permissions WHERE code = 'member.review'")
    )
    role_ids = bind.scalars(
        sa.text("SELECT id FROM permission.roles WHERE code = 'admin' AND NOT is_deleted")
    ).all()
    for role_id in role_ids:
        bind.execute(
            sa.text(
                """INSERT INTO permission.role_permissions (id, role_id, permission_id)
                VALUES (:id, :role_id, :permission_id)
                ON CONFLICT (role_id, permission_id) DO NOTHING"""
            ),
            {"id": uuid4(), "role_id": role_id, "permission_id": permission_id},
        )


def downgrade() -> None:
    bind = op.get_bind()
    permission_id = bind.scalar(
        sa.text("SELECT id FROM permission.permissions WHERE code = 'member.review'")
    )
    if permission_id is not None:
        bind.execute(
            sa.text("DELETE FROM permission.role_permissions WHERE permission_id = :permission_id"),
            {"permission_id": permission_id},
        )
        bind.execute(
            sa.text("DELETE FROM permission.permissions WHERE id = :permission_id"),
            {"permission_id": permission_id},
        )

    op.drop_index(
        "ix_workspace_join_requests_invitation_user",
        table_name="workspace_join_requests",
        schema="organization",
    )
    op.drop_index(
        "ix_workspace_join_requests_workspace_status",
        table_name="workspace_join_requests",
        schema="organization",
    )
    op.drop_index(
        "uq_workspace_join_requests_pending_user",
        table_name="workspace_join_requests",
        schema="organization",
    )
    op.drop_table("workspace_join_requests", schema="organization")
    op.drop_index(
        "ix_workspace_invitation_links_expires_at",
        table_name="workspace_invitation_links",
        schema="organization",
    )
    op.drop_index(
        "ix_workspace_invitation_links_workspace_created",
        table_name="workspace_invitation_links",
        schema="organization",
    )
    op.drop_table("workspace_invitation_links", schema="organization")
