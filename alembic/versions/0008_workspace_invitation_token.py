"""保存工作区邀请 token，支持管理列表持续显示注册链接。"""

from alembic import op
import sqlalchemy as sa


revision = "0008_workspace_invitation_token"
down_revision = "0007_workspace_invitation_links"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # 旧版撤销状态等价于删除，切换为 Base 软删除后不会再进入管理列表。
    op.execute(
        "UPDATE organization.workspace_invitation_links "
        "SET is_deleted = true, deleted_at = revoked_at "
        "WHERE revoked_at IS NOT NULL AND NOT is_deleted"
    )
    op.add_column(
        "workspace_invitation_links",
        sa.Column(
            "token",
            sa.String(length=256),
            nullable=True,
            comment="邀请 token 明文，用于授权管理列表持续回显；历史链接可能为空",
        ),
        schema="organization",
    )


def downgrade() -> None:
    op.drop_column("workspace_invitation_links", "token", schema="organization")
