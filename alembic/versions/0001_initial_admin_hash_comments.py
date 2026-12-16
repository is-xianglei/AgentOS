"""澄清管理员标记与密码哈希字段说明。"""

from alembic import op
import sqlalchemy as sa

revision = "0001_initial_admin_hash_comments"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.alter_column(
        "users",
        "password",
        schema="organization",
        existing_type=sa.String(length=255),
        existing_nullable=False,
        comment="密码哈希",
    )
    op.alter_column(
        "users",
        "is_platform_admin",
        schema="organization",
        existing_type=sa.Boolean(),
        existing_nullable=False,
        comment="是否平台管理员",
    )


def downgrade() -> None:
    op.alter_column(
        "users",
        "is_platform_admin",
        schema="organization",
        existing_type=sa.Boolean(),
        existing_nullable=False,
        comment="是否平台管理员（平台首个注册用户）",
    )
    op.alter_column(
        "users",
        "password",
        schema="organization",
        existing_type=sa.String(length=255),
        existing_nullable=False,
        comment="密码哈希(MD5)",
    )
