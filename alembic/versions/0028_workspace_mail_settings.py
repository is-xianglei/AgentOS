"""邮件服务由当前工作区管理员独立配置，旧凭据只能归属一个工作区。"""

from uuid import UUID

import sqlalchemy as sa
from alembic import context, op

revision = "0028_workspace_mail_settings"
down_revision = "0027_mail_settings"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # 有存量配置且存在多个工作区时，必须由部署者明确指定归属，避免将密码分发给其他租户。
    target = context.get_x_argument(as_dictionary=True).get("mail_workspace_id")
    target_id = f"'{UUID(target)}'::uuid" if target else "NULL"
    op.add_column(
        "mail_settings",
        sa.Column("workspace_id", sa.Uuid(), comment="所属工作区ID（关联 workspaces.id 主键）"),
        schema="organization",
    )
    op.execute(
        f"""
        DO $migration$
        DECLARE
            target_id uuid := {target_id};
        BEGIN
            IF EXISTS (SELECT 1 FROM organization.mail_settings) THEN
                IF target_id IS NULL THEN
                    IF (SELECT count(*) FROM organization.workspaces WHERE NOT is_deleted) <> 1 THEN
                        RAISE EXCEPTION '请通过 -x mail_workspace_id=工作区UUID 明确指定原邮件配置归属';
                    END IF;
                    SELECT id INTO target_id FROM organization.workspaces WHERE NOT is_deleted;
                END IF;
                IF NOT EXISTS (
                    SELECT 1 FROM organization.workspaces
                    WHERE id = target_id AND NOT is_deleted AND NOT suspended
                ) THEN
                    RAISE EXCEPTION '邮件配置的目标工作区不存在或已停用';
                END IF;
                UPDATE organization.mail_settings SET workspace_id = target_id;
            END IF;
        END
        $migration$
        """
    )
    # PostgreSQL 删除列会一并移除旧主键及仅引用 id 的单例约束。
    op.drop_column("mail_settings", "id", schema="organization")
    op.alter_column("mail_settings", "workspace_id", nullable=False, schema="organization")
    op.create_primary_key(
        "mail_settings_pkey", "mail_settings", ["workspace_id"], schema="organization",
    )
    op.create_foreign_key(
        "fk_mail_settings_workspace",
        "mail_settings",
        "workspaces",
        ["workspace_id"],
        ["id"],
        source_schema="organization",
        referent_schema="organization",
        ondelete="CASCADE",
    )
    op.create_table_comment("mail_settings", "工作区邮件服务配置", schema="organization")
    op.execute(
        """
        INSERT INTO permission.permissions (id, code, category, name, delegable)
        VALUES (gen_random_uuid(), 'mail.manage', '邮件', '管理工作区邮件服务', false)
        """
    )
    op.execute(
        """
        INSERT INTO permission.role_permissions (id, role_id, permission_id)
        SELECT gen_random_uuid(), r.id, p.id
        FROM permission.roles AS r CROSS JOIN permission.permissions AS p
        WHERE r.is_system AND r.code = 'admin' AND NOT r.is_deleted AND p.code = 'mail.manage'
        """
    )


def downgrade() -> None:
    # 回退到全局单例不能丢失任何工作区配置，也不能让其他工作区获得原本隔离的凭据。
    op.execute(
        """
        DO $migration$
        BEGIN
            IF (SELECT count(*) FROM organization.mail_settings) > 1 OR EXISTS (
                SELECT 1 FROM organization.mail_settings AS m
                JOIN organization.workspaces AS w ON w.id <> m.workspace_id
                WHERE NOT w.is_deleted
            ) THEN
                RAISE EXCEPTION '存在多个工作区或多份邮件配置，不能安全回退到平台共用配置';
            END IF;
        END
        $migration$
        """
    )
    op.execute(
        "DELETE FROM permission.role_permissions WHERE permission_id IN "
        "(SELECT id FROM permission.permissions WHERE code = 'mail.manage')"
    )
    op.execute("DELETE FROM permission.permissions WHERE code = 'mail.manage'")
    op.add_column(
        "mail_settings",
        sa.Column("id", sa.Integer(), server_default=sa.text("1"), nullable=False, comment="固定为 1"),
        schema="organization",
    )
    op.drop_column("mail_settings", "workspace_id", schema="organization")
    op.alter_column("mail_settings", "id", server_default=None, schema="organization")
    op.create_primary_key("mail_settings_pkey", "mail_settings", ["id"], schema="organization")
    op.create_check_constraint(
        "ck_mail_settings_singleton", "mail_settings", "id = 1", schema="organization",
    )
    op.create_table_comment("mail_settings", "平台邮件服务配置", schema="organization")
