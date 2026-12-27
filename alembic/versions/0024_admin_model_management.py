"""工作区模型管理权限仅允许系统管理员持有。"""

from alembic import op

revision = "0024_admin_model_management"
down_revision = "0023_model_usage"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        "UPDATE permission.permissions SET delegable = false, updated_at = now() "
        "WHERE code = 'model.manage'"
    )
    # 保留历史关系，撤销自定义角色曾经获得的管理授权。
    op.execute(
        """
        UPDATE permission.role_permissions AS rp
        SET is_deleted = true, deleted_at = now(), updated_at = now()
        FROM permission.roles AS r, permission.permissions AS p
        WHERE rp.role_id = r.id AND rp.permission_id = p.id
          AND p.code = 'model.manage' AND NOT r.is_system AND NOT rp.is_deleted
        """
    )


def downgrade() -> None:
    # 仅恢复可分配性，避免把已撤销的管理权限重新授给普通成员。
    op.execute(
        "UPDATE permission.permissions SET delegable = true, updated_at = now() "
        "WHERE code = 'model.manage'"
    )
