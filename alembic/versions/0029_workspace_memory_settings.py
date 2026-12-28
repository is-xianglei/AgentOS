"""将长期记忆策略迁入工作区，管理权只授予内置管理员。"""

import json
import logging
from pathlib import Path

import sqlalchemy as sa
from alembic import context, op
from dotenv import dotenv_values
from pydantic import BaseModel, ConfigDict, Field

revision = "0029_workspace_memory_settings"
down_revision = "0028_workspace_mail_settings"
branch_labels = None
depends_on = None

logger = logging.getLogger(__name__)


class _LegacyMemorySettings(BaseModel):
    """仅在升级时解析旧部署文件，默认值与升级前的 Settings 一致。"""

    model_config = ConfigDict(hide_input_in_errors=True)

    recall_rollout_percent: int = Field(default=0, ge=0, le=100)
    extraction_enabled: bool = True
    dream_enabled: bool = True
    dream_rollout_percent: int = Field(default=0, ge=0, le=100)
    retention_enabled: bool = True
    archived_item_retention_days: int = Field(default=90, ge=0, le=36_500)
    terminal_job_retention_days: int = Field(default=30, ge=0, le=36_500)


def _legacy_policy() -> dict[str, bool | int]:
    source = context.get_x_argument(as_dictionary=True).get("memory_env")
    if source is None:
        old = _LegacyMemorySettings()
        logger.warning("未指定 memory_env，已有工作区按旧版默认值关闭召回和自动整理")
    else:
        path = Path(source)
        if not path.is_absolute() or not path.is_file():
            raise ValueError("请为 memory_env 提供旧配置文件的绝对路径")
        prefix = "agentos_memory_"
        values: dict[str, str | None] = {}
        with path.open(encoding="utf-8-sig") as stream:
            for key, value in dotenv_values(stream=stream).items():
                if key.lower().startswith(prefix):
                    values[key.lower().removeprefix(prefix)] = value
        old = _LegacyMemorySettings.model_validate(values)

    features = (("召回", old.recall_rollout_percent), ("整理", old.dream_rollout_percent))
    for feature, percent in features:
        if 0 < percent < 100:
            logger.warning("旧版记忆%s仅部分用户开启，升级后默认关闭，请按工作区确认", feature)
    dream_enabled = (
        old.extraction_enabled and old.dream_enabled and old.dream_rollout_percent == 100
    )
    return {
        "recall_enabled": old.recall_rollout_percent == 100,
        "extraction_enabled": old.extraction_enabled,
        "dream_enabled": dream_enabled,
        "retention_enabled": old.retention_enabled,
        "archived_item_retention_days": old.archived_item_retention_days,
        "terminal_job_retention_days": old.terminal_job_retention_days,
    }


def upgrade() -> None:
    # 仅补齐没有记忆策略的工作区，保留其他配置和降级前已由管理员保存的策略。
    statement = sa.text(
        """
        UPDATE organization.workspaces
        SET settings = jsonb_set(settings, '{memory}', CAST(:policy AS jsonb)), updated_at = now()
        WHERE NOT is_deleted AND NOT (settings ? 'memory')
        """
    )
    op.execute(statement.bindparams(policy=json.dumps(_legacy_policy())))
    op.execute(
        """
        INSERT INTO permission.permissions (id, code, category, name, delegable)
        VALUES (gen_random_uuid(), 'memory.manage', '记忆', '管理工作区长期记忆', false)
        """
    )
    op.execute(
        """
        INSERT INTO permission.role_permissions (id, role_id, permission_id)
        SELECT gen_random_uuid(), r.id, p.id
        FROM permission.roles AS r CROSS JOIN permission.permissions AS p
        WHERE r.is_system AND r.code = 'admin' AND NOT r.is_deleted AND p.code = 'memory.manage'
        """
    )


def downgrade() -> None:
    # 旧版仍使用部署配置，保留 JSON 中的工作区策略以便后续重新升级。
    op.execute(
        "DELETE FROM permission.role_permissions WHERE permission_id IN "
        "(SELECT id FROM permission.permissions WHERE code = 'memory.manage')"
    )
    op.execute("DELETE FROM permission.permissions WHERE code = 'memory.manage'")
