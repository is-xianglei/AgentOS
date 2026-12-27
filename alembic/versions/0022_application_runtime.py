"""分开记录应用工程模板和执行构建时选用的沙箱模板。"""

import hashlib
import json

import sqlalchemy as sa

from alembic import op

revision = "0022_application_runtime"
down_revision = "0021_application_workspaces"
branch_labels = None
depends_on = None

_SCHEMA = "application"
_TEMPLATES = "application_template_releases"
_BUILDS = "application_builds"


def upgrade() -> None:
    # 原模板登记值和构建指纹保持不变，旧构建的镜像仍能从 toolchain 追溯。
    op.create_table_comment(_TEMPLATES, "固定工程源码和运行 SDK 的模板发布版", schema=_SCHEMA)
    op.alter_column(
        _TEMPLATES,
        "sandbox_template_id",
        schema=_SCHEMA,
        existing_type=sa.String(128),
        nullable=True,
        comment="历史模板登记时的沙箱平台模板标识",
    )
    op.alter_column(
        _TEMPLATES,
        "image_digest",
        schema=_SCHEMA,
        existing_type=sa.String(128),
        nullable=True,
        comment="历史模板登记时的沙箱镜像摘要或引用",
    )
    runtime = sa.Column(
        "runtime_template_ref", sa.String(128), comment="最近一次认领构建时选用的沙箱模板标识"
    )
    op.add_column(_BUILDS, runtime, schema=_SCHEMA)


def downgrade() -> None:
    from core.config import settings

    connection = op.get_bind()
    # 旧版每个工程模板只能绑定一个镜像。未执行过构建时沿用当前部署配置。
    restore = sa.text(f"""
        WITH bindings AS (
            SELECT t.id, COALESCE((
                SELECT b.runtime_template_ref FROM {_SCHEMA}.{_BUILDS} AS b
                WHERE b.template_release_id = t.id AND b.runtime_template_ref IS NOT NULL
                ORDER BY b.started_at DESC, b.id DESC LIMIT 1
            ), :configured) AS ref
            FROM {_SCHEMA}.{_TEMPLATES} AS t WHERE t.sandbox_template_id IS NULL
        )
        UPDATE {_SCHEMA}.{_TEMPLATES} AS t
        SET sandbox_template_id = bindings.ref, image_digest = 'cube:' || bindings.ref
        FROM bindings WHERE bindings.id = t.id
    """)
    connection.execute(restore, {"configured": settings.cube_template_id or None})
    missing = sa.text(f"""
        SELECT EXISTS (SELECT 1 FROM {_SCHEMA}.{_TEMPLATES}
                       WHERE sandbox_template_id IS NULL OR image_digest IS NULL)
    """)
    if connection.scalar(missing):
        raise RuntimeError("缺少可绑定的沙箱模板，请先配置 AGENTOS_CUBE_TEMPLATE_ID 再降级")

    # 旧版校验发布和回滚时要求镜像参与指纹。只转换升级后按新契约入队的构建。
    builds = sa.text(f"""
        SELECT b.id, b.template_release_id, b.definition_snapshot, b.ontology_release_ids,
               b.toolchain, a.content_hash, t.sandbox_template_id, t.image_digest
        FROM {_SCHEMA}.{_BUILDS} AS b
        JOIN {_SCHEMA}.{_TEMPLATES} AS t ON t.id = b.template_release_id
        JOIN {_SCHEMA}.application_artifacts AS a ON a.id = b.source_artifact_id
        WHERE NOT (b.toolchain ? 'template_ref')
    """)
    update = sa.text(f"""
        UPDATE {_SCHEMA}.{_BUILDS}
        SET toolchain = CAST(:toolchain AS jsonb), input_hash = :digest WHERE id = :id
    """)
    for row in connection.execute(builds):
        toolchain = {
            **row.toolchain,
            "template_ref": row.sandbox_template_id,
            "image_digest": row.image_digest,
        }
        inputs = {
            "source_hash": row.content_hash,
            "template_release_id": str(row.template_release_id),
            "definition": row.definition_snapshot,
            "ontology_release_ids": row.ontology_release_ids,
            "toolchain": toolchain,
        }
        encoded = json.dumps(inputs, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        values = {
            "id": row.id,
            "toolchain": json.dumps(toolchain),
            "digest": hashlib.sha256(encoded.encode()).hexdigest(),
        }
        connection.execute(update, values)

    op.drop_column(_BUILDS, "runtime_template_ref", schema=_SCHEMA)
    op.create_table_comment(
        _TEMPLATES, "固定镜像、模板源码和运行 SDK 的模板发布版", schema=_SCHEMA
    )
    op.alter_column(
        _TEMPLATES,
        "sandbox_template_id",
        schema=_SCHEMA,
        existing_type=sa.String(128),
        nullable=False,
        comment="沙箱平台模板标识",
    )
    op.alter_column(
        _TEMPLATES,
        "image_digest",
        schema=_SCHEMA,
        existing_type=sa.String(128),
        nullable=False,
        comment="沙箱镜像内容摘要",
    )
