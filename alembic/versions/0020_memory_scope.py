"""按用户、应用或会话隔离长期记忆，保留无法确认来源的历史条目。"""

import sqlalchemy as sa

from alembic import op

revision = "0020_memory_scope"
down_revision = "0019_memory_extraction"
branch_labels = None
depends_on = None

_SCHEMA = "memory"
_RUNTIME = "runtime"
_APPLICATION = "application"
_INDEX = "uq_memory_items_active_memory_key"
_ACTIVE = "status = 'active' AND is_deleted = false"


def upgrade() -> None:
    kind = sa.Column(
        "scope_kind",
        sa.String(16),
        nullable=False,
        server_default="unassigned",
        comment="召回范围：user 用户偏好、application 应用、session 会话、unassigned 未归属",
    )
    target = sa.Column(
        "scope_id",
        sa.Uuid(),
        nullable=True,
        comment="范围目标ID（application 关联 applications.id 主键，session 关联 sessions.id 主键，其他为空）",
    )
    op.add_column("memory_items", kind, schema=_SCHEMA)
    op.add_column("memory_items", target, schema=_SCHEMA)
    op.create_check_constraint(
        "ck_memory_items_scope",
        "memory_items",
        "(scope_kind IN ('user', 'unassigned') AND scope_id IS NULL) OR "
        "(scope_kind IN ('application', 'session') AND scope_id IS NOT NULL)",
        schema=_SCHEMA,
    )

    # 旧来源的 turn_id 是执行提取的轮次，单条证据可能在之前的轮次，必须核对二者的绑定。
    # 保留无效证据参与聚合，避免缺失、混合或历史 Dream 来源被过滤后误判。
    op.execute(f"""
        WITH evidence AS (
            SELECT i.id, i.version, r.revision,
                CASE
                    WHEN r.id IS NULL OR s.is_deleted THEN NULL
                    WHEN i.memory_type = 'user' AND i.source_kind IN ('manual', 'explicit')
                        AND s.source_kind IN ('manual', 'explicit') AND r.actor_type = 'user'
                        AND r.actor_id = sp.user_id::text
                        AND s.session_id IS NULL AND s.turn_id IS NULL
                        AND s.from_message_id IS NULL AND s.to_message_id IS NULL THEN 'user'
                    WHEN mt.id IS NULL THEN NULL
                    WHEN t.context_id IS NOT NULL AND a.id IS NULL THEN NULL
                    WHEN i.memory_type = 'user' THEN 'user'
                    WHEN t.context_id IS NULL THEN 'session'
                    ELSE 'application'
                END AS kind,
                CASE WHEN i.memory_type <> 'user' THEN coalesce(a.id, t.session_id) END AS target,
                (i.memory_type <> 'user' OR r.actor_type = 'user' OR
                    (m.role = 'user' AND m.id = t.started_message_id AND mt.id = t.id)
                ) AS supported
            FROM {_SCHEMA}.memory_items i
            JOIN {_SCHEMA}.memory_spaces sp ON sp.id = i.space_id AND NOT sp.is_deleted
            JOIN {_SCHEMA}.memory_sources s ON s.memory_id = i.id
            LEFT JOIN {_SCHEMA}.memory_revisions r
                ON r.id = s.revision_id AND r.memory_id = i.id AND r.memory_type = i.memory_type
                AND NOT r.is_deleted
            LEFT JOIN {_RUNTIME}.session_turns t
                ON t.id = s.turn_id AND t.session_id = s.session_id
                AND t.workspace_id = sp.workspace_id AND t.user_id = sp.user_id
                AND t.origin = 'user' AND t.status = 'completed' AND NOT t.is_deleted
                AND i.source_kind = 'extracted' AND s.source_kind = 'extracted'
                AND r.actor_type = 'extractor'
            LEFT JOIN {_RUNTIME}.session_messages m
                ON m.id = s.from_message_id AND m.id = s.to_message_id
                AND m.session_id = t.session_id AND NOT m.is_deleted
            LEFT JOIN {_RUNTIME}.session_turns mt
                ON mt.id = m.turn_id AND mt.session_id = t.session_id AND NOT mt.is_deleted
                AND mt.workspace_id = t.workspace_id AND mt.user_id = t.user_id
                AND mt.context_id IS NOT DISTINCT FROM t.context_id AND mt.sequence <= t.sequence
            LEFT JOIN {_RUNTIME}.session_contexts c
                ON c.id = t.context_id AND c.session_id = t.session_id AND NOT c.is_deleted
                AND c.status <> 'closed' AND c.target_kind = 'application_version'
            LEFT JOIN {_APPLICATION}.application_versions v
                ON v.id = c.target_id AND NOT v.is_deleted
                AND ((c.kind = 'application_development' AND v.version_type = 'draft')
                    OR (c.kind = 'application_runtime' AND v.version_type = 'release'))
            LEFT JOIN {_APPLICATION}.applications a
                ON a.id = v.application_id AND a.workspace_id = sp.workspace_id AND NOT a.is_deleted
                AND (a.developer_user_id = sp.user_id OR (v.version_type = 'release'
                    AND a.visibility = 'workspace' AND a.current_version_id IS NOT NULL))
        ), resolved AS (
            SELECT id, min(kind) AS kind, min(target::text)::uuid AS target
            FROM evidence
            GROUP BY id, version
            -- 每次自动写入的用户偏好至少有一条当轮真人起始消息，允许同时引用辅助证据。
            HAVING count(DISTINCT revision) FILTER (WHERE supported) = version
                AND max(revision) = version
                AND count(kind) = count(*) AND count(DISTINCT kind) = 1
                AND count(DISTINCT target) <= 1
        )
        UPDATE {_SCHEMA}.memory_items i SET scope_kind = r.kind, scope_id = r.target
        FROM resolved r WHERE i.id = r.id
    """)
    op.drop_index(_INDEX, table_name="memory_items", schema=_SCHEMA)
    op.create_index(
        _INDEX,
        "memory_items",
        ["space_id", "scope_kind", "scope_id", "memory_key"],
        unique=True,
        schema=_SCHEMA,
        postgresql_nulls_not_distinct=True,
        postgresql_where=sa.text(_ACTIVE),
    )
    op.alter_column(
        "turn_memory_contexts", "rendered_catalog", schema=_RUNTIME,
        comment="旧轮次发送给主模型的记忆目录，新轮次留空",
    )
    op.alter_column(
        "turn_memory_contexts", "byte_count", schema=_RUNTIME,
        comment="本轮实际注入的记忆 UTF-8 字节数",
    )


def downgrade() -> None:
    # 先锁表再检查，避免校验后写入跨范围同名记忆。降级不自动合并或删除内容。
    op.execute(f"LOCK TABLE {_SCHEMA}.memory_items IN ACCESS EXCLUSIVE MODE NOWAIT")
    op.execute(f"""
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1 FROM {_SCHEMA}.memory_items WHERE {_ACTIVE}
                GROUP BY space_id, memory_key HAVING count(*) > 1
            ) THEN
                RAISE EXCEPTION '存在跨范围同名的有效记忆，请先处理冲突再降级';
            END IF;
        END $$;
    """)
    op.drop_index(_INDEX, table_name="memory_items", schema=_SCHEMA)
    op.create_index(
        _INDEX,
        "memory_items",
        ["space_id", "memory_key"],
        unique=True,
        schema=_SCHEMA,
        postgresql_where=sa.text(_ACTIVE),
    )
    op.drop_constraint("ck_memory_items_scope", "memory_items", schema=_SCHEMA, type_="check")
    op.drop_column("memory_items", "scope_id", schema=_SCHEMA)
    op.drop_column("memory_items", "scope_kind", schema=_SCHEMA)
    op.alter_column(
        "turn_memory_contexts", "rendered_catalog", schema=_RUNTIME,
        comment="发给主模型的精确Catalog文本",
    )
    op.alter_column(
        "turn_memory_contexts", "byte_count", schema=_RUNTIME,
        comment="Catalog与相关Memory的UTF-8总字节数",
    )
