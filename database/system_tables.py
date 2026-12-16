"""独立于业务 ORM 的事件水位和迁移历史，建空库时与业务表一并创建。"""

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

SYSTEM_METADATA = sa.MetaData()

RUN_EVENT_OFFSETS = sa.Table(
    "run_event_offsets",
    SYSTEM_METADATA,
    sa.Column("run_type", sa.String(16), primary_key=True, comment="运行类型"),
    sa.Column(
        "run_id",
        sa.Uuid(),
        primary_key=True,
        comment="turn 关联 session_turns.id 主键，activation 关联 team_activations.id 主键",
    ),
    sa.Column(
        "last_offset",
        sa.BigInteger(),
        nullable=False,
        server_default="0",
        comment="已分配的最大事件序号",
    ),
    sa.CheckConstraint("run_type IN ('turn', 'activation')", name="ck_run_event_offsets_run_type"),
    schema="runtime",
    comment="运行事件序号分配状态",
)

HISTORY_TABLE = sa.Table(
    "alembic_version_history",
    SYSTEM_METADATA,
    sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False, comment="历史记录ID"),
    sa.Column("revision", sa.String(255), nullable=False, comment="迁移版本"),
    sa.Column(
        "operation",
        sa.String(16),
        nullable=False,
        comment="操作类型: upgrade/downgrade/stamp/baseline",
    ),
    sa.Column("source_revisions", JSONB(), nullable=False, comment="执行前的活动版本"),
    sa.Column("destination_revisions", JSONB(), nullable=False, comment="执行后的目标版本"),
    sa.Column("resulting_heads", JSONB(), nullable=False, comment="执行后的全部Head"),
    sa.Column(
        "is_backfilled",
        sa.Boolean(),
        nullable=False,
        server_default=sa.false(),
        comment="是否为无法还原执行时间的历史回填记录",
    ),
    sa.Column(
        "recorded_at",
        sa.DateTime(timezone=True),
        nullable=False,
        server_default=sa.func.now(),
        comment="记录时间",
    ),
    sa.PrimaryKeyConstraint("id", name="pk_alembic_version_history"),
    sa.CheckConstraint(
        "operation IN ('upgrade', 'downgrade', 'stamp', 'baseline')",
        name="ck_alembic_version_history_operation",
    ),
    sa.Index("ix_alembic_version_history_revision", "revision"),
    sa.Index("ix_alembic_version_history_recorded_at", "recorded_at"),
    schema="public",
    comment="Alembic迁移执行历史；当前版本仍以alembic_version为准",
)
