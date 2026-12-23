"""增加哨兵变化执行链事务发件箱。"""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB, UUID


revision = "0010_sentinel_cdc_outbox"
down_revision = "0009_ontology_domain_code"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "ontology_dynamic_sentinels",
        sa.Column(
            "last_scanned_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="最近一次成功扫描的时间",
        ),
        schema="ontology",
    )
    op.create_table(
        "ontology_sentinel_cdc_outbox",
        sa.Column(
            "id",
            UUID(as_uuid=True),
            nullable=False,
            comment="变化事件ID，首条触发记录复用此ID",
        ),
        sa.Column(
            "ontology_id",
            UUID(as_uuid=True),
            nullable=False,
            comment="所属本体ID（关联 ontologies.id 主键）",
        ),
        sa.Column(
            "release_id",
            UUID(as_uuid=True),
            nullable=False,
            comment="所属发布ID（关联 ontology_versions.id 主键）",
        ),
        sa.Column(
            "chain_id",
            UUID(as_uuid=True),
            nullable=False,
            comment="本轮变化及其级联共用的因果链ID",
        ),
        sa.Column("event_kind", sa.String(length=32), nullable=False, comment="变化或控制事件类型"),
        sa.Column("dedupe_key", sa.String(length=255), nullable=False, comment="事件或控制轮次的幂等键"),
        sa.Column(
            "payload",
            JSONB(),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
            comment=(
                "评估范围，id 关联本表主键，ontology_id 关联 ontologies.id 主键，"
                "release_id 关联 ontology_versions.id 主键，哨兵与类型ID来自发布快照或动态定义"
            ),
        ),
        sa.Column(
            "status",
            sa.String(length=16),
            nullable=False,
            comment="待处理、投递中、执行中、重试、完成或死信",
        ),
        sa.Column("lease_id", UUID(as_uuid=True), nullable=True, comment="当前投递或执行租约标识"),
        sa.Column(
            "message_id",
            UUID(as_uuid=True),
            nullable=True,
            comment="同一轮待认领消息的队列去重标识",
        ),
        sa.Column(
            "available_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="下次可投递时间，持有租约时为恢复时限",
        ),
        sa.Column(
            "attempts",
            sa.Integer(),
            nullable=False,
            server_default="0",
            comment="已认领执行次数",
        ),
        sa.Column(
            "publish_attempts",
            sa.Integer(),
            nullable=False,
            server_default="0",
            comment="本轮被消费者认领前的投递次数",
        ),
        sa.Column("last_error", sa.Text(), nullable=True, comment="可对外展示的最近错误摘要"),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
            comment="创建时间",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
            comment="更新时间",
        ),
        sa.Column(
            "is_deleted",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
            comment="软删除标记: false 有效 / true 已删除",
        ),
        sa.Column(
            "deleted_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="软删除时间, 空表示未删除",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("dedupe_key", name="uq_sentinel_cdc_dedupe"),
        sa.CheckConstraint(
            "status IN ('pending', 'held', 'processing', 'retry', 'completed', 'dead')",
            name="ck_sentinel_cdc_status",
        ),
        sa.ForeignKeyConstraint(
            ["ontology_id"], ["ontology.ontologies.id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(
            ["release_id"], ["ontology.ontology_versions.id"], ondelete="CASCADE"
        ),
        schema="ontology",
        comment="哨兵变化执行链事务发件箱",
    )
    op.create_index(
        "ix_sentinel_cdc_scope",
        "ontology_sentinel_cdc_outbox",
        ["ontology_id", "release_id", "status", "updated_at"],
        schema="ontology",
    )
    op.create_index(
        "ix_sentinel_cdc_due",
        "ontology_sentinel_cdc_outbox",
        ["available_at", "id"],
        schema="ontology",
        postgresql_where=sa.text("is_deleted = false AND status NOT IN ('completed', 'dead')"),
    )
    op.create_index(
        "ix_ontology_sentinel_cdc_outbox_is_deleted",
        "ontology_sentinel_cdc_outbox",
        ["is_deleted"],
        schema="ontology",
    )


def downgrade() -> None:
    op.drop_index(
        "ix_ontology_sentinel_cdc_outbox_is_deleted",
        table_name="ontology_sentinel_cdc_outbox",
        schema="ontology",
    )
    op.drop_index(
        "ix_sentinel_cdc_due",
        table_name="ontology_sentinel_cdc_outbox",
        schema="ontology",
    )
    op.drop_index(
        "ix_sentinel_cdc_scope",
        table_name="ontology_sentinel_cdc_outbox",
        schema="ontology",
    )
    op.drop_table("ontology_sentinel_cdc_outbox", schema="ontology")
    op.drop_column("ontology_dynamic_sentinels", "last_scanned_at", schema="ontology")
