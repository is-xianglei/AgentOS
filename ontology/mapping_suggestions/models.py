"""本体映射建议的历史知识库模型。"""

from datetime import datetime

from sqlalchemy import CheckConstraint, DateTime, Index, Integer, String, UniqueConstraint, text
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, UUIDPrimaryKey


class MappingKnowledgeEntryRecord(Base):
    """人工确认过的字段到本体属性映射知识。

    记录使用语义名称作为锚点，因此可以跨本体复用。
    生成建议时仍需校验当前对象清单和字段类型。
    """

    __tablename__ = "mapping_knowledge_entries"
    __table_args__ = (
        UniqueConstraint(
            "column_key",
            "display_name",
            "col_type",
            "object_name",
            "property_name",
            name="uq_mapping_knowledge_entries_anchor",
        ),
        CheckConstraint(
            "confirm_count >= 1",
            name="ck_mapping_knowledge_entries_confirm_count",
        ),
        Index("ix_mapping_knowledge_entries_column_key", "column_key"),
        Index("ix_mapping_knowledge_entries_display_name", "display_name"),
        {"schema": "ontology", "comment": "人工确认的数据字段映射知识库"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="映射知识条目ID")
    column_key: Mapped[str] = mapped_column(
        String(200),
        comment="归一化数据字段名",
    )
    display_name: Mapped[str] = mapped_column(
        String(200),
        default="",
        server_default="",
        comment="数据字段显示名称",
    )
    col_type: Mapped[str] = mapped_column(
        String(64),
        comment="数据字段逻辑类型",
    )
    object_name: Mapped[str] = mapped_column(
        String(200),
        comment="对象实体语义名称",
    )
    property_name: Mapped[str] = mapped_column(
        String(200),
        comment="对象属性语义名称",
    )
    confirm_count: Mapped[int] = mapped_column(
        Integer,
        default=1,
        server_default="1",
        comment="人工确认次数",
    )
    last_confirmed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=text("now()"),
        comment="最近一次人工确认时间",
    )
