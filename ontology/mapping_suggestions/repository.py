"""映射建议历史知识库的数据访问。"""

from collections.abc import Sequence

from sqlalchemy import and_, func, or_, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from ontology.mapping_suggestions.models import MappingKnowledgeEntryRecord


class MappingKnowledgeRepository:
    """只操作 ontology.mapping_knowledge_entries。"""

    def __init__(self, db: AsyncSession):
        self.db = db

    async def upsert_confirmed(
        self,
        *,
        column_key: str,
        display_name: str,
        col_type: str,
        object_name: str,
        property_name: str,
    ) -> MappingKnowledgeEntryRecord:
        """写入一次人工确认，并将同一锚点的确认次数加一。"""
        values = {
            "column_key": column_key,
            "display_name": display_name,
            "col_type": col_type,
            "object_name": object_name,
            "property_name": property_name,
            "confirm_count": 1,
            "last_confirmed_at": func.now(),
            "is_deleted": False,
            "deleted_at": None,
        }
        stmt = insert(MappingKnowledgeEntryRecord).values(values)
        stmt = stmt.on_conflict_do_update(
            constraint="uq_mapping_knowledge_entries_anchor",
            set_={
                "confirm_count": MappingKnowledgeEntryRecord.confirm_count + 1,
                "last_confirmed_at": func.now(),
                "is_deleted": False,
                "deleted_at": None,
                "updated_at": func.now(),
            },
        )
        returning = stmt.returning(MappingKnowledgeEntryRecord).execution_options(
            populate_existing=True
        )
        return (await self.db.execute(returning)).scalar_one()

    async def upsert(
        self,
        *,
        column_key: str,
        display_name: str,
        col_type: str,
        object_name: str,
        property_name: str,
    ) -> MappingKnowledgeEntryRecord:
        """兼容知识回流编排层的简短方法名。"""
        return await self.upsert_confirmed(
            column_key=column_key,
            display_name=display_name,
            col_type=col_type,
            object_name=object_name,
            property_name=property_name,
        )

    async def lookup(
        self,
        *,
        column_key: str | None = None,
        display_name: str | None = None,
        col_type: str | None = None,
        object_name: str | None = None,
        property_name: str | None = None,
        limit: int = 8,
    ) -> list[MappingKnowledgeEntryRecord]:
        """按字段名或显示名读取知识。

        结果按确认次数和最近确认时间倒序。
        """
        if not column_key and not display_name:
            return []
        if limit < 1:
            return []

        matchers = []
        if column_key:
            matchers.append(MappingKnowledgeEntryRecord.column_key == column_key)
        if display_name:
            matchers.append(MappingKnowledgeEntryRecord.display_name == display_name)
        conditions = [or_(*matchers), MappingKnowledgeEntryRecord.is_deleted.is_(False)]
        if col_type:
            conditions.append(MappingKnowledgeEntryRecord.col_type == col_type)
        if object_name:
            conditions.append(MappingKnowledgeEntryRecord.object_name == object_name)
        if property_name:
            conditions.append(MappingKnowledgeEntryRecord.property_name == property_name)

        stmt = (
            select(MappingKnowledgeEntryRecord)
            .where(and_(*conditions))
            .order_by(
                MappingKnowledgeEntryRecord.confirm_count.desc(),
                MappingKnowledgeEntryRecord.last_confirmed_at.desc(),
                MappingKnowledgeEntryRecord.id,
            )
            .limit(limit)
        )
        return list(await self.db.scalars(stmt))

    async def lookup_many(
        self,
        *,
        column_keys: Sequence[str],
        display_names: Sequence[str] = (),
        col_type: str | None = None,
        limit: int = 100,
    ) -> list[MappingKnowledgeEntryRecord]:
        """批量读取字段知识，供一次建议请求构造对象投票和 few-shot 示例。

        结果按确认次数和最近确认时间倒序。
        """
        keys = {item for item in column_keys if item}
        names = {item for item in display_names if item}
        if not keys and not names:
            return []
        matchers = []
        if keys:
            matchers.append(MappingKnowledgeEntryRecord.column_key.in_(keys))
        if names:
            matchers.append(MappingKnowledgeEntryRecord.display_name.in_(names))
        conditions = [or_(*matchers), MappingKnowledgeEntryRecord.is_deleted.is_(False)]
        if col_type:
            conditions.append(MappingKnowledgeEntryRecord.col_type == col_type)
        stmt = (
            select(MappingKnowledgeEntryRecord)
            .where(and_(*conditions))
            .order_by(
                MappingKnowledgeEntryRecord.confirm_count.desc(),
                MappingKnowledgeEntryRecord.last_confirmed_at.desc(),
                MappingKnowledgeEntryRecord.id,
            )
            .limit(limit)
        )
        return list(await self.db.scalars(stmt))
