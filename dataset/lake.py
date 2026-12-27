"""成品数据集物理表 lake.ds_{id} 的数据层操作（docs/ontology-design.html D14）。

全仓唯一允许在运行时执行 DDL 的地方：只建表、删表、给表加列，都在 lake schema 下。
表名由数据集 ID 生成，列名由序号生成（c0、c1…），都不来自用户输入；逻辑列名到物理列名的映射存在
datasets.lake_columns。每列 TEXT NOT NULL，缺失值存空串；主键契约建成主键。
"""

from collections.abc import AsyncGenerator, Iterator, Mapping, Sequence
from uuid import UUID

from sqlalchemy import (
    Column,
    ColumnElement,
    MetaData,
    PrimaryKeyConstraint,
    Table,
    Text,
    delete,
    func,
    select,
    text,
    tuple_,
)
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import RowMapping
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.schema import CreateTable

from dataset.rows import Row

LAKE_SCHEMA = "lake"
_BATCH = 1000


def lake_table_name(dataset_id: UUID) -> str:
    # UUID 只用于生成受控的物理标识符，去掉连字符后长度为 35 个字符。
    return f"ds_{dataset_id.hex}"


def physical_columns(names: Sequence[str]) -> dict[str, str]:
    return {name: f"c{index}" for index, name in enumerate(names)}


def _table(dataset_id: UUID, lake_columns: Mapping[str, str], primary_key: Sequence[str]) -> Table:
    metadata = MetaData(schema=LAKE_SCHEMA)
    columns = [Column(physical, Text, nullable=False) for physical in lake_columns.values()]
    keys = [lake_columns[name] for name in primary_key if name in lake_columns]
    if keys:
        return Table(lake_table_name(dataset_id), metadata, *columns, PrimaryKeyConstraint(*keys))
    return Table(lake_table_name(dataset_id), metadata, *columns)


async def create_table(
    db: AsyncSession, dataset_id: UUID, lake_columns: Mapping[str, str], primary_key: Sequence[str]
) -> str:
    table = _table(dataset_id, lake_columns, primary_key)
    await db.execute(CreateTable(table))
    return f"{LAKE_SCHEMA}.{table.name}"


async def add_columns(db: AsyncSession, dataset_id: UUID, physical: Sequence[str]) -> None:
    """增量入湖时补新列：TEXT NOT NULL DEFAULT ''，物理列名由序号生成。"""
    for name in physical:
        if not name.startswith("c") or not name[1:].isdigit():
            raise ValueError(f"非法物理列名 {name}")
        await db.execute(
            text(
                f'ALTER TABLE {LAKE_SCHEMA}."{lake_table_name(dataset_id)}" '
                f"ADD COLUMN \"{name}\" TEXT NOT NULL DEFAULT ''"
            )
        )


def next_physical(lake_columns: Mapping[str, str], names: Sequence[str]) -> dict[str, str]:
    """给新列分配物理列名，从现有最大序号之后接着编。"""
    used = [int(value[1:]) for value in lake_columns.values() if value[1:].isdigit()]
    start = max(used, default=-1) + 1
    return {name: f"c{start + index}" for index, name in enumerate(names)}


async def drop_table(db: AsyncSession, dataset_id: UUID) -> None:
    await db.execute(text(f'DROP TABLE IF EXISTS {LAKE_SCHEMA}."{lake_table_name(dataset_id)}"'))


def _to_physical(row: Row, lake_columns: Mapping[str, str]) -> dict[str, str]:
    return {physical: row.get(name) or "" for name, physical in lake_columns.items()}


def _to_logical(
    values: Mapping[str, str] | RowMapping, lake_columns: Mapping[str, str]
) -> Row:
    return {name: (values.get(physical) or None) for name, physical in lake_columns.items()}


async def upsert_rows(
    db: AsyncSession,
    dataset_id: UUID,
    lake_columns: Mapping[str, str],
    primary_key: Sequence[str],
    rows: Sequence[Row],
) -> None:
    table = _table(dataset_id, lake_columns, primary_key)
    keys = [lake_columns[name] for name in primary_key]
    stmt = insert(table)
    others = {
        column.name: stmt.excluded[column.name]
        for column in table.columns
        if column.name not in keys
    }
    stmt = (
        stmt.on_conflict_do_update(index_elements=keys, set_=others)
        if others
        else stmt.on_conflict_do_nothing(index_elements=keys)
    )
    # 由驱动分批绑定参数，宽表不再把整批所有列拼成一条 SQL。
    for start in range(0, len(rows), _BATCH):
        batch = [_to_physical(row, lake_columns) for row in rows[start : start + _BATCH]]
        await db.execute(stmt, batch)


async def insert_rows(
    db: AsyncSession,
    dataset_id: UUID,
    lake_columns: Mapping[str, str],
    primary_key: Sequence[str],
    rows: Sequence[Row],
) -> None:
    """直接插入，不处理冲突：追加类入库与没有主键的表用。"""
    table = _table(dataset_id, lake_columns, primary_key)
    for start in range(0, len(rows), _BATCH):
        batch = [_to_physical(row, lake_columns) for row in rows[start : start + _BATCH]]
        if batch:
            await db.execute(insert(table), batch)


async def clear_rows(
    db: AsyncSession, dataset_id: UUID, lake_columns: Mapping[str, str], primary_key: Sequence[str]
) -> None:
    await db.execute(delete(_table(dataset_id, lake_columns, primary_key)))


async def delete_rows(
    db: AsyncSession,
    dataset_id: UUID,
    lake_columns: Mapping[str, str],
    primary_key: Sequence[str],
    rows: Sequence[Row],
) -> None:
    table = _table(dataset_id, lake_columns, primary_key)
    for condition in _key_batches(table, lake_columns, primary_key, rows):
        await db.execute(delete(table).where(condition))


async def read_rows(
    db: AsyncSession,
    dataset_id: UUID,
    lake_columns: Mapping[str, str],
    primary_key: Sequence[str],
    *,
    offset: int = 0,
    limit: int | None = None,
) -> list[Row]:
    table = _table(dataset_id, lake_columns, primary_key)
    order = [table.c[lake_columns[name]] for name in primary_key] or list(table.columns)
    stmt = select(table).order_by(*order).offset(offset)
    if limit is not None:
        stmt = stmt.limit(limit)
    return [_to_logical(dict(row._mapping), lake_columns) for row in await db.execute(stmt)]


async def stream_batches(
    db: AsyncSession, dataset_id: UUID, lake_columns: Mapping[str, str], primary_key: Sequence[str]
) -> AsyncGenerator[list[Row]]:
    """覆盖和无主键去重按批扫描旧表，避免把湖内全表加载到进程。"""
    table = _table(dataset_id, lake_columns, primary_key)
    result = await db.stream(select(table).execution_options(yield_per=_BATCH))
    try:
        async for batch in result.mappings().partitions(_BATCH):
            yield [_to_logical(row, lake_columns) for row in batch]
    finally:
        await result.close()


async def count_rows(
    db: AsyncSession, dataset_id: UUID, lake_columns: Mapping[str, str], primary_key: Sequence[str]
) -> int:
    table = _table(dataset_id, lake_columns, primary_key)
    return int(await db.scalar(select(func.count()).select_from(table)) or 0)


async def rows_by_keys(
    db: AsyncSession,
    dataset_id: UUID,
    lake_columns: Mapping[str, str],
    primary_key: Sequence[str],
    keys: Sequence[Row],
) -> list[Row]:
    """按主键值取行，忽略输入中的其他列。"""
    if not keys or not primary_key:
        return []
    table = _table(dataset_id, lake_columns, primary_key)
    found: list[Row] = []
    for condition in _key_batches(table, lake_columns, primary_key, keys):
        result = await db.execute(select(table).where(condition))
        found.extend(_to_logical(dict(row._mapping), lake_columns) for row in result)
    return found


def _key_batches(
    table: Table,
    lake_columns: Mapping[str, str],
    primary_key: Sequence[str],
    keys: Sequence[Row],
) -> Iterator[ColumnElement[bool]]:
    """按联合主键宽度限制绑定参数，读取和删除共用相同的键匹配规则。"""
    if not primary_key:
        raise ValueError("按键操作必须指定主键")
    columns = [table.c[lake_columns[name]] for name in primary_key]
    batch_size = min(_BATCH, 30_000 // len(columns))
    for start in range(0, len(keys), batch_size):
        batch = keys[start : start + batch_size]
        if len(columns) == 1:
            yield columns[0].in_([key.get(primary_key[0]) or "" for key in batch])
        else:
            values = [tuple(key.get(name) or "" for name in primary_key) for key in batch]
            yield tuple_(*columns).in_(values)
