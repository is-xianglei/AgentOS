"""事实流写入：只追加；同一 (subject_key, kind, property_name) 链内 seq 递增、supersedes_id 指向前一条。

seq 与 supersedes_id 在持有本体运行锁时计算（D8）：写入操作先调 lock_ontology_runtime，再成批取各链的
最新一条，内存里推进，最后一条 INSERT 写入。
"""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from uuid import UUID, uuid7

from sqlalchemy import insert, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from ontology_runtime.models import OntologyFactRecord

# 两个整数的 advisory lock 键空间与单个大整数的键空间独立。
_LOCK_NAMESPACE = 0x0A70


async def lock_ontology_runtime(db: AsyncSession, ontology_id: UUID) -> None:
    """事务级 advisory 锁：同一本体的运行态写串行化，提交或回滚即释放。"""
    await db.execute(
        text("SELECT pg_advisory_xact_lock(:namespace, hashtext(:ontology_id))"),
        {"namespace": _LOCK_NAMESPACE, "ontology_id": str(ontology_id)},
    )


@dataclass
class FactDraft:
    subject_kind: str
    subject_key: str
    kind: str
    property_name: str
    value: Any
    source: str
    type_id: str | None = None
    present: bool = True
    actor_user_id: UUID | None = None
    caused_by: str | None = None
    derived_from: list[Any] | None = None
    source_dataset_version_id: UUID | None = None


@dataclass
class FactWriter:
    """收集一个事务要写的事实，flush 时一次计算链并写入。"""

    db: AsyncSession
    ontology_id: UUID
    release_id: UUID | None
    recorded_at: datetime | None = None
    drafts: list[FactDraft] = field(default_factory=list)

    def add(self, draft: FactDraft) -> None:
        self.drafts.append(draft)

    def extend(self, drafts: Iterable[FactDraft]) -> None:
        self.drafts.extend(drafts)

    async def _heads(self, subjects: Sequence[str]) -> dict[tuple[str, str, str], tuple[int, UUID | None]]:
        heads: dict[tuple[str, str, str], tuple[int, UUID | None]] = {}
        for start in range(0, len(subjects), 1000):
            chunk = subjects[start : start + 1000]
            ranked = (
                select(
                    OntologyFactRecord.subject_key,
                    OntologyFactRecord.kind,
                    OntologyFactRecord.property_name,
                    OntologyFactRecord.seq,
                    OntologyFactRecord.id,
                )
                .where(
                    OntologyFactRecord.ontology_id == self.ontology_id,
                    OntologyFactRecord.subject_key.in_(chunk),
                )
                .distinct(
                    OntologyFactRecord.subject_key,
                    OntologyFactRecord.kind,
                    OntologyFactRecord.property_name,
                )
                .order_by(
                    OntologyFactRecord.subject_key,
                    OntologyFactRecord.kind,
                    OntologyFactRecord.property_name,
                    OntologyFactRecord.seq.desc(),
                )
            )
            for row in await self.db.execute(ranked):
                heads[(row.subject_key, row.kind, row.property_name)] = (row.seq, row.id)
        return heads

    async def flush(self) -> int:
        if not self.drafts:
            return 0
        subjects = sorted({draft.subject_key for draft in self.drafts})
        heads = await self._heads(subjects)
        rows: list[dict[str, Any]] = []
        for draft in self.drafts:
            chain = (draft.subject_key, draft.kind, draft.property_name)
            seq, previous = heads.get(chain, (0, None))
            # 预分配主键，让同一批内的后续事实也能指向紧邻的前一条。
            fact_id = uuid7()
            row: dict[str, Any] = {
                "id": fact_id,
                "ontology_id": self.ontology_id,
                "release_id": self.release_id,
                "subject_kind": draft.subject_kind,
                "subject_key": draft.subject_key[:64],
                "type_id": draft.type_id,
                "kind": draft.kind,
                "property_name": draft.property_name[:128],
                "value": draft.value,
                "present": draft.present,
                "source": draft.source[:200],
                "actor_user_id": draft.actor_user_id,
                "caused_by": draft.caused_by,
                "supersedes_id": previous,
                "derived_from": draft.derived_from,
                "seq": seq + 1,
                "source_dataset_version_id": draft.source_dataset_version_id,
            }
            if self.recorded_at is not None:
                row["recorded_at"] = self.recorded_at
            rows.append(row)
            heads[chain] = (seq + 1, fact_id)
        for start in range(0, len(rows), 1000):
            await self.db.execute(insert(OntologyFactRecord), rows[start : start + 1000])
        self.drafts.clear()
        return len(rows)


def property_facts(
    *,
    subject_key: str,
    type_id: str,
    old: dict[str, Any] | None,
    new: dict[str, Any] | None,
    computed_old: dict[str, Any] | None,
    computed_new: dict[str, Any] | None,
    source: str,
    actor_user_id: UUID | None = None,
    caused_by: str | None = None,
    dataset_version_id: UUID | None = None,
) -> list[FactDraft]:
    """对象从 old 变到 new 时要补写的事实：存在性、属性、派生属性；new 为 None 表示删除（墓碑）。"""
    facts: list[FactDraft] = []

    def make(kind: str, name: str, value: Any, present: bool) -> FactDraft:
        return FactDraft(
            subject_kind="object",
            subject_key=subject_key,
            kind=kind,
            property_name=name,
            value=value,
            present=present,
            source=source,
            type_id=type_id,
            actor_user_id=actor_user_id,
            caused_by=caused_by,
            source_dataset_version_id=dataset_version_id,
        )

    if new is None:
        facts.append(make("object", "exists", False, False))
        return facts
    if old is None:
        facts.append(make("object", "exists", True, True))
    before = old or {}
    for name in sorted(before.keys() | new.keys()):
        if name in new and (old is None or before.get(name) != new.get(name)):
            facts.append(make("property", name, new.get(name), True))
        elif name not in new:
            facts.append(make("property", name, None, False))
    computed_before = computed_old or {}
    computed_after = computed_new or {}
    for name in sorted(computed_before.keys() | computed_after.keys()):
        if computed_before.get(name) != computed_after.get(name) or (
            old is None and name in computed_after
        ):
            facts.append(make("derived", name, computed_after.get(name), name in computed_after))
    return facts
