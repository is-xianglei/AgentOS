"""发布前的运行态冲突（同参考 runtime_state_service._runtime_state_conflicts）。

发布会用试跑候选整批重写正式投影。候选要改掉的值，如果当前值的最新事实来自数据湖（发布激活写的
release://<id>、灌入写的 pipeline），就是正常的数据更新；如果来自动作（action://<日志ID>）或其他写入方，
就是运行态业务状态，系统不替用户选择保留或覆盖，列为冲突并阻断发布。找不到能对上当前值的事实时同样算冲突。

和参考的差别：AgentOS 没有回滚激活，事实链 (subject_key, kind, property_name) 的 seq 跨发布连续，所以直接取
整条链的最新一条，不按发布分层追溯祖先。
"""

import re
from collections.abc import Iterable, Sequence
from typing import Any
from uuid import UUID

from sqlalchemy import func, select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession

from ontology.models import OntologyTrialLinkRecord, OntologyTrialObjectRecord
from ontology_runtime.models import (
    OntologyFactRecord,
    OntologyLinkInstanceRecord,
    OntologyObjectInstanceRecord,
)
from ontology_runtime.repository import OntologyRuntimeRepository

CONFLICT_ITEM_LIMIT = 50
_QUERY_CHUNK = 5000

# 明细会展示给工作区成员：敏感字段整值隐藏，字符串里的令牌和内联口令打码，过长、过深的内容折叠（同参考）。
_MASK = "••••••（已隐藏）"
_SENSITIVE_FIELD = re.compile(
    r"(?:password|passwd|pwd|secret|token|api[\s_-]?key|authorization|"
    r"credential|cookie|session|private[\s_-]?key|client[\s_-]?secret|signature)",
    re.IGNORECASE,
)
_JWT = re.compile(r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b")
_ACCESS_TOKEN = re.compile(
    r"\b(?:gh[pousr]_[A-Za-z0-9_]{20,}|Bearer\s+[A-Za-z0-9._~+/=-]{12,})\b", re.IGNORECASE
)
_INLINE_SECRET = re.compile(
    r"(\b(?:password|passwd|pwd|secret|token|api[\s_-]?key|authorization|credential)\b\s*[:=]\s*)"
    r"(?:\"[^\"\r\n]*\"|'[^'\r\n]*'|[^\s,;，；]+)",
    re.IGNORECASE,
)


def redact(value: Any, field_name: str = "", depth: int = 0) -> Any:
    if _SENSITIVE_FIELD.search(str(field_name or "")):
        return _MASK
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, str):
        text = _JWT.sub("[令牌已隐藏]", value)
        text = _ACCESS_TOKEN.sub("[凭据已隐藏]", text)
        text = _INLINE_SECRET.sub(r"\1[凭据已隐藏]", text)
        return text if len(text) <= 500 else f"{text[:500]}…（已截断）"
    if depth >= 4:
        return "[内容已折叠]"
    if isinstance(value, list):
        items = [redact(item, "", depth + 1) for item in value[:20]]
        if len(value) > 20:
            items.append(f"其余 {len(value) - 20} 项已折叠")
        return items
    if isinstance(value, dict):
        entries = list(value.items())
        result = {str(key): redact(item, str(key), depth + 1) for key, item in entries[:40]}
        if len(entries) > 40:
            result["…"] = f"其余 {len(entries) - 40} 个字段已折叠"
        return result
    return str(value)[:500]


def is_lake_source(source: str | None) -> bool:
    """发布激活与灌入写的事实来自数据湖，新发布可以覆盖；其余来源都是运行态业务状态。"""
    value = str(source or "").strip().lower()
    return value == "pipeline" or value.startswith("release://")


def safe_source(source: str | None) -> str:
    """保留来源类别，隐去用户标识（同参考）。"""
    value = str(source or "unknown")
    if value.lower().startswith("user://"):
        return "user://[redacted]"
    return str(redact(value))


def empty_report() -> dict[str, Any]:
    return {
        "total_count": 0,
        "property_conflict_count": 0,
        "object_conflict_count": 0,
        "link_conflict_count": 0,
        "item_limit": CONFLICT_ITEM_LIMIT,
        "truncated": False,
        "items": [],
    }


async def _latest_facts(
    db: AsyncSession,
    ontology_id: UUID,
    kind: str,
    coordinates: Sequence[tuple[str, str]],
) -> dict[tuple[str, str], OntologyFactRecord]:
    """每个 (subject_key, property_name) 在给定 kind 下的最新一条事实，按链内 seq 取。"""
    model = OntologyFactRecord
    latest: dict[tuple[str, str], OntologyFactRecord] = {}
    for start in range(0, len(coordinates), _QUERY_CHUNK):
        chunk = list(coordinates[start : start + _QUERY_CHUNK])
        ranked = (
            select(
                model.id.label("fact_id"),
                func.row_number()
                .over(
                    partition_by=(model.subject_key, model.property_name),
                    order_by=(model.seq.desc(), model.id.desc()),
                )
                .label("rank"),
            )
            .where(
                model.ontology_id == ontology_id,
                model.kind == kind,
                tuple_(model.subject_key, model.property_name).in_(chunk),
            )
            .subquery()
        )
        stmt = select(model).join(ranked, model.id == ranked.c.fact_id).where(ranked.c.rank == 1)
        for fact in await db.scalars(stmt):
            latest[(fact.subject_key, fact.property_name)] = fact
    return latest


async def _existence(
    db: AsyncSession, ontology_id: UUID, kind: str, keys: Iterable[str]
) -> dict[str, OntologyFactRecord]:
    facts = await _latest_facts(db, ontology_id, kind, [(key, "exists") for key in sorted(set(keys))])
    return {key: fact for (key, _), fact in facts.items()}


def _object_state(object_type_id: str, properties: dict[str, Any]) -> dict[str, Any]:
    return redact({"exists": True, "object_type_id": object_type_id, "properties": properties})


async def runtime_state_conflicts(
    db: AsyncSession,
    ontology_id: UUID,
    release_id: UUID,
    trial_objects: Sequence[OntologyTrialObjectRecord],
    trial_links: Sequence[OntologyTrialLinkRecord],
) -> dict[str, Any]:
    """当前发布的正式实例与试跑候选逐项比对：属性、对象存在性、关系。"""
    repo = OntologyRuntimeRepository(db)
    current: dict[str, OntologyObjectInstanceRecord] = {
        item.instance_key: item for item in await repo.instances(ontology_id, release_id)
    }
    candidates = {item.instance_key: item for item in trial_objects}
    conflicts: list[dict[str, Any]] = []

    def fact_fields(fact: OntologyFactRecord | None) -> dict[str, Any]:
        return {
            "source": safe_source(fact.source if fact is not None else None),
            "fact_id": fact.id if fact is not None else None,
        }

    # ---------- 属性：当前值与候选值不同的坐标
    differing: dict[tuple[str, str], tuple[Any, bool, Any, bool, str]] = {}
    for key, record in current.items():
        candidate = candidates.get(key)
        current_props = dict(record.properties or {})
        candidate_props = dict(candidate.properties or {}) if candidate is not None else {}
        names = current_props.keys() | candidate_props.keys() if candidate else current_props.keys()
        for name in names:
            current_present = name in current_props
            candidate_present = candidate is not None and name in candidate_props
            current_value = current_props.get(name)
            candidate_value = candidate_props.get(name)
            if current_present != candidate_present or (
                current_present and current_value != candidate_value
            ):
                differing[(key, name)] = (
                    current_value,
                    current_present,
                    candidate_value,
                    candidate_present,
                    str(record.object_type_id),
                )
    latest = await _latest_facts(db, ontology_id, "property", sorted(differing))
    for (key, name), values in sorted(differing.items()):
        current_value, current_present, candidate_value, candidate_present, type_id = values
        fact = latest.get((key, name))
        # 事实要能对上当前值才算来源可考：存在时值相等，不存在时是移除事实
        matches = fact is not None and (
            fact.present and fact.value == current_value if current_present else not fact.present
        )
        if matches and is_lake_source(fact.source):  # type: ignore[union-attr]
            continue
        if not current_present and candidate_present and fact is None:
            continue  # 候选新加的属性，没有历史，不是运行态漂移
        conflicts.append(
            {
                "resource_kind": "objectProperty",
                "object_id": key,
                "object_type_id": type_id,
                "property": name,
                "current": redact(current_value, name),
                "current_present": current_present,
                "candidate": redact(candidate_value, name),
                "candidate_present": candidate_present,
                "candidate_object_present": key in candidates,
                **fact_fields(fact if matches else None),
            }
        )

    # ---------- 对象存在性：候选会删掉运行态建的对象，或复活运行态删掉的对象
    exists = await _existence(db, ontology_id, "object", current.keys() | candidates.keys())
    for key in sorted(current.keys() - candidates.keys()):
        record = current[key]
        fact = exists.get(key)
        matches = fact is not None and fact.present
        if matches and is_lake_source(fact.source):  # type: ignore[union-attr]
            continue
        conflicts.append(
            {
                "resource_kind": "object",
                "object_id": key,
                "object_type_id": str(record.object_type_id),
                "current": _object_state(str(record.object_type_id), dict(record.properties or {})),
                "candidate": {"exists": False},
                **fact_fields(fact if matches else None),
            }
        )
    for key in sorted(candidates.keys() - current.keys()):
        candidate = candidates[key]
        fact = exists.get(key)
        if fact is None or is_lake_source(fact.source):
            continue  # 第一次出现，或由数据湖删除后又回来
        conflicts.append(
            {
                "resource_kind": "object",
                "object_id": key,
                "object_type_id": str(candidate.object_type_id),
                "current": {"exists": False},
                "candidate": _object_state(
                    str(candidate.object_type_id), dict(candidate.properties or {})
                ),
                **fact_fields(fact if not fact.present else None),
            }
        )

    # ---------- 关系：存在性、端点或属性不同
    keys_by_id = {record.id: key for key, record in current.items()}
    current_links: dict[str, OntologyLinkInstanceRecord] = {
        item.link_key: item for item in await repo.links(ontology_id, release_id)
    }
    candidate_links = {item.link_key: item for item in trial_links}

    def link_state(type_id: str, source: str | None, target: str | None, props: Any) -> dict:
        return {
            "exists": True,
            "link_type_id": type_id,
            "source_object_id": source,
            "target_object_id": target,
            "properties": dict(props or {}),
        }

    link_facts = await _existence(db, ontology_id, "link", current_links.keys() | candidate_links.keys())
    for key in sorted(current_links.keys() | candidate_links.keys()):
        record = current_links.get(key)
        candidate_link = candidate_links.get(key)
        current_state = (
            link_state(
                str(record.link_type_id),
                keys_by_id.get(record.source_instance_id),
                keys_by_id.get(record.target_instance_id),
                record.properties,
            )
            if record is not None
            else {"exists": False}
        )
        candidate_state = (
            link_state(
                str(candidate_link.link_type_id),
                candidate_link.source_instance_key,
                candidate_link.target_instance_key,
                candidate_link.properties,
            )
            if candidate_link is not None
            else {"exists": False}
        )
        if current_state == candidate_state:
            continue
        fact = link_facts.get(key)
        if record is None and (fact is None or is_lake_source(fact.source)):
            continue  # 第一次出现的关系，或由数据湖删除后又回来
        matches = fact is not None and fact.present == (record is not None)
        if matches and is_lake_source(fact.source):  # type: ignore[union-attr]
            continue
        conflicts.append(
            {
                "resource_kind": "link",
                "link_id": key,
                "link_type_id": str(
                    record.link_type_id if record is not None else candidate_link.link_type_id  # type: ignore[union-attr]
                ),
                "current": redact(current_state),
                "candidate": redact(candidate_state),
                **fact_fields(fact if matches else None),
            }
        )

    conflicts.sort(
        key=lambda item: (
            str(item["resource_kind"]),
            str(item.get("object_id") or item.get("link_id") or ""),
            str(item.get("property") or ""),
        )
    )
    total = len(conflicts)
    properties = sum(item["resource_kind"] == "objectProperty" for item in conflicts)
    objects = sum(item["resource_kind"] == "object" for item in conflicts)
    return {
        "total_count": total,
        "property_conflict_count": properties,
        "object_conflict_count": objects,
        "link_conflict_count": total - properties - objects,
        "item_limit": CONFLICT_ITEM_LIMIT,
        "truncated": total > CONFLICT_ITEM_LIMIT,
        "items": conflicts[:CONFLICT_ITEM_LIMIT],
    }
