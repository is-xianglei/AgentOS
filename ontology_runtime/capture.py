"""实例与关系变更的捕获（D8）：before_flush 监听在同一事务里写 CDC outbox 和实例变更事件。

写入方在 db.info 里放 CaptureContext 说明因果链、级联深度、是否 held 与要等待的映射；没有上下文时
新开一条因果链、深度 0、状态 pending。运行态代码改属性时整份替换 properties / computed 字典（不原地改），
监听才能从属性历史里拿到旧值。release_id 为空（历史未归属）的实例不产生事件；发布的整批重写用 Core
语句，不经过监听，改由一条 release_activation 控制事件触发全量评估。
"""

import uuid
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

from sqlalchemy import event, inspect
from sqlalchemy.orm import Session

from ontology_runtime.models import (
    OntologyCdcOutboxRecord,
    OntologyLinkInstanceRecord,
    OntologyObjectInstanceRecord,
    OntologySentinelEventRecord,
)

CONTEXT_KEY = "ontology_capture"
MAX_CASCADE_DEPTH = 8


@dataclass
class CaptureContext:
    chain_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    cascade_depth: int = 0
    held: bool = False
    mapping_ids: tuple[str, ...] = ()
    disabled: bool = False


def capture_context(db: Session) -> CaptureContext:
    context = db.info.get(CONTEXT_KEY)
    if not isinstance(context, CaptureContext):
        context = CaptureContext()
        db.info[CONTEXT_KEY] = context
    return context


def set_capture_context(db: Session, context: CaptureContext) -> None:
    db.info[CONTEXT_KEY] = context


def _old_new(obj: Any, attribute: str) -> tuple[dict[str, Any], dict[str, Any]]:
    history = inspect(obj).attrs[attribute].history
    old = history.deleted[0] if history.deleted else getattr(obj, attribute)
    new = getattr(obj, attribute)
    return dict(old or {}), dict(new or {})


def _changed_keys(old: dict[str, Any], new: dict[str, Any]) -> list[str]:
    return sorted(key for key in old.keys() | new.keys() if old.get(key) != new.get(key))


@dataclass
class _Group:
    ontology_id: int
    release_id: int
    type_id: str
    is_link: bool
    keys: set[str] = field(default_factory=set)


def _object_changes(
    objects: Iterable[OntologyObjectInstanceRecord], kind: str, context: CaptureContext
) -> tuple[list[OntologySentinelEventRecord], list[tuple[OntologyObjectInstanceRecord, list[str]]]]:
    events: list[OntologySentinelEventRecord] = []
    changed: list[tuple[OntologyObjectInstanceRecord, list[str]]] = []
    for obj in objects:
        if obj.release_id is None:
            continue
        if kind == "deleted":
            props = {**dict(obj.properties or {}), **dict(obj.computed or {})}
            events.append(_event(obj, "deleted", "__deleted__", props, None, context))
            changed.append((obj, ["__deleted__"]))
            continue
        if kind == "created":
            new = {**dict(obj.properties or {}), **dict(obj.computed or {})}
            keys = sorted(new)
            for key in keys:
                events.append(_event(obj, "created", key, None, new.get(key), context))
            changed.append((obj, keys or ["__created__"]))
            continue
        old_props, new_props = _old_new(obj, "properties")
        old_computed, new_computed = _old_new(obj, "computed")
        old = {**old_props, **old_computed}
        new = {**new_props, **new_computed}
        keys = _changed_keys(old, new)
        if not keys:
            continue
        for key in keys:
            events.append(_event(obj, "updated", key, old.get(key), new.get(key), context))
        changed.append((obj, keys))
    return events, changed


def _event(
    obj: OntologyObjectInstanceRecord,
    change_kind: str,
    key: str,
    old: Any,
    new: Any,
    context: CaptureContext,
) -> OntologySentinelEventRecord:
    return OntologySentinelEventRecord(
        ontology_id=obj.ontology_id,
        release_id=obj.release_id,
        object_type_id=obj.object_type_id,
        instance_key=obj.instance_key,
        change_kind=change_kind,
        property_key=key[:128],
        old_value=old,
        new_value=new,
        source="organic",
        cascade_depth=context.cascade_depth,
        chain_id=context.chain_id,
    )


@event.listens_for(Session, "before_flush")
def _capture_changes(session: Session, flush_context: Any, instances: Any) -> None:
    del flush_context, instances
    tracked = [
        obj
        for obj in (*session.new, *session.dirty, *session.deleted)
        if isinstance(obj, (OntologyObjectInstanceRecord, OntologyLinkInstanceRecord))
    ]
    if not tracked:
        return
    context = capture_context(session)
    if context.disabled:
        return
    groups: dict[tuple[int, int, str, bool], _Group] = {}

    def add(
        ontology_id: int, release_id: int | None, type_id: str, is_link: bool, keys: Iterable[str]
    ) -> None:
        if release_id is None:
            return
        key = (ontology_id, release_id, str(type_id), is_link)
        group = groups.setdefault(key, _Group(ontology_id, release_id, str(type_id), is_link))
        group.keys.update(keys)

    for kind, objects in (
        ("created", session.new),
        ("updated", session.dirty),
        ("deleted", session.deleted),
    ):
        instances_ = [obj for obj in objects if isinstance(obj, OntologyObjectInstanceRecord)]
        if kind == "updated":
            instances_ = [
                obj for obj in instances_ if session.is_modified(obj, include_collections=False)
            ]
        events, changed = _object_changes(instances_, kind, context)
        for item in events:
            session.add(item)
        for obj, keys in changed:
            add(obj.ontology_id, obj.release_id, obj.object_type_id, False, keys)
        for link in objects:
            if not isinstance(link, OntologyLinkInstanceRecord):
                continue
            if kind == "updated" and not session.is_modified(link, include_collections=False):
                continue
            add(link.ontology_id, link.release_id, link.link_type_id, True, [f"__link_{kind}__"])
    for group in groups.values():
        session.add(
            OntologyCdcOutboxRecord(
                chain_id=context.chain_id,
                ontology_id=group.ontology_id,
                release_id=group.release_id,
                event_kind="link_change" if group.is_link else "object_change",
                type_id=group.type_id,
                changed_keys=sorted(group.keys),
                mapping_ids=list(context.mapping_ids),
                cascade_depth=context.cascade_depth,
                status="held" if context.held else "pending",
            )
        )
