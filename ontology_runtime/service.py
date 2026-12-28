"""本体运行态的数据层：运行态叠加、清理、发布激活、映射灌入、实例浏览；末尾是数据库操作。

结构定义只读发布快照，经 OntologyService 取（Service 调 Service）；数据集内容经 dataset 域读出。
"""

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from sqlalchemy import insert
from sqlalchemy.ext.asyncio import AsyncSession

from dataset.service import DatasetService
from ontology import snapshot as snap
from ontology.errors import ontology_error
from ontology.gates import resolve_mapping_target
from ontology.models import OntologyRecord, OntologyVersionRecord
from ontology.projection import object_label, object_label_fields
from ontology.sentinels import sentinel_status
from ontology.service import OntologyService, ReleaseContract, require_manager
from ontology_runtime.cdc import CdcService
from ontology_runtime.facts import FactDraft, FactWriter, lock_ontology_runtime, property_facts
from ontology_runtime.models import (
    OntologyFactRecord,
    OntologyLinkInstanceRecord,
    OntologyMappingSourceRecord,
    OntologyObjectInstanceRecord,
    OntologySentinelRuntimeRecord,
)
from ontology_runtime.portable_instances import remap_instances
from ontology_runtime.queries import AggregateQuery, ObjectQuery, RelatedQuery, RelationScope
from ontology_runtime.repository import OntologyRuntimeRepository
from ontology_runtime.schemas import PortableInstances, PortableLinkInstance, PortableObjectInstance
from ontology_runtime.triggers import InstanceChanges, SentinelTrigger
from ontology_runtime.views import fact_view, iso, link_row, object_row

STATS_SCAN_LIMIT = 50_000


def utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class ActivationStats:
    objects: int
    links: int
    facts: int


@dataclass(frozen=True)
class ApplyOutcome:
    total_entities: int
    total_relations: int
    triggers: tuple[SentinelTrigger, ...]


class OntologyRuntimeService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = OntologyRuntimeRepository(db)
        self.ontologies = OntologyService(db)

    # -------------------------------------------------------------- 叠加运行态

    async def sentinel_views(
        self,
        ontology: OntologyRecord,
        version: OntologyVersionRecord,
        sentinels: Sequence[Mapping[str, Any]],
    ) -> list[dict[str, Any]]:
        """快照里的哨兵叠加运行开关：发布节点读运行表，草稿取快照初值。"""
        runtimes = await self.repo.sentinel_runtimes(version.id) if version.node_kind == "release" else {}
        result: list[dict[str, Any]] = []
        for item in sentinels:
            runtime = runtimes.get(str(item.get("id")))
            enabled = runtime.enabled if runtime is not None else bool(item.get("enabled", False))
            muted = runtime.muted if runtime is not None else bool(item.get("muted", True))
            result.append(
                {
                    **dict(item),
                    "ontology_id": ontology.id,
                    "release_id": version.id if version.node_kind == "release" else None,
                    "enabled": enabled,
                    "muted": muted,
                    "enable_generation": runtime.enable_generation if runtime is not None else 1,
                    "last_scanned_at": iso(runtime.last_scanned_at)
                    if runtime is not None
                    else None,
                    "origin": "release_builtin",
                    "status": sentinel_status(enabled, muted),
                }
            )
        return result

    async def action_views(
        self, version: OntologyVersionRecord, actions: Sequence[Mapping[str, Any]]
    ) -> list[dict[str, Any]]:
        """快照里的动作叠加审批闸门的生效值：发布节点读运行表（自治切换过才有记录），草稿取快照原值。"""
        runtimes = await self.repo.action_runtimes(version.id) if version.node_kind == "release" else {}
        result: list[dict[str, Any]] = []
        for item in actions:
            runtime = runtimes.get(str(item.get("id")))
            view = dict(item)
            if runtime is not None:
                view["requires_approval"] = runtime.requires_approval
            result.append(view)
        return result

    async def backfill_mappings(
        self,
        version: OntologyVersionRecord,
        mappings: Sequence[Mapping[str, Any]],
        link_mappings: Sequence[Mapping[str, Any]],
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """发布节点的映射回填运行态键：对象映射回填 __applied_dataset_version_id__，关系映射按边、源、目标
        角色回填 __applied_{edge,source,target}_version_id__；有灌入错误时回填 __last_apply_error__。"""
        if version.node_kind != "release":
            return [dict(item) for item in mappings], [dict(item) for item in link_mappings]
        sources: dict[str, list[OntologyMappingSourceRecord]] = {}
        for source in await self.repo.mapping_sources(version.id):
            sources.setdefault(str(source.mapping_id), []).append(source)

        def fill(item: Mapping[str, Any]) -> dict[str, Any]:
            copy = dict(item)
            rows = sources.get(str(item.get("id")))
            if not rows:
                return copy
            field_mapping = dict(copy.get("field_mapping") or {})
            for source in rows:
                key = (
                    "__applied_dataset_version_id__"
                    if source.role == "object"
                    else snap.APPLIED_LINK_VERSION_KEYS.get(source.role)
                )
                if key and source.applied_dataset_version_id is not None:
                    field_mapping[key] = source.applied_dataset_version_id
                if source.last_error:
                    field_mapping["__last_apply_error__"] = "灌入失败，请查看服务端日志"
            copy["field_mapping"] = field_mapping
            return copy

        return [fill(item) for item in mappings], [fill(item) for item in link_mappings]

    async def purge_ontology(self, ontology_id: UUID) -> None:
        await self.repo.purge(ontology_id)

    async def dataset_consumers(self, dataset_ids: Sequence[UUID]) -> dict[UUID, list[dict[str, Any]]]:
        sources = await self.repo.mapping_sources_by_dataset(dataset_ids)
        consumers: dict[UUID, dict[UUID, dict[str, Any]]] = {}
        ontology_ids = {item.ontology_id for item in sources}
        ontology_records = await self.ontologies.list_ontology_records_by_ids(ontology_ids)
        records = {item.id: item for item in ontology_records}
        for source in sources:
            ontology = records.get(source.ontology_id)
            if ontology is None or ontology.current_release_id != source.release_id:
                continue
            consumers.setdefault(source.dataset_id, {})[ontology.id] = {
                "id": ontology.id,
                "name": ontology.name,
                "status": ontology.status,
                "domain": "",
                "kind": "ontology",
            }
        return {key: list(value.values()) for key, value in consumers.items()}

    async def dynamic_sentinel_views(
        self, ontology: OntologyRecord, release_id: UUID | None
    ) -> list[dict[str, Any]]:
        names = await self.ontologies.user_names(
            [item.created_by_user_id for item in await self.repo.dynamic_sentinels(ontology.id)]
        )
        current = ontology.current_release_id
        views = []
        for item in await self.repo.dynamic_sentinels(ontology.id, release_id=release_id):
            definition = dict(item.definition or {})
            trial_current = (
                item.last_trial_release_id == current
                and item.last_trial_revision == item.definition_revision
                and bool((item.last_trial_report or {}).get("passed"))
            )
            views.append(
                {
                    **definition,
                    "id": str(item.sentinel_id),
                    "ontology_id": ontology.id,
                    "enabled": item.enabled,
                    "muted": item.muted,
                    "status": item.status,
                    "enable_generation": item.enable_generation,
                    "origin": "assistant_dynamic",
                    "bound_release_id": item.bound_release_id,
                    "created_by": names.get(item.created_by_user_id)
                    if item.created_by_user_id is not None
                    else None,
                    "definition_revision": item.definition_revision,
                    "validation_report": item.validation_report,
                    "last_scanned_at": iso(item.last_scanned_at),
                    "last_trial_at": iso(item.last_trial_at),
                    "last_trial_report": item.last_trial_report,
                    "trial_current": trial_current,
                    "can_enable": trial_current and item.bound_release_id == current,
                    "created_at": iso(item.created_at),
                    "updated_at": iso(item.updated_at),
                }
            )
        return views

    # -------------------------------------------------------------- 实例迁移

    async def export_instances(
        self, ontology: OntologyRecord, release: OntologyVersionRecord
    ) -> PortableInstances:
        """调用方已锁本体行。再持运行锁读取两张投影表，避免对象和关系来自不同批次。"""
        if ontology.current_release_id != release.id or release.ontology_id != ontology.id:
            raise ontology_error("release_context_changed", "只有当前发布可导出实例")
        await lock_ontology_runtime(self.db, ontology.id)
        keys: dict[UUID, str] = {}
        objects: list[PortableObjectInstance] = []
        for obj in await self.repo.instances(ontology.id, release.id):
            keys[obj.id] = obj.instance_key
            item = PortableObjectInstance.model_validate(obj, from_attributes=True)
            # 单主键本身也可能是 JSON 字符串，按已有实例键判定身份模式。
            composite = snap.instance_key(ontology.id, obj.object_type_id, obj.primary_key_value)
            item.composite_key = obj.instance_key == composite
            objects.append(item)
        links: list[PortableLinkInstance] = []
        for link in await self.repo.links(ontology.id, release.id):
            source = keys.get(link.source_instance_id)
            target = keys.get(link.target_instance_id)
            if source is None or target is None:
                raise ontology_error("validation_failed", "关系端点不在当前发布中，无法完整导出")
            data = {
                "link_key": link.link_key,
                "link_type_id": link.link_type_id,
                "source_instance_key": source,
                "target_instance_key": target,
                "properties": link.properties,
                "source": link.source,
            }
            links.append(PortableLinkInstance.model_validate(data))
        objects.sort(key=lambda obj: obj.instance_key)
        links.sort(key=lambda link: link.link_key)
        return PortableInstances(objects=objects, links=links)

    def validate_instances(
        self, snapshot: Mapping[str, Any], instances: PortableInstances
    ) -> None:
        """按包内原始 ID 校验唯一性与端点类型，避免重发 ID 后才发现实例无法还原。"""
        object_types = {item["id"] for item in snapshot["object_types"]}
        link_types = {item["id"]: item for item in snapshot["link_types"]}
        errors: list[dict[str, str]] = []

        def issue(path: str, message: str) -> None:
            errors.append({"code": "instance_invalid", "path": path, "message": message})

        types_by_key: dict[str, str] = {}
        primary_keys: set[tuple[str, str]] = set()
        for index, obj in enumerate(instances.objects):
            path = f"instances.objects[{index}]"
            if obj.object_type_id not in object_types:
                issue(f"{path}.object_type_id", "对象实例引用的对象类型不存在")
            if obj.instance_key in types_by_key:
                issue(f"{path}.instance_key", "对象实例键重复")
            types_by_key[obj.instance_key] = obj.object_type_id
            primary = (obj.object_type_id, obj.primary_key_value)
            if primary in primary_keys:
                issue(f"{path}.primary_key_value", "同一对象类型内主键重复")
            primary_keys.add(primary)
            if obj.composite_key:
                try:
                    parts = json.loads(obj.primary_key_value)
                except (ValueError, RecursionError):
                    parts = None
                if (
                    not isinstance(parts, dict)
                    or len(parts) < 2
                    or not all(isinstance(v, str) and v for v in parts.values())
                    or snap.primary_key_identity(parts) != obj.primary_key_value
                ):
                    issue(f"{path}.primary_key_value", "复合主键必须是规范化的多列主键 JSON")
            for field, values in (("properties", obj.properties), ("computed", obj.computed)):
                if any(not name or len(name) > 128 for name in values):
                    issue(f"{path}.{field}", "属性名必须为 1 至 128 个字符")

        link_keys: set[str] = set()
        for index, link in enumerate(instances.links):
            path = f"instances.links[{index}]"
            if link.link_key in link_keys:
                issue(f"{path}.link_key", "关系实例键重复")
            link_keys.add(link.link_key)
            definition = link_types.get(link.link_type_id)
            if definition is None:
                issue(f"{path}.link_type_id", "关系实例引用的关系类型不存在")
                continue
            endpoints = (("source", link.source_instance_key), ("target", link.target_instance_key))
            for end, key in endpoints:
                field = f"{path}.{end}_instance_key"
                if key not in types_by_key:
                    issue(field, "关系端点引用的对象实例不存在")
                elif types_by_key[key] != definition.get(f"{end}_object_type_id"):
                    issue(field, "关系端点的对象类型与定义不一致")
        if errors:
            raise ontology_error(
                "ontology_import_validation_failed",
                f"导入文件中的实例未通过校验（{len(errors)} 个错误）",
                {"errors": errors[:100]},
            )

    async def import_instances(
        self,
        ontology: OntologyRecord,
        release: OntologyVersionRecord,
        instances: PortableInstances,
        id_map: Mapping[str, str],
        actor_user_id: UUID,
    ) -> ActivationStats:
        """在新本体的事务内写入已校验的初始投影。哨兵默认停用，不派发激活事件。"""
        snapshot = snap.normalize_snapshot(release.snapshot)
        objects, links = remap_instances(ontology.id, snapshot, instances, id_map)
        await lock_ontology_runtime(self.db, ontology.id)
        # 导入自文件的事实不属于数据湖，后续试跑不能直接覆盖业务数据。
        stats = await self._write_projection(
            ontology, release, objects, links, {}, {}, "import", actor_user_id
        )
        if stats.links != len(links):
            raise ontology_error("ontology_import_validation_failed", "未能关联全部关系实例")
        await self._materialize_mapping_sources(ontology, release, snapshot, {})
        for sentinel in snapshot["sentinels"]:
            sentinel.update(enabled=False, muted=True)
        await self._materialize_runtimes(ontology, release, None, snapshot, None)
        await self.db.flush()
        return stats

    # -------------------------------------------------------------- 发布激活（D5）

    async def activate_release(
        self,
        ontology: OntologyRecord,
        release: OntologyVersionRecord,
        previous: OntologyVersionRecord | None,
        base_snapshot: Mapping[str, Any] | None,
        objects: Sequence[Mapping[str, Any]],
        links: Sequence[Mapping[str, Any]],
        dataset_pins: Mapping[UUID, UUID],
        actor_user_id: UUID | None,
    ) -> ActivationStats:
        """整批重写正式投影并补写事实；物化映射数据源与运行开关；写 release_activation 事件。"""
        await lock_ontology_runtime(self.db, ontology.id)
        snapshot = snap.normalize_snapshot(release.snapshot)
        old_objects = {
            item.instance_key: item
            for item in await self.repo.instances(ontology.id, previous.id if previous else None)
        }
        legacy = await self.repo.instances(ontology.id, None) if previous is not None else []
        for legacy_item in legacy:
            old_objects.setdefault(legacy_item.instance_key, legacy_item)
        old_links = {
            item.link_key: item
            for item in await self.repo.links(ontology.id, previous.id if previous else None)
        }
        old_values = {
            key: (dict(item.properties or {}), dict(item.computed or {}), str(item.object_type_id))
            for key, item in old_objects.items()
        }
        old_link_keys = {key: str(item.link_type_id) for key, item in old_links.items()}
        await self.repo.delete_projection(ontology.id)
        stats = await self._write_projection(
            ontology,
            release,
            objects,
            links,
            old_values,
            old_link_keys,
            f"release://{release.id}",
            actor_user_id,
        )
        await self._materialize_mapping_sources(ontology, release, snapshot, dataset_pins)
        await self._materialize_runtimes(ontology, release, previous, snapshot, base_snapshot)
        for dynamic_sentinel in await self.repo.dynamic_sentinels(ontology.id):
            dynamic_sentinel.enabled = False
            dynamic_sentinel.status = "disabled"
            dynamic_sentinel.last_scanned_at = None
            dynamic_sentinel.last_trial_at = None
            dynamic_sentinel.last_trial_release_id = None
            dynamic_sentinel.last_trial_revision = None
            dynamic_sentinel.last_trial_report = None
        activation = SentinelTrigger(
            ontology_id=ontology.id,
            release_id=release.id,
            event_kind="release_activation",
        )
        await CdcService(self.db).enqueue(activation)
        await self.db.flush()
        return stats

    async def _write_projection(
        self,
        ontology: OntologyRecord,
        release: OntologyVersionRecord,
        objects: Sequence[Mapping[str, Any]],
        links: Sequence[Mapping[str, Any]],
        old_values: Mapping[str, tuple[dict[str, Any], dict[str, Any], str]],
        old_link_keys: Mapping[str, str],
        source: str,
        actor_user_id: UUID | None,
    ) -> ActivationStats:
        """在运行锁内同步写当前投影及事实链，调用方负责确定是发布替换还是导入新基线。"""
        link_count = await self.repo.insert_projection(ontology.id, release.id, objects, links)
        writer = FactWriter(self.db, ontology.id, release.id)
        new_keys = set()
        for item in objects:
            key = item["instance_key"]
            new_keys.add(key)
            before = old_values.get(key)
            writer.extend(
                property_facts(
                    subject_key=key,
                    type_id=item["object_type_id"],
                    old=before[0] if before else None,
                    new=dict(item.get("properties") or {}),
                    computed_old=before[1] if before else None,
                    computed_new=dict(item.get("computed") or {}),
                    source=source,
                    actor_user_id=actor_user_id,
                    dataset_version_id=item.get("source_dataset_version_id"),
                )
            )
        for key, (_, _, type_id) in old_values.items():
            if key not in new_keys:
                writer.extend(
                    property_facts(
                        subject_key=key,
                        type_id=type_id,
                        old={},
                        new=None,
                        computed_old=None,
                        computed_new=None,
                        source=source,
                        actor_user_id=actor_user_id,
                    )
                )
        new_link_keys = {item["link_key"]: item["link_type_id"] for item in links}
        for key, type_id in new_link_keys.items():
            if key not in old_link_keys:
                writer.add(
                    FactDraft(
                        "link",
                        key,
                        "link",
                        "exists",
                        True,
                        source,
                        type_id=type_id,
                        actor_user_id=actor_user_id,
                    )
                )
        for key, type_id in old_link_keys.items():
            if key not in new_link_keys:
                writer.add(
                    FactDraft(
                        "link",
                        key,
                        "link",
                        "exists",
                        False,
                        source,
                        type_id=type_id,
                        present=False,
                        actor_user_id=actor_user_id,
                    )
                )
        facts = await writer.flush()
        return ActivationStats(objects=len(objects), links=link_count, facts=facts)

    async def _materialize_mapping_sources(
        self,
        ontology: OntologyRecord,
        release: OntologyVersionRecord,
        snapshot: Mapping[str, Any],
        dataset_pins: Mapping[UUID, UUID],
    ) -> None:
        now = utc_now()
        rows: list[dict[str, Any]] = []

        def add(mapping: Mapping[str, Any], kind: str, role: str, raw_id: Any) -> None:
            dataset_id = snap.parse_snapshot_uuid(raw_id)
            if dataset_id is None:
                return
            field_mapping = mapping.get("field_mapping") or {}
            pinned = dataset_pins.get(dataset_id)
            rows.append(
                {
                    "ontology_id": ontology.id,
                    "release_id": release.id,
                    "mapping_id": str(mapping.get("id")),
                    "mapping_kind": kind,
                    "role": role,
                    "dataset_id": dataset_id,
                    "auto_apply_on_review": bool(field_mapping.get("__auto_apply_on_review__")),
                    "auto_apply_on_version": bool(field_mapping.get("__auto_apply_on_version__")),
                    "status": "applied" if pinned else "pending",
                    "applied_dataset_version_id": pinned,
                    "last_applied_at": now if pinned else None,
                }
            )

        for mapping in snapshot["mappings"]:
            add(mapping, "object", "object", mapping.get("curated_dataset_id"))
        for mapping in snapshot["link_mappings"]:
            if snap.parse_snapshot_uuid(mapping.get("edge_dataset_id")) is not None:
                add(mapping, "link", "edge", mapping.get("edge_dataset_id"))
            else:
                add(mapping, "link", "source", mapping.get("src_dataset_id"))
                add(mapping, "link", "target", mapping.get("tgt_dataset_id"))
        if rows:
            await self.db.execute(insert(OntologyMappingSourceRecord), rows)

    async def _materialize_runtimes(
        self,
        ontology: OntologyRecord,
        release: OntologyVersionRecord,
        previous: OntologyVersionRecord | None,
        snapshot: Mapping[str, Any],
        base_snapshot: Mapping[str, Any] | None,
    ) -> None:
        previous_sentinels = await self.repo.sentinel_runtimes(previous.id) if previous else {}
        previous_actions = await self.repo.action_runtimes(previous.id) if previous else {}
        base = snap.normalize_snapshot(base_snapshot)
        base_sentinels = {str(item.get("id")): item for item in base["sentinels"]}
        base_actions = {str(item.get("id")): item for item in base["actions"]}
        for sentinel in snapshot["sentinels"]:
            sentinel_id = str(sentinel.get("id"))
            carried = previous_sentinels.get(sentinel_id)
            unchanged = sentinel_id in base_sentinels and snap.element_fingerprint(
                base_sentinels[sentinel_id]
            ) == snap.element_fingerprint(sentinel)
            self.db.add(
                OntologySentinelRuntimeRecord(
                    ontology_id=ontology.id,
                    release_id=release.id,
                    sentinel_id=sentinel_id,
                    enabled=carried.enabled
                    if carried and unchanged
                    else bool(sentinel.get("enabled", False)),
                    muted=carried.muted
                    if carried and unchanged
                    else bool(sentinel.get("muted", True)),
                    enable_generation=carried.enable_generation if carried and unchanged else 1,
                    last_scanned_at=carried.last_scanned_at if carried and unchanged else None,
                )
            )
        for action in snapshot["actions"]:
            action_id = str(action.get("id"))
            previous_action = previous_actions.get(action_id)
            base_action = base_actions.get(action_id)
            if previous_action is None or base_action is None:
                continue
            if bool(base_action.get("requires_approval")) == bool(action.get("requires_approval")):
                await self.repo.upsert_action_runtime(
                    ontology.id,
                    release.id,
                    action_id,
                    previous_action.requires_approval,
                    previous_action.changed_by_user_id,
                )

    # -------------------------------------------------------------- 映射灌入（写）

    async def apply_projection(
        self,
        ontology: OntologyRecord,
        release: OntologyVersionRecord,
        mapping_id: str,
        dataset_id: UUID,
        dataset_version_id: UUID | None,
        objects: Sequence[Mapping[str, Any]],
        links: Sequence[Mapping[str, Any]],
        object_type_ids: Sequence[str],
        link_type_ids: Sequence[str],
        actor_user_id: UUID | None,
    ) -> ApplyOutcome:
        """按 instance_key upsert 本数据集产出的实例；源数据里已没有的先写墓碑再删。成功后交回需评估的类型。"""
        await lock_ontology_runtime(self.db, ontology.id)
        changes = InstanceChanges(self.db, ontology.id, release.id)
        writer = FactWriter(self.db, ontology.id, release.id)
        source = "pipeline"
        prefix = f"{dataset_id}:"
        existing = {
            item.instance_key: item
            for item in await self.repo.instances(ontology.id, release.id, list(object_type_ids))
        }
        seen: set[str] = set()
        for item in objects:
            key = item["instance_key"]
            seen.add(key)
            props = dict(item.get("properties") or {})
            computed = dict(item.get("computed") or {})
            record = existing.get(key)
            if record is None:
                record = OntologyObjectInstanceRecord(
                    ontology_id=ontology.id,
                    release_id=release.id,
                    object_type_id=item["object_type_id"],
                    instance_key=key,
                    primary_key_value=item["primary_key_value"],
                    properties=props,
                    computed=computed,
                    source=item.get("source") or "pipeline",
                    external_id=item.get("external_id"),
                    source_dataset_version_id=dataset_version_id,
                )
                self.db.add(record)
                changes.record_object(record)
                writer.extend(
                    property_facts(
                        subject_key=key,
                        type_id=item["object_type_id"],
                        old=None,
                        new=props,
                        computed_old=None,
                        computed_new=computed,
                        source=source,
                        actor_user_id=actor_user_id,
                        dataset_version_id=dataset_version_id,
                    )
                )
                existing[key] = record
                continue
            old_props, old_computed = dict(record.properties or {}), dict(record.computed or {})
            if old_props != props or old_computed != computed:
                record.properties = props
                record.computed = computed
                record.source_dataset_version_id = dataset_version_id
                changes.record_object(record, {**old_props, **old_computed})
                writer.extend(
                    property_facts(
                        subject_key=key,
                        type_id=str(record.object_type_id),
                        old=old_props,
                        new=props,
                        computed_old=old_computed,
                        computed_new=computed,
                        source=source,
                        actor_user_id=actor_user_id,
                        dataset_version_id=dataset_version_id,
                    )
                )
        removed = [
            record
            for key, record in existing.items()
            if key not in seen and (record.external_id or "").startswith(prefix)
        ]
        for record in removed:
            changes.record_object(record, deleted=True)
            writer.extend(
                property_facts(
                    subject_key=record.instance_key,
                    type_id=str(record.object_type_id),
                    old={},
                    new=None,
                    computed_old=None,
                    computed_new=None,
                    source=source,
                    actor_user_id=actor_user_id,
                    dataset_version_id=dataset_version_id,
                )
            )
        removed_ids = {record.id for record in removed if record.id is not None}
        await self.db.flush()
        for link in await self.repo.links_touching(list(removed_ids)):
            writer.add(
                FactDraft(
                    "link",
                    link.link_key,
                    "link",
                    "exists",
                    False,
                    source,
                    type_id=str(link.link_type_id),
                    present=False,
                )
            )
            changes.link_types.add(str(link.link_type_id))
            await self.db.delete(link)
        for record in removed:
            await self.db.delete(record)
        await self.db.flush()
        all_instances = {
            item.instance_key: item for item in await self.repo.instances(ontology.id, release.id)
        }
        existing_links = (
            {
                item.link_key: item
                for item in await self.repo.links(ontology.id, release.id, list(link_type_ids))
            }
            if link_type_ids
            else {}
        )
        seen_links: set[str] = set()
        for item in links:
            key = item["link_key"]
            seen_links.add(key)
            source_record = all_instances.get(item["source_instance_key"])
            target_record = all_instances.get(item["target_instance_key"])
            if source_record is None or target_record is None:
                continue
            link_record = existing_links.get(key)
            props = dict(item.get("properties") or {})
            if link_record is None:
                changes.link_types.add(str(item["link_type_id"]))
                self.db.add(
                    OntologyLinkInstanceRecord(
                        ontology_id=ontology.id,
                        release_id=release.id,
                        link_type_id=item["link_type_id"],
                        link_key=key,
                        source_instance_id=source_record.id,
                        target_instance_id=target_record.id,
                        properties=props,
                        source="pipeline",
                        source_dataset_version_id=item.get("source_dataset_version_id"),
                    )
                )
                writer.add(
                    FactDraft(
                        "link", key, "link", "exists", True, source, type_id=item["link_type_id"]
                    )
                )
            elif dict(link_record.properties or {}) != props:
                changes.link_types.add(str(link_record.link_type_id))
                link_record.properties = props
        for key, link_record in existing_links.items():
            if key not in seen_links and link_record.source == "pipeline":
                changes.link_types.add(str(link_record.link_type_id))
                writer.add(
                    FactDraft(
                        "link",
                        key,
                        "link",
                        "exists",
                        False,
                        source,
                        type_id=str(link_record.link_type_id),
                        present=False,
                    )
                )
                await self.db.delete(link_record)
        await self.db.flush()
        await writer.flush()
        now = utc_now()
        for source_row in await self.repo.mapping_sources_for(release.id, mapping_id, for_update=True):
            source_row.status = "applied"
            if source_row.dataset_id == dataset_id:
                source_row.applied_dataset_version_id = dataset_version_id
            source_row.last_applied_at = now
            source_row.last_error = None
        await self.db.flush()
        return ApplyOutcome(
            total_entities=len(objects),
            total_relations=len(links),
            triggers=changes.triggers(),
        )

    # -------------------------------------------------------------- 实例浏览

    def release_summary(self, release: OntologyVersionRecord) -> dict[str, Any]:
        return {
            "id": release.id,
            "version": release.version_number,
            "published_at": iso(release.published_at),
        }

    def labels_for(
        self, snapshot: Mapping[str, Any], records: Sequence[OntologyObjectInstanceRecord]
    ) -> dict[str, str]:
        types = {str(item.get("id")): item for item in snapshot.get("object_types") or []}
        return {
            record.instance_key: object_label(
                types.get(str(record.object_type_id)),
                record.primary_key_value,
                dict(record.properties or {}),
            )
            for record in records
        }

    async def catalog(
        self,
        ontology: OntologyRecord,
        release: OntologyVersionRecord,
        datasets: Mapping[UUID, Mapping[str, Any]],
    ) -> dict[str, Any]:
        snapshot = snap.normalize_snapshot(release.snapshot)
        instance_counts = await self.repo.instance_counts(ontology.id, release.id)
        link_counts = await self.repo.link_counts(ontology.id, release.id)
        sources = await self.repo.mapping_sources(release.id)
        targets: dict[tuple[str, str], str] = {}
        for mapping in snapshot["mappings"]:
            target = resolve_mapping_target(mapping, snapshot["object_types"])
            if target is not None:
                targets["object", str(mapping.get("id"))] = str(target["id"])
        for mapping in snapshot["link_mappings"]:
            if target_id := mapping.get("link_type_id"):
                targets["link", str(mapping.get("id"))] = str(target_id)

        def associated(type_id: str, *, link: bool) -> list[dict[str, Any]]:
            found: dict[UUID, dict[str, Any]] = {}
            kind = "link" if link else "object"
            for source in sources:
                if source.mapping_kind != kind or targets.get(
                    (kind, str(source.mapping_id))
                ) != type_id:
                    continue
                info = datasets.get(source.dataset_id) or {}
                entry = found.setdefault(
                    source.dataset_id,
                    {
                        "id": source.dataset_id,
                        "name": info.get("name") or str(source.dataset_id),
                        "kind": "curated"
                        if info.get("kind") == "curated"
                        else "manual"
                        if info
                        else None,
                        "roles": [],
                        "available": bool(info),
                    },
                )
                if source.role not in entry["roles"]:
                    entry["roles"].append(source.role)
            return list(found.values())

        def schema_props(element: Mapping[str, Any]) -> list[dict[str, Any]]:
            return [
                {
                    "id": str(prop.get("id")),
                    "name": prop.get("name"),
                    "display_name": prop.get("display_name"),
                    "type": prop.get("type"),
                    "required": prop.get("required"),
                    "source": prop.get("source", "stored"),
                }
                for prop in element.get("properties") or []
                if isinstance(prop, Mapping)
            ]

        legacy_objects, legacy_links = await self.repo.legacy_counts(ontology.id)
        total_legacy = legacy_objects + legacy_links
        return {
            "release": self.release_summary(release),
            "object_types": [
                {
                    "id": str(item.get("id")),
                    "name": item.get("name"),
                    "display_name": item.get("display_name"),
                    "description": item.get("description"),
                    "icon": item.get("icon"),
                    "color": item.get("color"),
                    "primary_key": item.get("primary_key"),
                    "properties": schema_props(item),
                    "instance_count": instance_counts.get(str(item.get("id")), 0),
                    "associated_datasets": associated(str(item.get("id")), link=False),
                }
                for item in snapshot["object_types"]
            ],
            "link_types": [
                {
                    "id": str(item.get("id")),
                    "name": item.get("name"),
                    "display_name": item.get("display_name"),
                    "description": item.get("description"),
                    "icon": item.get("icon"),
                    "color": item.get("color"),
                    "source_object_type_id": item.get("source_object_type_id"),
                    "target_object_type_id": item.get("target_object_type_id"),
                    "cardinality": item.get("cardinality"),
                    "properties": schema_props(item),
                    "instance_count": link_counts.get(str(item.get("id")), 0),
                    "associated_datasets": associated(str(item.get("id")), link=True),
                }
                for item in snapshot["link_types"]
            ],
            "legacy_projection": {
                "object_instances": legacy_objects,
                "link_instances": legacy_links,
                "total": total_legacy,
                "can_adopt": total_legacy > 0,
                "recommended_action": "adopt_legacy" if total_legacy else "none",
                "blocking_reasons": [],
            },
        }

    async def _scoped_instance(
        self, ontology_id: UUID, release_id: UUID, type_id: str, key: str
    ) -> OntologyObjectInstanceRecord:
        record = await self.repo.instance(ontology_id, key)
        if not record or record.release_id != release_id or record.object_type_id != type_id:
            raise ontology_error("instance_not_found", "实例不存在或不属于当前发布版的对象类型")
        return record

    async def query_objects(
        self,
        contract: ReleaseContract,
        type_id: str,
        fields: Sequence[str],
        query: ObjectQuery | AggregateQuery,
        *,
        instance_id: str | None = None,
        link_type_id: str | None = None,
    ) -> dict[str, Any]:
        """应用与主 Agent 共用正式实例投影，返回值限定为授权字段和对外实例键。"""
        ontology_id = contract.ontology_id
        release_id = contract.current_release_id
        snapshot = contract.current_snapshot
        if not release_id or snapshot is None:
            raise ontology_error("current_release_missing")
        object_type = snap.find_element(snapshot, "object_types", type_id)
        if not object_type:
            raise ontology_error("object_type_not_found")
        computed = {
            x["name"] for x in object_type.get("properties") or [] if x.get("source") == "computed"
        }

        def project(row: OntologyObjectInstanceRecord) -> dict[str, Any]:
            values = {}
            for field in fields:
                data = row.computed if field in computed else row.properties
                values[field] = data.get(field)
            return {"id": row.instance_key, "fields": values}

        if instance_id is not None:
            record = await self._scoped_instance(ontology_id, release_id, type_id, instance_id)
            return project(record)
        stmt = self.repo.object_page_query(
            ontology_id, release_id, type_id,
            keyword=None, filters=query.filters, source=None, computed_names=computed,
        )
        if isinstance(query, AggregateQuery):
            values = await self.repo.aggregate_objects(stmt, query.metrics, computed)
            items = []
            for metric, value in zip(query.metrics, values, strict=True):
                items.append({**metric.model_dump(exclude_none=True), "value": value})
            return {"metrics": items}

        relation = None
        if isinstance(query, RelatedQuery):
            link = snap.find_element(snapshot, "link_types", link_type_id or "")
            if not link:
                raise ontology_error("link_type_not_found")
            start = link["source_object_type_id"]
            end = link["target_object_type_id"]
            if query.direction == "incoming":
                start, end = end, start
            if end != type_id:
                raise ontology_error("object_type_not_found")
            origin = await self._scoped_instance(ontology_id, release_id, start, query.instance_id)
            relation = RelationScope(ontology_id, release_id, link["id"], origin.id, query.direction)
        size = query.page_size or 20
        records, total = await self.repo.scoped_objects(
            stmt,
            sort=query.sort,
            computed_names=computed,
            offset=(query.page - 1) * size,
            limit=size,
            relation=relation,
        )
        return {
            "items": [project(row) for row in records],
            "total": total,
            "page": query.page,
            "page_size": size,
        }

    async def object_page(
        self,
        ontology: OntologyRecord,
        release: OntologyVersionRecord,
        object_type_id: str,
        *,
        page: int,
        page_size: int,
        keyword: str | None,
        instance_id: str | None = None,
        external_id: str | None = None,
        filters: dict[str, list[Any]],
        source: str | None,
    ) -> dict[str, Any]:
        object_type = snap.find_element(release.snapshot, "object_types", object_type_id)
        if object_type is None:
            raise ontology_error(
                "object_type_not_found", details={"object_type_id": object_type_id}
            )
        computed = {
            str(prop.get("name"))
            for prop in object_type.get("properties") or []
            if isinstance(prop, Mapping) and prop.get("source") == "computed"
        }
        stmt = self.repo.object_page_query(
            ontology.id,
            release.id,
            object_type_id,
            keyword=keyword,
            instance_id=instance_id,
            external_id=external_id,
            filters=filters,
            source=source,
            computed_names=computed,
        )
        rows, total = await self.repo.page(
            stmt,
            (
                OntologyObjectInstanceRecord.updated_at.desc(),
                OntologyObjectInstanceRecord.id.desc(),
            ),
            (page - 1) * page_size,
            page_size,
        )
        return {
            "release": self.release_summary(release),
            "items": [object_row(item) for item in rows],
            "total": total,
            "page": page,
            "page_size": page_size,
        }

    async def link_page(
        self,
        ontology: OntologyRecord,
        release: OntologyVersionRecord,
        link_type_id: str,
        *,
        page: int,
        page_size: int,
        keyword: str | None,
        filters: dict[str, list[Any]],
    ) -> dict[str, Any]:
        link_type = snap.find_element(release.snapshot, "link_types", link_type_id)
        if link_type is None:
            raise ontology_error("link_type_not_found", details={"link_type_id": link_type_id})
        object_types: dict[str, Mapping[str, Any]] = {
            str(item.get("id")): item
            for item in release.snapshot.get("object_types") or []
            if isinstance(item, Mapping)
        }
        source_type = object_types.get(str(link_type.get("source_object_type_id")))
        target_type = object_types.get(str(link_type.get("target_object_type_id")))
        stmt = self.repo.link_page_query(
            ontology.id,
            release.id,
            link_type_id,
            keyword=keyword,
            filters=filters,
            source_label=(
                object_label_fields(source_type) if source_type is not None else [],
                (source_type or {}).get("primary_key"),
            ),
            target_label=(
                object_label_fields(target_type) if target_type is not None else [],
                (target_type or {}).get("primary_key"),
            ),
        )
        rows, total = await self.repo.page(
            stmt,
            (OntologyLinkInstanceRecord.updated_at.desc(), OntologyLinkInstanceRecord.id.desc()),
            (page - 1) * page_size,
            page_size,
        )
        endpoints = await self.repo.instances_by_ids(
            [item.source_instance_id for item in rows] + [item.target_instance_id for item in rows]
        )
        labels = self.labels_for(release.snapshot, list(endpoints.values()))
        return {
            "release": self.release_summary(release),
            "items": [
                link_row(
                    item,
                    endpoints.get(item.source_instance_id),
                    endpoints.get(item.target_instance_id),
                    labels,
                )
                for item in rows
            ],
            "total": total,
            "page": page,
            "page_size": page_size,
        }

    async def type_stats(
        self,
        ontology: OntologyRecord,
        release: OntologyVersionRecord,
        *,
        object_type_id: str | None,
        link_type_id: str | None,
    ) -> dict[str, Any]:
        if object_type_id:
            element = snap.find_element(release.snapshot, "object_types", object_type_id)
            if element is None:
                raise ontology_error("object_type_not_found")
            records: Sequence[Any] = await self.repo.instances(ontology.id, release.id, [object_type_id])
        elif link_type_id:
            element = snap.find_element(release.snapshot, "link_types", link_type_id)
            if element is None:
                raise ontology_error("link_type_not_found")
            records = await self.repo.links(ontology.id, release.id, [link_type_id])
        else:
            raise ontology_error("validation_failed", "需要 object_type_id 或 link_type_id")
        truncated = len(records) > STATS_SCAN_LIMIT
        records = list(records)[:STATS_SCAN_LIMIT]

        def daily(values: Sequence[datetime]) -> list[dict[str, Any]]:
            counts: dict[str, int] = {}
            for value in values:
                day = value.astimezone(UTC).strftime("%Y-%m-%d")
                counts[day] = counts.get(day, 0) + 1
            return [{"date": day, "count": counts[day]} for day in sorted(counts)]

        fields: list[dict[str, Any]] = []
        for prop in element.get("properties") or []:
            if not isinstance(prop, Mapping):
                continue
            name = str(prop.get("name"))
            values = [
                (
                    dict(item.computed or {})
                    if prop.get("source") == "computed"
                    and isinstance(item, OntologyObjectInstanceRecord)
                    else dict(item.properties or {})
                ).get(name)
                for item in records
            ]
            fields.append(
                _field_stats(name, str(prop.get("display_name") or name), prop.get("type"), values)
            )
        result: dict[str, Any] = {
            "release": self.release_summary(release),
            "kind": "object" if object_type_id else "link",
            "object_type_id": object_type_id,
            "link_type_id": link_type_id,
            "total": len(records),
            "truncated": truncated,
            "created_daily": daily([item.created_at for item in records]),
            "fields": fields,
        }
        if object_type_id:
            result["updated_daily"] = daily([item.updated_at for item in records])
            by_source: dict[str, int] = {}
            for item in records:
                by_source[item.source] = by_source.get(item.source, 0) + 1
            result["by_source"] = [
                {"source": key, "count": value} for key, value in sorted(by_source.items())
            ]
        return result

    async def instance_detail(
        self, ontology: OntologyRecord, release: OntologyVersionRecord, instance_key: str
    ) -> dict[str, Any] | None:
        record = await self.repo.instance(ontology.id, instance_key)
        if record is None or record.release_id != release.id:
            return None
        links = await self.repo.links_for_instance(ontology.id, release.id, record.id, 51)
        truncated = len(links) > 50
        links = links[:50]
        other_ids = [
            link.target_instance_id
            if link.source_instance_id == record.id
            else link.source_instance_id
            for link in links
        ]
        others = await self.repo.instances_by_ids(other_ids)
        labels = self.labels_for(release.snapshot, [record, *others.values()])
        related: list[dict[str, Any]] = []
        for link in links:
            other_id = (
                link.target_instance_id
                if link.source_instance_id == record.id
                else link.source_instance_id
            )
            other = others.get(other_id)
            if other is None or other.ontology_id != ontology.id or other.release_id != release.id:
                continue
            related.append(
                {
                    "id": link.link_key,
                    "link_type_id": str(link.link_type_id),
                    "direction": "out" if link.source_instance_id == record.id else "in",
                    "other": {
                        "id": other.instance_key,
                        "object_type_id": str(other.object_type_id),
                        "label": labels[other.instance_key],
                        "external_id": other.external_id,
                    },
                }
            )
        return {
            **object_row(record),
            "release": self.release_summary(release),
            "label": labels[record.instance_key],
            "links": related,
            "links_truncated": truncated,
        }

    async def instance_facts(
        self,
        ontology: OntologyRecord,
        instance_key: str,
        *,
        property_name: str | None,
        offset: int,
        limit: int,
    ) -> list[dict[str, Any]]:
        facts = await self.repo.facts_for_subject(
            ontology.id, instance_key, property_name=property_name, offset=offset, limit=limit
        )
        if not facts and offset == 0:
            instance = await self.repo.instance(ontology.id, instance_key)
            if instance is None and not await self.repo.links_by_keys(ontology.id, [instance_key]):
                raise ontology_error("instance_not_found", details={"instance_id": instance_key})
        names = await self.ontologies.user_names([item.actor_user_id for item in facts])
        versions = await self.dataset_version_labels(ontology.workspace_id, facts)
        return [fact_view(item, names, versions) for item in facts]

    async def instance_as_of(
        self, ontology: OntologyRecord, instance_key: str, cutoff: datetime
    ) -> dict[str, Any]:
        """时态回放（同参考 instance_as_of）：时刻 cutoff 的实例 = 该时刻前每条属性链未被替代的最新事实。

        存在性看 object / link 的 exists 链：该时刻前最新一条为墓碑就是已删除；该时刻前没有存在性事实时，
        如果整条链的第一条是「创建」，说明实例在这之后才出现，也算不存在；更早的历史实例没有存在性事实，算存在。
        """
        latest, total = await self.repo.facts_as_of(ontology.id, instance_key, cutoff)
        if total == 0 and await self.repo.instance(ontology.id, instance_key) is None:
            first = await self.repo.first_existence_fact(ontology.id, instance_key)
            if first is None:
                raise ontology_error("instance_not_found", details={"instance_id": instance_key})
        exists = True
        existence = next(
            (
                item
                for item in latest
                if item.kind in ("object", "link") and item.property_name == "exists"
            ),
            None,
        )
        if existence is not None:
            exists = bool(existence.present and existence.value)
        else:
            first = await self.repo.first_existence_fact(ontology.id, instance_key)
            if first is not None and first.present and first.value:
                exists = False
        names = await self.ontologies.user_names([item.actor_user_id for item in latest])
        versions = await self.dataset_version_labels(ontology.workspace_id, latest)
        properties: dict[str, Any] = {}
        computed: dict[str, Any] = {}
        detail: dict[str, Any] = {}
        for item in latest:
            if item.property_name == "exists" and item.kind in ("object", "link"):
                continue
            if item.kind in ("decision", "absence"):
                continue
            bucket = computed if item.kind == "derived" else properties
            if item.present:
                bucket[item.property_name] = item.value
            detail[item.property_name] = fact_view(item, names, versions)
        return {
            "instance_id": instance_key,
            "as_of": iso(cutoff),
            "exists": exists,
            "properties": properties,
            "computed": computed,
            "facts": detail,
            "total_facts": total,
        }

    async def dataset_version_labels(
        self, workspace_id: UUID, facts: Sequence[OntologyFactRecord]
    ) -> dict[UUID, str]:
        """事实的来源数据版本 → 「数据集名 vN」（同参考事实抽屉的来源数据版本）；数据集已删的不列。"""
        version_ids = sorted(
            {item.source_dataset_version_id for item in facts if item.source_dataset_version_id}
        )
        if not version_ids:
            return {}
        return await DatasetService(self.db).version_labels(workspace_id, version_ids)

    async def adopt_legacy(
        self,
        ontology: OntologyRecord,
        release: OntologyVersionRecord,
        expected_release_id: UUID,
        expected_objects: int,
        expected_links: int,
    ) -> dict[str, Any]:
        await lock_ontology_runtime(self.db, ontology.id)
        if expected_release_id != release.id:
            raise ontology_error("release_context_changed", "当前发布已变化，请刷新后重试")
        objects, links = await self.repo.legacy_counts(ontology.id)
        if objects + links == 0:
            raise ontology_error("legacy_projection_empty")
        if objects != expected_objects or links != expected_links:
            raise ontology_error(
                "legacy_projection_changed",
                details={"object_instances": objects, "link_instances": links},
            )
        await self.repo.adopt_legacy(ontology.id, release.id)
        return {
            "release_id": release.id,
            "adopted_object_instances": objects,
            "adopted_link_instances": links,
        }


def _field_stats(name: str, label: str, type_: Any, values: Sequence[Any]) -> dict[str, Any]:
    present = [value for value in values if value not in (None, "")]
    coverage = round(len(present) / len(values), 4) if values else 0.0
    numbers = [
        value
        for value in present
        if isinstance(value, (int, float)) and not isinstance(value, bool)
    ]
    base: dict[str, Any] = {"name": name, "label": label, "type": type_, "coverage": coverage}
    if type_ in {"date", "datetime"}:
        texts = sorted(str(value) for value in present)
        return {
            **base,
            "kind": "date",
            "min": texts[0] if texts else None,
            "max": texts[-1] if texts else None,
        }
    if numbers and len(numbers) == len(present):
        low, high = min(numbers), max(numbers)
        buckets: list[dict[str, Any]] = []
        if high > low:
            width = (high - low) / 10
            bin_counts = [0] * 10
            for value in numbers:
                bin_counts[min(9, int((value - low) / width))] += 1
            buckets = [
                {"from": low + width * index, "to": low + width * (index + 1), "count": count}
                for index, count in enumerate(bin_counts)
            ]
        return {
            **base,
            "kind": "number",
            "min": low,
            "max": high,
            "avg": sum(numbers) / len(numbers),
            "histogram": buckets,
        }
    counts: dict[str, int] = {}
    originals: dict[str, Any] = {}
    for value in present:
        text = (
            json.dumps(value, ensure_ascii=False, sort_keys=True)
            if isinstance(value, (dict, list))
            else str(value)
        )
        counts[text] = counts.get(text, 0) + 1
        originals.setdefault(text, value if isinstance(value, (str, int, float, bool)) else text)
    distinct = len(counts)
    if distinct <= 50 or distinct <= len(present) * 0.2:
        ordered = sorted(counts.items(), key=lambda item: (-item[1], item[0]))
        top = ordered[:20]
        return {
            **base,
            "kind": "category",
            "distinct": distinct,
            "values": [{"value": originals[key], "count": count} for key, count in top],
            "other_count": sum(count for _, count in ordered[20:]),
        }
    return {**base, "kind": "text", "distinct": distinct}


# ====================================================================== 脚本


async def _context(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, release_id: UUID | None = None
) -> tuple[OntologyRuntimeService, OntologyRecord, OntologyVersionRecord]:
    service = OntologyRuntimeService(db)
    ontology = await service.ontologies.get_ontology(workspace_id, ontology_id)
    release = await service.ontologies.require_release(ontology, release_id)
    return service, ontology, release


async def read_catalog(db: AsyncSession, workspace_id: UUID, ontology_id: UUID) -> dict[str, Any]:
    from dataset.service import DatasetService

    service, ontology, release = await _context(db, workspace_id, ontology_id)
    sources = await service.repo.mapping_sources(release.id)
    datasets = await DatasetService(db).by_ids(
        workspace_id, [item.dataset_id for item in sources]
    )
    info = {key: {"name": value.name, "kind": value.kind} for key, value in datasets.items()}
    return await service.catalog(ontology, release, info)


async def read_object_page(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    object_type_id: str,
    page: int,
    page_size: int,
    keyword: str | None,
    filters: dict[str, list[Any]],
    source: str | None,
    *,
    instance_id: str | None = None,
    external_id: str | None = None,
) -> dict[str, Any]:
    service, ontology, release = await _context(db, workspace_id, ontology_id)
    return await service.object_page(
        ontology,
        release,
        object_type_id,
        page=page,
        page_size=page_size,
        keyword=keyword,
        instance_id=instance_id,
        external_id=external_id,
        filters=filters,
        source=source,
    )


async def read_link_page(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    link_type_id: str,
    page: int,
    page_size: int,
    keyword: str | None,
    filters: dict[str, list[Any]],
) -> dict[str, Any]:
    service, ontology, release = await _context(db, workspace_id, ontology_id)
    return await service.link_page(
        ontology,
        release,
        link_type_id,
        page=page,
        page_size=page_size,
        keyword=keyword,
        filters=filters,
    )


async def read_type_stats(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    object_type_id: str | None,
    link_type_id: str | None,
) -> dict[str, Any]:
    service, ontology, release = await _context(db, workspace_id, ontology_id)
    return await service.type_stats(
        ontology, release, object_type_id=object_type_id, link_type_id=link_type_id
    )


async def read_instance_as_of(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, instance_key: str, cutoff: datetime
) -> dict[str, Any]:
    service = OntologyRuntimeService(db)
    ontology = await service.ontologies.get_ontology(workspace_id, ontology_id)
    return await service.instance_as_of(ontology, instance_key, cutoff)


async def read_instance_detail(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, instance_key: str
) -> dict[str, Any]:
    service, ontology, release = await _context(db, workspace_id, ontology_id)
    data = await service.instance_detail(ontology, release, instance_key)
    if data is None:
        raise ontology_error("instance_not_found", details={"instance_id": instance_key})
    return data


async def read_instance_facts(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    instance_key: str,
    property_name: str | None,
    offset: int,
    limit: int,
) -> list[dict[str, Any]]:
    service = OntologyRuntimeService(db)
    ontology = await service.ontologies.get_ontology(workspace_id, ontology_id)
    return await service.instance_facts(
        ontology, instance_key, property_name=property_name, offset=offset, limit=limit
    )


async def adopt_legacy(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    actor_user_id: UUID,
    expected_release_id: UUID,
    expected_objects: int,
    expected_links: int,
) -> dict[str, Any]:
    await require_manager(db, workspace_id, actor_user_id, "只有工作区管理员可以归属历史实例")
    service = OntologyRuntimeService(db)
    ontology = await service.ontologies.get_ontology(workspace_id, ontology_id, for_update=True)
    release = await service.ontologies.require_release(ontology)
    return await service.adopt_legacy(
        ontology, release, expected_release_id, expected_objects, expected_links
    )


async def read_dynamic_sentinels(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, release_id: UUID | None
) -> list[dict[str, Any]]:
    service = OntologyRuntimeService(db)
    ontology = await service.ontologies.get_ontology(workspace_id, ontology_id)
    return await service.dynamic_sentinel_views(ontology, release_id)


async def dataset_consumers(db: AsyncSession, dataset_ids: list[UUID]) -> dict[UUID, list[dict[str, Any]]]:
    return await OntologyRuntimeService(db).dataset_consumers(dataset_ids)
