"""对象字段映射建议的应用编排。"""

from __future__ import annotations

import json
import logging
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any, Literal
from uuid import UUID, uuid7

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException, safe_exception_info
from dataset import actions as dataset_actions
from dataset.service import DatasetService
from harness.app.ports import ModelCallError, ModelResolver, ResolvedModel
from harness.domain.context import Context
from harness.domain.messages import UserMessage
from harness.domain.prompts.mapping_suggestions import FIELD_MAPPING_PROMPT, OBJECT_PAIRING_PROMPT
from ontology import snapshot as snap
from ontology.mapping_suggestions.candidates import (
    choose_primary_key_column,
    normalize_token,
    score_column_to_property,
    score_dataset_to_object,
    types_compatible,
)
from ontology.mapping_suggestions.schemas import (
    DatasetMappingSuggestion,
    FieldMappingSuggestion,
    LLMFieldMapping,
    LLMSuggestionOutput,
    MappingPatchRequest,
    MappingPatchResult,
    MappingSuggestionsResponse,
    SkippedColumn,
)
from ontology.service import OntologyService
from ontology.workspace import WorkspaceService

logger = logging.getLogger(__name__)

_BATCH_SIZE = 16
_MAX_LLM_BATCHES = 4
_RULE_MATCH_THRESHOLD = 0.9
_RULE_UNSURE_THRESHOLD = 0.5


@dataclass(frozen=True)
class ObjectInventory:
    item: Mapping[str, Any]
    properties: tuple[Mapping[str, Any], ...]

    @property
    def id(self) -> UUID:
        return UUID(str(self.item["id"]))

    @property
    def name(self) -> str:
        return str(self.item.get("name") or self.item.get("display_name") or self.id)


@dataclass(frozen=True)
class _ModelState:
    resolved: ResolvedModel | None

    @property
    def available(self) -> bool:
        return self.resolved is not None


def _property_type(property_: Mapping[str, Any]) -> str:
    return str(property_.get("type") or property_.get("type_hint") or "string")


def _object_inventory(snapshot: Mapping[str, Any]) -> tuple[ObjectInventory, ...]:
    result: list[ObjectInventory] = []
    for item in snap.normalize_snapshot(snapshot)["object_types"]:
        try:
            UUID(str(item.get("id")))
        except (TypeError, ValueError):
            continue
        properties = tuple(
            property_
            for property_ in item.get("properties") or []
            if isinstance(property_, Mapping) and property_.get("source") != "computed"
        )
        result.append(ObjectInventory(item=item, properties=properties))
    return tuple(result)


def _schema_column(column: Any) -> dict[str, Any]:
    return {
        "name": column.name,
        "display_name": column.display_name,
        "type": column.type,
        "is_primary_key": column.is_primary_key,
        "sample_values": list(column.sample_values),
    }


def _mapping_for_dataset(
    mappings: Sequence[Mapping[str, Any]], dataset_id: UUID
) -> Mapping[str, Any] | None:
    for mapping in mappings:
        mapped_dataset_id = mapping.get("curated_dataset_id") or mapping.get("dataset_id")
        if str(mapped_dataset_id) == str(dataset_id):
            return mapping
    return None


def _mapping_target_object(
    mapping: Mapping[str, Any] | None,
    objects: Sequence[ObjectInventory],
) -> ObjectInventory | None:
    if mapping is None:
        return None
    object_by_id = {str(item.id): item for item in objects}
    target = object_by_id.get(str(mapping.get("target_object_type_id")))
    if target is not None:
        return target
    entity_class = normalize_token(mapping.get("entity_class"))
    if not entity_class:
        return None
    for item in objects:
        if entity_class in {
            normalize_token(item.item.get("name")),
            normalize_token(item.item.get("display_name")),
        }:
            return item
    return None


def _field_mapping_items(mapping: Mapping[str, Any]) -> list[tuple[str, str]]:
    field_mapping = mapping.get("field_mapping") or {}
    return [
        (str(property_name), str(column))
        for property_name, column in field_mapping.items()
        if isinstance(property_name, str)
        and isinstance(column, str)
        and property_name
        and column
        and not snap.is_hidden_mapping_key(property_name)
    ]


def _prompt(
    dataset_name: str,
    columns: Sequence[Mapping[str, Any]],
    objects: Sequence[ObjectInventory],
    candidate: ObjectInventory | None,
    primary_key_column: str | None,
    knowledge_examples: Sequence[Mapping[str, Any]] = (),
) -> str:
    inventory = [
        {
            "id": str(item.id),
            "name": item.item.get("name"),
            "display_name": item.item.get("display_name"),
            "primary_key": item.item.get("primary_key"),
            "properties": [
                {
                    "name": property_.get("name"),
                    "display_name": property_.get("display_name"),
                    "type": _property_type(property_),
                }
                for property_ in item.properties
            ],
        }
        for item in objects
    ]
    payload = {
        "dataset_name": dataset_name,
        "primary_key_column": primary_key_column,
        "candidate_object_type_id": str(candidate.id) if candidate else None,
        "columns": list(columns),
        "object_inventory": inventory,
        "knowledge_examples": list(knowledge_examples),
    }
    return json.dumps(payload, ensure_ascii=False)


def _valid_llm_mapping(
    mapping: LLMFieldMapping,
    columns: Mapping[str, Mapping[str, Any]],
    candidate: ObjectInventory,
) -> tuple[Mapping[str, Any], str] | None:
    column = columns.get(mapping.column)
    if column is None or mapping.verdict == "skip" or not mapping.property:
        return None
    property_by_name = {
        str(property_.get("name")): property_ for property_ in candidate.properties
    }
    property_ = property_by_name.get(mapping.property)
    if property_ is None:
        return None
    if not types_compatible(column.get("type"), _property_type(property_)):
        return None
    return property_, mapping.reason


class MappingSuggestionService:
    """生成一次性建议，不修改本体快照。"""

    def __init__(
        self,
        db: AsyncSession,
        *,
        model_resolver: ModelResolver,
    ) -> None:
        self.db = db
        self.ontologies = OntologyService(db)
        self.datasets = DatasetService(db)
        self.model_resolver = model_resolver

    async def generate(
        self,
        workspace_id: UUID,
        user_id: UUID,
        ontology_id: UUID,
        version_id: UUID,
        dataset_ids: Sequence[UUID],
        *,
        session_id: UUID | None = None,
        turn_id: UUID | None = None,
        run_id: UUID | None = None,
    ) -> MappingSuggestionsResponse:
        ontology = await self.ontologies.get_ontology(workspace_id, ontology_id)
        version = await self.ontologies.get_version(ontology, version_id)
        if version.node_kind != "draft" or version.lifecycle_status != "editing":
            raise AgentException.message(
                "只有编辑中的草稿可以生成映射建议",
                {"version_id": str(version_id), "node_kind": version.node_kind},
                status_code=409,
                error_code="version_not_editable",
            )

        data = snap.normalize_snapshot(version.snapshot)
        objects = _object_inventory(data)
        if not objects:
            raise AgentException.message(
                "当前草稿没有可用于映射的对象实体",
                status_code=422,
                error_code="validation_failed",
            )

        await self._harvest_confirmed_mappings(workspace_id, data, dataset_ids)
        if ontology.current_release_id is not None and ontology.current_release_id != version.id:
            try:
                release = await self.ontologies.require_release(ontology)
            except AgentException:
                release = None
            if release is not None:
                await self._harvest_confirmed_mappings(
                    workspace_id,
                    snap.normalize_snapshot(release.snapshot),
                    dataset_ids,
                )
        model = await self._resolve_model(workspace_id, user_id)
        if model.resolved is not None:
            # 同一份映射建议可能分批生成，每批沿用工具的可信归属。直接 HTTP 请求没有回合。
            settings = model.resolved.settings.for_usage(
                "ontology_mapping", session_id=session_id, turn_id=turn_id, run_id=run_id
            )
            model = _ModelState(replace(model.resolved, settings=settings))
        records = await self.datasets.by_ids(workspace_id, dataset_ids)
        suggestions: list[DatasetMappingSuggestion] = []
        knowledge_hits = 0
        for dataset_id in dataset_ids:
            record = records.get(dataset_id)
            if record is None:
                suggestions.append(
                    DatasetMappingSuggestion(
                        dataset_id=dataset_id,
                        dataset_name="",
                        error="数据集不存在或不属于当前工作区",
                    )
                )
                continue
            try:
                schema = await dataset_actions.dataset_schema(self.db, workspace_id, dataset_id)
                columns = [_schema_column(column) for column in schema.columns]
                if not columns:
                    raise ValueError("数据集没有可用字段")
                suggestion, hits = await self._suggest_dataset(
                    str(record.name),
                    record,
                    columns,
                    data["mappings"],
                    objects,
                    model,
                )
                knowledge_hits += hits
                suggestions.append(suggestion)
            except Exception:
                logger.exception(
                    "生成数据集映射建议失败，数据集 ID=%s",
                    dataset_id,
                    extra={"dataset_id": str(dataset_id), "version_id": str(version_id)},
                )
                suggestions.append(
                    DatasetMappingSuggestion(
                        dataset_id=dataset_id,
                        dataset_name=str(record.name),
                        error="读取数据集 Schema 失败",
                    )
                )
        return MappingSuggestionsResponse(
            llm_available=model.available,
            knowledge_hits=knowledge_hits,
            suggestions=suggestions,
        )

    async def apply_patch(
        self,
        workspace_id: UUID,
        user_id: UUID,
        payload: MappingPatchRequest,
    ) -> MappingPatchResult:
        """把 Agent 的结构化补丁合并到编辑中的草稿映射。"""
        ontology = await self.ontologies.get_ontology(
            workspace_id, payload.ontology_id, for_update=True
        )
        version = await self.ontologies.get_version(ontology, payload.version_id, for_update=True)
        WorkspaceService(self.db)._require_editable(version, payload.base_revision)
        data = snap.normalize_snapshot(version.snapshot)
        object_types = {str(item.get("id")): item for item in data["object_types"]}
        dataset_records = await self.datasets.by_ids(
            workspace_id, [change.dataset_id for change in payload.changes]
        )
        mapping_by_dataset = {
            str(item.get("curated_dataset_id") or item.get("dataset_id")): item
            for item in data["mappings"]
            if item.get("curated_dataset_id") or item.get("dataset_id")
        }
        applied: list[dict[str, Any]] = []
        conflicts: list[dict[str, Any]] = []
        skipped: list[dict[str, Any]] = []
        changed = False

        for change in payload.changes:
            dataset = dataset_records.get(change.dataset_id)
            if dataset is None:
                skipped.append(
                    {"dataset_id": str(change.dataset_id), "reason": "数据集不存在或不属于当前工作区"}
                )
                continue
            object_type = object_types.get(str(change.object_type_id))
            if object_type is None:
                skipped.append(
                    {"dataset_id": str(change.dataset_id), "reason": "对象实体不存在"}
                )
                continue
            try:
                schema = await dataset_actions.dataset_schema(
                    self.db, workspace_id, change.dataset_id
                )
            except Exception as exc:
                logger.warning(
                    "读取数据集结构失败，跳过本次绑定",
                    extra={"dataset_id": str(change.dataset_id)},
                    exc_info=safe_exception_info(exc),
                )
                skipped.append(
                    {"dataset_id": str(change.dataset_id), "reason": "读取数据集 Schema 失败"}
                )
                continue
            columns = {column.name: column for column in schema.columns}
            properties = {
                str(property_.get("name")): property_
                for property_ in object_type.get("properties") or []
                if isinstance(property_, Mapping) and property_.get("source") != "computed"
            }
            mapping = mapping_by_dataset.get(str(change.dataset_id))
            target_changed = False
            if (
                mapping is not None
                and str(mapping.get("target_object_type_id")) != str(change.object_type_id)
                and not payload.overwrite
            ):
                conflicts.append(
                    {
                        "dataset_id": str(change.dataset_id),
                        "reason": "数据集已经绑定其他对象实体",
                    }
                )
                continue

            field_mapping = dict(mapping.get("field_mapping") or {}) if mapping else {}
            proposed_columns: set[str] = set()
            proposed_properties: set[str] = set()
            change_applied = False
            for binding in change.bindings:
                property_ = properties.get(binding.property)
                column = columns.get(binding.column)
                if property_ is None:
                    skipped.append(
                        {
                            "dataset_id": str(change.dataset_id),
                            "property": binding.property,
                            "reason": "对象属性不存在或为计算属性",
                        }
                    )
                    continue
                if column is None:
                    skipped.append(
                        {
                            "dataset_id": str(change.dataset_id),
                            "column": binding.column,
                            "reason": "数据集字段不存在",
                        }
                    )
                    continue
                if not types_compatible(column.type, _property_type(property_)):
                    skipped.append(
                        {
                            "dataset_id": str(change.dataset_id),
                            "property": binding.property,
                            "column": binding.column,
                            "reason": "字段类型与对象属性不兼容",
                        }
                    )
                    continue
                if binding.property in proposed_properties or binding.column in proposed_columns:
                    conflicts.append(
                        {
                            "dataset_id": str(change.dataset_id),
                            "property": binding.property,
                            "column": binding.column,
                            "reason": "补丁内存在重复绑定",
                        }
                    )
                    continue
                proposed_properties.add(binding.property)
                proposed_columns.add(binding.column)
                old_column = field_mapping.get(binding.property)
                occupied_property = next(
                    (
                        property_name
                        for property_name, mapped_column in field_mapping.items()
                        if property_name != binding.property
                        and mapped_column == binding.column
                        and not snap.is_hidden_mapping_key(str(property_name))
                    ),
                    None,
                )
                if old_column and old_column != binding.column and not payload.overwrite:
                    conflicts.append(
                        {
                            "dataset_id": str(change.dataset_id),
                            "property": binding.property,
                            "reason": "对象属性已经绑定其他字段",
                        }
                    )
                    continue
                if occupied_property and not payload.overwrite:
                    conflicts.append(
                        {
                            "dataset_id": str(change.dataset_id),
                            "column": binding.column,
                            "reason": "数据集字段已经绑定其他属性",
                        }
                    )
                    continue
                if payload.overwrite and occupied_property:
                    field_mapping.pop(occupied_property, None)
                if field_mapping.get(binding.property) != binding.column or occupied_property:
                    field_mapping[binding.property] = binding.column
                    change_applied = True
                applied.append(
                    {
                        "dataset_id": str(change.dataset_id),
                        "property": binding.property,
                        "column": binding.column,
                    }
                )

            if change.primary_key_column is not None:
                if change.primary_key_column not in columns:
                    skipped.append(
                        {
                            "dataset_id": str(change.dataset_id),
                            "column": change.primary_key_column,
                            "reason": "主键字段不存在",
                        }
                    )
                else:
                    if field_mapping.get("__primary_key__") != change.primary_key_column:
                        field_mapping["__primary_key__"] = change.primary_key_column
                        change_applied = True

            target_changed = (
                mapping is not None
                and str(mapping.get("target_object_type_id")) != str(change.object_type_id)
            )
            if not change_applied and not target_changed:
                continue
            if mapping is None:
                mapping = {
                    "id": str(uuid7()),
                    "entity_class": object_type.get("name") or object_type.get("display_name"),
                    "target_object_type_id": str(change.object_type_id),
                    "curated_dataset_id": str(change.dataset_id),
                    "field_mapping": field_mapping,
                }
                data["mappings"].append(mapping)
                mapping_by_dataset[str(change.dataset_id)] = mapping
            else:
                if target_changed:
                    mapping["target_object_type_id"] = str(change.object_type_id)
                    mapping["entity_class"] = object_type.get("name") or object_type.get(
                        "display_name"
                    )
                mapping["field_mapping"] = field_mapping
            changed = True

        if changed:
            await WorkspaceService(self.db)._commit_snapshot(version, data)
            await self.ontologies.repo.touch(ontology.id)
        return MappingPatchResult(
            revision=snap.revision_token(version.revision, version.snapshot_hash),
            applied=applied,
            conflicts=conflicts,
            skipped=skipped,
        )

    async def _resolve_model(self, workspace_id: UUID, user_id: UUID) -> _ModelState:
        try:
            resolved = await self.model_resolver.resolve(
                self.db, workspace_id, user_id, "workflow"
            )
        except Exception as exc:
            logger.warning(
                "映射建议模型不可用，降级到规则匹配",
                exc_info=safe_exception_info(exc),
                extra={"error_type": type(exc).__name__},
            )
            return _ModelState(None)
        return _ModelState(resolved)

    async def _harvest_confirmed_mappings(
        self,
        workspace_id: UUID,
        snapshot: Mapping[str, Any],
        dataset_ids: Sequence[UUID],
    ) -> None:
        """把已保存字段映射回流知识库。知识库不可用时不阻断本次建议。"""
        try:
            from ontology.mapping_suggestions.repository import MappingKnowledgeRepository

            repository = MappingKnowledgeRepository(self.db)
            records = await self.datasets.by_ids(workspace_id, dataset_ids)
            for mapping in snapshot.get("mappings") or []:
                dataset_id = snap.parse_snapshot_uuid(
                    mapping.get("curated_dataset_id") or mapping.get("dataset_id")
                )
                if dataset_id is None or dataset_id not in records:
                    continue
                target_id = str(mapping.get("target_object_type_id") or "")
                object_type = next(
                    (
                        item
                        for item in snapshot.get("object_types") or []
                        if str(item.get("id")) == target_id
                    ),
                    None,
                )
                if object_type is None:
                    entity_class = normalize_token(mapping.get("entity_class"))
                    object_type = next(
                        (
                            item
                            for item in snapshot.get("object_types") or []
                            if entity_class
                            and entity_class
                            in {
                                normalize_token(item.get("name")),
                                normalize_token(item.get("display_name")),
                            }
                        ),
                        None,
                    )
                if object_type is None:
                    continue
                property_names = {
                    str(property_.get("name")): property_
                    for property_ in object_type.get("properties") or []
                    if isinstance(property_, Mapping) and property_.get("source") != "computed"
                }
                columns = await dataset_actions.dataset_schema(
                    self.db, workspace_id, dataset_id
                )
                column_index = {column.name: column for column in columns.columns}
                for property_name, column_name in _field_mapping_items(mapping):
                    property_ = property_names.get(property_name)
                    column = column_index.get(column_name)
                    if (
                        property_ is None
                        or column is None
                        or not types_compatible(column.type, _property_type(property_))
                    ):
                        continue
                    await repository.upsert_confirmed(
                        column_key=normalize_token(column_name),
                        display_name=column.display_name,
                        col_type=column.type,
                        object_name=str(
                            object_type.get("name") or object_type.get("display_name") or ""
                        ),
                        property_name=property_name,
                    )
        except Exception:
            logger.exception(
                "回流映射知识失败，继续生成建议",
                extra={"workspace_id": str(workspace_id)},
            )

    async def _lookup_knowledge(
        self, columns: Sequence[Mapping[str, Any]]
    ) -> dict[str, tuple[Any, ...]]:
        """批量读取字段知识，并按当前字段名建立索引。"""
        from ontology.mapping_suggestions.repository import MappingKnowledgeRepository

        column_keys = [normalize_token(column.get("name")) for column in columns]
        display_names = [str(column.get("display_name") or "") for column in columns]
        try:
            records = await MappingKnowledgeRepository(self.db).lookup_many(
                column_keys=column_keys,
                display_names=display_names,
            )
        except Exception as exc:
            logger.warning(
                "读取映射知识失败，继续使用规则建议",
                exc_info=safe_exception_info(exc),
                extra={"error_type": type(exc).__name__},
            )
            return {str(column.get("name")): () for column in columns}
        indexed: dict[str, tuple[Any, ...]] = {}
        for column in columns:
            column_name = str(column.get("name"))
            column_key = normalize_token(column_name)
            display_name = normalize_token(column.get("display_name"))
            matches: list[Any] = []
            seen_ids: set[str] = set()
            for record in records:
                if normalize_token(record.column_key) != column_key and normalize_token(
                    record.display_name
                ) != display_name:
                    continue
                record_id = str(record.id)
                if record_id in seen_ids:
                    continue
                seen_ids.add(record_id)
                matches.append(record)
            indexed[column_name] = tuple(matches)
        return indexed

    @staticmethod
    def _knowledge_object_id(
        record: Any,
        objects: Sequence[ObjectInventory],
    ) -> str | None:
        object_name = normalize_token(record.object_name)
        if not object_name:
            return None
        for item in objects:
            names = {
                normalize_token(item.item.get("name")),
                normalize_token(item.item.get("display_name")),
            }
            if object_name in names:
                return str(item.id)
        return None

    @staticmethod
    def _knowledge_property(
        record: Any,
        candidate: ObjectInventory,
    ) -> Mapping[str, Any] | None:
        property_name = normalize_token(record.property_name)
        for property_ in candidate.properties:
            names = {
                normalize_token(property_.get("name")),
                normalize_token(property_.get("display_name")),
            }
            if property_name in names:
                return property_
        return None

    async def _suggest_dataset(
        self,
        dataset_name: str,
        dataset: Any,
        columns: Sequence[Mapping[str, Any]],
        mappings: Sequence[Mapping[str, Any]],
        objects: Sequence[ObjectInventory],
        model: _ModelState,
    ) -> tuple[DatasetMappingSuggestion, int]:
        column_index = {str(column["name"]): column for column in columns}
        primary_key = choose_primary_key_column(
            columns,
            primary_key=str(dataset.primary_key or "").split(",") if dataset.primary_key else None,
        )
        existing = _mapping_for_dataset(mappings, dataset.id)
        object_by_id = {str(item.id): item for item in objects}
        knowledge_records = await self._lookup_knowledge(columns)
        knowledge_examples = [
            {
                "column": column_name,
                "object_name": record.object_name,
                "property_name": record.property_name,
                "col_type": record.col_type,
            }
            for column_name, records in knowledge_records.items()
            for record in records[:2]
        ][:24]
        existing_object = _mapping_target_object(existing, objects)
        candidate: ObjectInventory | None
        pairing_verdict: Literal["match", "unsure"]
        if existing_object is not None:
            candidate = existing_object
            pairing_verdict = "match"
            pairing_reason = "沿用草稿中已有的对象实体绑定"
            existing_object_id = candidate.id
        else:
            knowledge_votes: Counter[str] = Counter()
            for column in columns:
                for record in knowledge_records.get(str(column["name"]), ()):
                    object_id = self._knowledge_object_id(record, objects)
                    if object_id is None:
                        continue
                    object_candidate = object_by_id[object_id]
                    property_ = self._knowledge_property(record, object_candidate)
                    if property_ is not None and types_compatible(
                        column.get("type"), _property_type(property_)
                    ):
                        knowledge_votes[object_id] += 1
            knowledge_candidate: ObjectInventory | None = None
            if knowledge_votes:
                highest = knowledge_votes.most_common()
                if len(highest) == 1 or highest[0][1] > highest[1][1]:
                    knowledge_candidate = object_by_id[highest[0][0]]
            candidate = max(
                objects,
                key=lambda item: score_dataset_to_object(dataset_name, item.item),
                default=None,
            ) if knowledge_candidate is None else knowledge_candidate
            knowledge_selected = knowledge_candidate is not None
            if candidate is not None and not knowledge_selected:
                score = score_dataset_to_object(dataset_name, candidate.item)
                if score < 0.5:
                    candidate = None
            pairing_verdict = "match" if knowledge_selected else "unsure"
            if knowledge_selected:
                pairing_reason = "列级历史映射多数指向该对象实体"
            else:
                pairing_reason = "根据数据集名称匹配对象实体" if candidate else "未能根据规则确定对象实体"
            existing_object_id = None

        if candidate is None and model.resolved is not None:
            llm_output = await self._call_llm(
                dataset_name,
                columns,
                objects,
                None,
                primary_key,
                model.resolved,
                knowledge_examples,
            )
            pairing = llm_output.pairing
            # skip 优先于矛盾的对象 ID。模型选中的有效候选仍需用户确认。
            if pairing and pairing.verdict != "skip" and pairing.object_type_id is not None:
                candidate = object_by_id.get(str(pairing.object_type_id))
                if candidate is not None:
                    pairing_reason = pairing.reason or "由模型从对象清单中选择"

        if candidate is None:
            return (
                DatasetMappingSuggestion(
                    dataset_id=dataset.id,
                    dataset_name=dataset_name,
                    pairing_verdict="unsure",
                    pairing_reason=pairing_reason,
                    primary_key_column=primary_key,
                ),
                0,
            )

        field_mappings: list[FieldMappingSuggestion] = []
        skipped: list[SkippedColumn] = []
        matched_columns: set[str] = set()
        knowledge_hits = 0
        property_index = {
            str(property_.get("name")): property_ for property_ in candidate.properties
        }
        existing_fields = dict(_field_mapping_items(existing)) if existing else {}
        used_properties = set(existing_fields)
        for property_name, column_name in existing_fields.items():
            if column_name in column_index and property_name in property_index:
                field_mappings.append(
                    FieldMappingSuggestion(
                        column=column_name,
                        property=property_name,
                        verdict="match",
                        confidence=1.0,
                        reason="沿用草稿中已有的字段映射",
                        source="knowledge",
                    )
                )
                matched_columns.add(column_name)

        remaining = [column for column in columns if str(column["name"]) not in matched_columns]
        knowledge_fields: list[tuple[Mapping[str, Any], Mapping[str, Any], Any]] = []
        for column in remaining:
            for record in knowledge_records.get(str(column["name"]), ()):
                property_ = self._knowledge_property(record, candidate)
                if property_ is None or not types_compatible(
                    column.get("type"), _property_type(property_)
                ):
                    continue
                knowledge_fields.append((column, property_, record))
                break

        for column, property_, record in knowledge_fields:
            column_name = str(column["name"])
            property_name = str(property_["name"])
            if column_name in matched_columns or property_name in used_properties:
                continue
            confidence = min(0.99, 0.8 + 0.02 * int(record.confirm_count or 1))
            field_mappings.append(
                FieldMappingSuggestion(
                    column=column_name,
                    property=property_name,
                    verdict="match",
                    confidence=confidence,
                    reason="复用历史人工确认的字段映射",
                    source="knowledge",
                )
            )
            matched_columns.add(column_name)
            used_properties.add(property_name)
            knowledge_hits += 1

        remaining = [column for column in columns if str(column["name"]) not in matched_columns]
        rule_candidates: list[tuple[Mapping[str, Any], Mapping[str, Any], float]] = []
        for column in remaining:
            best_property: Mapping[str, Any] | None = None
            best_score = 0.0
            for property_ in candidate.properties:
                score = score_column_to_property(column, property_)
                if score > best_score:
                    best_property = property_
                    best_score = score
            if best_property is not None and best_score >= _RULE_UNSURE_THRESHOLD:
                rule_candidates.append((column, best_property, best_score))

        used_properties = {item.property for item in field_mappings}
        verdict: Literal["match", "unsure"]
        for column, property_, score in rule_candidates:
            if str(property_.get("name")) in used_properties:
                continue
            if score >= _RULE_MATCH_THRESHOLD and model.available:
                verdict = "match"
            else:
                verdict = "unsure"
            field_mappings.append(
                FieldMappingSuggestion(
                    column=str(column["name"]),
                    property=str(property_["name"]),
                    verdict=verdict,
                    confidence=score,
                    reason="字段名和类型与对象属性匹配",
                    source="rule",
                )
            )
            matched_columns.add(str(column["name"]))
            used_properties.add(str(property_["name"]))

        if model.resolved is not None:
            unresolved = [
                column for column in columns if str(column["name"]) not in matched_columns
            ]
            max_columns = min(len(unresolved), _BATCH_SIZE * _MAX_LLM_BATCHES)
            for start in range(0, max_columns, _BATCH_SIZE):
                batch = unresolved[start : start + _BATCH_SIZE]
                output = await self._call_llm(
                    dataset_name,
                    batch,
                    objects,
                    candidate,
                    primary_key,
                    model.resolved,
                    knowledge_examples,
                )
                for llm_mapping in output.field_mappings:
                    validated = _valid_llm_mapping(llm_mapping, column_index, candidate)
                    if validated is None:
                        continue
                    property_, reason = validated
                    column_name = llm_mapping.column
                    property_name = str(property_.get("name"))
                    if column_name in matched_columns or property_name in used_properties:
                        continue
                    field_mappings.append(
                        FieldMappingSuggestion(
                            column=column_name,
                            property=property_name,
                            verdict="match" if llm_mapping.verdict == "match" else "unsure",
                            confidence=0.85 if llm_mapping.verdict == "match" else 0.5,
                            reason=reason or "模型完成概念化匹配",
                            source="llm",
                        )
                    )
                    matched_columns.add(column_name)
                    used_properties.add(property_name)

        for column in columns:
            column_name = str(column["name"])
            if column_name not in matched_columns:
                skipped.append(SkippedColumn(column=column_name, reason="没有找到可信的对象属性"))

        return (
            DatasetMappingSuggestion(
                dataset_id=dataset.id,
                dataset_name=dataset_name,
                object_type_id=candidate.id,
                pairing_verdict=pairing_verdict,
                pairing_reason=pairing_reason,
                primary_key_column=primary_key,
                existing_object_type_id=existing_object_id,
                field_mappings=field_mappings,
                skipped_columns=skipped,
            ),
            knowledge_hits,
        )

    async def _call_llm(
        self,
        dataset_name: str,
        columns: Sequence[Mapping[str, Any]],
        objects: Sequence[ObjectInventory],
        candidate: ObjectInventory | None,
        primary_key: str | None,
        resolved: ResolvedModel,
        knowledge_examples: Sequence[Mapping[str, Any]] = (),
    ) -> LLMSuggestionOutput:
        try:
            return await resolved.client.complete_structured(
                Context(
                    instruction=(
                        OBJECT_PAIRING_PROMPT if candidate is None else FIELD_MAPPING_PROMPT
                    ),
                    messages=(
                        UserMessage(
                            text=_prompt(
                                dataset_name,
                                columns,
                                objects,
                                candidate,
                                primary_key,
                                knowledge_examples,
                            )
                        ),
                    ),
                    output_type=LLMSuggestionOutput,
                ),
                resolved.settings,
            )
        except (ModelCallError, ValueError, TypeError) as exc:
            logger.warning(
                "映射建议模型调用失败，回退规则结果",
                extra={"error_type": type(exc).__name__, "column_count": len(columns)},
            )
            return LLMSuggestionOutput()


async def generate_mapping_suggestions(
    models: ModelResolver,
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    ontology_id: UUID,
    version_id: UUID,
    dataset_ids: Sequence[UUID],
) -> MappingSuggestionsResponse:
    return await MappingSuggestionService(db, model_resolver=models).generate(
        workspace_id,
        user_id,
        ontology_id,
        version_id,
        dataset_ids,
    )
