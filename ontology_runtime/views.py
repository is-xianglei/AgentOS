"""运行态记录到接口形状（snake_case）的转换；只读已加载的列，不查库。"""

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from ontology_runtime.models import (
    OntologyActionLogRecord,
    OntologyFactRecord,
    OntologyLinkInstanceRecord,
    OntologyNotificationRecord,
    OntologyObjectInstanceRecord,
    OntologySentinelFiringRecord,
)


def iso(value: datetime | None) -> str | None:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z") if value else None


def object_row(record: OntologyObjectInstanceRecord) -> dict[str, Any]:
    return {
        "id": record.instance_key,
        "object_type_id": str(record.object_type_id),
        "primary_key_value": record.primary_key_value,
        "properties": dict(record.properties or {}),
        "computed": dict(record.computed or {}),
        "source": record.source,
        "external_id": record.external_id,
        "created_at": iso(record.created_at),
        "updated_at": iso(record.updated_at),
    }


def link_row(
    record: OntologyLinkInstanceRecord,
    source: OntologyObjectInstanceRecord | None,
    target: OntologyObjectInstanceRecord | None,
    labels: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    def endpoint(item: OntologyObjectInstanceRecord | None) -> dict[str, Any] | None:
        if item is None:
            return None
        return {
            "id": item.instance_key,
            "object_type_id": str(item.object_type_id),
            "label": (labels or {}).get(item.instance_key, item.primary_key_value),
            "external_id": item.external_id,
        }

    return {
        "id": record.link_key,
        "link_type_id": str(record.link_type_id),
        "source_object_id": source.instance_key if source else None,
        "target_object_id": target.instance_key if target else None,
        "source_object": endpoint(source),
        "target_object": endpoint(target),
        "properties": dict(record.properties or {}),
        "created_at": iso(record.created_at),
    }


def log_view(
    record: OntologyActionLogRecord,
    *,
    names: Mapping[UUID, str],
    release_numbers: Mapping[UUID, str],
    type_names: Mapping[str, str] | None = None,
    labels: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    return {
        "id": record.id,
        "action_id": str(record.action_id),
        "action_name": record.action_name,
        "object_type_id": str(record.object_type_id),
        "object_instance_id": record.target_instance_key,
        "parameters": dict(record.parameters or {}),
        "status": record.status,
        "validation_errors": list(record.validation_errors or []),
        "effects": list(record.effects or []),
        "error_message": record.error_message,
        "executed_at": iso(record.executed_at),
        "duration_ms": record.duration_ms,
        "dry_run": record.dry_run,
        "trigger_source": record.trigger_source,
        "actor_id": names.get(record.actor_user_id) if record.actor_user_id else None,
        "decided_by": names.get(record.decided_by_user_id)
        if record.decided_by_user_id
        else None,
        "decided_at": iso(record.decided_at),
        "decision_reason": record.decision_reason,
        "related_log_id": record.related_log_id,
        "ontology_version": release_numbers.get(record.release_id)
        if record.release_id is not None
        else None,
        "ontology_release_id": record.release_id,
        "pending_approval": record.status == "pending",
        "object_type_name": (type_names or {}).get(str(record.object_type_id)),
        "object_instance_label": (labels or {}).get(record.target_instance_key or ""),
        "target_snapshot": record.target_snapshot,
    }


def firing_view(
    record: OntologySentinelFiringRecord, release_numbers: Mapping[UUID, str]
) -> dict[str, Any]:
    # 历史触发记录包含完整的 webhook 请求和驱动异常，工作区只读成员只能看到执行摘要。
    results = []
    for item in record.action_results or []:
        effects = []
        for effect in item.get("effects") or []:
            effects.append({"type": effect.get("type"), "status": effect.get("status")})
        validation = []
        if "missing_action" in (item.get("validation_errors") or []):
            validation.append("missing_action")
        elif item.get("validation_errors"):
            validation.append("validation_failed")
        result = {
            "action_id": item.get("action_id"),
            "log_id": item.get("log_id"),
            "status": item.get("status"),
            "target_instance_id": item.get("target_instance_id"),
            "edge": item.get("edge"),
            "match_key": item.get("match_key"),
            "effects": effects,
            "error_message": "动作执行失败" if item.get("error_message") else None,
            "validation_errors": validation,
        }
        results.append(result)
    error = None
    if record.error:
        error = "级联深度超过限制" if record.status == "skipped" else "哨兵评估失败"
    return {
        "id": record.id,
        "sentinel_id": str(record.sentinel_id),
        "sentinel_name": record.sentinel_name,
        "trigger_source": record.trigger_source,
        "status": record.status,
        "match_count": record.match_count,
        "matches": list(record.matches or []),
        "entered": list(record.entered or []),
        "left": list(record.left_keys or []),
        "action_results": results,
        "error": error,
        "duration_ms": record.duration_ms,
        "ontology_version": release_numbers.get(record.release_id)
        if record.release_id is not None
        else None,
        "ontology_release_id": record.release_id,
        "created_at": iso(record.created_at),
    }


def notification_view(
    record: OntologyNotificationRecord, release_numbers: Mapping[UUID, str]
) -> dict[str, Any]:
    return {
        "id": record.id,
        "channel": record.channel,
        "recipient": record.recipient,
        "subject": record.subject,
        "body": record.body,
        "related_object_id": record.related_object_id,
        "action_id": str(record.action_id),
        "status": record.status,
        "ontology_release_id": record.release_id,
        "ontology_version": release_numbers.get(record.release_id)
        if record.release_id is not None
        else None,
        "sentinel_id": str(record.sentinel_id) if record.sentinel_id else None,
        "action_log_id": record.action_log_id,
        "created_at": iso(record.created_at),
    }


def fact_view(
    record: OntologyFactRecord,
    names: Mapping[UUID, str],
    dataset_versions: Mapping[UUID, str] | None = None,
) -> dict[str, Any]:
    """dataset_versions：来源数据版本 ID → 「数据集名 vN」，查不到（数据集已删）时为 None。"""
    version_id = record.source_dataset_version_id
    return {
        "id": record.id,
        "instance_id": record.subject_key,
        "subject_kind": record.subject_kind,
        "property_name": record.property_name,
        "value": record.value,
        "present": record.present,
        "kind": record.kind,
        "source": record.source,
        "actor_id": names.get(record.actor_user_id) if record.actor_user_id else None,
        "caused_by": record.caused_by,
        "supersedes_id": record.supersedes_id,
        "derived_from": list(record.derived_from or []),
        "source_dataset_version_id": version_id,
        "source_dataset_version": (dataset_versions or {}).get(version_id) if version_id else None,
        "recorded_at": iso(record.recorded_at),
    }
