"""动作执行（docs/ontology-design.html「主流程 · 动作执行与审批」）：校验 → 审批闸门 → 执行规则。

执行在一个写入操作里改实例、写事实、写 success 日志；仅成功的动作交回下一轮评估范围。
站内通知在同一事务里写进 ontology_notifications（同参考）；webhook 在提交后由动作层发出，结果回写到 effects
（见 ontology_runtime/actions.py）。
"""

import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from uuid import UUID, uuid7

from jsonschema import Draft202012Validator
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from ontology import snapshot as snap
from ontology.errors import ontology_error
from ontology.expression import ExpressionError, evaluate
from ontology.projection import compute_derived
from ontology.sentinels import InstanceView, plan_effects, validate_action
from ontology_runtime.facts import FactDraft, FactWriter, lock_ontology_runtime, property_facts
from ontology_runtime.models import (
    OntologyActionLogRecord,
    OntologyLinkInstanceRecord,
    OntologyNotificationRecord,
    OntologyObjectInstanceRecord,
)
from ontology_runtime.repository import OntologyRuntimeRepository
from ontology_runtime.triggers import InstanceChanges, SentinelTrigger

EXTERNAL_EFFECTS = frozenset({"webhook"})
# 同参考 action_notification_effect：只有站内通道有可靠投递，in_app / in-app 是旧配置的兼容写法
INTERNAL_CHANNELS = frozenset({"internal", "in_app", "in-app"})


def notification_errors(effects: list[dict[str, Any]]) -> list[str]:
    """通知规则的拒绝理由（同参考）：外部通道没有投递器，不伪造送达；收件人和正文不能为空。"""
    errors: list[str] = []
    for effect in effects:
        if effect.get("type") != "notification":
            continue
        channel = str(effect.get("channel") or "internal")
        if channel not in INTERNAL_CHANNELS:
            errors.append(f"外部通知通道「{channel}」尚未配置可靠投递器，已拒绝伪造 delivered")
        elif (
            effect.get("recipient_source") != "link"
            and not str(effect.get("recipient") or "").strip()
        ):
            # 沿关系取的收件人由 _resolve_link_recipients 报错，这里不重复
            errors.append("内部通知无法解析收件人")
        elif not str(effect.get("message") or "").strip():
            errors.append("内部通知消息不能为空")
    return errors


def _application_parameter_errors(
    action: Mapping[str, Any], parameters: Mapping[str, Any]
) -> list[str]:
    """外部应用的动作入参按快照白名单、属性类型和枚举范围检查。"""
    declarations = {x["name"]: x for x in action.get("parameters") or []}
    if not declarations.keys() >= parameters.keys():
        return ["动作请求包含未声明的参数"]
    types = {"date": "string", "datetime": "string", "reference": "string", "decimal": "number"}
    errors = []
    for name, value in parameters.items():
        declaration = declarations[name]
        if value is None and not declaration.get("required"):
            continue
        kind = declaration.get("type") or "string"
        expected = types.get(kind, kind)
        if expected not in {"string", "number", "integer", "boolean", "array", "object"} or not (
            Draft202012Validator.TYPE_CHECKER.is_type(value, expected)
        ):
            errors.append(f"参数「{name}」类型不正确")
        choices = declaration.get("options") or []
        values = [x.get("value") if isinstance(x, dict) else x for x in choices]
        if values and not Draft202012Validator({"enum": values}).is_valid(value):
            errors.append(f"参数「{name}」不在允许的选项内")
    return errors


@dataclass(frozen=True)
class ActionRequest:
    action_id: str
    target_instance_key: str | None
    parameters: dict[str, Any]
    dry_run: bool = False
    trigger_source: str = "manual"
    actor_user_id: UUID | None = None
    session_id: UUID | None = None
    sentinel_match_id: UUID | None = None
    idempotency_key: str | None = None
    force_execute: bool = False


@dataclass
class ActionRun:
    log: OntologyActionLogRecord
    external: list[dict[str, Any]] = field(default_factory=list)
    triggers: tuple[SentinelTrigger, ...] = ()


def view_of(record: OntologyObjectInstanceRecord) -> InstanceView:
    return InstanceView(
        key=record.instance_key,
        type_id=str(record.object_type_id),
        values={**dict(record.properties or {}), **dict(record.computed or {})},
        properties=dict(record.properties or {}),
    )


async def effective_requires_approval(
    repo: OntologyRuntimeRepository, release_id: UUID, action: Mapping[str, Any]
) -> bool:
    runtime = (await repo.action_runtimes(release_id)).get(str(action.get("id")))
    if runtime is not None:
        return runtime.requires_approval
    return bool(action.get("requires_approval"))


class ActionEngine:
    def __init__(
        self,
        db: AsyncSession,
        ontology_id: UUID,
        release_id: UUID,
        snapshot: Mapping[str, Any],
        now: datetime,
        *,
        chain_id: UUID | None = None,
        cascade_depth: int = 0,
    ):
        self.db = db
        self.chain_id = chain_id or uuid7()
        self.cascade_depth = cascade_depth
        self.repo = OntologyRuntimeRepository(db)
        self.ontology_id = ontology_id
        self.release_id = release_id
        self.snapshot = snap.normalize_snapshot(snapshot)
        self.now = now
        self.functions = {str(item.get("id")): item for item in self.snapshot["functions"]}
        self.object_types = {str(item.get("id")): item for item in self.snapshot["object_types"]}

    def action(self, action_id: str) -> dict[str, Any]:
        action = snap.find_element(self.snapshot, "actions", action_id)
        if action is None:
            raise ontology_error("action_not_found", details={"action_id": action_id})
        return action

    def _new_log(
        self, action: Mapping[str, Any], request: ActionRequest, status: str
    ) -> OntologyActionLogRecord:
        log = OntologyActionLogRecord(
            ontology_id=self.ontology_id,
            release_id=self.release_id,
            action_id=str(action.get("id")),
            action_name=snap.display_name(action)[:200],
            object_type_id=str(action.get("object_type_id")),
            target_instance_key=request.target_instance_key,
            parameters=dict(request.parameters),
            status=status,
            dry_run=request.dry_run,
            trigger_source=request.trigger_source[:64],
            sentinel_match_id=request.sentinel_match_id,
            actor_user_id=request.actor_user_id,
            session_id=request.session_id,
            idempotency_key=request.idempotency_key,
            executed_at=self.now,
            validation_errors=[],
            effects=[],
        )
        self.db.add(log)
        return log

    async def run(self, request: ActionRequest) -> ActionRun:
        """校验并按闸门决定 pending / validated / 执行；幂等键命中时返回已有日志。"""
        started = time.monotonic()
        action = self.action(request.action_id)
        if request.idempotency_key:
            existing = await self.repo.log_by_idempotency(self.ontology_id, request.idempotency_key)
            if existing is not None:
                if request.trigger_source.startswith("application:") and (
                    existing.target_instance_key != request.target_instance_key
                    or snap.canonical_json(existing.parameters) != snap.canonical_json(request.parameters)
                ):
                    raise AgentException.message(
                        "同一业务请求的目标或参数已变化",
                        status_code=409,
                        error_code="application_action_conflict",
                    )
                return ActionRun(existing)
        target_record = None
        if request.target_instance_key:
            target_record = await self.repo.instance(
                self.ontology_id, request.target_instance_key, for_update=True
            )
            if (
                target_record is None
                or target_record.release_id != self.release_id
                or str(target_record.object_type_id) != str(action.get("object_type_id"))
            ):
                raise ontology_error("instance_not_found", "目标实例不存在或类型不匹配")
        target = view_of(target_record) if target_record is not None else None
        parameter_errors = []
        if request.trigger_source.startswith("application:"):
            parameter_errors = _application_parameter_errors(action, request.parameters)
        if parameter_errors:
            log = self._new_log(action, request, "failed")
            log.validation_errors = parameter_errors
            log.error_message = "动作参数校验未通过"
            return await self._finish(ActionRun(log), started)
        errors = validate_action(action, target, request.parameters, self.functions, self.now)
        planned = []
        if not errors:
            planned = plan_effects(action, target, request.parameters, self.snapshot, self.now)
            errors.extend(await self._resolve_link_recipients(planned, target_record))
            errors.extend(notification_errors(planned))
            for effect in planned:
                if effect["type"] != "create_object":
                    continue
                # 无目标的旧入职动作从源对象取值时，所有字段都会解析为空。
                values = effect["new_value"].values()
                if all(v is None or (isinstance(v, str) and not v.strip()) for v in values):
                    errors.append("创建对象的属性值全部为空，请检查动作参数和映射")
        # 即使规则校验与计划器将来发生偏差，也不允许空计划进入审批或返回成功。
        if not errors and not planned:
            errors.append("动作没有可执行的效果，请检查执行规则")
        if errors:
            log = self._new_log(action, request, "failed")
            log.validation_errors = errors
            log.error_message = errors[0] if len(errors) == 1 else "动作校验未通过"
            log.effects = planned
            if not request.trigger_source.startswith("application:"):
                log.idempotency_key = None
            return await self._finish(ActionRun(log), started)
        if request.dry_run:
            log = self._new_log(action, request, "validated")
            log.effects = planned
            log.idempotency_key = None
            return await self._finish(ActionRun(log), started)
        if not request.force_execute and await effective_requires_approval(
            self.repo, self.release_id, action
        ):
            log = self._new_log(action, request, "pending")
            log.effects = planned
            if target_record is not None:
                log.target_snapshot = {
                    "instance_key": target_record.instance_key,
                    "object_type_id": str(target_record.object_type_id),
                    "properties": dict(target_record.properties or {}),
                    "computed": dict(target_record.computed or {}),
                }
            return await self._finish(ActionRun(log), started)
        log = self._new_log(action, request, "executing")
        await self.db.flush()
        run = ActionRun(log)
        await self.execute(action, target_record, request, run, planned)
        return await self._finish(run, started)

    async def _resolve_link_recipients(
        self, planned: list[dict[str, Any]], target: OntologyObjectInstanceRecord | None
    ) -> list[str]:
        """沿关系取收件人（同参考 _resolve_recipient 的 link 分支）：从目标实例出发的这类关系必须恰好一条，
        取关联对象的 recipient_property（默认 email）。多条时不猜，要求用动作参数明确传入。"""
        errors: list[str] = []
        for effect in planned:
            if effect.get("type") != "notification" or effect.get("recipient_source") != "link":
                continue
            if target is None:
                errors.append("沿链接解析通知收件人需要目标实例")
                continue
            links = (await self.repo.links_from(
                target.id, str(effect.get("link_type_id") or "")
            ))[:2]
            if not links:
                errors.append("通知收件人链接不存在")
                continue
            if len(links) > 1:
                errors.append("通知收件人链接不唯一；请通过动作参数明确传入本次匹配对象")
                continue
            related = await self.repo.instance_by_id(links[0].target_instance_id)
            if related is None:
                errors.append("通知收件人关联对象不存在")
                continue
            prop = str(effect.get("recipient_property") or "email")
            values = {**dict(related.properties or {}), **dict(related.computed or {})}
            if prop not in values:
                errors.append(f"通知收件人关联对象属性不存在: {prop}")
                continue
            if not str(values[prop] or "").strip():
                errors.append("内部通知无法解析收件人")
                continue
            effect["recipient"] = values[prop]
            effect["description"] = f"通知 {values[prop]}：{effect.get('message') or ''}"
        return errors

    async def _finish(self, run: ActionRun, started: float) -> ActionRun:
        run.log.duration_ms = int((time.monotonic() - started) * 1000)
        await self.db.flush()
        return run

    async def execute(
        self,
        action: Mapping[str, Any],
        target: OntologyObjectInstanceRecord | None,
        request: ActionRequest,
        run: ActionRun,
        planned: list[dict[str, Any]],
    ) -> None:
        """执行失败时回滚 SAVEPOINT，应用请求保留幂等键，以便重试返回原结果。"""
        await lock_ontology_runtime(self.db, self.ontology_id)
        writer = FactWriter(self.db, self.ontology_id, self.release_id)
        source = f"action://{run.log.id}"
        caused_by = f"log:{run.log.id}"
        effects: list[dict[str, Any]] = []
        changes = InstanceChanges(
            self.db, self.ontology_id, self.release_id, self.chain_id, self.cascade_depth
        )
        previous = view_of(target).values if target is not None else None
        try:
            async with self.db.begin_nested():
                created: OntologyObjectInstanceRecord | None = None
                for effect in planned:
                    kind = effect["type"]
                    if kind == "update_property":
                        if target is None:
                            raise ValueError("更新属性需要目标实例")
                        self._update_property(
                            target, effect, writer, source, caused_by, request.actor_user_id
                        )
                    elif kind == "create_object":
                        created = await self._create_object(
                            effect, writer, source, caused_by, request.actor_user_id, run.log.id
                        )
                        changes.record_object(created)
                    elif kind == "create_link":
                        added = await self._create_link(
                            effect, target, created, request, writer, source, caused_by
                        )
                        if added:
                            changes.link_types.add(str(effect["link_type_id"]))
                    elif kind == "delete_link":
                        effect = {
                            **effect,
                            **await self._delete_links(
                                effect, target, request.parameters, writer, source, caused_by
                            ),
                        }
                        if effect["matched_link_ids"]:
                            changes.link_types.add(str(effect["link_type_id"]))
                    elif kind == "notification":
                        effects.append(await self._notify(action, effect, target, request, run))
                        continue
                    elif kind in EXTERNAL_EFFECTS:
                        run.external.append(effect)
                    effects.append(
                        {**effect, "status": "pending" if kind in EXTERNAL_EFFECTS else "applied"}
                    )
                if target is not None:
                    changes.record_object(target, previous)
                await self.db.flush()
                await writer.flush()
        except (ValueError, KeyError, IntegrityError) as exc:
            run.log.status = "failed"
            run.log.error_message = str(exc)[:1000]
            run.log.effects = planned
            if not request.trigger_source.startswith("application:"):
                run.log.idempotency_key = None
            run.external.clear()
            return
        run.triggers = changes.triggers()
        run.log.status = "success"
        run.log.effects = effects

    async def _notify(
        self,
        action: Mapping[str, Any],
        effect: Mapping[str, Any],
        target: OntologyObjectInstanceRecord | None,
        request: ActionRequest,
        run: ActionRun,
    ) -> dict[str, Any]:
        """写一条站内通知（同参考 _execute_internal_notification），返回送达后的效果。"""
        recipient = str(effect.get("recipient") or "").strip()
        sentinel_id: str | None = None
        if request.trigger_source.startswith("sentinel:"):
            sentinel_id = request.trigger_source.removeprefix("sentinel:")
        elif request.sentinel_match_id is not None:
            match = await self.repo.match(request.sentinel_match_id)
            sentinel_id = str(match.sentinel_id) if match is not None else None
        self.db.add(
            OntologyNotificationRecord(
                ontology_id=self.ontology_id,
                release_id=self.release_id,
                action_log_id=run.log.id,
                action_id=str(action.get("id")),
                sentinel_id=sentinel_id,
                channel="internal",
                recipient=recipient[:200],
                subject=str(effect.get("subject") or snap.display_name(action))[:200],
                body=str(effect.get("message") or ""),
                related_object_id=target.instance_key if target is not None else None,
                status="delivered",
            )
        )
        return {
            **effect,
            "channel": "internal",
            "description": f"站内通知已写入 → {recipient}",
            "status": "delivered",
            "sink": "internal_inbox",
        }

    def _recompute(
        self, record: OntologyObjectInstanceRecord, properties: dict[str, Any]
    ) -> dict[str, Any]:
        object_type = self.object_types.get(str(record.object_type_id)) or {}
        return compute_derived(object_type, properties, self.functions, self.now)

    def _update_property(
        self,
        record: OntologyObjectInstanceRecord,
        effect: Mapping[str, Any],
        writer: FactWriter,
        source: str,
        caused_by: str,
        actor: UUID | None,
    ) -> None:
        old_props = dict(record.properties or {})
        old_computed = dict(record.computed or {})
        new_props = {**old_props, str(effect["property"]): effect.get("new_value")}
        new_computed = self._recompute(record, new_props)
        record.properties = new_props
        record.computed = new_computed
        writer.extend(
            property_facts(
                subject_key=record.instance_key,
                type_id=str(record.object_type_id),
                old=old_props,
                new=new_props,
                computed_old=old_computed,
                computed_new=new_computed,
                source=source,
                actor_user_id=actor,
                caused_by=caused_by,
            )
        )

    async def _create_object(
        self,
        effect: Mapping[str, Any],
        writer: FactWriter,
        source: str,
        caused_by: str,
        actor: UUID | None,
        log_id: UUID,
    ) -> OntologyObjectInstanceRecord:
        type_id = str(effect.get("target_object_type_id"))
        object_type = self.object_types.get(type_id)
        if object_type is None:
            raise ValueError("要创建的对象类型不存在")
        properties = dict(effect.get("new_value") or {})
        primary = str(object_type.get("primary_key") or "")
        if properties.get(primary) in (None, ""):
            properties[primary] = f"act-{log_id}"
        identity = snap.primary_key_identity({primary: properties[primary]})
        key = snap.instance_key(self.ontology_id, type_id, identity)
        if await self.repo.instance(self.ontology_id, key) is not None:
            raise ValueError(f"主键 {properties[primary]} 的实例已存在")
        computed = compute_derived(object_type, properties, self.functions, self.now)
        record = OntologyObjectInstanceRecord(
            ontology_id=self.ontology_id,
            release_id=self.release_id,
            object_type_id=type_id,
            instance_key=key,
            primary_key_value=snap.primary_key_value({primary: properties[primary]}),
            properties=properties,
            computed=computed,
            source="action",
            external_id=None,
        )
        self.db.add(record)
        await self.db.flush()
        writer.extend(
            property_facts(
                subject_key=key,
                type_id=type_id,
                old=None,
                new=properties,
                computed_old=None,
                computed_new=computed,
                source=source,
                actor_user_id=actor,
                caused_by=caused_by,
            )
        )
        return record

    async def _create_link(
        self,
        effect: Mapping[str, Any],
        target: OntologyObjectInstanceRecord | None,
        created: OntologyObjectInstanceRecord | None,
        request: ActionRequest,
        writer: FactWriter,
        source: str,
        caused_by: str,
    ) -> bool:
        link_type = snap.find_element(self.snapshot, "link_types", str(effect.get("link_type_id")))
        if link_type is None:
            raise ValueError("关系类型不存在")
        if target is None:
            raise ValueError("建立关系需要目标实例")
        other: OntologyObjectInstanceRecord | None
        if effect.get("target_source") == "created_object":
            other = created
        elif effect.get("target_source") == "source":
            # 同参考：源对象自身，类型要符合关系的目标端
            if str(target.object_type_id) != str(link_type.get("target_object_type_id")):
                raise ValueError("目标实例类型不符合链接定义")
            other = target
        else:
            value = effect.get("new_value")
            other = await self.repo.instance(self.ontology_id, str(value)) if value else None
            if other is None and value:
                other_type = str(link_type.get("target_object_type_id"))
                object_type = self.object_types.get(other_type) or {}
                primary = str(object_type.get("primary_key") or "")
                key = snap.instance_key(
                    self.ontology_id, other_type, snap.primary_key_identity({primary: value})
                )
                other = await self.repo.instance(self.ontology_id, key)
        if other is None:
            raise ValueError("关系的另一端实例不存在")
        source_record, target_record = target, other
        if str(target.object_type_id) != str(link_type.get("source_object_type_id")):
            source_record, target_record = other, target
        key = snap.link_key(
            self.ontology_id,
            str(link_type.get("id")),
            source_record.instance_key,
            target_record.instance_key,
        )
        if await self.repo.links_by_keys(self.ontology_id, [key]):
            return False
        self.db.add(
            OntologyLinkInstanceRecord(
                ontology_id=self.ontology_id,
                release_id=self.release_id,
                link_type_id=str(link_type.get("id")),
                link_key=key,
                source_instance_id=source_record.id,
                target_instance_id=target_record.id,
                properties={},
                source="action",
            )
        )
        writer.add(
            FactDraft(
                "link",
                key,
                "link",
                "exists",
                True,
                source,
                type_id=str(link_type.get("id")),
                caused_by=caused_by,
            )
        )
        return True

    async def _delete_links(
        self,
        effect: Mapping[str, Any],
        target: OntologyObjectInstanceRecord | None,
        parameters: Mapping[str, Any],
        writer: FactWriter,
        source: str,
        caused_by: str,
    ) -> dict[str, Any]:
        """解除目标实例上的这类关系；有删除条件时（同参考）逐条求值，只删条件成立的，返回删除条数。"""
        if target is None:
            raise ValueError("解除关系需要目标实例")
        type_id = str(effect.get("link_type_id"))
        condition = str(effect.get("condition") or "").strip()
        own = {**dict(target.properties or {}), **dict(target.computed or {})}
        deleted: list[str] = []
        for link in await self.repo.links_touching([target.id]):
            if str(link.link_type_id) != type_id:
                continue
            if condition:
                other_id = (
                    link.target_instance_id
                    if link.source_instance_id == target.id
                    else link.source_instance_id
                )
                other = await self.repo.instance_by_id(other_id)
                if other is None:
                    raise ValueError(f"删除条件无法读取链接目标实例: {other_id}")
                scope = {
                    "": own,
                    "object": own,
                    "source": own,
                    "target": {**dict(other.properties or {}), **dict(other.computed or {})},
                    "link": dict(link.properties or {}),
                    "params": dict(parameters),
                }
                try:
                    matched = bool(evaluate(condition, scope, self.now))
                except ExpressionError as exc:
                    raise ValueError(f"删除条件求值失败: {exc}") from exc
                if not matched:
                    continue
            deleted.append(link.link_key)
            writer.add(
                FactDraft(
                    "link",
                    link.link_key,
                    "link",
                    "exists",
                    False,
                    source,
                    type_id=type_id,
                    present=False,
                    caused_by=caused_by,
                )
            )
            await self.db.delete(link)
        return {
            "description": f"{effect.get('description') or '解除关系'} × {len(deleted)}",
            "old_value": len(deleted),
            "matched_link_ids": deleted,
        }
