"""哨兵评估的消息契约。对象和关系的写入点显式记录变化，模式匹配仍使用有序的属性历史。"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal, Self
from uuid import UUID, uuid7

from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy.ext.asyncio import AsyncSession

from ontology_runtime.models import OntologyObjectInstanceRecord, OntologySentinelEventRecord

EVALUATE_TOPIC = "ontology.evaluate"
MAX_CASCADE_DEPTH = 8


class SentinelTrigger(BaseModel):
    """事务发件箱只保存评估范围。对象值和权限边界由执行时的当前发布决定。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: UUID = Field(default_factory=uuid7)
    ontology_id: UUID
    release_id: UUID
    event_kind: Literal[
        "object_change",
        "link_change",
        "release_activation",
        "scheduled_scan",
        "dynamic_activation",
        "builtin_activation",
    ]
    type_id: str | None = None
    sentinel_id: str | None = None
    enable_generation: int | None = None
    # 定时任务以修订号区分动态哨兵和内置哨兵，升级前的扫描任务均为内置。
    definition_revision: int | None = Field(default=None, ge=1)
    last_scanned_at: datetime | None = None
    chain_id: UUID = Field(default_factory=uuid7)
    cascade_depth: int = Field(default=0, ge=0, le=MAX_CASCADE_DEPTH)

    @model_validator(mode="after")
    def validate_scope(self) -> Self:
        if self.event_kind in {"object_change", "link_change"}:
            if not self.type_id:
                raise ValueError("实例变更缺少类型 ID")
        elif self.event_kind != "release_activation":
            if not self.sentinel_id or self.enable_generation is None:
                raise ValueError("哨兵任务缺少哨兵 ID 或启用代次")
            UUID(self.sentinel_id)
        return self

    def dedupe_key(self) -> str:
        # 多进程同时检测到同一轮到期时，沿用同一消息键；业务变更每次各有自己的 ID。
        if self.event_kind in {"object_change", "link_change"}:
            key = str(self.id)
        else:
            key = f"{self.event_kind}:{self.release_id}:{self.sentinel_id}:{self.enable_generation}"
            if self.event_kind == "scheduled_scan" and self.definition_revision is not None:
                key += f":dynamic:{self.definition_revision}"
            if self.last_scanned_at is not None:
                key += f":{self.last_scanned_at.isoformat()}"
        return key


@dataclass
class InstanceChanges:
    """一次应用映射或执行动作产生的评估范围，按对象类型和关系类型分别合并。"""

    db: AsyncSession
    ontology_id: UUID
    release_id: UUID
    chain_id: UUID = field(default_factory=uuid7)
    cascade_depth: int = 0
    object_types: set[str] = field(default_factory=set)
    link_types: set[str] = field(default_factory=set)

    def record_object(
        self,
        record: OntologyObjectInstanceRecord,
        previous: Mapping[str, Any] | None = None,
        *,
        deleted: bool = False,
    ) -> None:
        """每个变化的属性保留一条模式匹配样本，删除时保留整个对象的最后状态。"""
        values = {**(record.properties or {}), **(record.computed or {})}
        if deleted:
            kind = "deleted"
            before: Mapping[str, Any] = {"__deleted__": values}
            values = {}
            keys = ["__deleted__"]
        elif previous is None:
            kind = "created"
            before = {}
            keys = sorted(values)
        else:
            kind = "updated"
            before = previous
            keys = sorted(
                k for k in before.keys() | values.keys() if before.get(k) != values.get(k)
            )
            if not keys:
                return
        self.object_types.add(str(record.object_type_id))
        for key in keys:
            self.db.add(
                OntologySentinelEventRecord(
                    ontology_id=self.ontology_id,
                    release_id=self.release_id,
                    object_type_id=record.object_type_id,
                    instance_key=record.instance_key,
                    change_kind=kind,
                    property_key=key[:128],
                    old_value=before.get(key),
                    new_value=values.get(key),
                    source="organic",
                    cascade_depth=self.cascade_depth,
                    chain_id=str(self.chain_id),
                )
            )

    def triggers(self) -> tuple[SentinelTrigger, ...]:
        events = []
        changes: tuple[tuple[Literal["object_change", "link_change"], set[str]], ...] = (
            ("object_change", self.object_types),
            ("link_change", self.link_types),
        )
        for kind, types in changes:
            for type_id in sorted(types):
                events.append(
                    SentinelTrigger(
                        ontology_id=self.ontology_id,
                        release_id=self.release_id,
                        event_kind=kind,
                        type_id=type_id,
                        chain_id=self.chain_id,
                        cascade_depth=self.cascade_depth,
                    )
                )
        return tuple(events)
