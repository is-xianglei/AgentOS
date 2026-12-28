"""实例迁移与哨兵变化执行链的接口契约。"""

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, JsonValue


class PortableObjectInstance(BaseModel):
    """对象当前值，使用业务键关联，不携带源库行 ID 或数据集版本外键。"""

    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)

    instance_key: str = Field(min_length=1, max_length=64)
    object_type_id: str = Field(min_length=1)
    primary_key_value: str = Field(min_length=1)
    composite_key: bool = False
    properties: dict[str, JsonValue]
    computed: dict[str, JsonValue] = Field(default_factory=dict)
    external_id: str | None = Field(default=None, max_length=255)
    source: Literal["pipeline", "manual", "import", "action", "collector"] = "import"


class PortableLinkInstance(BaseModel):
    """关系的端点键必须指向同一包内的对象。"""

    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)

    link_key: str = Field(min_length=1, max_length=64)
    link_type_id: str = Field(min_length=1)
    source_instance_key: str = Field(min_length=1, max_length=64)
    target_instance_key: str = Field(min_length=1, max_length=64)
    properties: dict[str, JsonValue]
    source: Literal["pipeline", "manual", "import", "action"] = "import"


class PortableInstances(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    objects: list[PortableObjectInstance]
    links: list[PortableLinkInstance]


class SentinelReleaseRequest(BaseModel):
    expected_release_id: UUID = Field(description="操作页面所查看的正式发布ID")


class CdcReplayResponse(BaseModel):
    event_id: UUID
    status: Literal["pending"] = "pending"


class CdcCounts(BaseModel):
    pending: int = 0
    held: int = 0
    processing: int = 0
    retry: int = 0
    completed: int = 0
    dead: int = 0


class CdcError(BaseModel):
    event_id: UUID
    chain_id: UUID
    event_kind: str
    status: str
    attempts: int
    error: str
    updated_at: datetime


class CdcSnapshot(BaseModel):
    ontology_id: UUID
    ontology_release_id: UUID
    durable: CdcCounts
    completed_with_errors: int
    overdue: int
    last_errors: list[CdcError]
    dead_letters: list[CdcError]


class CdcQueueStatus(BaseModel):
    """全局队列只显示可用性，避免向本体用户披露其他工作区的积压。"""

    available: bool
    worker_alive: bool
    error: str | None


class CdcStatusResponse(CdcSnapshot):
    healthy: bool
    quiescent: bool
    worker_alive: bool
    queue: CdcQueueStatus
    last_error: str | None
