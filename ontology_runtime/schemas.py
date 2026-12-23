"""哨兵变化执行链的接口契约。"""

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field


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
